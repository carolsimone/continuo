// Package telemetrysends takes what the telemetry processes of the worker's
// Jobs send to its telemetry port, and hands it to the attempts the worker
// follows. It takes a request only from a live pod of one of the worker's Jobs,
// which the pod token proves, and counts each request it takes and each one it
// refuses.
//
// It checks a token with the keys the cluster publishes, which it reads at the
// start, every hour and when a token names a key it does not have. The check
// node_telemetry says whether it can: whether the last read of the keys worked
// and, while the network policy check runs, whether that check's Job, or a newer
// pod that sent something, reached the port. The check never keeps the worker
// from taking work.
package telemetrysends

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/domain/checks"
	"github.com/carolsimone/continuo/worker/domain/telemetry"
	"github.com/carolsimone/continuo/worker/service/ports"
)

// Config is how often the cluster's keys are read, and what the check waits
// for.
type Config struct {
	// PortIsTried is true while the network policy check runs, which tries the
	// port from the pod of a Job and tells PortTried.
	PortIsTried bool
	// KeysEvery is how often the keys are read again, so a key the cluster gave
	// up is refused. Default 1 hour, for which Kubernetes says they may be kept.
	KeysEvery time.Duration
	// RetryEvery is how often they are read again after a read that failed.
	// Default 1 minute.
	RetryEvery time.Duration
	// UnknownKeyEvery is the least time between a read and one a token of an
	// unknown key asks for. Default 10 seconds.
	UnknownKeyEvery time.Duration
}

func (c Config) withDefaults() Config {
	if c.KeysEvery <= 0 {
		c.KeysEvery = time.Hour
	}
	if c.RetryEvery <= 0 {
		c.RetryEvery = time.Minute
	}
	if c.UnknownKeyEvery <= 0 {
		c.UnknownKeyEvery = 10 * time.Second
	}
	return c
}

// Service takes the requests of the telemetry port (Into), and is the check
// node_telemetry (ports.Check).
type Service struct {
	cfg    Config
	keys   *keyring
	pods   ports.JobPods
	counts ports.TelemetryCounts
	logger *slog.Logger

	mu sync.Mutex
	// port is whether a Job's pod reaches the port: what the network policy check
	// last found, or that a newer pod has sent something.
	port checks.Part
	// said is the result the log and changed last told of.
	said checks.Result

	// changed receives a value after the result changes or a read a person asked
	// for ended; again holds a person's ask to read the keys now.
	changed, again chan struct{}
}

var _ ports.Check = (*Service)(nil)

// New returns a Service that checks tokens with the keys source reads and the
// pods it knows from pods.
func New(cfg Config, source ports.TokenKeys, pods ports.JobPods, counts ports.TelemetryCounts, logger *slog.Logger) *Service {
	cfg = cfg.withDefaults()
	return &Service{cfg: cfg, keys: &keyring{source: source, unknownKeyEvery: cfg.UnknownKeyEvery, ended: make(chan struct{}, 1)}, pods: pods, counts: counts, logger: logger,
		said: checks.NodeTelemetry(checks.Part{}), changed: make(chan struct{}, 1), again: make(chan struct{}, 1)}
}

// Run keeps the cluster's keys up to date until ctx ends.
func (s *Service) Run(ctx context.Context) {
	s.keys.read(ctx, 0)
	asked := false
	for ctx.Err() == nil {
		s.tell(asked)
		asked = false
		problem, at := s.keys.last()
		every := s.cfg.KeysEvery
		if problem != "" {
			every = s.cfg.RetryEvery
		}
		timer := time.NewTimer(time.Until(at.Add(every)))
		select {
		case <-ctx.Done():
		case <-timer.C:
			s.keys.read(ctx, 0)
		case <-s.again:
			s.keys.read(ctx, 0)
			asked = true
		case <-s.keys.ended:
			// Also a read that a token asked for changes the check, and when
			// the next one is due.
		}
		timer.Stop()
	}
}

// Into is the service behind the telemetry port. It hands each request it takes
// to attempts, which keep it with the attempt that sent it.
func (s *Service) Into(attempts ports.AttemptTelemetry) ports.NodeTelemetry {
	return intake{Service: s, attempts: attempts}
}

// intake is a Service with the attempts it hands the requests to. The Service is
// there without them, since its check runs before the worker knows its attempts.
type intake struct {
	*Service
	attempts ports.AttemptTelemetry
}

// Take implements ports.NodeTelemetry.
func (i intake) Take(ctx context.Context, token string, read func() (telemetry.Request, *telemetry.Refusal)) *telemetry.Refusal {
	sender, refusal := i.senderOf(ctx, token)
	var request telemetry.Request
	if refusal == nil {
		request, refusal = read()
	}
	if refusal == nil && !i.attempts.KeepTelemetry(sender, request) {
		refusal = telemetry.Refuse(telemetry.ReasonNoLivePod, "attempt %s ended, or the worker does not follow it", sender.Attempt)
	}
	if refusal != nil {
		i.counts.TelemetryRefused(refusal.Reason)
		return refusal
	}
	i.counts.TelemetryTaken(request.Kind)
	i.reachedBy(sender)
	i.logger.Debug("Took node telemetry", "attempt", sender.Attempt, "job_name", sender.Job, "pod", sender.Pod, "kind", request.Kind)
	return nil
}

// senderOf is the attempt whose live pod token proves.
func (s *Service) senderOf(ctx context.Context, token string) (telemetry.Sender, *telemetry.Refusal) {
	if token == "" {
		return telemetry.Sender{}, telemetry.Refuse(telemetry.ReasonNoToken, "the request has no header Authorization: Bearer <pod token>")
	}
	claims, issuer, refusal := s.keys.open(ctx, token)
	if refusal == nil {
		refusal = claims.Check(issuer, time.Now())
	}
	if refusal != nil {
		return telemetry.Sender{}, refusal
	}
	sender, live := s.pods.LivePod(claims.Pod)
	if !live {
		return telemetry.Sender{}, telemetry.Refuse(telemetry.ReasonNoLivePod, "pod %q of namespace %q is no live pod of the worker's Jobs",
			claims.Pod.Name, claims.Pod.Namespace)
	}
	return sender, nil
}

// PortTried notes what the network policy check's pod found when it tried the
// port: why it cannot reach the port, empty when it can.
func (s *Service) PortTried(problem string) {
	s.mu.Lock()
	s.port = checks.Part{Problem: problem, At: time.Now()}
	s.mu.Unlock()
	s.tell(false)
}

// reachedBy notes that a request of sender arrived. From a pod created after the
// last try of the port failed, it is a newer sign that a pod reaches the port than
// that try, and the network policy check may try again only hours later. An older
// pod can send on a connection it opened before the port was blocked. The times
// are compared and the problem ended under one lock, so a try that fails meanwhile
// is not lost.
func (s *Service) reachedBy(sender telemetry.Sender) {
	s.mu.Lock()
	newer := s.port.Problem != "" && sender.PodCreated.After(s.port.At)
	if newer {
		s.port = checks.Part{At: time.Now()}
	}
	s.mu.Unlock()
	if newer {
		s.tell(false)
	}
}

// Result implements ports.Check: the check node_telemetry.
func (s *Service) Result() checks.Result {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.result()
}

func (s *Service) result() checks.Result {
	problem, at := s.keys.last()
	keys := checks.Part{Problem: problem, At: at}
	if !s.cfg.PortIsTried {
		return checks.NodeTelemetry(keys)
	}
	return checks.NodeTelemetry(keys, s.port)
}

// Changed implements ports.Check.
func (s *Service) Changed() <-chan struct{} { return s.changed }

// RunAgain implements ports.Check: Run reads the keys again at once.
func (s *Service) RunAgain() {
	select {
	case s.again <- struct{}{}:
	default:
	}
}

// tell logs a change of the result, and signals it, or, asked being true,
// signals whatever the result is.
func (s *Service) tell(asked bool) {
	s.mu.Lock()
	was, now := s.said, s.result()
	s.said = now
	s.mu.Unlock()
	check := string(model.WorkerCheckNodeTelemetry)
	switch {
	case now.Failed() && !now.CheckedAt.IsZero() && now.Problem != was.Problem:
		s.logger.Warn("The check node_telemetry failed; the worker takes work as before, and continuo shows less of what its nodes do", "check", check, "problem", now.Problem)
	case now.Passed && !was.Passed && was.Problem != checks.NotCheckedYet:
		s.logger.Info("The check node_telemetry passes again", "check", check)
	}
	if asked || now.Passed != was.Passed || now.Problem != was.Problem {
		select {
		case s.changed <- struct{}{}:
		default:
		}
	}
}
