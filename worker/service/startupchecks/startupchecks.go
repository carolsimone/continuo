// Package startupchecks runs the worker's start-up checks: its Kubernetes
// permissions, the images its Jobs run, the warehouse logins it maps, the
// room its namespace's quota leaves and the Job network policy
// (checks.StartUpChecks). The network policy check runs only while the
// install puts the Job network policy in the worker's namespace; otherwise
// it is off (checks.NetworkPolicyOff).
//
// Every check runs as the worker starts, all at once. Until every one has
// passed at once (checks.Board.Proven), a check that failed runs again every
// RetryEvery, and the worker takes no work; from then on every check runs
// again every RecheckEvery, and a failed one is reported without stopping
// work. A person's ask (RunAgain) runs every check at once, or right after the
// run going on.
package startupchecks

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/domain/checks"
	"github.com/carolsimone/continuo/worker/domain/secretroles"
	"github.com/carolsimone/continuo/worker/service/ports"
)

// Config is what the checks check, and how often.
type Config struct {
	// Namespace is the worker's namespace; Objects the objects it reaches
	// there by name.
	Namespace string
	Objects   checks.Objects
	// JobCapacity is the Job capacity the worker offers (WORKER_JOB_CAPACITY).
	JobCapacity uint32
	// Warehouse is the engine, the worker's id and continuo's images the
	// check Jobs run (its tenant comes from the worker's certificate); Roles
	// the projects' secret roles (WORKER_SECRET_ROLES).
	Warehouse checks.Warehouse
	Roles     secretroles.Map
	// NetworkPolicy is true while the install puts the Job network policy in
	// the worker's namespace (WORKER_JOB_NETWORK_POLICY on): the network
	// policy check then tries from a check Job's pod what Network names.
	// False switches the check off.
	NetworkPolicy bool
	Network       checks.Network
	// RetryEvery is how often a failed check runs again while the worker has
	// not been ready since it started. Default 1 minute.
	RetryEvery time.Duration
	// RecheckEvery is how often every check runs again once the worker has
	// been ready. Default 4 hours.
	RecheckEvery time.Duration
	// JobsAtOnce is how many check Jobs run at once. Default 8.
	JobsAtOnce int
	// CallTimeout bounds the Kubernetes calls of the permissions and quota
	// checks. Default 30 seconds.
	CallTimeout time.Duration
	// IdentityWait is the longest the warehouse check waits for the worker's
	// certificate, which names its tenant, and IdentityPoll how often it reads
	// the identity store meanwhile. Defaults 2 minutes and 1 second.
	IdentityWait time.Duration
	IdentityPoll time.Duration
}

func (c Config) withDefaults() Config {
	if c.RetryEvery <= 0 {
		c.RetryEvery = time.Minute
	}
	if c.RecheckEvery <= 0 {
		c.RecheckEvery = 4 * time.Hour
	}
	if c.JobsAtOnce <= 0 {
		c.JobsAtOnce = 8
	}
	if c.CallTimeout <= 0 {
		c.CallTimeout = 30 * time.Second
	}
	if c.IdentityWait <= 0 {
		c.IdentityWait = 2 * time.Minute
	}
	if c.IdentityPoll <= 0 {
		c.IdentityPoll = time.Second
	}
	return c
}

// Service runs the start-up checks; it implements ports.StartUpChecks.
type Service struct {
	cfg        Config
	jobs       ports.CheckJobs
	access     ports.KubernetesAccess
	identities ports.IdentityStore
	logger     *slog.Logger
	now        func() time.Time
	// slots bounds the check Jobs that run at once.
	slots chan struct{}
	// runs are the start-up checks the service runs, in vocabulary order:
	// every one its settings do not switch off.
	runs []model.WorkerCheck
	// telemetryPort hears what a Job pod found of the worker's telemetry port.
	telemetryPort func(problem string)

	mu      sync.Mutex
	board   checks.Board
	changed chan struct{}
	again   chan struct{}
	first   chan struct{}
}

var _ ports.StartUpChecks = (*Service)(nil)

// Option configures a Service.
type Option func(*Service)

// WithTelemetryPort makes the network policy check tell f, each time its Job
// tried the worker's telemetry port, why the Job's pod could not reach it, and
// the empty text when it could. A telemetry port no Job pod reaches fails no
// start-up check, because the worker's Jobs run without it.
func WithTelemetryPort(f func(problem string)) Option {
	return func(s *Service) { s.telemetryPort = f }
}

// New returns a Service whose checks run their check Jobs through jobs, ask
// Kubernetes through access and read the worker's tenant from the certificate
// identities holds.
func New(cfg Config, jobs ports.CheckJobs, access ports.KubernetesAccess, identities ports.IdentityStore, logger *slog.Logger, opts ...Option) *Service {
	cfg = cfg.withDefaults()
	off := switchedOff(cfg)
	var runs []model.WorkerCheck
	for _, c := range checks.StartUpChecks() {
		if !slices.ContainsFunc(off, func(r checks.Result) bool { return r.Check == c }) {
			runs = append(runs, c)
		}
	}
	s := &Service{cfg: cfg, jobs: jobs, access: access, identities: identities, logger: logger, now: time.Now,
		slots: make(chan struct{}, cfg.JobsAtOnce), board: checks.NewBoard(off...), runs: runs, telemetryPort: func(string) {},
		changed: make(chan struct{}, 1), again: make(chan struct{}, 1), first: make(chan struct{})}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// switchedOff are the results of the start-up checks cfg switches off: the
// network policy check while the install puts no Job network policy in the
// worker's namespace.
func switchedOff(cfg Config) []checks.Result {
	if cfg.NetworkPolicy {
		return nil
	}
	return []checks.Result{checks.NetworkPolicyOff()}
}

// Board implements ports.StartUpChecks.
func (s *Service) Board() checks.Board {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.board.Clone()
}

// Changed implements ports.StartUpChecks.
func (s *Service) Changed() <-chan struct{} { return s.changed }

// FirstRun implements ports.StartUpChecks.
func (s *Service) FirstRun() <-chan struct{} { return s.first }

// RunAgain implements ports.StartUpChecks.
func (s *Service) RunAgain() {
	select {
	case s.again <- struct{}{}:
	default:
	}
}

// Run deletes the check Jobs a worker that stopped left, runs every check,
// and then runs them again as the package says, until ctx ends.
func (s *Service) Run(ctx context.Context) {
	if err := s.jobs.DeleteCheckJobs(ctx); err != nil && ctx.Err() == nil {
		s.logger.Warn("Deleting the check Jobs an earlier worker left failed; each ends at its own deadline", "error", err)
	}
	s.round(ctx, s.runs)
	close(s.first)
	for {
		board := s.Board()
		wait, due := s.cfg.RecheckEvery, s.runs
		if !board.Proven() {
			wait, due = s.cfg.RetryEvery, board.Failed()
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-s.again:
			timer.Stop()
			due = s.runs
			s.logger.Info("Running every start-up check again, as a person asked")
		case <-timer.C:
		}
		s.round(ctx, due)
	}
}

// round runs the checks due at once and notes each result as it ends.
func (s *Service) round(ctx context.Context, due []model.WorkerCheck) {
	// Every check of the round runs from its start, so one that ends first
	// proves nothing while the others still run.
	s.update(func(b *checks.Board) {
		for _, c := range due {
			b.Begin(c)
		}
	})
	var wg sync.WaitGroup
	for _, c := range due {
		wg.Go(func() {
			problem := s.run(ctx, c)
			if ctx.Err() != nil {
				return
			}
			s.end(c, problem)
		})
	}
	wg.Wait()
}

// end notes the result of check c, whose problem is empty when it passed,
// and logs what changed.
func (s *Service) end(c model.WorkerCheck, problem string) {
	r := checks.Pass(c, s.now())
	if problem != "" {
		r = checks.Fail(c, problem, r.CheckedAt)
	}
	var was checks.Result
	var proven, nowProven bool
	s.update(func(b *checks.Board) {
		was, _ = b.Result(c)
		proven = b.Proven()
		b.End(r)
		nowProven = b.Proven()
	})
	switch {
	case problem != "" && proven:
		s.logger.Error("A start-up check failed; the worker keeps taking work, and the check runs again later", "check", string(c), "problem", problem)
	case problem != "":
		s.logger.Warn("A start-up check failed; the worker takes no work until it passes", "check", string(c), "problem", problem,
			"again_in", s.cfg.RetryEvery.String())
	case !was.Passed && was.Problem != checks.NotCheckedYet:
		s.logger.Info("A start-up check passes again", "check", string(c))
	}
	if nowProven && !proven {
		s.logger.Info("Every start-up check passed; the worker takes work")
	}
}

// update changes the board under the lock and signals the change.
func (s *Service) update(change func(*checks.Board)) {
	s.mu.Lock()
	change(&s.board)
	s.mu.Unlock()
	select {
	case s.changed <- struct{}{}:
	default:
	}
}

// run runs check c and returns its problem, empty when it passed.
func (s *Service) run(ctx context.Context, c model.WorkerCheck) string {
	switch c {
	case model.WorkerCheckKubernetesPermissions:
		return s.permissions(ctx)
	case model.WorkerCheckImages:
		return checks.ImagesProblem(s.runJob(ctx, checks.ImagesJob(s.cfg.Warehouse.Images)))
	case model.WorkerCheckWarehouse:
		return s.warehouse(ctx)
	case model.WorkerCheckQuota:
		return s.quota(ctx)
	case model.WorkerCheckNetworkPolicy:
		return s.network(ctx)
	}
	return "the worker knows no such start-up check"
}

// network runs the network policy check's Job, and tells what it found of the
// worker's telemetry port.
func (s *Service) network(ctx context.Context) string {
	outcome := s.runJob(ctx, checks.NetworkJob(s.cfg.Network))
	if problem, tried := checks.TelemetryPortProblem(outcome); tried {
		s.telemetryPort(problem)
	}
	return checks.NetworkProblem(outcome)
}

// permissions asks Kubernetes whether the worker may do what it does in its
// namespace.
func (s *Service) permissions(ctx context.Context) string {
	cctx, cancel := context.WithTimeout(ctx, s.cfg.CallTimeout)
	defer cancel()
	needed := checks.Needed(s.cfg.Objects)
	allowed, err := s.access.Allowed(cctx, needed)
	if err != nil {
		return "cannot ask Kubernetes what the worker may do: " + err.Error()
	}
	return checks.PermissionsProblem(s.cfg.Namespace, needed, allowed)
}

// quota reads the namespace's ResourceQuotas.
func (s *Service) quota(ctx context.Context) string {
	cctx, cancel := context.WithTimeout(ctx, s.cfg.CallTimeout)
	defer cancel()
	quotas, err := s.access.Quotas(cctx)
	if err != nil {
		return "cannot read the ResourceQuotas of namespace " + s.cfg.Namespace + ": " + err.Error()
	}
	return checks.QuotaProblem(quotas, s.cfg.JobCapacity)
}

// noCertificate is the warehouse check's problem while the worker has not
// registered: its candidate schema names its tenant, which only its
// certificate names.
const noCertificate = "the worker has no certificate yet: it checks the warehouse once it registered with execution-controller"

// tenant returns the tenant the worker's certificate names, reading the
// identity store every IdentityPoll until the worker registered, at most
// IdentityWait, or why it cannot tell.
func (s *Service) tenant(ctx context.Context) (string, string) {
	deadline := s.now().Add(s.cfg.IdentityWait)
	for {
		id, err := s.identities.Load(ctx)
		switch {
		case err != nil:
			return "", "cannot read the worker's identity: " + err.Error()
		case len(id.Certificate) > 0:
			tenant, err := id.Tenant()
			if err != nil {
				return "", "cannot read the worker's tenant: " + err.Error()
			}
			return tenant, ""
		case !s.now().Before(deadline):
			return "", noCertificate
		}
		select {
		case <-ctx.Done():
			return "", noCertificate
		case <-time.After(s.cfg.IdentityPoll):
		}
	}
}

// warehouse signs in with every warehouse login the worker maps and, when
// the plan says so, proves that they share the candidate schemas of the
// worker's tenant.
func (s *Service) warehouse(ctx context.Context) string {
	tenant, problem := s.tenant(ctx)
	if problem != "" {
		return problem
	}
	w := s.cfg.Warehouse
	w.Tenant = tenant
	plan := checks.PlanWarehouse(w, checks.Logins(s.cfg.Roles))
	var create, drop checks.JobOutcome
	read := false
	if plan.Shared {
		create = s.runJob(ctx, plan.CreateJob())
		read = plan.Created(create)
	}
	logins := make([]checks.JobOutcome, plan.Logins())
	var wg sync.WaitGroup
	for i := range logins {
		wg.Go(func() { logins[i] = s.runJob(ctx, plan.LoginJob(i, read)) })
	}
	wg.Wait()
	if plan.Shared {
		// The schema is dropped after every try: a build that failed may
		// have left part of it.
		drop = s.runJob(ctx, plan.DropJob())
	}
	return plan.WarehouseProblem(create, logins, drop)
}

// runJob runs the check Job r once a slot is free.
func (s *Service) runJob(ctx context.Context, r recipe.Recipe) checks.JobOutcome {
	select {
	case s.slots <- struct{}{}:
	case <-ctx.Done():
		return checks.JobOutcome{Problem: "was not run: the worker stops"}
	}
	defer func() { <-s.slots }()
	o, err := s.jobs.RunCheckJob(ctx, r)
	if err != nil {
		if errors.Is(err, context.Canceled) || ctx.Err() != nil {
			return checks.JobOutcome{Problem: "was not run to its end: the worker stops"}
		}
		return checks.JobOutcome{Problem: "could not run: " + err.Error()}
	}
	return o
}
