// Package connector keeps the worker connected to execution-controller: it
// registers when the worker has no usable certificate, opens the control
// stream, says Hello, exchanges heartbeats, and connects again with a growing
// wait when the connection fails or closes.
package connector

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/carolsimone/continuo/pkg/workerprotocol"
	"github.com/carolsimone/continuo/worker/domain/identity"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/domain/reconnect"
	"github.com/carolsimone/continuo/worker/service/ports"
)

// clockOffsetWarning is the clock offset from which the worker warns that its
// clock is off.
const clockOffsetWarning = 10 * time.Second

// Config is what the worker says about itself and the rhythm of its control
// stream.
type Config struct {
	WorkerID    string
	Version     string
	JobCapacity uint32
	// Heartbeat is how often the worker sends a heartbeat after Welcome, and
	// Silence how long it waits for any message before it closes the stream.
	Heartbeat time.Duration
	Silence   time.Duration
}

// Connector keeps the worker connected. Run it once.
type Connector struct {
	cfg          Config
	carrier      ports.Carrier
	identities   ports.IdentityStore
	registration ports.RegistrationSource
	logger       *slog.Logger

	random            func() float64
	sleep             func(context.Context, time.Duration) error
	now               func() time.Time
	needsRegistration func(identity.Identity) (bool, string)

	mu             sync.Mutex
	doneUpTo       uint64
	certificateBad bool
	// clockOffset is how far execution-controller's database clock was ahead
	// of the worker's clock (negative: behind) at the last heartbeat, and
	// clockOffsetKnown whether a heartbeat has arrived yet.
	clockOffset      time.Duration
	clockOffsetKnown bool
}

// Option changes how New builds a Connector.
type Option func(*Connector)

// WithRandom replaces the source of the random part of each reconnect wait.
func WithRandom(f func() float64) Option { return func(c *Connector) { c.random = f } }

// WithSleep replaces how the connector waits before it connects again.
func WithSleep(f func(context.Context, time.Duration) error) Option {
	return func(c *Connector) { c.sleep = f }
}

// WithRegistrationCheck replaces the check of whether a stored identity must
// register again (identity.Identity.RegistrationNeeded at the local time,
// for the configured worker id).
func WithRegistrationCheck(f func(identity.Identity) (bool, string)) Option {
	return func(c *Connector) { c.needsRegistration = f }
}

// New returns a Connector.
func New(cfg Config, carrier ports.Carrier, identities ports.IdentityStore, registration ports.RegistrationSource, logger *slog.Logger, opts ...Option) *Connector {
	if cfg.Heartbeat <= 0 {
		cfg.Heartbeat = workerprotocol.HeartbeatInterval
	}
	if cfg.Silence <= 0 {
		cfg.Silence = workerprotocol.SilenceLimit
	}
	c := &Connector{cfg: cfg, carrier: carrier, identities: identities, registration: registration, logger: logger,
		random: rand.Float64, sleep: sleepContext, now: time.Now}
	c.needsRegistration = func(id identity.Identity) (bool, string) { return id.RegistrationNeeded(c.now(), c.cfg.WorkerID) }
	for _, o := range opts {
		o(c)
	}
	return c
}

func sleepContext(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Run keeps the worker connected until ctx ends. After a connection that was
// welcomed closes, it connects again after reconnect.Delay(0); after each
// connection in a row that failed or was refused, the wait doubles, up to
// reconnect.Max.
func (c *Connector) Run(ctx context.Context) error {
	failures := 0
	for {
		welcomed, err := c.connectOnce(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if welcomed {
			failures = 0
		}
		wait := reconnect.Delay(failures, c.random)
		failures++
		c.logger.Info("Connecting to execution-controller again", "after", wait.String(), "reason", errText(err))
		if err := c.sleep(ctx, wait); err != nil {
			return err
		}
	}
}

func errText(err error) string {
	if err == nil {
		return "the connection closed"
	}
	return err.Error()
}

// refusedError is a refusal execution-controller answered with.
type refusedError struct{ r *protocol.Refusal }

func (e refusedError) Error() string {
	return fmt.Sprintf("refused (%s): %s", e.r.Reason, e.r.Message)
}

// connectOnce makes one connection and keeps it until it ends. It reports
// whether execution-controller welcomed the worker.
func (c *Connector) connectOnce(ctx context.Context) (bool, error) {
	reg, err := c.registration.Load(ctx)
	if err != nil {
		return false, fmt.Errorf("read the registration Secret: %w", err)
	}
	id, err := c.identity(ctx, reg)
	if err != nil {
		return false, err
	}
	stream, err := c.carrier.Open(ctx, reg.CA, id)
	if err != nil {
		c.noteCertificate(err)
		return false, fmt.Errorf("open the control stream: %w", err)
	}
	defer stream.Close()
	return c.converse(ctx, stream)
}

func (c *Connector) noteCertificate(err error) {
	if errors.Is(err, ports.ErrCertificateRefused) {
		c.mu.Lock()
		c.certificateBad = true
		c.mu.Unlock()
		c.logger.Warn("execution-controller refused the worker's certificate; the worker registers again", "error", err)
	}
}

// identity returns the stored identity, after registering when it has no
// usable certificate or execution-controller refused the one it has. A worker
// that has a key keeps it.
func (c *Connector) identity(ctx context.Context, reg ports.Registration) (identity.Identity, error) {
	id, err := c.identities.Load(ctx)
	if err != nil {
		return identity.Identity{}, fmt.Errorf("read the worker's identity: %w", err)
	}
	c.mu.Lock()
	bad := c.certificateBad
	c.mu.Unlock()
	need, why := c.needsRegistration(id)
	if bad {
		need, why = true, "execution-controller refused the worker's certificate"
	}
	if !need {
		return id, nil
	}
	if _, err := identity.CertificateRequest(id.Key, c.cfg.WorkerID); err != nil {
		key, err := identity.NewKey()
		if err != nil {
			return identity.Identity{}, err
		}
		id = identity.Identity{Key: key}
	}
	csr, err := identity.CertificateRequest(id.Key, c.cfg.WorkerID)
	if err != nil {
		return identity.Identity{}, err
	}
	c.logger.Info("Registering the worker", "worker", c.cfg.WorkerID, "reason", why)
	// A registration that gets no answer within the silence limit is given
	// up, so a stuck call cannot hold the connector forever.
	regCtx, cancel := context.WithTimeout(ctx, c.cfg.Silence)
	defer cancel()
	got, refusal, err := c.carrier.Register(regCtx, reg.CA, c.cfg.WorkerID, reg.Token, csr)
	if err != nil {
		return identity.Identity{}, fmt.Errorf("register: %w", err)
	}
	if refusal != nil {
		c.logger.Error("execution-controller refused the worker's registration", "reason", refusal.Reason, "message", refusal.Message)
		return identity.Identity{}, fmt.Errorf("register: %w", refusedError{refusal})
	}
	id.Certificate = got.Certificate
	if err := c.identities.Save(ctx, id); err != nil {
		return identity.Identity{}, fmt.Errorf("keep the worker's identity: %w", err)
	}
	c.mu.Lock()
	c.certificateBad = false
	c.mu.Unlock()
	c.logger.Info("Worker registered", "worker", c.cfg.WorkerID, "tenant", got.TenantID, "not_after", got.NotAfter)
	return id, nil
}

// converse says Hello, waits for Welcome and then exchanges heartbeats until
// the stream ends or stays silent too long.
func (c *Connector) converse(ctx context.Context, stream ports.Stream) (bool, error) {
	c.mu.Lock()
	doneUpTo := c.doneUpTo
	c.mu.Unlock()
	if err := stream.Send(protocol.Outgoing{Hello: &protocol.Hello{
		WorkerID: c.cfg.WorkerID, Version: c.cfg.Version,
		ProtocolVersions: []uint32{workerprotocol.ProtocolVersion}, RecipeVersions: []uint32{workerprotocol.RecipeVersion},
		JobCapacity: c.cfg.JobCapacity, DoneUpTo: doneUpTo, Ready: true,
	}}); err != nil {
		c.noteCertificate(err)
		return false, fmt.Errorf("send Hello: %w", err)
	}

	incoming := make(chan protocol.Incoming)
	recvErr := make(chan error, 1)
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		for {
			m, err := stream.Recv()
			if err != nil {
				recvErr <- err
				return
			}
			select {
			case incoming <- m:
			case <-stop:
				return
			}
		}
	}()

	silence := time.NewTimer(c.cfg.Silence)
	defer silence.Stop()
	select {
	case m := <-incoming:
		if m.Welcome == nil {
			return false, errors.New("execution-controller's first message was not Welcome")
		}
		if m.Welcome.Refusal != nil {
			c.logger.Error("execution-controller refused the worker", "reason", m.Welcome.Refusal.Reason,
				"message", m.Welcome.Refusal.Message, "upgrade_to", m.Welcome.Refusal.UpgradeTo)
			return false, refusedError{m.Welcome.Refusal}
		}
		c.mu.Lock()
		c.doneUpTo = max(c.doneUpTo, m.Welcome.DoneUpTo)
		c.mu.Unlock()
		c.logger.Info("Connected to execution-controller", "epoch", m.Welcome.Epoch, "done_up_to", m.Welcome.DoneUpTo)
	case err := <-recvErr:
		c.noteCertificate(err)
		return false, fmt.Errorf("wait for Welcome: %w", err)
	case <-silence.C:
		return false, fmt.Errorf("no Welcome within %s", c.cfg.Silence)
	case <-ctx.Done():
		return false, ctx.Err()
	}

	// A sender goroutine makes every Send after Welcome, so a Send that blocks
	// (an execution-controller that stopped reading) never keeps this loop
	// from closing the stream at the silence limit; the deferred Close ends
	// the blocked Send.
	beats := make(chan protocol.Outgoing, 1)
	sendErr := make(chan error, 1)
	defer close(beats)
	go func() {
		for m := range beats {
			if err := stream.Send(m); err != nil {
				sendErr <- err
				return
			}
		}
	}()
	ticker := time.NewTicker(c.cfg.Heartbeat)
	defer ticker.Stop()
	silence.Reset(c.cfg.Silence)
	for {
		select {
		case m := <-incoming:
			silence.Reset(c.cfg.Silence)
			if m.Heartbeat != nil {
				c.noteClock(m.Heartbeat.SentAt)
			}
		case err := <-recvErr:
			return true, fmt.Errorf("the control stream ended: %w", err)
		case <-ticker.C:
			// A heartbeat still waiting for the sender is not queued twice.
			select {
			case beats <- protocol.Outgoing{Heartbeat: &protocol.Heartbeat{SentAt: c.now(), KubernetesAnswers: true}}:
			default:
			}
		case err := <-sendErr:
			return true, fmt.Errorf("send a heartbeat: %w", err)
		case <-silence.C:
			c.logger.Warn("execution-controller missed its heartbeats; closing the connection", "silent_for", c.cfg.Silence.String())
			return true, fmt.Errorf("no message from execution-controller for %s", c.cfg.Silence)
		case <-ctx.Done():
			return true, ctx.Err()
		}
	}
}

// noteClock records the clock offset the heartbeat sent at dbTime shows, and
// warns when it crosses clockOffsetWarning.
func (c *Connector) noteClock(dbTime time.Time) {
	offset := dbTime.Sub(c.now())
	c.mu.Lock()
	was, known := c.clockOffset, c.clockOffsetKnown
	c.clockOffset, c.clockOffsetKnown = offset, true
	c.mu.Unlock()
	off := func(d time.Duration) bool { return d > clockOffsetWarning || d < -clockOffsetWarning }
	if off(offset) && (!known || !off(was)) {
		c.logger.Warn("The worker's clock is off from execution-controller's database clock", "offset", offset.String())
	}
}
