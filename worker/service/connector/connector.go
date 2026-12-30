// Package connector keeps the worker connected to execution-controller: it
// registers when the worker has no usable certificate, opens the control
// stream, says Hello, exchanges heartbeats, renews its certificate on the
// connection before it expires, refuses any message from an
// execution-controller instance that lost the worker's lease, and connects
// again with a growing wait when the connection fails or closes, or after the
// delay a Leave names.
package connector

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/checks"
	"github.com/carolsimone/continuo/worker/domain/clock"
	"github.com/carolsimone/continuo/worker/domain/epoch"
	"github.com/carolsimone/continuo/worker/domain/identity"
	"github.com/carolsimone/continuo/worker/domain/policy"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/domain/reconnect"
	"github.com/carolsimone/continuo/worker/domain/stamp"
	"github.com/carolsimone/continuo/worker/service/ports"
)

// sendQueue is how many of the connector's own messages (heartbeats, check
// results, certificate renewals) wait for the control stream's sender.
const sendQueue = 64

// clockOffsetReportStep is how far the measured clock offset must move from
// the one the worker last told the connection before it reports it again.
const clockOffsetReportStep = time.Second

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
	observer     ports.Observer
	status       ports.Status

	random            func() float64
	sleep             func(context.Context, time.Duration) error
	now               func() time.Time
	needsRegistration func(identity.Identity) (bool, string)

	attempts ports.Attempts

	mu             sync.Mutex
	certificateBad bool
	// current is the welcomed control stream, nil while none is open; files
	// are delivered on its connection.
	current ports.Stream
	// epochs holds the highest epoch of the worker's lease seen on any
	// connection of this process.
	epochs epoch.Guard
	// clock holds how far the worker's clock is off the database's, as the
	// heartbeats of this connection and earlier ones showed it; the attempt
	// owner reads it too (WithClock).
	clock *clock.Gauge
	// policy is the customer's policy file, whose absence makes the worker
	// not ready; noPolicy, which holds none, when the connector was given
	// none.
	policy ports.Policy
	// maxJobSize is the most memory and CPU a team may ask for one of its nodes,
	// which the worker tells execution-controller, and which makes the worker not
	// ready while it cannot be told; one that is empty, and never told, when the
	// connector was given none.
	maxJobSize ports.MaxJobSize
	// pause is the customer's pause switch, which makes the worker not ready
	// while it is on; one that is never on when the connector was given none.
	pause ports.Pause
	// bucket is the check of the customer's bucket, whose failure makes the
	// worker not ready; one that always passes when the connector was given
	// none.
	bucket ports.Check
	// folder is the check of the worker's file folder, whose failure makes the
	// worker not ready; one that always passes when the connector was given
	// none.
	folder ports.Check
	// telemetry is the node telemetry check, whose failure leaves the worker
	// ready; one that always passes when the connector was given none.
	telemetry ports.Check
	// startUp are the worker's start-up checks; none when the connector was
	// given none.
	startUp ports.StartUpChecks
	// reads answers execution-controller's ReadLog; nil answers none.
	reads ports.LogReads
	// readSlots bounds the ReadLogs answered at once.
	readSlots chan struct{}
	// stamps holds the stamper of the worker's stamp key and tenant, set
	// whenever the connector loads or makes the worker's identity; the files
	// service reads it (WithStamps).
	stamps *stamp.Keyring
}

// Option changes how New builds a Connector.
type Option func(*Connector)

// WithObserver tells observer what the connection does, for the worker's own
// metrics.
func WithObserver(observer ports.Observer) Option {
	return func(c *Connector) { c.observer = observer }
}

// WithStatus tells status whether a welcomed connection is open and what
// keeps the worker from connecting.
func WithStatus(status ports.Status) Option {
	return func(c *Connector) { c.status = status }
}

// WithAttempts hands the worker's attempts every Run intent, ExitStored and
// saved "done up to", and sends what they hand back. Without it the worker
// acts on no intent and keeps only the "done up to" it was welcomed with.
func WithAttempts(a ports.Attempts) Option { return func(c *Connector) { c.attempts = a } }

// WithClock notes the times of each heartbeat of execution-controller on
// gauge, which the attempt owner reads before it acts on a Run and to tell an
// attempt's moments in server time. Without it the connector keeps a gauge of
// its own.
func WithClock(gauge *clock.Gauge) Option { return func(c *Connector) { c.clock = gauge } }

// WithPolicy reports the worker not ready, naming the check policy_file,
// while p holds no policy file, in Hello and as soon as p changes.
func WithPolicy(p ports.Policy) Option { return func(c *Connector) { c.policy = p } }

// WithMaxJobSize tells execution-controller the maximum Job size m holds, in
// Hello and as soon as m changes, and reports the worker not ready, naming the
// check max_job_size, while the worker cannot tell it. Without it the worker
// tells none.
func WithMaxJobSize(m ports.MaxJobSize) Option { return func(c *Connector) { c.maxJobSize = m } }

// WithPause reports the worker not ready, naming the check pause, while p says
// the customer paused it or the worker cannot tell whether they did, in Hello
// and as soon as p changes.
func WithPause(p ports.Pause) Option { return func(c *Connector) { c.pause = p } }

// WithBucketCheck reports the worker not ready, naming the check log_bucket,
// while check fails (the customer's bucket cannot be written), in Hello and
// as soon as it changes, and runs it again when execution-controller asks
// (RunChecks).
func WithBucketCheck(check ports.Check) Option { return func(c *Connector) { c.bucket = check } }

// WithFileFolderCheck reports the worker not ready, naming the check
// file_folder, while check fails (the worker's file folder is nearly full, or
// cannot be measured), in Hello and as soon as it changes, and measures the
// folder again when execution-controller asks (RunChecks).
func WithFileFolderCheck(check ports.Check) Option { return func(c *Connector) { c.folder = check } }

// WithNodeTelemetryCheck reports the result of check, which says whether the
// worker can take its Jobs' node telemetry (node_telemetry), in Hello and as
// soon as it changes, and runs it again when execution-controller asks
// (RunChecks). The worker stays ready while it fails.
func WithNodeTelemetryCheck(check ports.Check) Option {
	return func(c *Connector) { c.telemetry = check }
}

// WithStartUpChecks reports the results of the worker's start-up checks, in
// Hello and as soon as one changes, and runs them again, with the bucket
// check, the file folder check and the node telemetry check, when
// execution-controller asks (RunChecks).
func WithStartUpChecks(sc ports.StartUpChecks) Option { return func(c *Connector) { c.startUp = sc } }

// WithLogReads answers each ReadLog execution-controller sends with reads,
// at most maxReads at once; one past them is answered that the worker reads
// too many logs at once. Without it a ReadLog is answered that the worker
// reads no logs.
func WithLogReads(reads ports.LogReads) Option { return func(c *Connector) { c.reads = reads } }

// WithStamps sets ring to the stamper of the worker's stamp key, for the
// tenant its certificate names, whenever the connector loads the worker's
// identity or registers. Without it the connector keeps a keyring of its own.
func WithStamps(ring *stamp.Keyring) Option { return func(c *Connector) { c.stamps = ring } }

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
		observer: noObserver{}, status: noStatus{}, policy: noPolicy{}, maxJobSize: noMaxJobSize{}, pause: notPaused{}, bucket: passingCheck{pkgmodel.WorkerCheckLogBucket}, folder: passingCheck{pkgmodel.WorkerCheckFileFolder},
		telemetry: passingCheck{pkgmodel.WorkerCheckNodeTelemetry}, startUp: noStartUpChecks{}, readSlots: make(chan struct{}, maxReads), attempts: &noAttempts{out: make(chan protocol.Outgoing)},
		random: rand.Float64, sleep: sleepContext, now: time.Now, clock: &clock.Gauge{}, stamps: &stamp.Keyring{}}
	c.needsRegistration = func(id identity.Identity) (bool, string) { return id.RegistrationNeeded(c.now(), c.cfg.WorkerID) }
	for _, o := range opts {
		o(c)
	}
	return c
}

// noObserver hears nothing.
type noObserver struct{}

func (noObserver) Connection(ports.ConnectionResult) {}
func (noObserver) ConnectionOpen(bool)               {}
func (noObserver) IntentTaken()                      {}
func (noObserver) ClockOffset(time.Duration)         {}

// noAttempts acts on no intent and sends nothing but the end of an empty
// snapshot; it keeps the "done up to" the worker was welcomed with.
type noAttempts struct {
	mu     sync.Mutex
	ledger attempt.Ledger
	out    chan protocol.Outgoing
}

func (a *noAttempts) DoneUpTo() uint64 { a.mu.Lock(); defer a.mu.Unlock(); return a.ledger.DoneUpTo() }
func (a *noAttempts) Welcomed(saved uint64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.ledger.Welcomed(saved)
}
func (a *noAttempts) Snapshot() []protocol.Outgoing {
	return []protocol.Outgoing{{SnapshotDone: &protocol.SnapshotDone{}}}
}
func (a *noAttempts) Take(context.Context, protocol.Intent) error { return nil }
func (a *noAttempts) Stored(protocol.ExitStored)                  {}
func (a *noAttempts) Out() <-chan protocol.Outgoing               { return a.out }

// noStatus hears nothing.
type noStatus struct{}

func (noStatus) ConnectionOpen(bool) {}
func (noStatus) Problem(string)      {}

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

// Run keeps the worker connected until ctx ends. Each connection is closed
// before the next one opens. After a connection that was welcomed closes, it
// connects again after reconnect.Delay(0); after each connection in a row
// that failed or was refused, the wait doubles, up to reconnect.Max. After a
// Leave it waits the delay Leave names instead, at most reconnect.Max.
func (c *Connector) Run(ctx context.Context) error {
	failures := 0
	for {
		welcomed, err := c.connectOnce(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var refused refusedError
		var inspected *ports.InspectedError
		var changed *ports.AuthorityChangedError
		problem := ""
		// Behind an inspecting proxy or a changed worker certificate
		// authority the connection never opens, so execution-controller
		// cannot tell anyone: the worker's own log and status do.
		switch {
		case welcomed:
			failures = 0
		case errors.As(err, &inspected):
			problem = inspected.Error()
			c.logger.Error(problem, "address", inspected.Address, "proxy", inspected.Proxy, "issuer", inspected.Issuer)
			c.observer.Connection(ports.ConnectionInspected)
		case errors.As(err, &changed):
			problem = changed.Error()
			c.logger.Error(problem, "address", changed.Address, "issuer", changed.Issuer)
			c.observer.Connection(ports.ConnectionFailed)
		case errors.As(err, &refused):
			c.observer.Connection(ports.ConnectionRefused)
		default:
			c.observer.Connection(ports.ConnectionFailed)
		}
		if !welcomed {
			c.status.Problem(problem)
		}
		wait := reconnect.Delay(failures, c.random)
		var leave leftError
		if errors.As(err, &leave) {
			wait = min(max(leave.after, 0), reconnect.Max)
		}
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

// leftError ends a connection execution-controller asked the worker to leave:
// the worker connects again after after.
type leftError struct {
	reason string
	after  time.Duration
}

func (e leftError) Error() string {
	return fmt.Sprintf("execution-controller asked the worker to leave (%s)", e.reason)
}

// connectOnce makes one connection and keeps it until it ends, closing it
// before it returns. It reports whether execution-controller welcomed the
// worker.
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
	return c.converse(ctx, stream, id)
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
// that has a key keeps it. Every registration makes a new stamp key, so a
// worker that registered again matches no stamp it made before; an identity
// that holds no usable stamp key gets one. Either way the keyring gets the
// stamper of the key kept, for the worker's tenant.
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
		if len(id.StampKey) != stamp.KeyBytes {
			if id.StampKey, err = stamp.NewKey(); err != nil {
				return identity.Identity{}, err
			}
			if err := c.identities.Save(ctx, id); err != nil {
				return identity.Identity{}, fmt.Errorf("keep the worker's stamp key: %w", err)
			}
			c.logger.Info("Made the worker's stamp key")
		}
		c.useStamps(id)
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
	if id.StampKey, err = stamp.NewKey(); err != nil {
		return identity.Identity{}, err
	}
	if err := c.identities.Save(ctx, id); err != nil {
		return identity.Identity{}, fmt.Errorf("keep the worker's identity: %w", err)
	}
	c.mu.Lock()
	c.certificateBad = false
	c.mu.Unlock()
	c.useStamps(id)
	c.logger.Info("Worker registered", "worker", c.cfg.WorkerID, "tenant", got.TenantID, "not_after", got.NotAfter)
	return id, nil
}

// useStamps sets the keyring to the stamper of id's stamp key for the tenant
// id's certificate names, after a registration and after a restart alike. A
// stamper that cannot be made empties the keyring, logged: the worker then
// refuses a file it cannot check and stores no output it cannot stamp, rather
// than go on with a key its identity no longer holds.
func (c *Connector) useStamps(id identity.Identity) {
	stamper, err := id.Stamper()
	if err != nil {
		c.stamps.Clear()
		c.logger.Warn("The worker cannot stamp or check files", "error", err)
		return
	}
	c.stamps.Set(stamper)
}

// arrival is a message of execution-controller and when it reached the
// worker, on the worker's clock.
type arrival struct {
	protocol.Incoming
	at time.Time
}

// converse says Hello, waits for Welcome and then exchanges heartbeats until
// the stream ends, stays silent too long, carries a message from an
// execution-controller instance that lost the worker's lease, or asks the
// worker to leave. id is the identity the stream was opened with.
func (c *Connector) converse(ctx context.Context, stream ports.Stream, id identity.Identity) (bool, error) {
	doneUpTo := c.attempts.DoneUpTo()
	// told is the check results this connection was last told, Hello's first.
	told := c.checks(c.clock.Read())
	// toldMost is the maximum Job size it was last told, nil while none.
	toldMost := c.most()
	if err := stream.Send(protocol.Outgoing{Hello: &protocol.Hello{
		WorkerID: c.cfg.WorkerID, Version: c.cfg.Version,
		ProtocolVersions: []uint32{workerprotocol.ProtocolVersion}, RecipeVersions: []uint32{workerprotocol.RecipeVersion},
		JobCapacity: c.cfg.JobCapacity, DoneUpTo: doneUpTo, CheckResults: told, MaxJobSizes: toldMost, SentAt: c.now(),
	}}); err != nil {
		c.noteCertificate(err)
		return false, fmt.Errorf("send Hello: %w", err)
	}

	incoming := make(chan arrival)
	recvErr := make(chan error, 1)
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		for {
			m, err := stream.Recv()
			// The message arrived now, however long it then waits for the
			// loop below.
			at := c.now()
			if err != nil {
				recvErr <- err
				return
			}
			select {
			case incoming <- arrival{Incoming: m, at: at}:
			case <-stop:
				return
			}
		}
	}()

	silence := time.NewTimer(c.cfg.Silence)
	defer silence.Stop()
	// measured is the worker's check results with the clock offset the first
	// heartbeat, which comes in Welcome, shows.
	var measured protocol.CheckResults
	select {
	case m := <-incoming:
		if m.Intent != nil {
			c.mu.Lock()
			err := c.epochs.Intent(false, m.Intent.Epoch)
			c.mu.Unlock()
			c.logger.Warn("Refusing an intent that arrived before Welcome; closing the connection",
				"number", m.Intent.Number, "epoch", m.Intent.Epoch)
			return false, err
		}
		if m.Welcome == nil {
			return false, errors.New("execution-controller's first message was not Welcome")
		}
		if m.Welcome.Refusal != nil {
			c.logger.Error("execution-controller refused the worker", "reason", m.Welcome.Refusal.Reason,
				"message", m.Welcome.Refusal.Message, "upgrade_to", m.Welcome.Refusal.UpgradeTo)
			return false, refusedError{m.Welcome.Refusal}
		}
		c.mu.Lock()
		err := c.epochs.Welcome(m.Welcome.Epoch)
		highest := c.epochs.Highest()
		c.mu.Unlock()
		if err != nil {
			c.logger.Warn("Refusing a Welcome with an older epoch than the worker has seen; closing the connection",
				"epoch", m.Welcome.Epoch, "highest_epoch", highest)
			return false, err
		}
		c.attempts.Welcomed(m.Welcome.DoneUpTo)
		measured = c.noteClock(m.Welcome.Heartbeat, m.at)
		c.mu.Lock()
		c.current = stream
		c.mu.Unlock()
		c.logger.Info("Connected to execution-controller", "epoch", m.Welcome.Epoch, "done_up_to", m.Welcome.DoneUpTo)
		c.observer.Connection(ports.ConnectionWelcomed)
		c.observer.ConnectionOpen(true)
		c.status.Problem("")
		c.status.ConnectionOpen(true)
		defer func() {
			c.mu.Lock()
			c.current = nil
			c.mu.Unlock()
			c.observer.ConnectionOpen(false)
			c.status.ConnectionOpen(false)
		}()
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
	// from closing the stream at the silence limit, which ends the blocked
	// Send. It sends the worker's snapshot first, whole and in order, whatever
	// its size: everything the attempts queue meanwhile goes after
	// SnapshotDone. It takes a message from the attempts only to send it next,
	// so while execution-controller reads slowly they wait in the attempts' own
	// queue, which knows what found it full. A message of this loop that finds
	// the loop's queue full is not queued: a heartbeat waits for the next
	// interval, and a renewal is asked again at the next interval.
	snapshot := c.attempts.Snapshot()
	out := make(chan protocol.Outgoing, sendQueue)
	sendErr := make(chan error, 1)
	sent := make(chan struct{})
	defer func() {
		// The sender ends before the next connection asks for its snapshot,
		// which then tells what the sender took and could not send.
		close(out)
		stream.Close()
		<-sent
	}()
	go func() {
		defer close(sent)
		for _, m := range snapshot {
			if err := stream.Send(m); err != nil {
				sendErr <- err
				return
			}
		}
		for {
			var m protocol.Outgoing
			open := true
			select {
			case m, open = <-out:
			case m = <-c.attempts.Out():
			}
			if !open {
				return
			}
			if m.Heartbeat != nil {
				// The heartbeat leaves now, however long it was queued.
				m.Heartbeat.SentAt = c.now()
			}
			if err := stream.Send(m); err != nil {
				sendErr <- err
				return
			}
		}
	}()
	queue := func(m protocol.Outgoing) bool {
		select {
		case out <- m:
			return true
		default:
			return false
		}
	}
	// tell queues the check results now, when they differ from what the
	// connection was last told.
	tell := func(now protocol.CheckResults) {
		if changed(told, now) && queue(protocol.Outgoing{Checks: &now}) {
			told = now
		}
	}
	tell(measured)
	// tellMost queues the maximum Job size now, when it differs from what the
	// connection was last told. One the queue has no room for is told at the
	// next heartbeat.
	tellMost := func() {
		now := c.most()
		if now == nil || (toldMost != nil && toldMost.Equal(*now)) {
			return
		}
		if queue(protocol.Outgoing{MaxJobSizes: now}) {
			toldMost = now
		}
	}
	renew := renewal{id: id}
	c.askRenewal(&renew, queue)
	ticker := time.NewTicker(c.cfg.Heartbeat)
	defer ticker.Stop()
	silence.Reset(c.cfg.Silence)
	for {
		select {
		case m := <-incoming:
			silence.Reset(c.cfg.Silence)
			switch {
			case m.Heartbeat != nil:
				tell(c.noteClock(*m.Heartbeat, m.at))
			case m.Intent != nil:
				if err := c.takeIntent(ctx, *m.Intent); err != nil {
					return true, err
				}
			case m.ExitStored != nil:
				c.attempts.Stored(*m.ExitStored)
			case m.Leave != nil:
				c.logger.Info("execution-controller asked the worker to leave; closing the connection",
					"reason", m.Leave.Reason, "reconnect_after", m.Leave.ReconnectAfter.String())
				return true, leftError{reason: m.Leave.Reason, after: m.Leave.ReconnectAfter}
			case m.Certificate != nil:
				c.takeCertificate(ctx, &renew, *m.Certificate)
			case m.ReadLog != nil:
				c.read(ctx, *m.ReadLog)
			case m.RunChecks:
				c.logger.Info("execution-controller asked the worker to run its checks again")
				c.startUp.RunAgain()
				c.bucket.RunAgain()
				c.folder.RunAgain()
				c.telemetry.RunAgain()
			}
		case <-c.policy.Changed():
			tell(c.checks(c.clock.Read()))
		case <-c.maxJobSize.Changed():
			tell(c.checks(c.clock.Read()))
			tellMost()
		case <-c.pause.Changed():
			tell(c.checks(c.clock.Read()))
		case <-c.bucket.Changed():
			tell(c.checks(c.clock.Read()))
		case <-c.folder.Changed():
			tell(c.checks(c.clock.Read()))
		case <-c.telemetry.Changed():
			tell(c.checks(c.clock.Read()))
		case <-c.startUp.Changed():
			tell(c.checks(c.clock.Read()))
		case err := <-recvErr:
			return true, fmt.Errorf("the control stream ended: %w", err)
		case <-ticker.C:
			queue(protocol.Outgoing{Heartbeat: &protocol.Heartbeat{KubernetesAnswers: true}})
			tellMost()
			c.askRenewal(&renew, queue)
		case err := <-sendErr:
			return true, fmt.Errorf("send on the control stream: %w", err)
		case <-silence.C:
			c.logger.Warn("execution-controller missed its heartbeats; closing the connection", "silent_for", c.cfg.Silence.String())
			return true, fmt.Errorf("no message from execution-controller for %s", c.cfg.Silence)
		case <-ctx.Done():
			return true, ctx.Err()
		}
	}
}

// takeIntent checks an intent's epoch against the highest the worker has
// seen. An intent with an older one is logged, not acted on and not counted
// in "done up to", and its error closes the connection. An intent at a
// current epoch goes to the worker's attempts, which act on intents in number
// order.
func (c *Connector) takeIntent(ctx context.Context, in protocol.Intent) error {
	c.mu.Lock()
	err := c.epochs.Intent(true, in.Epoch)
	highest := c.epochs.Highest()
	c.mu.Unlock()
	if err != nil {
		c.logger.Warn("Refusing an intent with an older epoch than the worker has seen; closing the connection",
			"number", in.Number, "epoch", in.Epoch, "highest_epoch", highest)
		return err
	}
	c.observer.IntentTaken()
	c.logger.Debug("Intent received", "number", in.Number, "epoch", in.Epoch, "run", in.Run != nil)
	return c.attempts.Take(ctx, in)
}

// DeliverLog hands execution-controller an attempt's failed-log copy on the
// open connection, read from log as it is sent; with none open it fails, to
// be tried again.
func (c *Connector) DeliverLog(ctx context.Context, attemptID string, log io.Reader) (string, string, error) {
	stream, err := c.open()
	if err != nil {
		return "", "", err
	}
	return stream.Deliver(ctx, attemptID, workerprotocol.FileKindLog, "", log, nil)
}

// maxReads is how many ReadLogs the worker answers at once.
const maxReads = 4

// read answers a ReadLog in a goroutine of its own, so a long log never holds
// back the control stream: with the log reads, or, when it has none or
// maxReads are answered already, with why it sends nothing.
func (c *Connector) read(ctx context.Context, r protocol.ReadLog) {
	problem := "this worker reads no logs"
	if c.reads != nil {
		select {
		case c.readSlots <- struct{}{}:
			go func() {
				defer func() { <-c.readSlots }()
				c.reads.Read(ctx, r, c)
			}()
			return
		default:
			problem = fmt.Sprintf("the worker reads %d logs at once already; open the log again in a moment", maxReads)
		}
	}
	go func() {
		if _, err := c.AnswerRead(ctx, r.Attempt, r.Request, strings.NewReader(""), problem); err != nil {
			c.logger.Warn("Answering a ReadLog failed", "request", r.Request, "error", err)
		}
	}()
}

// AnswerRead answers execution-controller's ReadLog on the open connection
// (ports.LogReader); with none open it fails.
func (c *Connector) AnswerRead(ctx context.Context, attemptID, request string, body io.Reader, problem string) (string, error) {
	stream, err := c.open()
	if err != nil {
		return "", err
	}
	return stream.AnswerRead(ctx, attemptID, request, body, problem)
}

// Fetch asks execution-controller for an input of an attempt on the open
// connection; with none open it fails, to be tried again.
func (c *Connector) Fetch(ctx context.Context, attemptID, file, have string) (ports.Fetched, error) {
	stream, err := c.open()
	if err != nil {
		return ports.Fetched{}, err
	}
	return stream.Fetch(ctx, attemptID, file, have)
}

// DeliverOutput hands execution-controller an output of an attempt, with the
// stamps the worker made of it, on the open connection; with none open it
// fails, to be tried again.
func (c *Connector) DeliverOutput(ctx context.Context, attemptID, file string, body io.Reader, stamps []stamp.Made) (string, string, error) {
	stream, err := c.open()
	if err != nil {
		return "", "", err
	}
	return stream.Deliver(ctx, attemptID, workerprotocol.FileKindOutput, file, body, stamps)
}

// OpenOutput opens the Output call of one container of an attempt on the
// open connection; with none open it fails, to be tried again.
func (c *Connector) OpenOutput(ctx context.Context, attemptID, container string, startedAt time.Time) (ports.OutputCall, ports.OutputOpened, error) {
	stream, err := c.open()
	if err != nil {
		return nil, ports.OutputOpened{}, err
	}
	return stream.Output(ctx, attemptID, container, startedAt)
}

// OpenNumbers opens the Numbers call of an attempt on the open connection; with
// none open it fails, to be tried again.
func (c *Connector) OpenNumbers(ctx context.Context, attemptID string) (ports.NumbersCall, string, error) {
	stream, err := c.open()
	if err != nil {
		return nil, "", err
	}
	return stream.Numbers(ctx, attemptID)
}

// open returns the open control stream, whose connection carries the file
// streams.
func (c *Connector) open() (ports.Stream, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.current == nil {
		return nil, errors.New("no connection to execution-controller is open")
	}
	return c.current, nil
}

// changed reports whether now differs from told enough to report: another
// readiness, failed check or result of a check (a check that started, ended
// or ran again), a first clock offset, or one that moved by
// clockOffsetReportStep or more.
func changed(told, now protocol.CheckResults) bool {
	if told.Ready != now.Ready || told.FailedCheck != now.FailedCheck || told.ClockOffsetKnown != now.ClockOffsetKnown ||
		!slices.EqualFunc(told.Results, now.Results, sameResult) {
		return true
	}
	moved := now.ClockOffset - told.ClockOffset
	return moved >= clockOffsetReportStep || moved <= -clockOffsetReportStep
}

// sameResult reports whether a and b say the same of a check.
func sameResult(a, b checks.Result) bool {
	return a.Check == b.Check && a.Passed == b.Passed && a.Problem == b.Problem && a.CheckedAt.Equal(b.CheckedAt) && a.Running == b.Running &&
		a.Off == b.Off
}

// renewal is the state of the certificate renewal of one connection: the
// identity in use, when the request that waits for its answer was queued
// (zero when none waits), and whether renewal stopped on this connection:
// execution-controller refused it, or the request or the certificate could
// not be made or kept.
type renewal struct {
	id      identity.Identity
	askedAt time.Time
	stopped bool
}

// askRenewal queues a certificate request, signed by the worker's key, once a
// third or less of the certificate's validity is left, unless renewal stopped
// on this connection or a request waits for its answer. A request with no
// answer within the silence limit is asked again: execution-controller
// answers nothing when it fails on its own side.
func (c *Connector) askRenewal(r *renewal, queue func(protocol.Outgoing) bool) {
	now := c.now()
	waiting := !r.askedAt.IsZero() && now.Sub(r.askedAt) < c.cfg.Silence
	if waiting || r.stopped || !r.id.RenewalDue(now) {
		return
	}
	csr, err := identity.CertificateRequest(r.id.Key, c.cfg.WorkerID)
	if err != nil {
		c.logger.Error("Cannot make the certificate request to renew the worker's certificate", "error", err)
		r.stopped = true
		return
	}
	if queue(protocol.Outgoing{Renew: &protocol.Renew{CertificateRequest: csr}}) {
		r.askedAt = now
		c.logger.Info("Renewing the worker's certificate on the connection")
	}
}

// takeCertificate keeps a renewed certificate beside the worker's key, or
// logs a refused renewal, which is not asked again on this connection.
func (c *Connector) takeCertificate(ctx context.Context, r *renewal, answer protocol.Certificate) {
	r.askedAt = time.Time{}
	if answer.Refusal != nil {
		r.stopped = true
		c.logger.Warn("execution-controller refused to renew the worker's certificate",
			"reason", answer.Refusal.Reason, "message", answer.Refusal.Message)
		return
	}
	if answer.Issued == nil {
		return
	}
	renewed := r.id
	renewed.Certificate = answer.Issued.Certificate
	if err := c.identities.Save(ctx, renewed); err != nil {
		r.stopped = true
		c.logger.Error("Cannot keep the worker's renewed certificate", "error", err)
		return
	}
	r.id = renewed
	c.logger.Info("Worker certificate renewed", "not_after", answer.Issued.NotAfter)
}

// noteClock measures the clock offset with the heartbeat hb, which reached the
// worker at arrived, warns when the clock goes off (clock.Reading.Off) and
// tells when it is back, and returns the worker's check results with it.
func (c *Connector) noteClock(hb protocol.Heartbeat, arrived time.Time) protocol.CheckResults {
	was, now := c.clock.Note(clock.Exchange{WorkerSent: hb.WorkerSentAt, ServerReceived: hb.ReceivedAt, ServerSent: hb.SentAt, WorkerReceived: arrived})
	if now.Known {
		c.observer.ClockOffset(now.Offset)
	}
	switch {
	case now.Off() && !was.Off():
		c.logger.Warn("The worker's clock is off from execution-controller's database clock; it refuses every Run until it is back within the limit",
			"offset", now.Offset.String(), "clock", now.String(), "limit", workerprotocol.ClockOffsetLimit.String())
	case was.Off() && !now.Off():
		c.logger.Info("The worker's clock is back within the limit of execution-controller's database clock; it takes Runs again",
			"offset", now.Offset.String(), "clock", now.String())
	}
	return c.checks(now)
}

// checks is the worker's check results while its clock reads r: the start-up
// checks as their service holds them, the pause as its switch says, the
// customer's bucket, the file folder and node telemetry as their checks say,
// the policy file and the maximum Job size as their ports hold them and the
// clock, judged together (checks.Judge).
func (c *Connector) checks(r clock.Reading) protocol.CheckResults {
	_, policyProblem := c.policy.Current()
	_, mostProblem := c.maxJobSize.Current()
	clockCheck := checks.Pass(pkgmodel.WorkerCheckClock, time.Time{})
	if r.Off() {
		clockCheck = checks.Fail(pkgmodel.WorkerCheckClock, "the clock is "+r.String()+", more than "+workerprotocol.ClockOffsetLimit.String()+" off", time.Time{})
	}
	report := checks.Judge(c.startUp.Board(), checks.Pause(c.pause.Paused()), c.bucket.Result(), c.folder.Result(), checks.PolicyFile(policyProblem),
		checks.MaxJobSize(mostProblem), clockCheck,
		c.telemetry.Result())
	return protocol.CheckResults{Ready: report.Ready, FailedCheck: string(report.Blocker.Check),
		ClockOffset: r.Offset, ClockOffsetKnown: r.Known, Results: report.Results}
}

// most is the maximum Job size to tell execution-controller, nil while the
// worker cannot tell it or was given none.
func (c *Connector) most() *pkgmodel.MaxJobSizes {
	most, err := c.maxJobSize.Current()
	if err != nil || most.Equal(pkgmodel.MaxJobSizes{}) {
		return nil
	}
	return &most
}

// passingCheck is a check a connector was given none of, the bucket check, the
// file folder check or the node telemetry check: it always passes.
type passingCheck struct{ check pkgmodel.WorkerCheck }

func (p passingCheck) Result() checks.Result {
	return checks.Pass(p.check, time.Time{})
}
func (passingCheck) Changed() <-chan struct{} { return nil }
func (passingCheck) RunAgain()                {}

// noStartUpChecks are the start-up checks of a connector given none: there
// is no check to report.
type noStartUpChecks struct{}

// ranAlready is closed: a first run that is over.
var ranAlready = func() chan struct{} { c := make(chan struct{}); close(c); return c }()

func (noStartUpChecks) Board() checks.Board       { return checks.ProvenBoard() }
func (noStartUpChecks) Changed() <-chan struct{}  { return nil }
func (noStartUpChecks) FirstRun() <-chan struct{} { return ranAlready }
func (noStartUpChecks) RunAgain()                 {}

// noPolicy is the policy port of a connector given none: it holds no file,
// so the worker reports itself not ready, as the attempt owner given none
// refuses every Run.
type noPolicy struct{}

func (noPolicy) Current() (policy.File, error) {
	return policy.File{}, &ports.PolicyError{Source: "none given to the worker", Err: errors.New("the worker was given no policy file")}
}

func (noPolicy) Changed() <-chan struct{} { return nil }

// noMaxJobSize is the maximum Job size of a connector given none: it is empty.
type noMaxJobSize struct{}

func (noMaxJobSize) Current() (pkgmodel.MaxJobSizes, error) { return pkgmodel.MaxJobSizes{}, nil }
func (noMaxJobSize) Changed() <-chan struct{}               { return nil }

// notPaused is the pause switch of a connector given none: it is never on.
type notPaused struct{}

func (notPaused) Paused() error            { return nil }
func (notPaused) Changed() <-chan struct{} { return nil }
