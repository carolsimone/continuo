// Package retention keeps tables and collections bounded: a Sweeper runs
// each Target's PruneFunc on a timer, in bounded batches, deleting what has
// aged past the retention. It holds no database code; each target brings
// its own prune, so a component links only the storage it keeps.
package retention

import (
	"cmp"
	"context"
	"log/slog"
	"time"
)

// PruneFunc deletes at most limit rows that are older than retention, evaluated
// against the store's own clock, and returns how many it removed. The sweeper
// calls it in a loop until a pass removes fewer than limit rows (backlog
// drained), so each call holds only a small lock.
type PruneFunc func(ctx context.Context, retention time.Duration, limit int) (int64, error)

// Target names one table-and-prune pair the sweeper keeps bounded. Name is
// used only in log lines. Retention, when set, is the retention used for this
// target in place of the sweeper's; MinRetention, when longer than the
// sweeper's retention, is the one used for a target without its own.
type Target struct {
	Name         string
	Prune        PruneFunc
	Retention    time.Duration
	MinRetention time.Duration
	// AfterSweep, when set, runs once when the target's sweep ends: after a pass
	// that removed fewer rows than the batch limit, after a failed pass, and
	// after the last batch the sweep's cap allows. A prune that keeps state
	// across the passes of one sweep drops it here.
	AfterSweep func()
}

// Config groups the sweeper's timing knobs. All have safe defaults so no
// operator configuration is required.
type Config struct {
	// Retention is how long a row is kept before it is eligible for
	// deletion; a target's Retention replaces it, and its MinRetention can raise
	// it. Default 7 days.
	Retention time.Duration
	// Interval is how often the sweep runs. Default 1 hour.
	Interval time.Duration
	// BatchLimit is the maximum rows deleted per call; the sweeper loops
	// until a pass deletes fewer than this. Default 1000.
	BatchLimit int
	// MaxBatchesPerSweep caps how many LIMIT iterations one sweep performs, so a
	// huge backlog cannot monopolize the connection indefinitely; the remainder
	// is picked up on the next interval. Default 100.
	MaxBatchesPerSweep int
}

func (c Config) withDefaults() Config {
	if c.Retention <= 0 {
		c.Retention = 7 * 24 * time.Hour
	}
	if c.Interval <= 0 {
		c.Interval = time.Hour
	}
	if c.BatchLimit <= 0 {
		c.BatchLimit = 1000
	}
	if c.MaxBatchesPerSweep <= 0 {
		c.MaxBatchesPerSweep = 100
	}
	return c
}

// Sweeper periodically prunes rows that have aged past the retention window
// from one or more stores, through the PruneFunc of each Target. A component
// runs one over what would otherwise grow without bound: a transactional
// outbox, the message_processing dedup rows (every consumed message leaves a
// row carrying its full payload), or a graph's processed-message markers.
type Sweeper struct {
	targets []Target
	cfg     Config
	logger  *slog.Logger
}

// NewSweeper builds a sweeper over the given targets. Zero-value config
// fields fall back to safe defaults (7-day retention, hourly sweep), so callers
// may pass Config{} to accept them wholesale.
func NewSweeper(targets []Target, cfg Config, logger *slog.Logger) *Sweeper {
	return &Sweeper{
		targets: targets,
		cfg:     cfg.withDefaults(),
		logger:  logger,
	}
}

// Run blocks until ctx is cancelled, sweeping every target on each tick.
func (s *Sweeper) Run(ctx context.Context) {
	s.logger.Info("Starting retention sweeper",
		"retention", s.cfg.Retention, "interval", s.cfg.Interval, "targets", len(s.targets))
	ticker := time.NewTicker(s.cfg.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			s.logger.Info("Retention sweeper stopped")
			return
		case <-ticker.C:
			s.sweep(ctx)
		}
	}
}

// sweep prunes every target once, each in its own bounded LIMIT loop. A
// target that fails is logged with what it deleted before the failure, and
// the sweep goes on to the next; a cancelled ctx, which only a shutdown
// cancels, ends the sweep without an error log.
func (s *Sweeper) sweep(ctx context.Context) {
	for _, target := range s.targets {
		deleted, err := s.pruneTarget(ctx, target)
		if err != nil && ctx.Err() != nil {
			s.logger.Info("Retention sweep stopped by shutdown", "target", target.Name, "count", deleted)
			return
		}
		if err != nil {
			s.logger.Error("Retention sweep failed", "target", target.Name, "count", deleted, "error", err)
			continue
		}
		if deleted > 0 {
			s.logger.Info("Retention sweep deleted rows", "target", target.Name, "count", deleted)
		}
	}
}

// pruneTarget runs the target's PruneFunc in a LIMIT loop until a pass removes
// fewer rows than the batch limit (backlog cleared) or the per-sweep batch cap
// is reached. Returns the total deleted across the loop, a failed pass's
// count included.
func (s *Sweeper) pruneTarget(ctx context.Context, target Target) (int64, error) {
	if target.AfterSweep != nil {
		defer target.AfterSweep()
	}
	retention := cmp.Or(target.Retention, max(s.cfg.Retention, target.MinRetention))
	var total int64
	for i := 0; i < s.cfg.MaxBatchesPerSweep; i++ {
		if ctx.Err() != nil {
			return total, ctx.Err()
		}
		n, err := target.Prune(ctx, retention, s.cfg.BatchLimit)
		total += n
		if err != nil {
			return total, err
		}
		if int(n) < s.cfg.BatchLimit {
			break
		}
	}
	return total, nil
}
