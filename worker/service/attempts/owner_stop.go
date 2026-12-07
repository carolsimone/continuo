package attempts

import (
	"context"
	"log/slog"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/domain/attempt"
)

// stopText is the platform text of an attempt the worker ended because
// execution-controller asked it to.
const stopText = "execution-controller asked the worker to stop the attempt"

// stop acts on the Stop intent number for attempt att. An attempt the worker
// follows is judged stopped and its Job deleted with its pods, and the intent
// is acted on only once no pod of the attempt can run again (or StopWait
// passed), so no later intent starts work beside a pod that still runs; the
// attempt then ends through its normal path, with an exit record that says
// stopped. An attempt whose pods had all finished before the Stop reached the
// worker keeps its own result. An attempt whose record is sealed has it sent
// again, and one the worker holds nothing of needs nothing.
func (o *Owner) stop(ctx context.Context, number uint64, att string) {
	log := o.logger.With("number", number, "attempt", att)
	o.mu.Lock()
	o.ledger.Acted(number)
	h := o.heldAttempt(att)
	_, sealed := o.unstored[att]
	o.mu.Unlock()
	switch {
	case h != nil:
		o.stopHeld(ctx, log, h)
	case sealed:
		log.Info("Stop of an attempt that already ended; its exit record is sent again")
		o.resendAttempt(att)
	default:
		log.Info("Stop of an attempt the worker holds nothing of; nothing to stop")
	}
}

// stopHeld judges the attempt h stopped and waits until its pods are gone.
func (o *Owner) stopHeld(ctx context.Context, log *slog.Logger, h *held) {
	if obs, err := o.jobs.Observe(ctx, h.name); err == nil && obs.Ended() {
		log.Info("The attempt ended before the Stop reached the worker; it keeps its own result", "job_name", h.name)
		return
	}
	judged := o.judge(h, attempt.Judged{Ending: pkgmodel.WorkerEndingStopped, Text: stopText})
	log.Warn("Stopping an attempt; its Job is deleted", "job_name", h.name, "ending", judged.Ending)
	deadline := o.now().Add(o.cfg.StopWait)
	for {
		obs, err := o.jobs.Observe(ctx, h.name)
		switch {
		case err != nil:
			log.Warn("Reading the Job failed; read again", "job_name", h.name, "error", err)
		case obs.Ended():
			return
		case obs.JobPresent && !obs.JobDeleting:
			o.endJudged(ctx, h, judged)
		}
		if !o.now().Before(deadline) {
			log.Warn("A pod of a stopped attempt still runs; the next intent is acted on", "job_name", h.name, "waited", o.cfg.StopWait.String())
			return
		}
		select {
		case <-time.After(o.cfg.StopPoll):
		case <-ctx.Done():
			return
		}
	}
}
