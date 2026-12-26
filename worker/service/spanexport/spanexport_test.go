package spanexport_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net/http/httptest"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	pkgmetrics "github.com/carolsimone/continuo/pkg/metrics"
	"github.com/carolsimone/continuo/worker/adapters/metrics"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/domain/telemetryexport"
	"github.com/carolsimone/continuo/worker/service/ports/spanreceivertest"
	"github.com/carolsimone/continuo/worker/service/spanexport"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// rig is an export that sends to a fake receiver.
type rig struct {
	*spanexport.Export
	receiver *spanreceivertest.Fake
	reg      *pkgmetrics.Registry
	log      *bytes.Buffer
	// stop stops the worker, and stopped is closed once the export has ended.
	stop    context.CancelFunc
	stopped chan struct{}
}

// inBubble runs test in a bubble of its own time, where waiting takes none, with an
// export that runs until the test ends.
func inBubble(t *testing.T, cfg spanexport.Config, test func(t *testing.T, r rig)) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		r := rig{receiver: spanreceivertest.NewFake(), reg: pkgmetrics.New("worker"), log: &bytes.Buffer{}, stopped: make(chan struct{})}
		r.Export = spanexport.New(cfg, "postgres", r.receiver, metrics.New(r.reg), slog.New(slog.NewTextHandler(r.log, nil)))
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		r.stop = stop
		go func() { defer close(r.stopped); r.Run(ctx) }()
		test(t, r)
		stop()
		<-r.stopped
	})
}

// counted is what the worker's metrics say became of the spans.
func (r rig) counted(t *testing.T) map[string]int {
	t.Helper()
	synctest.Wait()
	page := httptest.NewRecorder()
	r.reg.Handler().ServeHTTP(page, httptest.NewRequest("GET", "/metrics", nil))
	out := map[string]int{}
	for _, line := range regexp.MustCompile(`(?m)^continuo_worker_node_telemetry_export_spans_(sent|dropped)_total\{component="worker"(?:,reason="(\w+)")?\} (\d+)$`).
		FindAllStringSubmatch(page.Body.String(), -1) {
		n, err := strconv.Atoi(line[3])
		require.NoError(t, err)
		if n > 0 {
			out[line[1]+line[2]] = n
		}
	}
	return out
}

var stored = time.Date(2026, 12, 26, 9, 0, 0, 0, time.UTC)

// task and record are attempt n, whose Job was refused, so it has spansEach spans.
func task(n int) protocol.TaskAttempt {
	return protocol.TaskAttempt{Tenant: "acme", Project: "sales", Schema: "analytics", Table: fmt.Sprintf("model_%d", n), Run: "r-1",
		Task: fmt.Sprintf("t-%d", n), TaskReadyAt: stored.Add(-2 * time.Second), DispatchedAt: stored.Add(-time.Second)}
}

func record(n int) attempt.Record {
	return attempt.Record{Attempt: fmt.Sprintf("a-%d", n), Ending: model.WorkerEndingRefused}
}

// spansEach is the attempt span, the lease wait and the continuo wait.
const spansEach = 3

func trace(n int) telemetryexport.Trace {
	return telemetryexport.Of(task(n), record(n), stored, "postgres")
}

func traces(from, to int) (out []telemetryexport.Trace) {
	for n := from; n <= to; n++ {
		out = append(out, trace(n))
	}
	return out
}

func (r rig) store(from, to int) {
	for n := from; n <= to; n++ {
		r.Stored(task(n), record(n), stored)
	}
}

func TestAStoredAttemptIsSentAtOnce(t *testing.T) {
	inBubble(t, spanexport.Config{}, func(t *testing.T, r rig) {
		require.Len(t, trace(1).Spans, spansEach)
		before := time.Now()
		r.store(1, 1)
		synctest.Wait()
		assert.Equal(t, traces(1, 1), r.receiver.Took())
		assert.Zero(t, time.Since(before))
		r.store(2, 2)
		assert.Equal(t, map[string]int{"sent": 2 * spansEach}, r.counted(t))
	})
}

// A busy worker stores many attempts while one request is on its way. They go
// together in the next one, but no request is larger than the limit and none splits
// an attempt.
func TestAttemptsThatWaitGoTogether(t *testing.T) {
	inBubble(t, spanexport.Config{RequestSpans: 4 * spansEach}, func(t *testing.T, r rig) {
		r.receiver.Set(spanreceivertest.IsAway)
		r.store(1, 1)
		synctest.Wait()
		r.receiver.Set(spanreceivertest.Takes)
		r.store(2, 10)
		time.Sleep(time.Second)
		synctest.Wait()
		assert.Equal(t, traces(1, 10), r.receiver.Took())
		assert.Equal(t, 1+1+3, r.receiver.Asked(), "the try that failed, the try after it, and nine attempts by four")
	})
}

func TestSpansThatDoNotFitAreDroppedAndCounted(t *testing.T) {
	inBubble(t, spanexport.Config{QueueSpans: 5*spansEach + 1}, func(t *testing.T, r rig) {
		r.receiver.Set(spanreceivertest.Hangs)
		r.store(1, 1) // on its way, and never answered
		synctest.Wait()
		before := time.Now()
		r.store(2, 9)
		assert.Zero(t, time.Since(before), "Stored waits for nothing")
		assert.Equal(t, map[string]int{"droppedqueue_full": 3 * spansEach}, r.counted(t))

		r.receiver.Set(spanreceivertest.Takes)
		time.Sleep(time.Minute)
		synctest.Wait()
		assert.Equal(t, traces(1, 6), r.receiver.Took(), "an attempt is sent whole or not at all")
	})
}

func TestAReceiverThatIsAwayIsTriedAgain(t *testing.T) {
	inBubble(t, spanexport.Config{}, func(t *testing.T, r rig) {
		r.receiver.Set(spanreceivertest.IsAway)
		r.store(1, 2)
		time.Sleep(4 * time.Minute)
		tries := r.receiver.Asked()
		assert.InDelta(t, 12, tries, 3, "each wait is twice the one before, up to 30 seconds")
		r.receiver.Set(spanreceivertest.Takes)
		time.Sleep(31 * time.Second)
		synctest.Wait()
		assert.Equal(t, traces(1, 2), r.receiver.Took())
		assert.Equal(t, map[string]int{"sent": 2 * spansEach}, r.counted(t))
	})
}

func TestAReceiverThatNeverAnswersIsTriedAgain(t *testing.T) {
	inBubble(t, spanexport.Config{}, func(t *testing.T, r rig) {
		r.receiver.Set(spanreceivertest.Hangs)
		r.store(1, 1)
		time.Sleep(9 * time.Second)
		r.receiver.Set(spanreceivertest.Takes)
		assert.Equal(t, 1, r.receiver.Asked())
		time.Sleep(3 * time.Second)
		synctest.Wait()
		assert.Equal(t, traces(1, 1), r.receiver.Took())
	})
}

func TestABusyReceiverIsLeftAloneForAsLongAsItAsks(t *testing.T) {
	inBubble(t, spanexport.Config{}, func(t *testing.T, r rig) {
		r.receiver.Set(spanreceivertest.IsBusy)
		r.store(1, 1)
		time.Sleep(spanreceivertest.BusyFor - time.Millisecond)
		synctest.Wait()
		assert.Equal(t, 1, r.receiver.Asked())
		r.receiver.Set(spanreceivertest.Takes)
		time.Sleep(time.Millisecond)
		synctest.Wait()
		assert.Equal(t, traces(1, 1), r.receiver.Took())
	})
}

// The time a receiver asks for counts for every request, also when it is longer than
// the export tries for: the spans get one more try after it, and the next ones wait as
// long.
func TestAReceiverThatAsksForLongerThanTheExportTriesIsLeftAloneToo(t *testing.T) {
	inBubble(t, spanexport.Config{RequestSpans: spansEach, GiveUpAfter: 5 * time.Second}, func(t *testing.T, r rig) {
		r.receiver.Set(spanreceivertest.IsBusy)
		r.store(1, 2)
		time.Sleep(spanreceivertest.BusyFor - time.Millisecond)
		assert.Empty(t, r.counted(t))
		assert.Equal(t, 1, r.receiver.Asked())
		time.Sleep(time.Millisecond)
		assert.Equal(t, map[string]int{"droppedgave_up": spansEach}, r.counted(t))
		time.Sleep(spanreceivertest.BusyFor - time.Millisecond)
		synctest.Wait()
		assert.Equal(t, 2, r.receiver.Asked(), "the next spans wait too")
		r.receiver.Set(spanreceivertest.Takes)
		time.Sleep(time.Millisecond)
		synctest.Wait()
		assert.Equal(t, traces(2, 2), r.receiver.Took())
	})
}

// A receiver whose clock is wrong can name a time years ahead.
func TestNoReceiverStopsTheExportForLongerThanItsLimit(t *testing.T) {
	inBubble(t, spanexport.Config{AskedMost: 3 * time.Second}, func(t *testing.T, r rig) {
		r.receiver.Set(spanreceivertest.IsBusy)
		r.store(1, 1)
		synctest.Wait()
		r.receiver.Set(spanreceivertest.Takes)
		time.Sleep(3 * time.Second)
		synctest.Wait()
		assert.Equal(t, traces(1, 1), r.receiver.Took())
	})
}

func TestTheExportGivesUpOnSpansAndGoesOnWithTheNext(t *testing.T) {
	inBubble(t, spanexport.Config{RequestSpans: spansEach}, func(t *testing.T, r rig) {
		r.receiver.Set(spanreceivertest.IsAway)
		r.store(1, 2)
		time.Sleep(5*time.Minute - time.Second)
		assert.Empty(t, r.counted(t), "it tries for five minutes")
		time.Sleep(2 * time.Second)
		assert.Equal(t, map[string]int{"droppedgave_up": spansEach}, r.counted(t))
		r.receiver.Set(spanreceivertest.Takes)
		time.Sleep(time.Minute)
		synctest.Wait()
		assert.Equal(t, traces(2, 2), r.receiver.Took())
	})
}

func TestSpansTheReceiverRefusesAreNotSentAgain(t *testing.T) {
	inBubble(t, spanexport.Config{}, func(t *testing.T, r rig) {
		r.receiver.Set(spanreceivertest.Refuses)
		r.store(1, 1)
		time.Sleep(10 * time.Minute)
		assert.Equal(t, 1, r.receiver.Asked())
		assert.Equal(t, map[string]int{"droppedrefused": spansEach}, r.counted(t))

		r.receiver.Set(spanreceivertest.TakesAllButOne)
		r.store(2, 2)
		assert.Equal(t, map[string]int{"droppedrefused": spansEach + 1, "sent": spansEach - 1}, r.counted(t))
	})
}

func TestAWorkerThatStopsSendsWhatWaits(t *testing.T) {
	inBubble(t, spanexport.Config{RequestSpans: spansEach}, func(t *testing.T, r rig) {
		r.receiver.Set(spanreceivertest.IsAway)
		r.store(1, 1)
		time.Sleep(time.Minute) // between two tries, up to 30 seconds apart
		r.store(2, 4)
		r.receiver.Set(spanreceivertest.Takes)
		before := time.Now()
		r.stop()
		<-r.stopped
		assert.Zero(t, time.Since(before))
		assert.Equal(t, traces(1, 4), r.receiver.Took())
	})
}

// The time a receiver asks for counts for a worker that stops too, as long as it goes
// on sending.
func TestAWorkerThatStopsLeavesABusyReceiverAlone(t *testing.T) {
	busyThenStop := func(t *testing.T, r rig) (asked time.Time) {
		r.receiver.Set(spanreceivertest.IsBusy)
		r.store(1, 3)
		synctest.Wait()
		asked = time.Now()
		r.stop()
		return asked
	}

	t.Run("what cannot wait that long is dropped", func(t *testing.T) {
		inBubble(t, spanexport.Config{RequestSpans: spansEach}, func(t *testing.T, r rig) {
			asked := busyThenStop(t, r)
			<-r.stopped
			assert.Equal(t, 5*time.Second, time.Since(asked))
			assert.Equal(t, 1, r.receiver.Asked())
			assert.Equal(t, map[string]int{"droppedstopping": 3 * spansEach}, r.counted(t))
		})
	})

	t.Run("what can is sent once that time is over", func(t *testing.T) {
		inBubble(t, spanexport.Config{RequestSpans: spansEach, StopWait: 2 * spanreceivertest.BusyFor}, func(t *testing.T, r rig) {
			asked := busyThenStop(t, r)
			r.receiver.Set(spanreceivertest.Takes)
			<-r.stopped
			assert.Equal(t, spanreceivertest.BusyFor, time.Since(asked))
			assert.Equal(t, traces(1, 3), r.receiver.Took())
		})
	})

	t.Run("a receiver that is still busy then is left alone again", func(t *testing.T) {
		inBubble(t, spanexport.Config{RequestSpans: spansEach, StopWait: 2*spanreceivertest.BusyFor - time.Second}, func(t *testing.T, r rig) {
			busyThenStop(t, r)
			<-r.stopped
			assert.Equal(t, 2, r.receiver.Asked())
			assert.Equal(t, map[string]int{"droppedstopping": 3 * spansEach}, r.counted(t))
		})
	})
}

// The attempt owner can learn of a stored exit record in the moment the worker stops.
func TestAnAttemptStoredOnceTheExportEndedIsCounted(t *testing.T) {
	inBubble(t, spanexport.Config{}, func(t *testing.T, r rig) {
		r.stop()
		<-r.stopped
		r.store(1, 1)
		assert.Equal(t, map[string]int{"droppedstopping": spansEach}, r.counted(t))
	})
}

func TestAReceiverThatNeverAnswersHoldsUpNoStop(t *testing.T) {
	inBubble(t, spanexport.Config{RequestSpans: spansEach}, func(t *testing.T, r rig) {
		r.receiver.Set(spanreceivertest.Hangs)
		r.store(1, 5)
		synctest.Wait()
		before := time.Now()
		r.stop()
		<-r.stopped
		assert.Equal(t, 5*time.Second, time.Since(before))
		assert.Equal(t, map[string]int{"droppedstopping": 5 * spansEach}, r.counted(t))
	})
}

// A receiver that is away for hours costs a line a minute, not one for each attempt
// of a busy worker.
func TestTheLogTellsOfDroppedSpansOnceAMinute(t *testing.T) {
	inBubble(t, spanexport.Config{QueueSpans: spansEach}, func(t *testing.T, r rig) {
		r.receiver.Set(spanreceivertest.Hangs)
		r.store(1, 1)
		synctest.Wait()
		for range 180 { // three minutes, an attempt each second, of which one fits
			r.store(2, 2)
			time.Sleep(time.Second)
		}
		r.stop()
		<-r.stopped
		full := 0
		for line := range strings.Lines(r.log.String()) {
			if strings.Contains(line, "reason=queue_full") {
				full++
			}
		}
		assert.Equal(t, 3, full, r.log.String())
	})
}
