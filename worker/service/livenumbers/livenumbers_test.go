package livenumbers_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/service/livenumbers"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/carolsimone/continuo/worker/service/ports/livenumberstest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeSender plays execution-controller's side of the Numbers calls: it keeps
// every message as it arrived, with when. Its real counterpart, the connector's
// Numbers calls over grpccarrier, is covered by grpccarrier's tests against a fake
// execution-controller and by execution-controller's workergrpc tests against
// Redis; a worker test cannot run execution-controller itself.
type fakeSender struct {
	mu  sync.Mutex
	got map[string][]message
	// opened counts the calls of each attempt, and open those that are open now.
	opened, open map[string]int
	// down is a connection that is not there, stuck one that takes no message, and
	// refuse why every call is refused.
	down   bool
	stuck  map[string]bool
	refuse string
}

type message struct {
	at      time.Time
	numbers model.LiveNumbers
}

func newFakeSender() *fakeSender {
	return &fakeSender{got: map[string][]message{}, opened: map[string]int{}, open: map[string]int{}, stuck: map[string]bool{}}
}

var errDown = errors.New("no connection to execution-controller is open")

func (s *fakeSender) OpenNumbers(ctx context.Context, attemptID string) (ports.NumbersCall, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.opened[attemptID]++
	if s.down {
		return nil, "", errDown
	}
	s.open[attemptID]++
	return &fakeCall{ctx: ctx, sender: s, attempt: attemptID}, s.refuse, nil
}

type fakeCall struct {
	ctx     context.Context
	sender  *fakeSender
	attempt string
}

func (c *fakeCall) Send(numbers model.LiveNumbers) error {
	c.sender.mu.Lock()
	stuck := c.sender.stuck[c.attempt]
	c.sender.mu.Unlock()
	if stuck {
		<-c.ctx.Done()
		return c.ctx.Err()
	}
	c.sender.mu.Lock()
	defer c.sender.mu.Unlock()
	if c.sender.down {
		return errDown
	}
	c.sender.got[c.attempt] = append(c.sender.got[c.attempt], message{time.Now(), numbers})
	return nil
}

func (c *fakeCall) Close() {
	c.sender.mu.Lock()
	defer c.sender.mu.Unlock()
	c.sender.open[c.attempt]--
}

func (s *fakeSender) setDown(down bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.down = down
}

// messages are the messages of the attempt so far, once every goroutine of the
// test waits for something.
func (s *fakeSender) messages(attemptID string) []message {
	synctest.Wait()
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.got[attemptID]
}

// run runs test in a bubble of its own time, where waiting takes none, with a
// service that sends to sender until the test ends.
func run(t *testing.T, sender *fakeSender, test func(t *testing.T, s *livenumbers.Service)) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		test(t, livenumbers.New(t.Context(), sender, slog.New(slog.DiscardHandler)))
	})
}

// using are the numbers of an attempt whose container uses that many bytes of
// memory, and whose runtime sent queries.
func using(bytes int64, queries ...model.ListedQuery) model.LiveNumbers {
	return model.LiveNumbers{Stage: model.AttemptStageRuntimeWork, MemoryBytes: &bytes, SoFar: model.NodeTelemetry{Queries: queries}}
}

// memory is the memory each message tells.
func memory(messages []message) []int64 {
	var out []int64
	for _, m := range messages {
		out = append(out, *m.numbers.MemoryBytes)
	}
	return out
}

// served is the service with what execution-controller has of its attempts: the
// numbers of the newest message, with the list of the last message that told one.
type served struct {
	*livenumbers.Service
	sender *fakeSender
}

func (s served) Newest(attemptID string) (numbers model.LiveNumbers, found bool) {
	for _, m := range s.sender.messages(attemptID) {
		list := numbers.SoFar.Queries
		numbers, found = m.numbers, true
		if numbers.SameQueries {
			numbers.SoFar.Queries, numbers.SameQueries = list, false
		}
	}
	return numbers, found
}

// Released reports whether the call of an attempt that was told of is closed.
func (s served) Released(attemptID string) bool {
	synctest.Wait()
	s.sender.mu.Lock()
	defer s.sender.mu.Unlock()
	return s.sender.open[attemptID] == 0
}

func TestTheServiceKeepsTheContract(t *testing.T) {
	livenumberstest.RunContract(t, func(t *testing.T) livenumberstest.Watched {
		sender := newFakeSender()
		return served{livenumbers.New(t.Context(), sender, slog.New(slog.DiscardHandler)), sender}
	})
}

// The first numbers of an attempt go at once. After them a second passes between
// two messages, however often the pod tells new numbers, and each message has the
// newest: the ones between them are not sent.
func TestTheNewestNumbersAreSentAtMostOnceASecond(t *testing.T) {
	sender := newFakeSender()
	run(t, sender, func(t *testing.T, s *livenumbers.Service) {
		start := time.Now()
		for n := range int64(25) { // every 100 ms: at 0 s, 0.1 s, … 2.4 s
			s.Told("a-1", using(n))
			time.Sleep(100 * time.Millisecond)
		}
		time.Sleep(time.Minute)

		got := sender.messages("a-1")
		var after []time.Duration
		for _, m := range got {
			after = append(after, m.at.Sub(start))
		}
		assert.Equal(t, []time.Duration{0, time.Second, 2 * time.Second, 3 * time.Second}, after)
		assert.Equal(t, int64(0), memory(got)[0])
		assert.InDelta(t, 10, memory(got)[1], 1, "the newest after a second")
		assert.InDelta(t, 20, memory(got)[2], 1)
		assert.Equal(t, int64(24), memory(got)[3], "the last ones are sent too")
	})
}

// The query list goes with the first message of a call, and then again only once
// it changed: it can be a hundred times as long as the numbers.
func TestTheQueryListIsSentAgainOnlyWhenItChanged(t *testing.T) {
	sender := newFakeSender()
	run(t, sender, func(t *testing.T, s *livenumbers.Service) {
		rows := func(n int64) *int64 { return &n }
		first := model.ListedQuery{Position: 1, Kind: "SELECT", Time: time.Second, Rows: rows(4)}
		again := first
		again.Rows = rows(4)
		second := model.ListedQuery{Position: 2, Kind: "INSERT", Time: time.Second}
		for _, numbers := range []model.LiveNumbers{using(1, first), using(2, again), using(3, first, second), using(4, first, second)} {
			s.Told("a-1", numbers)
			time.Sleep(time.Second)
		}

		got := sender.messages("a-1")
		require.Len(t, got, 4)
		assert.Equal(t, []int64{1, 2, 3, 4}, memory(got))
		var same []bool
		var lists [][]model.ListedQuery
		for _, m := range got {
			same, lists = append(same, m.numbers.SameQueries), append(lists, m.numbers.SoFar.Queries)
		}
		assert.Equal(t, []bool{false, true, false, true}, same)
		assert.Equal(t, [][]model.ListedQuery{{first}, nil, {first, second}, nil}, lists)
	})
}

// While execution-controller cannot be reached the worker tries again, less and
// less often, every 15 seconds at last. The first call after that has the newest
// numbers and, though the list did not change meanwhile, the whole list.
func TestAfterABreakTheNewestNumbersAreSentWithTheirList(t *testing.T) {
	sender := newFakeSender()
	run(t, sender, func(t *testing.T, s *livenumbers.Service) {
		query := model.ListedQuery{Position: 1, Kind: "SELECT", Time: time.Second}
		s.Told("a-1", using(1, query))
		require.Len(t, sender.messages("a-1"), 1)

		sender.setDown(true)
		for n := int64(2); n <= 62; n++ {
			time.Sleep(time.Second)
			s.Told("a-1", using(n, query))
		}
		synctest.Wait()
		assert.Equal(t, 1+7, sender.opened["a-1"], "tries 1, 3, 7, 15, 30, 45 and 60 seconds after the break")
		sender.setDown(false)
		time.Sleep(15 * time.Second)

		got := sender.messages("a-1")
		require.Equal(t, []int64{1, 62}, memory(got))
		assert.False(t, got[1].numbers.SameQueries)
		assert.Equal(t, []model.ListedQuery{query}, got[1].numbers.SoFar.Queries)
	})
}

// execution-controller refuses an attempt it does not know as this worker's. That
// does not change, so the worker does not ask again.
func TestARefusedAttemptIsNotAskedForAgain(t *testing.T) {
	sender := newFakeSender()
	sender.refuse = "attempt a-1 is not an attempt of worker w1"
	run(t, sender, func(t *testing.T, s *livenumbers.Service) {
		for n := range int64(100) {
			s.Told("a-1", using(n))
			time.Sleep(time.Second)
		}

		assert.Empty(t, sender.messages("a-1"))
		assert.Equal(t, 1, sender.opened["a-1"])
		assert.Zero(t, sender.open["a-1"], "the call is closed")
	})
}

// Once the worker no longer holds the attempt nobody reads its live numbers: what
// was not sent stays unsent, and the call is closed.
func TestAReleasedAttemptSendsNothingMore(t *testing.T) {
	sender := newFakeSender()
	run(t, sender, func(t *testing.T, s *livenumbers.Service) {
		s.Told("a-1", using(1))
		require.Len(t, sender.messages("a-1"), 1)
		s.Told("a-1", using(2))
		s.Release("a-1")
		s.Release("a-2") // never told of
		time.Sleep(time.Minute)

		assert.Equal(t, []int64{1}, memory(sender.messages("a-1")))
		assert.Zero(t, sender.open["a-1"], "the call is closed")
	})
}

// A call that takes no message holds up neither the pod whose numbers it carries
// nor another attempt.
func TestACallThatTakesNothingHoldsUpNobody(t *testing.T) {
	sender := newFakeSender()
	sender.stuck["a-1"] = true
	run(t, sender, func(t *testing.T, s *livenumbers.Service) {
		start := time.Now()
		for n := range int64(100) {
			s.Told("a-1", using(n))
			s.Told("a-2", using(n))
			synctest.Wait()
		}
		assert.Equal(t, start, time.Now(), "Told never waits")
		time.Sleep(time.Second)

		assert.Equal(t, []int64{0, 99}, memory(sender.messages("a-2")))
	})
}

// The live list is cut as the one of the exit record is, to the slowest queries
// that fit 16 KiB: a person who watches the attempt keeps the same list once it
// ended, and a node with long table names does not flood the connection.
func TestTheLiveListIsCutAsTheOneOfTheExitRecord(t *testing.T) {
	sender := newFakeSender()
	run(t, sender, func(t *testing.T, s *livenumbers.Service) {
		var queries []model.ListedQuery
		for n := range 30 {
			queries = append(queries, model.ListedQuery{Position: int64(n + 1), Kind: "INSERT", Table: fmt.Sprintf("%0*d", 1000, n), Time: time.Duration(n) * time.Second})
		}
		s.Told("a-1", using(1, queries...))
		time.Sleep(time.Second)
		s.Told("a-1", using(2, queries...))

		got := sender.messages("a-1")
		require.Len(t, got, 2)
		list := got[0].numbers.SoFar.Queries
		assert.Len(t, list, 15, "of about 1 KiB each")
		assert.Equal(t, int64(30), list[len(list)-1].Position, "the slowest ones")
		assert.True(t, strings.HasSuffix(list[0].Table, "15"))
		assert.True(t, got[1].numbers.SameQueries, "a list that was cut is the same as long as it does not change")
	})
}
