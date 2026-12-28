package liveoutput_test

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/service/liveoutput"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/carolsimone/continuo/worker/service/ports/logfollowertest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeSender plays execution-controller's side of the Output calls: it keeps
// each container's output as the live buffer does, by byte position, so a
// byte sent twice is held once, and records every chunk as it arrived. Its
// real counterpart, the connector's Output calls over grpccarrier, is
// covered by grpccarrier's tests against a fake execution-controller and by
// execution-controller's workergrpc tests against Redis; a worker test
// cannot run execution-controller itself.
type fakeSender struct {
	mu       sync.Mutex
	held     map[string][]byte
	ends     map[string]protocol.OutputEnd
	received map[string][]chunk
	calls    map[string]int
	// gaps counts, by container, the chunks that came past what was held.
	gaps map[string]int
	// failSends is how many Sends fail, as a dropped connection does.
	failSends int
	// loseSends is how many Sends succeed but never arrive, as the chunks
	// gRPC queued when the connection broke: a Send returns once its chunk
	// is queued, so the break shows only on a later call.
	loseSends int
	refuse    string
}

type chunk struct {
	offset uint64
	data   string
}

func newFakeSender() *fakeSender {
	return &fakeSender{held: map[string][]byte{}, ends: map[string]protocol.OutputEnd{},
		received: map[string][]chunk{}, calls: map[string]int{}, gaps: map[string]int{}}
}

func (s *fakeSender) OpenOutput(_ context.Context, att, container string, _ time.Time) (ports.OutputCall, ports.OutputOpened, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := att + "/" + container
	s.calls[key]++
	if s.refuse != "" {
		return &fakeCall{s: s, key: key}, ports.OutputOpened{Refused: s.refuse}, nil
	}
	_, ended := s.ends[key]
	return &fakeCall{s: s, key: key}, ports.OutputOpened{StoredUpTo: uint64(len(s.held[key])), Ended: ended}, nil
}

func (s *fakeSender) output(att, container string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return string(s.held[att+"/"+container])
}

func (s *fakeSender) end(att, container string) (protocol.OutputEnd, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.ends[att+"/"+container]
	return e, ok
}

func (s *fakeSender) chunks(att, container string) []chunk {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]chunk(nil), s.received[att+"/"+container]...)
}

func (s *fakeSender) callCount(att, container string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls[att+"/"+container]
}

type fakeCall struct {
	s      *fakeSender
	key    string
	broken bool
}

var errDropped = errors.New("the connection dropped")

func (c *fakeCall) Send(offset uint64, data []byte) error {
	c.s.mu.Lock()
	defer c.s.mu.Unlock()
	if c.s.loseSends > 0 {
		c.s.loseSends--
		return nil
	}
	if c.broken || c.s.failSends > 0 {
		c.s.failSends--
		c.broken = true
		return errDropped
	}
	c.s.received[c.key] = append(c.s.received[c.key], chunk{offset: offset, data: string(data)})
	held := c.s.held[c.key]
	switch end := offset + uint64(len(data)); {
	case offset > uint64(len(held)):
		// The live buffer takes bytes past a gap and holds the gap for good.
		c.s.gaps[c.key]++
		c.s.held[c.key] = append(append(held, make([]byte, offset-uint64(len(held)))...), data...)
	case end > uint64(len(held)):
		c.s.held[c.key] = append(held, data[uint64(len(held))-offset:]...)
	}
	return nil
}

func (c *fakeCall) End(end protocol.OutputEnd) error {
	c.s.mu.Lock()
	defer c.s.mu.Unlock()
	if c.broken {
		return errDropped
	}
	c.s.ends[c.key] = end
	return nil
}

func (c *fakeCall) Close() {}

func newService(logs *logfollowertest.Fake, sender *fakeSender) *liveoutput.Service {
	return liveoutput.New(liveoutput.Config{RetryWait: time.Millisecond, RetryMaxWait: 5 * time.Millisecond, EndWait: 50 * time.Millisecond,
		ReleaseWait: 100 * time.Millisecond},
		logs, sender, slog.New(slog.DiscardHandler))
}

func started(name string) attempt.Container {
	at := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	return attempt.Container{Name: name, StartedAt: &at}
}

func ended(name string, code int32, reason string) attempt.Container {
	c := started(name)
	fin := time.Date(2026, 12, 15, 10, 1, 0, 0, time.UTC)
	c.Terminated, c.ExitCode, c.Reason, c.FinishedAt = true, code, reason, &fin
	return c
}

func podWith(inits []attempt.Container, main attempt.Container) attempt.Observation {
	return attempt.Observation{JobPresent: true, Pods: []attempt.Pod{{Name: "job-1-a", Inits: inits, Main: main}}}
}

const wait = 5 * time.Second

// A container that started is followed once, however many reads show it;
// its bytes reach execution-controller at consecutive positions, and its end
// carries its exit code. The worker's own stage-in step is not followed.
func TestAStartedContainerIsFollowedOnceUntilItsEnd(t *testing.T) {
	logs, sender := logfollowertest.New(), newFakeSender()
	s := newService(logs, sender)
	ctx := t.Context()
	logs.Write("job-1-a", "dbt-job", "first line\n")
	running := podWith([]attempt.Container{ended(recipe.StageInContainer, 0, "Completed")}, started("dbt-job"))
	s.Seen(ctx, "a-1", running)
	s.Seen(ctx, "a-1", running)
	require.Eventually(t, func() bool { return sender.output("a-1", "dbt-job") == "first line\n" }, wait, time.Millisecond)
	logs.Write("job-1-a", "dbt-job", "second line\n")
	require.Eventually(t, func() bool { return sender.output("a-1", "dbt-job") == "first line\nsecond line\n" }, wait, time.Millisecond)

	logs.Close("job-1-a", "dbt-job")
	s.Seen(ctx, "a-1", podWith(nil, ended("dbt-job", 3, "Error")))
	require.Eventually(t, func() bool { _, ok := sender.end("a-1", "dbt-job"); return ok }, wait, time.Millisecond)
	end, _ := sender.end("a-1", "dbt-job")
	assert.Equal(t, protocol.OutputEnd{ExitCode: 3, Reason: "Error", FinishedAt: time.Date(2026, 12, 15, 10, 1, 0, 0, time.UTC)}, end)

	assert.Equal(t, 2, logs.Opens("job-1-a", "dbt-job"), "one follow, then one read of the log once the container ended")
	assert.Equal(t, 1, sender.callCount("a-1", "dbt-job"), "one follower for the container")
	assert.Zero(t, sender.callCount("a-1", recipe.StageInContainer), "the stage-in step is the worker's own")
	var at uint64
	for _, c := range sender.chunks("a-1", "dbt-job") {
		assert.Equal(t, at, c.offset, "each chunk starts where the last ended")
		at += uint64(len(c.data))
	}
}

// The end of a container Kubernetes gives no end time of is sent with no time.
func TestAnEndWithNoTimeIsSentWithNoTime(t *testing.T) {
	logs, sender := logfollowertest.New(), newFakeSender()
	s := newService(logs, sender)
	logs.Close("job-1-a", "dbt-job")
	s.Seen(t.Context(), "a-1", podWith(nil, started("dbt-job")))
	lost := started("dbt-job")
	lost.Terminated, lost.ExitCode, lost.Reason = true, 137, "ContainerStatusUnknown"

	s.Seen(t.Context(), "a-1", podWith(nil, lost))

	require.Eventually(t, func() bool { _, ok := sender.end("a-1", "dbt-job"); return ok }, wait, time.Millisecond)
	end, _ := sender.end("a-1", "dbt-job")
	assert.Equal(t, protocol.OutputEnd{ExitCode: 137, Reason: "ContainerStatusUnknown"}, end)
}

// Each init container of the recipe is followed as it starts, beside the
// main container.
func TestEveryContainerOfTheRecipeIsFollowed(t *testing.T) {
	logs, sender := logfollowertest.New(), newFakeSender()
	s := newService(logs, sender)
	logs.Write("job-1-a", "compile", "compiling\n")
	logs.Close("job-1-a", "compile")
	logs.Write("job-1-a", "dbt-job", "running\n")
	s.Seen(t.Context(), "a-1", podWith([]attempt.Container{ended("compile", 0, "Completed")}, started("dbt-job")))
	require.Eventually(t, func() bool {
		_, compiled := sender.end("a-1", "compile")
		return compiled && sender.output("a-1", "compile") == "compiling\n" && sender.output("a-1", "dbt-job") == "running\n"
	}, wait, time.Millisecond)
}

// When the connection drops while a chunk is sent, the next call sends it
// again from the position execution-controller holds: every byte arrives at
// its own position, none is skipped.
func TestAChunkASendDroppedIsSentAgainOnTheNextCall(t *testing.T) {
	logs, sender := logfollowertest.New(), newFakeSender()
	s := newService(logs, sender)
	logs.Write("job-1-a", "dbt-job", "one\n")
	s.Seen(t.Context(), "a-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return sender.output("a-1", "dbt-job") == "one\n" }, wait, time.Millisecond)

	sender.mu.Lock()
	sender.failSends = 1
	sender.mu.Unlock()
	logs.Write("job-1-a", "dbt-job", "two\n")
	require.Eventually(t, func() bool { return sender.output("a-1", "dbt-job") == "one\ntwo\n" }, wait, time.Millisecond)
	logs.Write("job-1-a", "dbt-job", "three\n")
	require.Eventually(t, func() bool { return sender.output("a-1", "dbt-job") == "one\ntwo\nthree\n" }, wait, time.Millisecond)

	assert.Equal(t, 2, sender.callCount("a-1", "dbt-job"), "a new call after the drop")
	assert.Equal(t, 1, logs.Opens("job-1-a", "dbt-job"), "the log stays open across the drop")
	full := "one\ntwo\nthree\n"
	for _, c := range sender.chunks("a-1", "dbt-job") {
		assert.Equal(t, full[c.offset:c.offset+uint64(len(c.data))], c.data, "a chunk carries the bytes of its position")
	}
}

// Chunks a dropped connection lost after their Send returned (gRPC had
// queued them) are sent again: the next call's answer is behind what the
// follower read, so it reads the log again from there, and no byte is
// missing from what execution-controller holds.
func TestChunksADroppedConnectionLostAreSentAgain(t *testing.T) {
	logs, sender := logfollowertest.New(), newFakeSender()
	s := newService(logs, sender)
	logs.Write("job-1-a", "dbt-job", "one\n")
	s.Seen(t.Context(), "a-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return sender.output("a-1", "dbt-job") == "one\n" }, wait, time.Millisecond)

	sender.mu.Lock()
	sender.loseSends, sender.failSends = 1, 1
	sender.mu.Unlock()
	logs.Write("job-1-a", "dbt-job", "two\n")
	require.Eventually(t, func() bool { return len(sender.chunks("a-1", "dbt-job")) == 1 }, wait, time.Millisecond)
	time.Sleep(20 * time.Millisecond) // "two" is lost on its way
	logs.Write("job-1-a", "dbt-job", "three\n")
	require.Eventually(t, func() bool { return len(sender.output("a-1", "dbt-job")) >= len("one\ntwo\nthree\n") }, wait, time.Millisecond)
	assert.Equal(t, "one\ntwo\nthree\n", sender.output("a-1", "dbt-job"))
	full := "one\ntwo\nthree\n"
	for _, c := range sender.chunks("a-1", "dbt-job") {
		assert.Equal(t, full[c.offset:c.offset+uint64(len(c.data))], c.data, "a chunk carries the bytes of its position")
	}
	sender.mu.Lock()
	defer sender.mu.Unlock()
	assert.Zero(t, sender.gaps["a-1/dbt-job"], "no chunk came past what was held")
}

// A follower whose skip to the held position reads the log's last bytes
// together with io.EOF still sends the container's end.
func TestASkipThatEndsWithTheLogsLastBytesSendsTheEnd(t *testing.T) {
	logs, sender := logfollowertest.New(), newFakeSender()
	sender.held["a-1/dbt-job"] = []byte("one\n")
	s := newService(logs, sender)
	logs.Write("job-1-a", "dbt-job", "one\n")
	logs.Close("job-1-a", "dbt-job")
	logs.EOFWithData("job-1-a", "dbt-job")
	s.Seen(t.Context(), "a-1", podWith(nil, ended("dbt-job", 0, "Completed")))
	require.Eventually(t, func() bool { _, ok := sender.end("a-1", "dbt-job"); return ok }, wait, time.Millisecond)
	assert.Equal(t, 1, logs.Opens("job-1-a", "dbt-job"), "the log is opened once")
}

// A worker that follows a container execution-controller already holds
// output of (it started again) sends from the position execution-controller
// holds, so nothing is sent twice.
func TestAFollowerStartsWhereExecutionControllerStands(t *testing.T) {
	logs, sender := logfollowertest.New(), newFakeSender()
	sender.held["a-1/dbt-job"] = []byte("one\n")
	s := newService(logs, sender)
	logs.Write("job-1-a", "dbt-job", "one\ntwo\n")
	s.Seen(t.Context(), "a-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return sender.output("a-1", "dbt-job") == "one\ntwo\n" }, wait, time.Millisecond)
	assert.Equal(t, []chunk{{offset: 4, data: "two\n"}}, sender.chunks("a-1", "dbt-job"))
}

// A follow stream that ends while the container still runs is opened again,
// and the bytes already sent are skipped.
func TestALogThatEndsBeforeItsContainerIsOpenedAgain(t *testing.T) {
	logs, sender := logfollowertest.New(), newFakeSender()
	s := newService(logs, sender)
	logs.Write("job-1-a", "dbt-job", "abc")
	logs.Cut("job-1-a", "dbt-job", 3)
	s.Seen(t.Context(), "a-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return sender.output("a-1", "dbt-job") == "abc" }, wait, time.Millisecond)
	logs.Write("job-1-a", "dbt-job", "def")
	require.Eventually(t, func() bool { return sender.output("a-1", "dbt-job") == "abcdef" }, wait, time.Millisecond)
	assert.Equal(t, 2, logs.Opens("job-1-a", "dbt-job"))
	assert.Equal(t, []chunk{{offset: 0, data: "abc"}, {offset: 3, data: "def"}}, sender.chunks("a-1", "dbt-job"))
}

// A refused call is not opened again.
func TestARefusedCallIsNotOpenedAgain(t *testing.T) {
	logs, sender := logfollowertest.New(), newFakeSender()
	sender.refuse = "attempt a-1 is not an attempt of worker w"
	s := newService(logs, sender)
	logs.Write("job-1-a", "dbt-job", "one\n")
	s.Seen(t.Context(), "a-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return sender.callCount("a-1", "dbt-job") == 1 }, wait, time.Millisecond)
	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, 1, sender.callCount("a-1", "dbt-job"))
	assert.Empty(t, sender.chunks("a-1", "dbt-job"))
}

// A container execution-controller holds the end of is not followed again.
func TestAContainerWhoseEndIsHeldIsNotSentAgain(t *testing.T) {
	logs, sender := logfollowertest.New(), newFakeSender()
	sender.held["a-1/dbt-job"] = []byte("one\n")
	sender.ends["a-1/dbt-job"] = protocol.OutputEnd{}
	s := newService(logs, sender)
	logs.Write("job-1-a", "dbt-job", "one\n")
	logs.Close("job-1-a", "dbt-job")
	s.Seen(t.Context(), "a-1", podWith(nil, ended("dbt-job", 0, "Completed")))
	require.Eventually(t, func() bool { return sender.callCount("a-1", "dbt-job") == 1 }, wait, time.Millisecond)
	time.Sleep(50 * time.Millisecond)
	assert.Empty(t, sender.chunks("a-1", "dbt-job"))
	assert.Zero(t, logs.Opens("job-1-a", "dbt-job"))
}

// A follower still behind when its attempt is released sends the rest of
// its container's output and its end: the owner releases an attempt as soon
// as its exit record is sealed, which can be before a loud container's last
// chunks were sent.
func TestAReleasedAttemptsFollowersFinishWhatTheyRead(t *testing.T) {
	logs, sender := logfollowertest.New(), newFakeSender()
	s := newService(logs, sender)
	logs.Write("job-1-a", "dbt-job", "one\ntwo\n")
	logs.Close("job-1-a", "dbt-job")
	sender.mu.Lock()
	sender.failSends = 3 // the follower falls behind
	sender.mu.Unlock()
	s.Seen(t.Context(), "a-1", podWith(nil, ended("dbt-job", 0, "Completed")))
	s.Release("a-1")
	require.Eventually(t, func() bool { _, ok := sender.end("a-1", "dbt-job"); return ok }, wait, time.Millisecond)
	assert.Equal(t, "one\ntwo\n", sender.output("a-1", "dbt-job"))
}

// A released attempt's followers stop once the release wait passed: what
// their containers print after it is not sent.
func TestReleaseStopsTheFollowersAfterItsWait(t *testing.T) {
	logs, sender := logfollowertest.New(), newFakeSender()
	s := newService(logs, sender)
	logs.Write("job-1-a", "dbt-job", "one\n")
	s.Seen(t.Context(), "a-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return sender.output("a-1", "dbt-job") == "one\n" }, wait, time.Millisecond)

	s.Release("a-1")
	time.Sleep(200 * time.Millisecond)
	logs.Write("job-1-a", "dbt-job", "two\n")
	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, "one\n", sender.output("a-1", "dbt-job"))
}

// A read that arrives while a released attempt's followers still finish
// starts no follower for a container it shows start.
func TestAReadDuringTheReleaseWaitStartsNothing(t *testing.T) {
	logs, sender := logfollowertest.New(), newFakeSender()
	s := newService(logs, sender)
	logs.Write("job-1-a", "dbt-job", "one\n")
	s.Seen(t.Context(), "a-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return sender.output("a-1", "dbt-job") == "one\n" }, wait, time.Millisecond)
	s.Release("a-1")
	s.Seen(t.Context(), "a-1", podWith([]attempt.Container{started("compile")}, started("dbt-job")))
	time.Sleep(50 * time.Millisecond)
	assert.Zero(t, sender.callCount("a-1", "compile"))
}

// A read the owner hands over after it released the attempt (one it took
// before the release) starts no follower.
func TestAReadAfterTheReleaseStartsNothing(t *testing.T) {
	logs, sender := logfollowertest.New(), newFakeSender()
	s := newService(logs, sender)
	s.Release("a-1")
	s.Seen(t.Context(), "a-1", podWith(nil, started("dbt-job")))
	time.Sleep(300 * time.Millisecond)
	s.Seen(t.Context(), "a-1", podWith(nil, started("dbt-job")))
	time.Sleep(50 * time.Millisecond)
	assert.Zero(t, sender.callCount("a-1", "dbt-job"))
}

// A container whose log is gone (its pod was deleted) and whose end no read
// showed is given up, not retried for ever.
func TestAGoneLogIsGivenUp(t *testing.T) {
	logs, sender := logfollowertest.New(), newFakeSender()
	logs.Gone("job-1-a", "dbt-job")
	s := newService(logs, sender)
	s.Seen(t.Context(), "a-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return sender.callCount("a-1", "dbt-job") >= 1 }, wait, time.Millisecond)
	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, 1, sender.callCount("a-1", "dbt-job"))
}

// While Kubernetes cuts every follow of a container's log, the follower opens
// the log again and sends what is new, and once a read showed the container
// ended it reads the rest without a follow: each byte arrives once, at its
// own position, and then the end.
func TestALogEveryFollowOfWhichIsCutIsSentWhole(t *testing.T) {
	logs, sender := logfollowertest.New(), newFakeSender()
	s := newService(logs, sender)
	logs.CutFollows("job-1-a", "dbt-job", math.MaxInt)
	logs.Write("job-1-a", "dbt-job", "one\ntw")
	s.Seen(t.Context(), "a-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return sender.output("a-1", "dbt-job") == "one\n" }, wait, time.Millisecond)
	logs.Write("job-1-a", "dbt-job", "o\nthr")
	require.Eventually(t, func() bool { return sender.output("a-1", "dbt-job") == "one\ntwo\n" }, wait, time.Millisecond)
	_, over := sender.end("a-1", "dbt-job")
	assert.False(t, over, "a cut follow is no end of the container")
	logs.Write("job-1-a", "dbt-job", "ee")
	logs.Close("job-1-a", "dbt-job")
	s.Seen(t.Context(), "a-1", podWith(nil, ended("dbt-job", 0, "Completed")))
	require.Eventually(t, func() bool { _, ok := sender.end("a-1", "dbt-job"); return ok }, wait, time.Millisecond)
	assert.Equal(t, []chunk{{offset: 0, data: "one\n"}, {offset: 4, data: "two\n"}, {offset: 8, data: "three"}},
		sender.chunks("a-1", "dbt-job"))
}

// A follower whose follow was cut waits no longer than for the read that
// shows its container ended, then sends the rest and the end.
func TestACutFollowIsReadAgainAtOnceWhenItsContainerEnds(t *testing.T) {
	logs, sender := logfollowertest.New(), newFakeSender()
	s := liveoutput.New(liveoutput.Config{RetryWait: time.Hour, RetryMaxWait: time.Hour, EndWait: time.Hour}, logs, sender,
		slog.New(slog.DiscardHandler))
	logs.CutFollows("job-1-a", "dbt-job", math.MaxInt)
	logs.Write("job-1-a", "dbt-job", "one\ntwo")
	logs.Close("job-1-a", "dbt-job")
	s.Seen(t.Context(), "a-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return sender.output("a-1", "dbt-job") == "one\n" }, wait, time.Millisecond)
	s.Seen(t.Context(), "a-1", podWith(nil, ended("dbt-job", 0, "Completed")))
	require.Eventually(t, func() bool { _, ok := sender.end("a-1", "dbt-job"); return ok }, wait, time.Millisecond)
	assert.Equal(t, "one\ntwo", sender.output("a-1", "dbt-job"))
}

// A follow that ended early says nothing of the log's end: what the container
// printed after it, before a read showed the container ended, is sent too,
// each byte once, and then the end.
func TestWhatAContainerPrintsAfterItsFollowEndedEarlyIsSentBeforeItsEnd(t *testing.T) {
	logs, sender := logfollowertest.New(), newFakeSender()
	s := liveoutput.New(liveoutput.Config{RetryWait: time.Hour, RetryMaxWait: time.Hour, EndWait: time.Hour}, logs, sender,
		slog.New(slog.DiscardHandler))
	logs.Write("job-1-a", "dbt-job", "one\n")
	logs.Cut("job-1-a", "dbt-job", len("one\n"))
	s.Seen(t.Context(), "a-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return sender.output("a-1", "dbt-job") == "one\n" }, wait, time.Millisecond)
	logs.Write("job-1-a", "dbt-job", "two\n")
	logs.Close("job-1-a", "dbt-job")
	s.Seen(t.Context(), "a-1", podWith(nil, ended("dbt-job", 0, "Completed")))
	require.Eventually(t, func() bool { _, ok := sender.end("a-1", "dbt-job"); return ok }, wait, time.Millisecond)
	assert.Equal(t, []chunk{{offset: 0, data: "one\n"}, {offset: 4, data: "two\n"}}, sender.chunks("a-1", "dbt-job"))
}

// Kubernetes serves only a log's newest file, so once it rotated a log that a
// follow read through, the log holds less than what was sent: nothing more
// can be sent, and the end is.
func TestTheEndOfARotatedLogAFollowReadThroughIsSent(t *testing.T) {
	logs, sender := logfollowertest.New(), newFakeSender()
	s := newService(logs, sender)
	logs.Write("job-1-a", "dbt-job", "one\ntwo\n")
	s.Seen(t.Context(), "a-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return sender.output("a-1", "dbt-job") == "one\ntwo\n" }, wait, time.Millisecond)
	logs.Rotate("job-1-a", "dbt-job")
	logs.Write("job-1-a", "dbt-job", "three\n")
	require.Eventually(t, func() bool { return sender.output("a-1", "dbt-job") == "one\ntwo\nthree\n" }, wait, time.Millisecond)
	logs.Close("job-1-a", "dbt-job")
	s.Seen(t.Context(), "a-1", podWith(nil, ended("dbt-job", 0, "Completed")))
	require.Eventually(t, func() bool { _, ok := sender.end("a-1", "dbt-job"); return ok }, wait, time.Millisecond)
	assert.Equal(t, "one\ntwo\nthree\n", sender.output("a-1", "dbt-job"))
}

// The end of a container whose log is gone before its last read is sent.
func TestTheEndOfAContainerWhoseLogIsGoneIsSent(t *testing.T) {
	logs, sender := logfollowertest.New(), newFakeSender()
	s := newService(logs, sender)
	logs.Write("job-1-a", "dbt-job", "one\n")
	s.Seen(t.Context(), "a-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return sender.output("a-1", "dbt-job") == "one\n" }, wait, time.Millisecond)
	logs.Gone("job-1-a", "dbt-job")
	logs.Close("job-1-a", "dbt-job")
	s.Seen(t.Context(), "a-1", podWith(nil, ended("dbt-job", 143, "Error")))
	require.Eventually(t, func() bool { _, ok := sender.end("a-1", "dbt-job"); return ok }, wait, time.Millisecond)
	assert.Equal(t, "one\n", sender.output("a-1", "dbt-job"))
}

// The newest file of a log Kubernetes rotated after its follow ended early can
// be longer than what was sent, and its bytes are not the next ones: none of
// them is sent, and the end is.
func TestALongerNewestFileIsNotSentAsTheRestOfTheLog(t *testing.T) {
	logs, sender := logfollowertest.New(), newFakeSender()
	s := liveoutput.New(liveoutput.Config{RetryWait: time.Millisecond, RetryMaxWait: 5 * time.Millisecond, EndWait: time.Hour}, logs, sender,
		slog.New(slog.DiscardHandler))
	logs.Write("job-1-a", "dbt-job", "one\n")
	logs.Cut("job-1-a", "dbt-job", len("one\n"))
	s.Seen(t.Context(), "a-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return sender.output("a-1", "dbt-job") == "one\n" }, wait, time.Millisecond)
	logs.Write("job-1-a", "dbt-job", "two\n")
	logs.Rotate("job-1-a", "dbt-job")
	logs.Write("job-1-a", "dbt-job", "a newer line\n")
	logs.Close("job-1-a", "dbt-job")
	s.Seen(t.Context(), "a-1", podWith(nil, ended("dbt-job", 0, "Completed")))
	require.Eventually(t, func() bool { _, ok := sender.end("a-1", "dbt-job"); return ok }, wait, time.Millisecond)
	assert.Equal(t, "one\n", sender.output("a-1", "dbt-job"))
}

// A last read that breaks is tried again after RetryWait, not at once, so it
// does not take the requests the worker's other calls to Kubernetes need, and
// the rest is sent once a read goes through.
func TestALastReadThatBreaksIsTriedAgainAfterAWait(t *testing.T) {
	logs, sender := logfollowertest.New(), newFakeSender()
	s := liveoutput.New(liveoutput.Config{RetryWait: 20 * time.Millisecond, RetryMaxWait: 20 * time.Millisecond, EndWait: time.Hour}, logs,
		sender, slog.New(slog.DiscardHandler))
	logs.BreakReads("job-1-a", "dbt-job", len("one\n"), math.MaxInt)
	logs.Write("job-1-a", "dbt-job", "one\n")
	logs.Cut("job-1-a", "dbt-job", len("one\n"))
	s.Seen(t.Context(), "a-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return sender.output("a-1", "dbt-job") == "one\n" }, wait, time.Millisecond)
	logs.Write("job-1-a", "dbt-job", "two\n")
	logs.Close("job-1-a", "dbt-job")
	s.Seen(t.Context(), "a-1", podWith(nil, ended("dbt-job", 0, "Completed")))
	time.Sleep(100 * time.Millisecond)
	assert.LessOrEqual(t, logs.Opens("job-1-a", "dbt-job"), 10, "one follow, then at most one read each 20 ms")
	_, over := sender.end("a-1", "dbt-job")
	assert.False(t, over, "a read that broke is no end of the log")
	logs.BreakReads("job-1-a", "dbt-job", 0, 0)
	require.Eventually(t, func() bool { _, ok := sender.end("a-1", "dbt-job"); return ok }, wait, time.Millisecond)
	assert.Equal(t, "one\ntwo\n", sender.output("a-1", "dbt-job"))
}

// A last read that ends before what was sent looks like a rotated log; the log
// is read once more before the end is sent without the rest.
func TestALastReadThatEndsBeforeWhatWasSentIsReadAgain(t *testing.T) {
	logs, sender := logfollowertest.New(), newFakeSender()
	s := liveoutput.New(liveoutput.Config{RetryWait: time.Millisecond, RetryMaxWait: 5 * time.Millisecond, EndWait: time.Hour}, logs, sender,
		slog.New(slog.DiscardHandler))
	logs.CutReads("job-1-a", "dbt-job", len("on"))
	logs.Write("job-1-a", "dbt-job", "one\n")
	logs.Cut("job-1-a", "dbt-job", len("one\n"))
	s.Seen(t.Context(), "a-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return sender.output("a-1", "dbt-job") == "one\n" }, wait, time.Millisecond)
	logs.Write("job-1-a", "dbt-job", "two\n")
	logs.Close("job-1-a", "dbt-job")
	s.Seen(t.Context(), "a-1", podWith(nil, ended("dbt-job", 0, "Completed")))
	require.Eventually(t, func() bool { _, ok := sender.end("a-1", "dbt-job"); return ok }, wait, time.Millisecond)
	assert.Equal(t, "one\ntwo\n", sender.output("a-1", "dbt-job"))
}

// The end of a container whose last reads go on failing is sent after
// LastReadWait, so its watchers see that it ended.
func TestTheEndOfAContainerWhoseLastReadsGoOnFailingIsSent(t *testing.T) {
	logs, sender := logfollowertest.New(), newFakeSender()
	s := liveoutput.New(liveoutput.Config{RetryWait: 5 * time.Millisecond, RetryMaxWait: 5 * time.Millisecond, EndWait: time.Hour,
		LastReadWait: 50 * time.Millisecond}, logs, sender, slog.New(slog.DiscardHandler))
	logs.BreakReads("job-1-a", "dbt-job", len("on"), math.MaxInt)
	logs.Write("job-1-a", "dbt-job", "one\n")
	s.Seen(t.Context(), "a-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return sender.output("a-1", "dbt-job") == "one\n" }, wait, time.Millisecond)
	logs.Close("job-1-a", "dbt-job")
	s.Seen(t.Context(), "a-1", podWith(nil, ended("dbt-job", 1, "Error")))
	require.Eventually(t, func() bool { _, ok := sender.end("a-1", "dbt-job"); return ok }, wait, time.Millisecond)
	assert.Equal(t, "one\n", sender.output("a-1", "dbt-job"))
}

// A last read that sends more than the one before it starts LastReadWait anew:
// the end is sent early only when the reads fail with nothing new in between.
func TestALastReadThatGoesFurtherIsNotGivenUp(t *testing.T) {
	logs, sender := logfollowertest.New(), newFakeSender()
	s := liveoutput.New(liveoutput.Config{RetryWait: 200 * time.Millisecond, RetryMaxWait: 200 * time.Millisecond, EndWait: time.Hour,
		LastReadWait: 50 * time.Millisecond}, logs, sender, slog.New(slog.DiscardHandler))
	logs.BreakReads("job-1-a", "dbt-job", len("one\n"), 1)
	logs.Write("job-1-a", "dbt-job", "one\n")
	logs.Cut("job-1-a", "dbt-job", len("one\n"))
	s.Seen(t.Context(), "a-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return sender.output("a-1", "dbt-job") == "one\n" }, wait, time.Millisecond)
	logs.Write("job-1-a", "dbt-job", "two\nthree\n")
	logs.Close("job-1-a", "dbt-job")
	s.Seen(t.Context(), "a-1", podWith(nil, ended("dbt-job", 0, "Completed")))
	require.Eventually(t, func() bool { return logs.Opens("job-1-a", "dbt-job") == 2 }, wait, time.Millisecond, "the first last read broke")
	logs.BreakReads("job-1-a", "dbt-job", len("one\ntwo\n"), 1)
	require.Eventually(t, func() bool { _, ok := sender.end("a-1", "dbt-job"); return ok }, wait, time.Millisecond)
	assert.Equal(t, "one\ntwo\nthree\n", sender.output("a-1", "dbt-job"))
}

// A last read that brought something new can have ended early too, so the log
// is read on until a read brings nothing new, and only then the end is sent.
func TestALastReadThatEndsEarlyPastWhatWasSentIsReadOn(t *testing.T) {
	logs, sender := logfollowertest.New(), newFakeSender()
	s := liveoutput.New(liveoutput.Config{RetryWait: time.Millisecond, RetryMaxWait: 5 * time.Millisecond, EndWait: time.Hour}, logs, sender,
		slog.New(slog.DiscardHandler))
	logs.CutReads("job-1-a", "dbt-job", len("one\ntwo\n"))
	logs.Write("job-1-a", "dbt-job", "one\n")
	logs.Cut("job-1-a", "dbt-job", len("one\n"))
	s.Seen(t.Context(), "a-1", podWith(nil, started("dbt-job")))
	require.Eventually(t, func() bool { return sender.output("a-1", "dbt-job") == "one\n" }, wait, time.Millisecond)
	logs.Write("job-1-a", "dbt-job", "two\nthree\n")
	logs.Close("job-1-a", "dbt-job")
	s.Seen(t.Context(), "a-1", podWith(nil, ended("dbt-job", 0, "Completed")))
	require.Eventually(t, func() bool { _, ok := sender.end("a-1", "dbt-job"); return ok }, wait, time.Millisecond)
	assert.Equal(t, "one\ntwo\nthree\n", sender.output("a-1", "dbt-job"))
}
