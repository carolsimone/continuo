package telemetry_test

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/domain/telemetry"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// started is when the main container of the attempt in these tests started, on
// its machine's clock, and after returns a time so many seconds later.
var started = time.Date(2026, 12, 25, 8, 0, 10, 0, time.UTC)

func after(seconds float64) time.Time { return started.Add(length(seconds)) }

func length(seconds float64) time.Duration { return time.Duration(seconds * float64(time.Second)) }

func ptr[T any](v T) *T { return &v }

// metrics is a metrics request read at the time at. The memory at that time is
// half of the peak so far.
func metrics(at time.Time, cpu time.Duration, peak int64) telemetry.Request {
	return telemetry.Request{Kind: telemetry.KindMetrics, Usage: telemetry.Usage{
		CPUTime:    &telemetry.Reading[time.Duration]{Value: cpu, At: at},
		MemoryPeak: &telemetry.Reading[int64]{Value: peak, At: at},
		WorkingSet: &telemetry.Reading[int64]{Value: peak / 2, At: at},
	}}
}

// traces is a traces request of a dbt node at the time at: the warehouse time so
// far, and the queries that ended since the request before it. Its totals count
// every query so far, so as many as the highest place of these.
func traces(at time.Time, warehouse float64, queries ...telemetry.Query) telemetry.Request {
	soFar := int64(0)
	for _, q := range queries {
		soFar = max(soFar, q.Position)
	}
	return telemetry.Request{Kind: telemetry.KindTraces, Queries: queries, Runtime: &telemetry.Runtime{
		Started: started, Ended: at, Program: model.NodeRuntimeDbt,
		StartTime: ptr(length(3)), WarehouseTime: ptr(length(warehouse)), WorkTime: ptr(length(1)),
		Totals: []model.QueryTotals{{Kind: "SELECT", Count: soFar, Time: length(warehouse)}},
	}}
}

// last is r as the attempt's last send.
func last(r telemetry.Request) telemetry.Request {
	r.Runtime.LastSend = true
	return r
}

// whole is r, with the queries of the whole attempt so far.
func whole(r telemetry.Request) telemetry.Request {
	r.Runtime.WholeQueryList = true
	return r
}

// query is a SELECT, the attempt's query number position, sent and ended so many
// seconds after the main container's start.
func query(position int64, sent, ended float64) telemetry.Query {
	return telemetry.Query{ID: fmt.Sprintf("query-%d", position), Kind: "SELECT", Position: position, Sent: after(sent), Ended: after(ended)}
}

// taken is an attempt of which the worker took requests, all of its one pod.
func taken(t *testing.T, requests ...telemetry.Request) *telemetry.Taken {
	t.Helper()
	var out telemetry.Taken
	for _, r := range requests {
		require.True(t, out.Take("job-1-x", r), "%+v", r)
	}
	return &out
}

// positions are the places of the queries of a list.
func positions(list []model.ListedQuery) []int64 {
	out := make([]int64, 0, len(list))
	for _, q := range list {
		out = append(out, q.Position)
	}
	return out
}

// The last send tells the attempt's numbers as a whole: the split of its
// runtime, the totals of every query and each query with the time it was sent,
// counted from the main container's start. Its queries take the place of the
// ones sent before it, whose position is not final with version 0.22.0 of the
// Python runtime.
func TestTheLastSendGivesTheFinalNumbers(t *testing.T) {
	early := query(1, 2, 3)
	early.ID = "the-insert"
	insert := telemetry.Query{ID: "the-insert", Kind: "INSERT", Table: "analytics.orders", Position: 2, Sent: after(2), Ended: after(3), Rows: ptr(int64(1200))}
	show := telemetry.Query{ID: "the-show", Kind: "SHOW", Position: 1, Sent: after(0.5), Ended: after(0.75), BeforeCodeStart: true, Failed: true}
	end := last(traces(after(6), 1.25, show, insert))
	end.Runtime.Totals = []model.QueryTotals{{Kind: "SHOW", Count: 1, Time: length(0.25)}, {Kind: "INSERT", Count: 1, Time: length(1), Rows: ptr(int64(1200))}}

	got := taken(t, metrics(after(1), length(0.5), 100), traces(after(3.5), 1, early), metrics(after(6), length(4), 900), end).Final(false)

	assert.Equal(t, model.NodeTelemetry{
		CPUTime: ptr(length(4)), MemoryPeakBytes: ptr(int64(900)),
		RuntimeStart: ptr(length(3)), WarehouseTime: ptr(length(1.25)), RuntimeWork: ptr(length(1)),
		QueryTotals: []model.QueryTotals{{Kind: "SHOW", Count: 1, Time: length(0.25)}, {Kind: "INSERT", Count: 1, Time: length(1), Rows: ptr(int64(1200))}},
		Queries: []model.ListedQuery{
			{Position: 1, Kind: "SHOW", SentAfter: length(0.5), Time: length(0.25), BeforeCodeStart: true, Failed: true},
			{Position: 2, Kind: "INSERT", Table: "analytics.orders", SentAfter: length(2), Time: length(1), Rows: ptr(int64(1200))},
		},
	}, got)
	assert.Equal(t, got, taken(t, metrics(after(6), length(4), 900), end).Final(true), "the last send counts however the main container ended")
}

// The main container was killed at once, such as for its memory: no last send
// came. The numbers are those of the newest send, and the queries those of
// every send, each once though a send that got no answer was sent again.
func TestAKilledContainerKeepsTheNewestSendAndEveryQuery(t *testing.T) {
	attempt := taken(t,
		metrics(after(1), length(1), 100), traces(after(1), 0.5, query(1, 0.25, 0.75)),
		metrics(after(2), length(2), 300), traces(after(2), 1.5, query(2, 1, 1.75)),
		metrics(after(3), length(3), 200), traces(after(3), 2.5, query(2, 1, 1.75), query(3, 2, 2.5)))

	got := attempt.Final(true)

	assert.Equal(t, []any{length(3), int64(200)}, []any{*got.CPUTime, *got.MemoryPeakBytes})
	assert.Equal(t, []any{length(3), length(2.5), length(1)}, []any{*got.RuntimeStart, *got.WarehouseTime, *got.RuntimeWork})
	assert.Equal(t, []model.QueryTotals{{Kind: "SELECT", Count: 3, Time: length(2.5)}}, got.QueryTotals)
	assert.Equal(t, []int64{1, 2, 3}, positions(got.Queries))
}

// A worker that restarted does not know what the pod sent before. When every send
// it takes lists fewer queries than its totals count, the others may be lost, and
// the rest would pass for the slowest of the attempt. So an attempt that was then
// killed at once has no query list. It has everything else, which every send tells
// of the whole attempt so far, and totals that count every query. A send with the
// queries of the whole attempt brings them back, as the last send does.
func TestAWorkerThatLostQueriesByARestartNeedsAWholeQueryList(t *testing.T) {
	first, second, third := query(1, 0.25, 0.75), query(2, 1, 1.75), query(3, 2, 2.5)
	afterARestart := func(requests ...telemetry.Request) *telemetry.Taken {
		out := telemetry.Resumed()
		for _, r := range requests {
			require.True(t, out.Take("job-1-x", r))
		}
		return &out
	}

	lost := afterARestart(metrics(after(2), length(2), 300), traces(after(2), 1.5, second), traces(after(3), 2.5, third))
	assert.Equal(t, model.NodeTelemetry{CPUTime: ptr(length(2)), MemoryPeakBytes: ptr(int64(300)),
		RuntimeStart: ptr(length(3)), WarehouseTime: ptr(length(2.5)), RuntimeWork: ptr(length(1)),
		QueryTotals: []model.QueryTotals{{Kind: "SELECT", Count: 3, Time: length(2.5)}}}, lost.Final(true))
	require.True(t, lost.Take("job-1-x", last(traces(after(4), 2.5, first, second, third))))
	assert.Equal(t, []int64{1, 2, 3}, positions(lost.Final(true).Queries))
	assert.Equal(t, []int64{3}, positions(afterARestart(last(traces(after(3), 2.5, third))).Final(true).Queries),
		"a last send of too many queries lists the slowest of all of them")

	assert.Equal(t, []int64{1, 2, 3}, positions(afterARestart(traces(after(2), 1.5, first, second), traces(after(3), 2.5, third)).Final(true).Queries),
		"the pod had sent no query before the restart")
	assert.Equal(t, []int64{3}, positions(taken(t, traces(after(3), 2.5, third)).Final(true).Queries),
		"a worker that did not restart has lost nothing: a send of too many queries leaves the fastest out")
}

// After a restart the pod sends the queries of the whole attempt again and says so.
// From then on the worker has a query list, also when the attempt sent more queries
// than one send can have: the slowest 300 of the whole attempt, the queries that end
// later included.
func TestAWholeQueryListAfterARestartBringsTheQueriesBack(t *testing.T) {
	var queries []telemetry.Query
	for p := range int64(400) { // each one slower than the one before
		queries = append(queries, query(p+1, float64(p), float64(2*p+1)))
	}
	attempt := telemetry.Resumed()
	require.True(t, attempt.Take("job-1-x", traces(after(340), 2, queries[330:340]...)))
	require.Empty(t, attempt.Live().SoFar.Queries, "this send does not say that its list is whole")

	require.True(t, attempt.Take("job-1-x", whole(traces(after(350), 2.5, queries[50:350]...))))

	list := positions(attempt.Live().SoFar.Queries)
	require.Len(t, list, 300)
	assert.Equal(t, []int64{51, 350}, []int64{list[0], list[299]})
	assert.Equal(t, list, positions(attempt.Final(true).Queries), "killed at once")

	require.True(t, attempt.Take("job-1-x", traces(after(400), 3, queries[350:]...)))
	list = positions(attempt.Final(true).Queries)
	require.Len(t, list, 300)
	assert.Equal(t, []int64{101, 400}, []int64{list[0], list[299]})
}

// The pod gives a request up that got no answer in time, and the worker can read it
// after the next one. Both have the queries of the whole attempt then, and the older
// one, which the worker reads last, takes no query of the newer one away.
func TestAnOlderWholeQueryListReadLateLosesNoQuery(t *testing.T) {
	first, second, third := query(1, 0.25, 0.75), query(2, 1, 1.75), query(3, 2, 2.5)
	attempt := telemetry.Resumed()
	for _, send := range []telemetry.Request{whole(traces(after(3), 2.5, first, second, third)), whole(traces(after(2), 1.5, first, second))} {
		require.True(t, attempt.Take("job-1-x", send))
	}

	assert.Equal(t, []int64{1, 2, 3}, positions(attempt.Live().SoFar.Queries))
}

// Two sends can wait for a worker that restarts, and it can read the newer one
// first. A send that lists every query its totals count shows that none was lost
// before, so the query list is the same in either order, also when the newer send
// had more queries than it can list.
func TestTheOrderOfTheSendsAfterARestartChangesNoQueryList(t *testing.T) {
	var queries []telemetry.Query
	for p := range int64(350) {
		queries = append(queries, query(p+1, float64(p), float64(2*p+1)))
	}
	older, newer := traces(after(251), 2, queries[:250]...), traces(after(351), 2.5, queries[50:]...)
	for name, sends := range map[string][]telemetry.Request{"the older one first": {older, newer}, "the newer one first": {newer, older}} {
		t.Run(name, func(t *testing.T) {
			attempt := telemetry.Resumed()
			for _, send := range sends {
				require.True(t, attempt.Take("job-1-x", send))
			}

			got := attempt.Final(true)

			assert.Equal(t, int64(350), got.QueryTotals[0].Count)
			require.Len(t, got.Queries, 300)
			assert.Equal(t, int64(51), got.Queries[0].Position, "the slowest 300 of 350 that take longer and longer")
		})
	}
}

// Without a last send, and with a main container that ended by itself, the
// telemetry process stopped while the node ran on: nobody knows what the node
// sent after that, so its queries and its split are missing. What the container
// used stays, as the newest send told it.
func TestWithNoLastSendOnlyWhatTheContainerUsedStays(t *testing.T) {
	got := taken(t, metrics(after(1), length(1), 100), traces(after(1), 0.5, query(1, 0.25, 0.75))).Final(false)

	assert.Equal(t, model.NodeTelemetry{CPUTime: ptr(length(1)), MemoryPeakBytes: ptr(int64(100))}, got)
	assert.Equal(t, model.NodeTelemetry{}, taken(t).Final(true), "an attempt that sent nothing has no number")
}

// With dbt v2, or an older Python runtime, the telemetry process finds no file
// to read, so no send names the node's runtime: there is no breakdown, whatever
// else such a send holds.
func TestWithoutTheRuntimesFilesThereIsNoBreakdown(t *testing.T) {
	end := last(traces(after(6), 2, query(1, 1, 2)))
	end.Runtime.Program = ""

	assert.Equal(t, model.NodeTelemetry{CPUTime: ptr(length(4)), MemoryPeakBytes: ptr(int64(900))},
		taken(t, metrics(after(6), length(4), 900), end).Final(false))
}

// The worker can read a request after a newer one, since the telemetry process
// gives one up that got no answer in time. The newer numbers stay: of two
// metrics requests the ones read later, of two traces requests the one whose
// runtime span ends later. The queries of both count.
func TestARequestReadLateChangesNoNumber(t *testing.T) {
	inOrder := taken(t,
		metrics(after(1), length(1), 100), traces(after(1), 0.5, query(1, 0.25, 0.75)),
		metrics(after(2), length(2), 300), traces(after(2), 1.5, query(2, 1, 1.75)))
	swapped := taken(t,
		metrics(after(2), length(2), 300), traces(after(2), 1.5, query(2, 1, 1.75)),
		metrics(after(1), length(1), 100), traces(after(1), 0.5, query(1, 0.25, 0.75)))

	assert.Equal(t, length(2), *inOrder.Final(true).CPUTime)
	assert.Equal(t, inOrder.Final(true), swapped.Final(true))
}

// The last send is newer than every other one, also when the clock of the
// machine makes its runtime span end a moment earlier. A traces request the
// worker reads after it counts for nothing, a repeated last send too.
func TestNothingChangesTheNumbersOfTheLastSend(t *testing.T) {
	late := traces(after(6.1), 9, query(7, 5, 6))
	before := taken(t, late, last(traces(after(6), 2, query(1, 1, 2))))
	assert.Equal(t, []any{length(2), []int64{1}}, []any{*before.Final(false).WarehouseTime, positions(before.Final(false).Queries)})

	afterwards := taken(t, last(traces(after(6), 2, query(1, 1, 2))))
	assert.False(t, afterwards.Take("job-1-x", late), "a request that counts for nothing")
	assert.False(t, afterwards.Take("job-1-x", last(traces(after(6.2), 3, query(1, 1, 3)))))
	assert.Equal(t, before.Final(false), afterwards.Final(false))
}

// All numbers are of one pod, the first that sent. A Job of the worker has no
// other, since its backoffLimit is 0. Should one send all the same, no mix of the
// two passes for an attempt's numbers.
func TestTheNumbersAreOfOnePod(t *testing.T) {
	attempt := taken(t, metrics(after(1), length(1), 100), traces(after(1), 0.5, query(1, 0.25, 0.75)))
	want := attempt.Final(true)

	assert.False(t, attempt.Take("job-1-y", metrics(after(9), length(9), 900)))
	assert.False(t, attempt.Take("job-1-y", last(traces(after(9), 8, query(1, 1, 9)))))

	assert.Equal(t, want, attempt.Final(true))
}

// A traces request always has the runtime span. One without it tells nothing:
// its queries could not be placed in the attempt.
func TestATracesRequestWithoutTheRuntimeSpanTellsNothing(t *testing.T) {
	var attempt telemetry.Taken

	assert.False(t, attempt.Take("job-1-x", telemetry.Request{Kind: telemetry.KindTraces, Queries: []telemetry.Query{query(1, 1, 2)}}))

	assert.Equal(t, model.NodeTelemetry{}, attempt.Final(true))
}

// One send has at most 300 queries, the slowest, and so has the exit record: an
// attempt that was killed after many sends keeps the 300 slowest of all of
// them, in the order of their position. Of two queries that took as long, the
// earlier one stays.
func TestAKilledContainerKeepsItsSlowestQueries(t *testing.T) {
	var attempt telemetry.Taken
	position := int64(0)
	for send := range 10 {
		var queries []telemetry.Query
		for range 100 {
			position++
			took := time.Millisecond // the fast ones: all of the first 7 sends, and every second query after them
			if send >= 7 && position%2 == 0 {
				took += time.Duration(position) * time.Microsecond
			}
			sent := after(float64(position))
			queries = append(queries, telemetry.Query{ID: fmt.Sprint(position), Kind: "SELECT", Position: position, Sent: sent, Ended: sent.Add(took)})
		}
		require.True(t, attempt.Take("job-1-x", traces(after(1100+float64(send)), 1, queries...)))
	}

	var want []int64
	for p := int64(1); p <= 150; p++ { // the earliest of the queries that took 1 ms
		want = append(want, p)
	}
	for p := int64(702); p <= 1000; p += 2 { // the 150 slow ones
		want = append(want, p)
	}
	require.Len(t, want, 300)
	assert.Equal(t, want, positions(attempt.Final(true).Queries))
}

// The exit record on the Job has its times in microseconds, so the numbers have
// no finer ones: what the worker seals is what it reads back after a restart.
func TestTheNumbersAreInWholeMicroseconds(t *testing.T) {
	end := last(traces(after(6), 1, telemetry.Query{ID: "a", Position: 1, Kind: "SELECT", Sent: after(1).Add(1499), Ended: after(2).Add(3100)}))
	end.Runtime.StartTime, end.Runtime.WarehouseTime, end.Runtime.WorkTime = ptr(length(1)+500), ptr(length(2)+499), ptr(length(3)+1500)
	end.Runtime.Totals[0].Time = length(2) + 499

	got := taken(t, metrics(after(6), length(4)+1700, 900), end).Final(false)

	assert.Equal(t, model.NodeTelemetry{CPUTime: ptr(length(4) + 2000), MemoryPeakBytes: ptr(int64(900)),
		RuntimeStart: ptr(length(1) + 1000), WarehouseTime: ptr(length(2)), RuntimeWork: ptr(length(3) + 2000),
		QueryTotals: []model.QueryTotals{{Kind: "SELECT", Count: 1, Time: length(2)}},
		Queries:     []model.ListedQuery{{Position: 1, Kind: "SELECT", SentAfter: length(1) + 1000, Time: length(1) + 2000}},
	}, got)
	assert.Equal(t, length(2)+499, end.Runtime.Totals[0].Time, "the request the worker took stays as it was")
}

// A query's times come from a file of the runtime, so they can be missing, or
// disagree with the start of the main container. The query then has no offset or
// no length, never a negative one.
func TestAQueryNeverHasANegativeTime(t *testing.T) {
	end := last(traces(after(6), 1,
		telemetry.Query{ID: "a", Position: 1, Kind: "SELECT", Sent: after(-0.5), Ended: after(1)},
		telemetry.Query{ID: "b", Position: 2, Kind: "SELECT", Sent: after(2), Ended: after(1)},
		telemetry.Query{ID: "c", Position: 3, Kind: "SELECT", Ended: after(3)}))

	assert.Equal(t, []model.ListedQuery{
		{Position: 1, Kind: "SELECT", Time: length(1.5)},
		{Position: 2, Kind: "SELECT", SentAfter: length(2)},
		{Position: 3, Kind: "SELECT"},
	}, taken(t, end).Final(false).Queries)
}

// Which queries stay never depends on the order they came in, even when nothing
// but their IDs tells them apart.
func TestTheListIsTheSameInWhateverOrderTheQueriesCame(t *testing.T) {
	var queries []telemetry.Query
	for i := range telemetry.MaxQueries + 1 {
		queries = append(queries, telemetry.Query{ID: fmt.Sprintf("%03d", i), Kind: "SELECT", Table: fmt.Sprintf("table_%03d", i), Sent: after(1), Ended: after(2)})
	}
	want := taken(t, last(traces(after(3), 1, queries...))).Final(false)
	require.Len(t, want.Queries, telemetry.MaxQueries)
	assert.Equal(t, "table_000", want.Queries[0].Table)

	slices.Reverse(queries)

	assert.Equal(t, want, taken(t, last(traces(after(3), 1, queries...))).Final(false))
}

// A budget keeps the slowest queries that fit it together, in the order they
// were sent. A slow one that does not fit takes the faster ones with it, so the
// list always is the slowest of the attempt.
func TestABudgetKeepsTheSlowestQueriesThatFitIt(t *testing.T) {
	list := func() []model.ListedQuery {
		return []model.ListedQuery{{Position: 1, Kind: "BEGIN", Time: length(2)}, {Position: 2, Kind: "SELECT", Time: length(5)},
			{Position: 3, Kind: "MERGE", Time: length(9)}, {Position: 4, Kind: "COMMIT", Time: length(1)}}
	}
	aByteForEachLetterOfItsKind := func(q model.ListedQuery) int { return len(q.Kind) }
	for budget, want := range map[int][]int64{22: {1, 2, 3, 4}, 21: {1, 2, 3}, 16: {1, 2, 3}, 15: {2, 3}, 11: {2, 3}, 10: {3}, 5: {3}, 4: {}} {
		all := list()
		assert.Equal(t, want, positions(telemetry.SlowestWithin(all, budget, aByteForEachLetterOfItsKind)), "a budget of %d", budget)
		assert.Equal(t, list(), all, "the list that was cut stays as it was")
	}
}

// While the pod runs, its newest send tells what the attempt does now: the
// memory it uses, and what the CPU time, the split and the queries add up to so
// far.
func TestTheLiveNumbersAreThoseOfTheNewestSend(t *testing.T) {
	attempt := taken(t,
		metrics(after(1), length(1), 100), traces(after(1), 0.5, query(1, 0.25, 0.75)),
		metrics(after(2), length(2), 300), traces(after(2), 1.5, query(2, 1, 1.75)))

	assert.Equal(t, model.LiveNumbers{
		Stage: model.AttemptStageRuntimeStart, MemoryBytes: ptr(int64(150)),
		SoFar: model.NodeTelemetry{
			CPUTime: ptr(length(2)), MemoryPeakBytes: ptr(int64(300)),
			RuntimeStart: ptr(length(3)), WarehouseTime: ptr(length(1.5)), RuntimeWork: ptr(length(1)),
			QueryTotals: []model.QueryTotals{{Kind: "SELECT", Count: 2, Time: length(1.5)}},
			Queries: []model.ListedQuery{
				{Position: 1, Kind: "SELECT", SentAfter: length(0.25), Time: length(0.5)},
				{Position: 2, Kind: "SELECT", SentAfter: length(1), Time: length(0.75)},
			},
		},
	}, attempt.Live())
}

// The stage of a running attempt is what its runtime does now. A query that waits
// for its answer makes it warehouse time, before the node's code started too.
func TestTheLiveStageIsWhatTheRuntimeDoesNow(t *testing.T) {
	waits := func(r *telemetry.Runtime) {
		r.Waiting = &telemetry.Query{Kind: "CREATE", Position: 2, Sent: after(1.25)}
	}
	codeStarted := func(r *telemetry.Runtime) { r.CodeStarted = ptr(after(1)) }
	for name, tc := range map[string]struct {
		runtime []func(*telemetry.Runtime)
		want    model.AttemptStage
		waiting *model.WaitingQuery
	}{
		"before the node's code starts": {want: model.AttemptStageRuntimeStart},
		"once the node's code started":  {runtime: []func(*telemetry.Runtime){codeStarted}, want: model.AttemptStageRuntimeWork},
		"while a query of the start waits": {runtime: []func(*telemetry.Runtime){waits}, want: model.AttemptStageWarehouseTime,
			waiting: &model.WaitingQuery{Position: 2, Kind: "CREATE", Time: length(0.75)}},
		"while a query of the node waits": {runtime: []func(*telemetry.Runtime){codeStarted, waits}, want: model.AttemptStageWarehouseTime,
			waiting: &model.WaitingQuery{Position: 2, Kind: "CREATE", Time: length(0.75)}},
		"without the files of the runtime": {runtime: []func(*telemetry.Runtime){func(r *telemetry.Runtime) { r.Program = "" }}, want: model.AttemptStageRuntime},
		"once the runtime exited":          {runtime: []func(*telemetry.Runtime){codeStarted, func(r *telemetry.Runtime) { r.LastSend = true }}, want: model.AttemptStageContinuoEnd},
	} {
		t.Run(name, func(t *testing.T) {
			send := traces(after(2), 0.75, query(1, 0.25, 0.75))
			for _, change := range tc.runtime {
				change(send.Runtime)
			}

			got := taken(t, send).Live()

			assert.Equal(t, tc.want, got.Stage)
			assert.Equal(t, tc.waiting, got.Waiting)
		})
	}
}

// A worker that lost queries by a restart lists none of a running attempt: the ones it
// took since would pass for the slowest. Everything else is there, as every send
// tells it for the whole attempt so far.
func TestTheLiveNumbersHaveNoListAfterARestartThatLostQueries(t *testing.T) {
	attempt := telemetry.Resumed()
	require.True(t, attempt.Take("job-1-x", traces(after(3), 2.5, query(3, 2, 2.5))))

	got := attempt.Live().SoFar

	assert.Empty(t, got.Queries)
	assert.Equal(t, []model.QueryTotals{{Kind: "SELECT", Count: 3, Time: length(2.5)}}, got.QueryTotals)
}
