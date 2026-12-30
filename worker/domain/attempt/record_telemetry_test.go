package attempt_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/clock"
	"github.com/carolsimone/continuo/worker/domain/telemetry"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// measured is a record with every part of its node telemetry.
func measured() attempt.Record {
	return attempt.Record{Attempt: "a-1", Intent: 7,
		Telemetry: attempt.Telemetry{JobCreatedAt: created, PodHasMachineAt: placed, PodName: "job-1-x", MachineName: "machine-1", MemoryLimitBytes: 1 << 30,
			MainContainerStartedAt: mainStarted, CodeStartedAt: mainStarted.Add(time.Second), RuntimeExitedAt: mainStarted.Add(2 * time.Second)},
		NodeTelemetry: pkgmodel.NodeTelemetry{CPUTime: new(4 * time.Second), MemoryPeakBytes: new(int64(900)),
			RuntimeStart: new(3 * time.Second), WarehouseTime: new(2 * time.Second), RuntimeWork: new(time.Second),
			QueryTotals: []pkgmodel.QueryTotals{{Kind: "INSERT", Count: 1, Time: 2 * time.Second, Rows: new(int64(1200))}},
			Queries: []pkgmodel.ListedQuery{{Position: 1, Kind: "INSERT", Table: "analytics.orders", SentAfter: 4 * time.Second, Time: 2 * time.Second,
				Rows: new(int64(1200))}}},
		ClockOffset: clock.Reading{Offset: 3 * time.Second, Known: true}, Runtime: pkgmodel.NodeRuntimeDbt}
}

// A restarted worker tells of a record what the one that sealed it told. So the
// record holds the offset of the clock as finely as the Job does, in microseconds.
func TestARecordHasTheOffsetOfTheClockInMicroseconds(t *testing.T) {
	sealing := attempt.Record{}.Measured(attempt.Telemetry{}, &telemetry.Taken{}, clock.Reading{Offset: 3*time.Second + 1499, Known: true})

	assert.Equal(t, clock.Reading{Offset: 3*time.Second + 1000, Known: true}, sealing.ClockOffset)
}

// The digest is of all the record says, its node telemetry too, so a record that
// says something else about the attempt's time is another one.
func TestTheDigestCoversTheNodeTelemetry(t *testing.T) {
	digests := map[string]string{measured().Sealed().Digest: "no change"}
	for what, change := range map[string]func(*attempt.Record){
		"when the Job was created":        func(r *attempt.Record) { r.Telemetry.JobCreatedAt = placed },
		"when the pod got its machine":    func(r *attempt.Record) { r.Telemetry.PodHasMachineAt = time.Time{} },
		"the pod":                         func(r *attempt.Record) { r.Telemetry.PodName = "job-1-y" },
		"the machine":                     func(r *attempt.Record) { r.Telemetry.MachineName = "machine-2" },
		"the memory limit":                func(r *attempt.Record) { r.Telemetry.MemoryLimitBytes = 2 << 30 },
		"when the main container started": func(r *attempt.Record) { r.Telemetry.MainContainerStartedAt = placed },
		"when the code started":           func(r *attempt.Record) { r.Telemetry.CodeStartedAt = time.Time{} },
		"when the runtime exited":         func(r *attempt.Record) { r.Telemetry.RuntimeExitedAt = placed },
		"the CPU time":                    func(r *attempt.Record) { r.NodeTelemetry.CPUTime = nil },
		"the memory peak":                 func(r *attempt.Record) { r.NodeTelemetry.MemoryPeakBytes = nil },
		"the runtime start":               func(r *attempt.Record) { r.NodeTelemetry.RuntimeStart = nil },
		"the warehouse time":              func(r *attempt.Record) { r.NodeTelemetry.WarehouseTime = new(time.Duration(0)) },
		"the runtime work":                func(r *attempt.Record) { r.NodeTelemetry.RuntimeWork = nil },
		"a total's kind":                  func(r *attempt.Record) { r.NodeTelemetry.QueryTotals[0].Kind = "MERGE" },
		"a total's count":                 func(r *attempt.Record) { r.NodeTelemetry.QueryTotals[0].Count = 2 },
		"a total's time":                  func(r *attempt.Record) { r.NodeTelemetry.QueryTotals[0].Time = 1 },
		"a total's rows":                  func(r *attempt.Record) { r.NodeTelemetry.QueryTotals[0].Rows = nil },
		"a query's position":              func(r *attempt.Record) { r.NodeTelemetry.Queries[0].Position = 2 },
		"a query's kind":                  func(r *attempt.Record) { r.NodeTelemetry.Queries[0].Kind = "MERGE" },
		"a query's table":                 func(r *attempt.Record) { r.NodeTelemetry.Queries[0].Table = "" },
		"when a query was sent":           func(r *attempt.Record) { r.NodeTelemetry.Queries[0].SentAfter = 1 },
		"a query's time":                  func(r *attempt.Record) { r.NodeTelemetry.Queries[0].Time = 1 },
		"a query's rows":                  func(r *attempt.Record) { r.NodeTelemetry.Queries[0].Rows = nil },
		"that a query came before":        func(r *attempt.Record) { r.NodeTelemetry.Queries[0].BeforeCodeStart = true },
		"that a query failed":             func(r *attempt.Record) { r.NodeTelemetry.Queries[0].Failed = true },
		"how far the clock was off":       func(r *attempt.Record) { r.ClockOffset.Offset = -1 },
		"that the clock was measured":     func(r *attempt.Record) { r.ClockOffset.Known = false },
		"the runtime of the node":         func(r *attempt.Record) { r.Runtime = "" },
	} {
		other := measured()
		change(&other)
		digest := other.Sealed().Digest
		assert.Empty(t, digests[digest], "a record that differs in %s has the digest of another one", what)
		digests[digest] = what
	}
}

// The query list has 16 KiB of the record. A longer one keeps the slowest
// queries that fit, in the order they were sent, and the totals still count
// every query. A record within its budget stays as it is.
func TestTheRecordKeepsTheSlowestQueriesThatFit(t *testing.T) {
	assert.Equal(t, measured(), measured().Bounded())

	long := measured()
	long.NodeTelemetry.Queries = nil
	for i := range int64(300) {
		took := time.Duration(i%100+1) * time.Millisecond // 1 to 100 ms, three times over
		long.NodeTelemetry.Queries = append(long.NodeTelemetry.Queries, pkgmodel.ListedQuery{Position: i + 1, Kind: "INSERT", Table: strings.Repeat("t", 200),
			SentAfter: time.Duration(i) * time.Second, Time: took, Rows: new(int64(1000))})
	}

	kept := long.Bounded().NodeTelemetry

	assert.Equal(t, long.NodeTelemetry.QueryTotals, kept.QueryTotals)
	cost, fastest := 0, time.Hour
	for i, q := range kept.Queries {
		cost, fastest = cost+attempt.QueryCost(q), min(fastest, q.Time)
		require.True(t, i == 0 || kept.Queries[i-1].Position < q.Position, "in the order they were sent")
	}
	assert.LessOrEqual(t, cost, attempt.MaxQueryListBytes)
	assert.Greater(t, cost, attempt.MaxQueryListBytes-300, "one more would not fit")
	left := map[int64]pkgmodel.ListedQuery{}
	for _, q := range long.NodeTelemetry.Queries {
		left[q.Position] = q
	}
	for _, q := range kept.Queries {
		delete(left, q.Position)
	}
	for _, q := range left {
		require.LessOrEqual(t, q.Time, fastest, "no query that was left out is slower than one that stayed")
	}
}

// dbt names no table, and 300 of its queries, the most there can be, fit the
// budget whole in an attempt that runs for more than an hour.
func TestAListOf300QueriesOfDbtFits(t *testing.T) {
	r := measured()
	r.NodeTelemetry.Queries = nil
	for i := range int64(300) {
		r.NodeTelemetry.Queries = append(r.NodeTelemetry.Queries, pkgmodel.ListedQuery{Position: i + 1, Kind: "TRUNCATE",
			SentAfter: time.Hour + time.Duration(i)*time.Second, Time: 12345678 * time.Microsecond, Rows: new(int64(123456789))})
	}

	assert.Len(t, r.Bounded().NodeTelemetry.Queries, 300)
}

// What an attempt without a last send keeps of its node telemetry depends on how
// its main container ended. One that SIGKILL ended, or that nobody saw end since
// its machine was lost, was killed at once: the telemetry process could send
// nothing more. One that ended any other way gave it the time to.
func TestAMainContainerKilledAtOnce(t *testing.T) {
	main := func(terminated bool, exitCode int32) []attempt.ContainerEnd {
		return []attempt.ContainerEnd{{Name: "setup", Init: true, Terminated: true}, {Name: "dbt-job", StartedAt: &mainStarted, Terminated: terminated, ExitCode: exitCode}}
	}
	for name, c := range map[string]struct {
		ends []attempt.ContainerEnd
		want bool
	}{
		"killed for its memory":   {main(true, 137), true},
		"its machine was lost":    {main(false, 0), true},
		"nobody saw it end":       {nil, true},
		"it succeeded":            {main(true, 0), false},
		"it failed":               {main(true, 1), false},
		"it was asked to stop":    {main(true, 143), false},
		"an init step was killed": {append([]attempt.ContainerEnd{{Name: "stage-in", Init: true, Terminated: true, ExitCode: 137}}, main(true, 0)...), false},
	} {
		assert.Equal(t, c.want, attempt.Record{Containers: c.ends}.KilledAtOnce(), name)
	}
}

// A query's cost counts each character of its table as it is written in JSON.
func TestAQueryCostsWhatItsTextTakes(t *testing.T) {
	plain := pkgmodel.ListedQuery{Position: 1, Kind: "SHOW"}
	odd := plain
	odd.Table = "\"\x01"

	assert.Equal(t, 8, attempt.QueryCost(odd)-attempt.QueryCost(plain), fmt.Sprintf("%q", odd.Table))
}

// Node telemetry export names the spans of the runtime after the program that ran
// the node.
func TestARecordNamesTheRuntimeItsPodTold(t *testing.T) {
	var taken telemetry.Taken
	require.True(t, taken.Take("job-1-x", telemetry.Request{Kind: telemetry.KindTraces, Runtime: &telemetry.Runtime{Program: pkgmodel.NodeRuntimePython, LastSend: true}}))

	assert.Equal(t, pkgmodel.NodeRuntimePython, attempt.Record{}.Measured(attempt.Telemetry{}, &taken, clock.Reading{}).Runtime)
	assert.Empty(t, attempt.Record{}.Measured(attempt.Telemetry{}, &telemetry.Taken{}, clock.Reading{}).Runtime, "a pod that told nothing")
}
