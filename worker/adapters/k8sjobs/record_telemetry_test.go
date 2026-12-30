package k8sjobs_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/clock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

const exitNote = "continuo-worker/exit"

// sealedOnAJob seals rec on a Job. It returns the note the Job has then, and the
// record a restarted worker reads from it.
func sealedOnAJob(t *testing.T, rec attempt.Record) (string, attempt.Record) {
	t.Helper()
	ctx := context.Background()
	jobs, kube := newJobs(t, &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "job-1", Namespace: "continuo-jobs", Labels: map[string]string{recipe.WorkerLabel: "worker"}}})
	require.NoError(t, jobs.Seal(ctx, "job-1", rec))
	job, err := kube.BatchV1().Jobs("continuo-jobs").Get(ctx, "job-1", metav1.GetOptions{})
	require.NoError(t, err)
	held, err := jobs.List(ctx)
	require.NoError(t, err)
	require.Len(t, held, 1)
	require.NotNil(t, held[0].Sealed)
	return job.Annotations[exitNote], *held[0].Sealed
}

// measured is an exit record with every part of its node telemetry.
func measured() attempt.Record {
	started := time.Date(2026, 12, 25, 8, 0, 40, 123_456_789, time.UTC)
	return attempt.Record{Attempt: "a-1", Intent: 7, Ending: pkgmodel.WorkerEndingNone, JobSucceeded: true,
		Telemetry: attempt.Telemetry{JobCreatedAt: started.Add(-4 * time.Second), PodHasMachineAt: started.Add(-3 * time.Second), PodName: "job-1-x",
			MachineName: "machine-1", MemoryLimitBytes: 1 << 30, MainContainerStartedAt: started, CodeStartedAt: started.Add(time.Second), RuntimeExitedAt: started.Add(9 * time.Second)},
		NodeTelemetry: pkgmodel.NodeTelemetry{CPUTime: new(4 * time.Second), MemoryPeakBytes: new(int64(26406912)),
			RuntimeStart: new(1250 * time.Millisecond), WarehouseTime: new(6 * time.Second), RuntimeWork: new(1750 * time.Millisecond),
			QueryTotals: []pkgmodel.QueryTotals{{Kind: "INSERT", Count: 1, Time: 5 * time.Second, Rows: new(int64(1200))}, {Kind: "SHOW", Count: 2, Time: time.Second}},
			Queries: []pkgmodel.ListedQuery{
				{Position: 1, Kind: "SHOW", SentAfter: 500 * time.Millisecond, Time: 250 * time.Millisecond, BeforeCodeStart: true},
				{Position: 2, Kind: "SHOW", Table: "\"odd\" <schema>.t\u00e4ble\x00", SentAfter: time.Second, Time: 750 * time.Millisecond, Rows: new(int64(0)), Failed: true},
				{Position: 3, Kind: "INSERT", Table: "analytics.orders", SentAfter: 2 * time.Second, Time: 5 * time.Second, Rows: new(int64(1200)), Failed: true, BeforeCodeStart: true},
			}},
		ClockOffset: clock.Reading{Offset: -1234567 * time.Microsecond, Known: true}, Runtime: pkgmodel.NodeRuntimePython}.Sealed()
}

// What the worker seals on the Job is what it reads back after a restart: it
// has kept nothing else of the attempt.
func TestTheNodeTelemetryOfASealedRecordSurvivesARestart(t *testing.T) {
	missing := measured()
	missing.NodeTelemetry = pkgmodel.NodeTelemetry{MemoryPeakBytes: new(int64(0))}
	missing.Telemetry = attempt.Telemetry{JobCreatedAt: missing.Telemetry.JobCreatedAt}
	missing.ClockOffset, missing.Runtime = clock.Reading{Known: true}, ""
	noQueries := measured()
	noQueries.NodeTelemetry.QueryTotals, noQueries.NodeTelemetry.Queries = nil, nil
	for name, rec := range map[string]attempt.Record{
		"everything is known": measured(), "almost all of it is missing": missing.Sealed(), "the node sent no query": noQueries.Sealed(),
		"there is none": attempt.Record{Attempt: "a-1", Intent: 7, Ending: pkgmodel.WorkerEndingNone}.Sealed(),
	} {
		t.Run(name, func(t *testing.T) {
			_, read := sealedOnAJob(t, rec)

			assert.Equal(t, rec, read)
			assert.Equal(t, rec.Digest, read.Sealed().Digest)
		})
	}
}

// The budget of the query list is counted by attempt.QueryCost, so a query takes
// no more bytes on the Job than that, whatever is in it.
func TestAQueryTakesNoMoreBytesOnTheJobThanItCosts(t *testing.T) {
	without := measured()
	without.NodeTelemetry.Queries = without.NodeTelemetry.Queries[:1]
	before, _ := sealedOnAJob(t, without)
	for name, q := range map[string]pkgmodel.ListedQuery{
		"a plain one":              {Position: 300, Kind: "SELECT", SentAfter: 1234567 * time.Microsecond, Time: 7654321 * time.Microsecond},
		"one with every value":     measured().NodeTelemetry.Queries[2],
		"a table to escape":        {Position: 2, Kind: "SHOW", Table: "<a> & 'b' \"c\" \\ \u2028 \xff \x01 \n"},
		"the longest table":        {Position: 2, Kind: "TRUNCATE", Table: strings.Repeat("\x00", 1<<10), Rows: new(int64(1 << 62))},
		"one with neither of them": {},
	} {
		t.Run(name, func(t *testing.T) {
			with := without
			with.NodeTelemetry.Queries = append(with.NodeTelemetry.Queries[:1:1], q)

			after, _ := sealedOnAJob(t, with)

			assert.LessOrEqual(t, len(after)-len(before), attempt.QueryCost(q))
			assert.Greater(t, len(after)-len(before), attempt.QueryCost(q)/2, "the cost is close to what it takes")
		})
	}
}

// The node telemetry never costs an attempt its outcome. A part that cannot be
// read, such as one that another version of the worker wrote, is left out, and
// the rest of the record stays.
func TestATelemetryPartThatCannotBeReadCostsTheRecordNothingElse(t *testing.T) {
	note, _ := sealedOnAJob(t, measured())
	var parts map[string]json.RawMessage
	require.NoError(t, json.Unmarshal([]byte(note), &parts))
	require.Contains(t, parts, "telemetry")
	want := measured()
	want.Telemetry, want.NodeTelemetry, want.ClockOffset, want.Runtime = attempt.Telemetry{}, pkgmodel.NodeTelemetry{}, clock.Reading{}, ""
	for name, broken := range map[string]string{
		"no object":                  `"none"`,
		"a time that is none":        `{"code_started_at": "yesterday"}`,
		"a number that is a text":    `{"cpu_time_us": "4"}`,
		"a query that is no list":    `{"queries": [{"position": 1}]}`,
		"a query with too few parts": `{"queries": [[1, "SELECT"]]}`,
		"a query with too many":      `{"queries": [[1, "SELECT", "", 1, 1, null, 0, "more"]]}`,
		"a query with a wrong part":  `{"queries": [["first", "SELECT", "", 1, 1, null, 0]]}`,
		"totals with too few parts":  `{"query_totals": [["SELECT", 1]]}`,
	} {
		t.Run(name, func(t *testing.T) {
			parts["telemetry"] = json.RawMessage(broken)
			changed, err := json.Marshal(parts)
			require.NoError(t, err)
			patch, err := json.Marshal(map[string]any{"metadata": map[string]any{"annotations": map[string]string{exitNote: string(changed)}}})
			require.NoError(t, err)
			ctx := context.Background()
			jobs, kube := newJobs(t, &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "job-1", Namespace: "continuo-jobs", Labels: map[string]string{recipe.WorkerLabel: "worker"}}})
			_, err = kube.BatchV1().Jobs("continuo-jobs").Patch(ctx, "job-1", types.MergePatchType, patch, metav1.PatchOptions{})
			require.NoError(t, err)

			held, err := jobs.List(ctx)

			require.NoError(t, err)
			require.Len(t, held, 1)
			require.NotNil(t, held[0].Sealed)
			assert.Equal(t, want, *held[0].Sealed)
		})
	}
}
