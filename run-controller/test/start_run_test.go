package test

import (
	"context"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	runv1 "github.com/carolsimone/continuo/run-controller/proto/run/v1"
)

// A manual run names a schedule run-controller knows: a model of the tenant's live release
// carries the name, or the name has a cron. A name with neither is NotFound
// and stores nothing, while a name a model carries starts with no cron and
// nothing else to say it exists.
func TestStartRun_ANameNoModelHasIsNotFound(t *testing.T) {
	needServer(t)
	ctx := context.Background()
	known := "start-known-" + uuid.NewString()[:8]
	unknown := "start-unknown-" + uuid.NewString()[:8]
	promoteSchedules(t, runControllerDB, known)
	requestID := uuid.NewString()

	_, err := runClient.StartRun(ctx, &runv1.StartRunRequest{RequestId: requestID, ScheduleName: unknown})
	require.Equal(t, codes.NotFound, status.Code(err), "%v", err)
	assert.Zero(t, commandRecords(t, requestID), "a refused call stores no record")
	assert.Zero(t, countOf(t, runControllerDB, `SELECT count(*) FROM runs WHERE schedule_name = $1`, unknown))

	runID := startRun(t, known)
	t.Cleanup(func() { finishRun(t, runID) })
	assert.Equal(t, "running", runStatusOf(t, runID), "a name a model of the live release carries starts")
	assert.Zero(t, scheduleRowsOf(t, known), "with no cron")
}

// A name whose cron outlived its models (a later release dropped every model
// carrying it) is a schedule run-controller knows with nothing to run: a manual run of it
// is refused as an empty selection, creates no run and stores no record.
func TestStartRun_ANameWithACronButNoModelsIsAnEmptySelection(t *testing.T) {
	needServer(t)
	ctx := context.Background()
	name := newScheduleName(t, "start-cron-only")
	promoteSchedules(t, runControllerDB, name)
	upsertYearly(t, "alice@example.com", name, 0, true)
	promoteSchedules(t, runControllerDB, "start-elsewhere-"+uuid.NewString()[:8])
	requestID := uuid.NewString()

	_, err := runClient.StartRun(ctx, &runv1.StartRunRequest{RequestId: requestID, ScheduleName: name})
	require.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
	assert.Contains(t, status.Convert(err).Message(), "the selection is empty")
	assert.Zero(t, commandRecords(t, requestID), "a refused call stores no record")
	assert.Zero(t, countOf(t, runControllerDB, `SELECT count(*) FROM runs WHERE schedule_name = $1`, name))
	assert.Equal(t, 1, scheduleRowsOf(t, name), "the cron stays")
}

// A schedule name may be up to 50 characters long, the longest a run carries.
// A manual run of a longer name is InvalidArgument with the run's own message,
// whether or not a model of the live release carries the name, and creates
// no run and stores no record; a name of 50 characters starts.
func TestStartRun_ANameLongerThanARunCarriesIsInvalidArgument(t *testing.T) {
	needServer(t)
	ctx := context.Background()
	prefix := "start-long-" + uuid.NewString()[:8] + "-"
	fifty := prefix + strings.Repeat("f", 50-len(prefix))
	carried := prefix + strings.Repeat("c", 51-len(prefix))
	uncarried := prefix + strings.Repeat("u", 51-len(prefix))
	require.Len(t, fifty, 50)
	require.Len(t, carried, 51)
	promoteRelease(t, runControllerDB,
		scheduledNode("mart", "long_fifty_"+uuid.NewString()[:8], "dbt-model", fifty),
		scheduledNode("mart", "long_carried_"+uuid.NewString()[:8], "dbt-model", carried))

	for _, name := range []string{carried, uncarried} {
		requestID := uuid.NewString()
		_, err := runClient.StartRun(ctx, &runv1.StartRunRequest{RequestId: requestID, ScheduleName: name})
		require.Equal(t, codes.InvalidArgument, status.Code(err), "%v", err)
		assert.Equal(t, "schedule_name must be at most 50 characters long, not 51", status.Convert(err).Message())
		assert.Zero(t, commandRecords(t, requestID), "a refused call stores no record")
		assert.Zero(t, countOf(t, runControllerDB, `SELECT count(*) FROM runs WHERE schedule_name = $1`, name), "and creates no run")
	}

	runID := startRun(t, fifty)
	t.Cleanup(func() { finishRun(t, runID) })
	assert.Equal(t, "running", runStatusOf(t, runID), "a name of 50 characters starts")
}

// A schedule whose stored cron no longer parses is still a schedule run-controller
// knows: a manual run of it with no models is the empty selection, not NotFound.
func TestStartRun_ANameWhoseStoredCronNoLongerParsesIsKnown(t *testing.T) {
	needServer(t)
	ctx := context.Background()
	name := newScheduleName(t, "start-bad-cron")
	insertUnparsableRow(t, name, 1)
	promoteSchedules(t, runControllerDB, "start-elsewhere-"+uuid.NewString()[:8])

	_, err := runClient.StartRun(ctx, &runv1.StartRunRequest{RequestId: uuid.NewString(), ScheduleName: name})
	require.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
	assert.Contains(t, status.Convert(err).Message(), "the selection is empty")
}

// A single-node run carries a made-up schedule name that no model of the live
// release and no cron carries. It does not start through StartRun, so it does
// not depend on its name being known: the run and its rerun start, while
// StartRun of its name stays NotFound. (A promote-seed run's made-up name is
// the seed reconcile's, which TestSeedReconcile starts in tenants with no
// schedules.)
func TestStartRun_TheMadeUpNameOfASingleNodeRunNeedsNoModelOrCron(t *testing.T) {
	needServer(t)
	ctx := context.Background()
	table := "made_up_" + uuid.NewString()[:8]
	promoteRelease(t, runControllerDB, scheduledNode("mart", table, "dbt-model", ""))

	single, err := runClient.StartSingleNodeRun(ctx, &runv1.StartSingleNodeRunRequest{
		RequestId: uuid.NewString(), ProjectName: "service-1", SchemaName: "mart", TableName: table, MetadataSource: "latest",
	})
	require.NoError(t, err, "a single-node run starts under its made-up name")
	assert.Zero(t, scheduleRowsOf(t, single.GetScheduleName()))
	_, err = runControllerDB.Exec(`UPDATE tasks SET status = 'failed', attempt = 2 WHERE run_id = $1`, single.GetRunId())
	require.NoError(t, err)
	finishRun(t, single.GetRunId())

	rerun, err := runClient.StartRerun(ctx, &runv1.StartRerunRequest{RequestId: uuid.NewString(), SourceRunId: single.GetRunId()})
	require.NoError(t, err, "a rerun of it starts under the same name")
	t.Cleanup(func() { finishRun(t, rerun.GetRunId()) })
	assert.Equal(t, single.GetScheduleName(), rerun.GetScheduleName())

	_, err = runClient.StartRun(ctx, &runv1.StartRunRequest{RequestId: uuid.NewString(), ScheduleName: single.GetScheduleName()})
	require.Equal(t, codes.NotFound, status.Code(err), "%v", err)
}
