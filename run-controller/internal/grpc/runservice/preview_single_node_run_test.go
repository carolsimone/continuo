package runservice_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/pkg/warehouse"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/runplan"
	"github.com/carolsimone/continuo/run-controller/domain/topology"
	"github.com/carolsimone/continuo/run-controller/internal/grpc/runservice"
	runv1 "github.com/carolsimone/continuo/run-controller/proto/run/v1"
	svchandlers "github.com/carolsimone/continuo/run-controller/service/handlers"
	"github.com/carolsimone/continuo/run-controller/service/runstart"
)

// fakeSingleNodePreviews answers every preview with sel and err, and records
// the inputs it was given.
type fakeSingleNodePreviews struct {
	sel    runstart.Selection
	err    error
	inputs []svchandlers.StartSingleNodeRunInput
}

func (f *fakeSingleNodePreviews) Preview(_ context.Context, in svchandlers.StartSingleNodeRunInput) (runstart.Selection, error) {
	f.inputs = append(f.inputs, in)
	return f.sel, f.err
}

// newPreviewServer builds the RunService server whose single-node previews
// previews answers and whose commands cmds answers (none when nil).
func newPreviewServer(previews *fakeSingleNodePreviews, cmds *fakeCommands) *runservice.Server {
	if cmds == nil {
		cmds = &fakeCommands{}
	}
	reads := readsOf(newStore())
	reads.Rebases = cmds
	reads.SingleNodeRuns = previews
	return runservice.NewServer(reads, cmds, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
}

// seedFullRefresh is the selection of an operator's full refresh of the seed
// analytics.seed_table_1 whose +full_refresh: false it overrides on a
// schema_bound warehouse: the seed's task, the rebuild of the view below it,
// and the table analytics.orders_daily below the seed, which refreshes on its
// own schedule.
func seedFullRefresh() runstart.Selection {
	const seed topology.NodeKey = "analytics.seed_table_1"
	node := func(table, nodeType, materialized string) topology.Node {
		return topology.Node{
			Key: topology.KeyOf("analytics", table), ProjectName: "project-1", SchemaName: "analytics", TableName: table,
			NodeType: nodeType, Materialized: materialized, ScheduleName: "daily",
		}
	}
	runOp := model.OperationRun
	check := &seedreload.DependentsCheck{Mode: seedreload.CheckMode, Family: warehouse.SchemaBound, Relation: "analytics.seed_table_1"}
	return runstart.Selection{
		Stamp: run.ReleaseStamp{ReleaseID: "rel-9", PromotionSeq: 9},
		Graph: topology.NewGraph([]topology.Node{
			node("seed_table_1", "dbt-seed", "seed"), node("v_seed_summary", "dbt-model", "view"),
			node("orders_daily", "dbt-model", "table"),
		}, []topology.Edge{{Upstream: seed, Downstream: "analytics.v_seed_summary"}, {Upstream: seed, Downstream: "analytics.orders_daily"}}),
		Plan: runplan.Plan{
			Tasks: []runplan.PlannedTask{
				{Key: seed, Operation: &runOp, OverridesFullRefreshSetting: true, DependentsCheck: check,
					Reason: "full refresh requested by an operator; +full_refresh: false is overridden for this run, so the table is dropped and created again"},
				{Key: "analytics.v_seed_summary", Operation: &runOp, RebuildOf: seed, Reason: "rebuild: dropped by the load of analytics.seed_table_1"},
			},
			Ready: []topology.NodeKey{seed},
		},
		SeedReloads: []runplan.SeedReload{{Seed: seed, Plan: seedreload.Plan{
			Family:            warehouse.SchemaBound,
			RefreshOnSchedule: []seedreload.Boundary{{Key: "analytics.orders_daily", Materialized: "table", Schedule: "daily"}},
		}}},
	}
}

// A preview parses the request as StartSingleNodeRun does, previews it for
// the request's tenant and answers with each task as the run would store it,
// the nodes left to their own schedule and how the warehouse treats the
// dropped table's views.
func TestPreviewSingleNodeRun_AnswersWithThePlan(t *testing.T) {
	previews := &fakeSingleNodePreviews{sel: seedFullRefresh()}
	srv := newPreviewServer(previews, nil)
	src := uuid.New()

	got, err := srv.PreviewSingleNodeRun(ctxOf(tenantB), &runv1.PreviewSingleNodeRunRequest{
		ProjectName: "project-1", SchemaName: "analytics", TableName: "seed_table_1",
		MetadataSource: "release_of_run", SourceRunId: src.String(), Operation: "full_refresh",
		AcknowledgedDependents: []string{" Ext.Finance_Report ", "ext.finance_report"},
	})

	require.NoError(t, err)
	require.Len(t, previews.inputs, 1)
	assert.Equal(t, svchandlers.StartSingleNodeRunInput{
		TenantID: tenantB, Target: run.NodeID{ProjectName: "project-1", SchemaName: "analytics", TableName: "seed_table_1"},
		MetadataSource: run.MetadataSourceReleaseOfRun, SourceRunID: &src, Operation: model.OperationFullRefresh,
		AcknowledgedDependents: []string{"ext.finance_report"}, Initiator: previews.inputs[0].Initiator,
	}, previews.inputs[0])
	assert.Equal(t, "rel-9", got.GetReleaseId())
	assert.Equal(t, int64(9), got.GetPromotionSeq())
	assert.Equal(t, "full_refresh", got.GetOperation())
	assert.Equal(t, "schema_bound", got.GetDropSemantics())
	assert.True(t, got.GetDropsSeedTableFirst(), "a schema_bound load drops the seed's table")
	assert.Nil(t, got.GetRefusal())
	require.Len(t, got.GetTasks(), 2)
	assert.Equal(t, &runv1.PlannedTask{
		ProjectName: "project-1", SchemaName: "analytics", TableName: "seed_table_1", NodeType: "dbt-seed",
		Operation: "run", OverridesFullRefreshSetting: true, DependentsCheckMode: "check",
		PlanReason: "full refresh requested by an operator; +full_refresh: false is overridden for this run, so the table is dropped and created again",
	}, got.GetTasks()[0])
	assert.Equal(t, &runv1.PlannedTask{
		ProjectName: "project-1", SchemaName: "analytics", TableName: "v_seed_summary", NodeType: "dbt-model",
		Operation: "run", RebuildSeedKey: "analytics.seed_table_1", PlanReason: "rebuild: dropped by the load of analytics.seed_table_1",
	}, got.GetTasks()[1])
	assert.Equal(t, []*runv1.ScheduledNode{{NodeKey: "analytics.orders_daily", ScheduleName: "daily", Materialized: "table"}},
		got.GetRefreshOnSchedule())
}

// The preview says whether the seed's load drops its table before it creates
// it again, which a late_binding family alone does not tell: DuckDB's views
// bind late too, and its load drops the table, while Trino's seed load macro
// replaces it in one commit. A run-controller older than the field never sets
// it, which a reader takes as the rule before it: a late_binding load replaces
// the table.
func TestPreviewSingleNodeRun_SaysWhetherTheSeedsTableIsDropped(t *testing.T) {
	for _, c := range []struct {
		engine  string
		macro   bool
		dropped bool
	}{
		{"trino", true, false},
		{"duckdb", false, true},
	} {
		t.Run(c.engine, func(t *testing.T) {
			sel := seedFullRefresh()
			sel.Plan.Tasks[0].DependentsCheck = &seedreload.DependentsCheck{Mode: seedreload.CheckMode, Family: warehouse.LateBinding, Relation: "analytics.seed_table_1"}
			sel.SeedReloads[0].Plan.Family = warehouse.LateBinding
			sel.SeedReloads[0].Plan.SeedLoadMacro = c.macro
			srv := newPreviewServer(&fakeSingleNodePreviews{sel: sel}, nil)

			got, err := srv.PreviewSingleNodeRun(ctxOf(tenantA), &runv1.PreviewSingleNodeRunRequest{
				ProjectName: "project-1", SchemaName: "analytics", TableName: "seed_table_1", MetadataSource: "latest", Operation: "full_refresh",
			})

			require.NoError(t, err)
			assert.Equal(t, "late_binding", got.GetDropSemantics())
			assert.Equal(t, c.dropped, got.GetDropsSeedTableFirst())
		})
	}
}

// A task that keeps the run's operation is answered with the run's
// operation: a model's full refresh is one full_refresh task, and drops no
// seed table.
func TestPreviewSingleNodeRun_ATaskWithoutItsOwnOperationHasTheRuns(t *testing.T) {
	orders := topology.Node{Key: "mart.orders", ProjectName: "project-1", SchemaName: "mart", TableName: "orders", NodeType: "dbt-model"}
	previews := &fakeSingleNodePreviews{sel: runstart.Selection{
		Stamp: run.ReleaseStamp{ReleaseID: "rel-9", PromotionSeq: 9},
		Graph: topology.NewGraph([]topology.Node{orders}, nil),
		Plan:  runplan.Plan{Tasks: []runplan.PlannedTask{{Key: "mart.orders"}}, Ready: []topology.NodeKey{"mart.orders"}},
	}}
	srv := newPreviewServer(previews, nil)

	got, err := srv.PreviewSingleNodeRun(ctxOf(tenantA), &runv1.PreviewSingleNodeRunRequest{
		ProjectName: "project-1", SchemaName: "mart", TableName: "orders", MetadataSource: "latest", Operation: "full_refresh",
	})

	require.NoError(t, err)
	require.Len(t, got.GetTasks(), 1)
	assert.Equal(t, "full_refresh", got.GetTasks()[0].GetOperation())
	assert.Empty(t, got.GetDropSemantics())
	assert.False(t, got.GetDropsSeedTableFirst(), "no task creates a table again")
	assert.Empty(t, got.GetRefreshOnSchedule())
}

// A request the start would refuse once it plans is answered with that
// refusal, the same code and message StartSingleNodeRun answers, and no task.
func TestPreviewSingleNodeRun_ARefusalOfTheRunIsInTheResponse(t *testing.T) {
	for name, refusal := range map[string]error{
		"not found":           fmt.Errorf("%w: no release is live", runplan.ErrTargetNotFound),
		"invalid argument":    runplan.ErrAcknowledgementNotAllowed,
		"failed precondition": svchandlers.ErrSourceRunNotTerminal,
	} {
		t.Run(name, func(t *testing.T) {
			previews := &fakeSingleNodePreviews{sel: runstart.Selection{Stamp: run.ReleaseStamp{ReleaseID: "rel-9", PromotionSeq: 9}}, err: refusal}
			cmds := &fakeCommands{err: refusal}
			srv := newPreviewServer(previews, cmds)
			ctx := ctxOf(tenantA)

			got, err := srv.PreviewSingleNodeRun(ctx, &runv1.PreviewSingleNodeRunRequest{
				ProjectName: "project-1", SchemaName: "mart", TableName: "orders", MetadataSource: "latest", Operation: "full_refresh",
			})
			_, startErr := srv.StartSingleNodeRun(ctx, &runv1.StartSingleNodeRunRequest{
				RequestId: uuid.NewString(), ProjectName: "project-1", SchemaName: "mart", TableName: "orders", MetadataSource: "latest", Operation: "full_refresh",
			})

			require.NoError(t, err)
			want := status.Convert(startErr)
			require.NotNil(t, got.GetRefusal())
			assert.Equal(t, strings.ReplaceAll(strings.ToUpper(name), " ", "_"), got.GetRefusal().GetCode(), "the canonical gRPC code name")
			assert.Equal(t, name, map[codes.Code]string{codes.NotFound: "not found", codes.InvalidArgument: "invalid argument",
				codes.FailedPrecondition: "failed precondition"}[want.Code()], "the code the start answers")
			assert.Equal(t, want.Message(), got.GetRefusal().GetMessage())
			assert.Empty(t, got.GetTasks())
			assert.Equal(t, "rel-9", got.GetReleaseId())
		})
	}
}

// A malformed request is refused as StartSingleNodeRun refuses it, before
// any preview; a failure that is no refusal is Internal.
func TestPreviewSingleNodeRun_ErrorsThatAreNoRefusal(t *testing.T) {
	previews := &fakeSingleNodePreviews{}
	srv := newPreviewServer(previews, nil)
	ctx := ctxOf(tenantA)
	for name, req := range map[string]*runv1.PreviewSingleNodeRunRequest{
		"no table":                   {ProjectName: "p", SchemaName: "s", MetadataSource: "latest"},
		"unknown metadata source":    {ProjectName: "p", SchemaName: "s", TableName: "t", MetadataSource: "newest"},
		"release_of_run without run": {ProjectName: "p", SchemaName: "s", TableName: "t", MetadataSource: "release_of_run"},
		"latest with a run":          {ProjectName: "p", SchemaName: "s", TableName: "t", MetadataSource: "latest", SourceRunId: uuid.NewString()},
		"unknown operation":          {ProjectName: "p", SchemaName: "s", TableName: "t", MetadataSource: "latest", Operation: "drop"},
	} {
		_, err := srv.PreviewSingleNodeRun(ctx, req)
		assert.Equal(t, codes.InvalidArgument, status.Code(err), name)
	}
	assert.Empty(t, previews.inputs)

	previews.err = errors.New("connection reset")
	_, err := srv.PreviewSingleNodeRun(ctx, &runv1.PreviewSingleNodeRunRequest{
		ProjectName: "p", SchemaName: "s", TableName: "t", MetadataSource: "latest",
	})
	assert.Equal(t, codes.Internal, status.Code(err))

	_, err = srv.PreviewSingleNodeRun(context.Background(), &runv1.PreviewSingleNodeRunRequest{
		ProjectName: "p", SchemaName: "s", TableName: "t", MetadataSource: "latest",
	})
	assert.Equal(t, codes.Internal, status.Code(err), "a request without a tenant")
}

// A preview whose caller went away, or ran out of time, while it read ends
// with its context's code, not as a failure of run-controller.
func TestPreviewSingleNodeRun_ACallerThatWentAwayIsNoInternalError(t *testing.T) {
	req := &runv1.PreviewSingleNodeRunRequest{ProjectName: "p", SchemaName: "s", TableName: "t", MetadataSource: "latest"}

	cancelled, cancel := context.WithCancel(ctxOf(tenantA))
	cancel()
	srv := newPreviewServer(&fakeSingleNodePreviews{err: fmt.Errorf("read the live release: %w", context.Canceled)}, nil)
	_, err := srv.PreviewSingleNodeRun(cancelled, req)
	assert.Equal(t, codes.Canceled, status.Code(err))

	expired, stop := context.WithTimeout(ctxOf(tenantA), 0)
	defer stop()
	srv = newPreviewServer(&fakeSingleNodePreviews{err: fmt.Errorf("lock the topology: %w", context.DeadlineExceeded)}, nil)
	_, err = srv.PreviewSingleNodeRun(expired, req)
	assert.Equal(t, codes.DeadlineExceeded, status.Code(err))
}
