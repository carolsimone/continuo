package stages_test

import (
	"encoding/json"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/stages"
)

// The worker's node telemetry export tells a tenant's own tools the stages of an
// attempt, worked out in the worker (worker/domain/telemetryexport). Both read the
// attempts of this file, so a tenant's tools and continuo's own pages say the same.
func TestOf_TheExportOfTheWorkerTellsTheSameStages(t *testing.T) {
	raw, err := os.ReadFile("../../../pkg/nodetelemetry/testdata/attempt_stages.json")
	require.NoError(t, err)
	var cases []struct {
		Name          string `json:"name"`
		First         bool   `json:"first"`
		Failed        bool   `json:"failed"`
		TaskReady     *int   `json:"task_ready_ms"`
		Dispatched    *int   `json:"dispatched_ms"`
		JobCreated    *int   `json:"job_created_ms"`
		HasMachine    *int   `json:"pod_has_machine_ms"`
		MainStarted   *int   `json:"main_container_started_ms"`
		CodeStarted   *int   `json:"code_started_ms"`
		Exited        *int   `json:"runtime_exited_ms"`
		PodStarted    *int   `json:"container_started_ms"`
		PodFinished   *int   `json:"container_finished_ms"`
		RuntimeStart  *int   `json:"runtime_start_ms"`
		WarehouseTime *int   `json:"warehouse_time_ms"`
		RuntimeWork   *int   `json:"runtime_work_ms"`
		Ended         int    `json:"ended_ms"`

		Stages map[model.AttemptStage]int64 `json:"stages"`
	}
	require.NoError(t, json.Unmarshal(raw, &cases))
	require.NotEmpty(t, cases)
	moment := optional(at)
	split := optional(length)
	for _, c := range cases {
		t.Run(c.Name, func(t *testing.T) {
			m := stages.Moments{
				First: c.First, DispatchedAt: moment(c.Dispatched), StartedAt: moment(c.PodStarted), FinishedAt: moment(c.PodFinished),
				Status: run.AttemptSucceeded, EndRecordedAt: at(c.Ended),
				Telemetry: &run.AttemptTelemetry{
					TaskReadyAt: moment(c.TaskReady), JobCreatedAt: moment(c.JobCreated), PodHasMachineAt: moment(c.HasMachine),
					MainContainerStartedAt: moment(c.MainStarted), CodeStartedAt: moment(c.CodeStarted), RuntimeExitedAt: moment(c.Exited),
					Measured: model.NodeTelemetry{
						RuntimeStart: split(c.RuntimeStart), WarehouseTime: split(c.WarehouseTime), RuntimeWork: split(c.RuntimeWork),
					},
				},
			}
			if c.Failed {
				m.Status, m.FailureReason = run.AttemptFailed, model.FailureReasonExitCode
			}

			list, _ := stages.Of(m, *at(60000))

			got := map[model.AttemptStage]int64{}
			for _, s := range list {
				assert.Equal(t, model.AttemptStageStateEnded, s.State, "the stage %s", s.Name)
				got[s.Name] = s.Length.Milliseconds()
			}
			assert.Equal(t, c.Stages, got)
		})
	}
}

// optional is of for a number of milliseconds that can be missing.
func optional[T any](of func(ms int) *T) func(ms *int) *T {
	return func(ms *int) *T {
		if ms == nil {
			return nil
		}
		return of(*ms)
	}
}
