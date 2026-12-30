package run

import (
	"context"
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/carolsimone/continuo/cli/internal/config"
	"github.com/carolsimone/continuo/cli/internal/output"
	"github.com/carolsimone/continuo/cli/internal/runview"
	runv1 "github.com/carolsimone/continuo/cli/proto/run/v1"
	"github.com/spf13/cobra"
)

// attemptsPageSize is the page size of the one page `run attempts` reads; it
// is the largest the server serves.
const attemptsPageSize = runview.PageSize

type attemptEntry struct {
	TaskID           string          `json:"task_id"`
	ProjectName      string          `json:"project_name,omitempty"`
	Attempt          int32           `json:"attempt"`
	JobName          string          `json:"job_name"`
	Status           string          `json:"status"`
	FailureClass     string          `json:"failure_class,omitempty"`
	FailureReason    string          `json:"failure_reason,omitempty"`
	ExitCode         int32           `json:"exit_code"`
	DispatchedAt     string          `json:"dispatched_at,omitempty"`
	QueuedAt         string          `json:"queued_at,omitempty"`
	StartedAt        string          `json:"started_at,omitempty"`
	FinishedAt       string          `json:"finished_at,omitempty"`
	ExecutionSeconds float64         `json:"execution_seconds"`
	Telemetry        *telemetryEntry `json:"telemetry,omitempty"`
	ErrorMessage     string          `json:"error_message,omitempty"`
	LogS3Key         string          `json:"log_s3_key,omitempty"`
	RunResultsURI    string          `json:"run_results_uri,omitempty"`
}

// statusSucceeded is the status of an attempt that succeeded, as the server names it.
const statusSucceeded = "succeeded"

// goesOn tells an attempt that has not ended.
func (a attemptEntry) goesOn() bool {
	return a.Status == "dispatched" || a.Status == "queued" || a.Status == "running"
}

type attemptsPayload struct {
	Attempts    []attemptEntry `json:"attempts"`
	MemoryNotes []noteEntry    `json:"memory_notes,omitempty"`
	TotalCount  int32          `json:"total_count"`
}

// NewAttemptsCommand builds `continuo run attempts <run-id> [task-id]`.
func NewAttemptsCommand(factory RunClientFactory, cfg *config.Config, stdout, stderr io.Writer) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "attempts <run-id> [task-id]",
		Short: "List the attempts of a run's tasks, or of one task",
		Long: `List the attempts of a run's tasks, or of one task.

Use when the user asks why a task failed, how often it was retried, how long an
attempt took and where that time went (waiting for continuo, waiting for
Kubernetes, starting dbt or Python, waiting for the warehouse, or working), how much
CPU time and memory it used, how close it came to its memory limit, how much memory a
node needs after a memory kill, or where its logs and results are. "run show" gives each task's latest failure; this lists every attempt
with its timings and error, and "run queries" lists the queries of one attempt.

Arguments:
  <run-id>   The UUID of the run.
  [task-id]  Optional. The UUID of one task of the run (the task_id of "run graph");
             only that task's attempts are listed. A blank value is refused.

Output (stdout, JSON):
  {"attempts":[{"task_id":string,"project_name":string,"attempt":number,
                "job_name":string,"status":string,
                "failure_class":string,"failure_reason":string,"exit_code":number,
                "dispatched_at":string,"queued_at":string,"started_at":string,
                "finished_at":string,"execution_seconds":number,
                "telemetry":{"stages":[{"stage":string,"state":string,"milliseconds":number}],
                             "whole_milliseconds":number,"task_ready_at":string,
                             "job_created_at":string,"pod_has_machine_at":string,
                             "main_container_started_at":string,"code_started_at":string,
                             "runtime_exited_at":string,"end_recorded_at":string,
                             "pod_name":string,"machine_name":string,
                             "cpu_time_milliseconds":number,"memory_peak_bytes":number,
                             "memory_limit_bytes":number,
                             "query_totals":[{"kind":string,"count":number,
                                              "milliseconds":number,"rows":number}]},
                "error_message":string,"log_s3_key":string,"run_results_uri":string}],
   "memory_notes":[{"task_id":string,"note":string}],
   "total_count":number}
  Attempts are ordered by task id, then attempt number (0-based). status is one of
  dispatched|queued|running|succeeded|failed|stopped. failure_class and failure_reason
  are set only for a failed attempt; a timestamp, error_message, log_s3_key and
  run_results_uri are omitted until recorded. Timestamps are RFC3339 in UTC.
  exit_code 0 is a clean exit only for a succeeded attempt; it is also what an
  unknown exit code reads as.
  telemetry says where the attempt's time went. stages are the parts of that time in
  the order they happened, and add up to whole_milliseconds when none is unknown:
    continuo_lease_wait  the task was ready but waited for its node's write lease, which
                         another run's task held; only a task's first attempt has it
    continuo_wait        from its dispatch until its Job was created
    kubernetes_wait      until Kubernetes gave its pod a machine
    kubernetes_start     until the main container started, image downloads and init steps
                         included
    runtime_start        until dbt or Python handed over to the node's code, its queries
                         left out
    warehouse_time       at least one query was waited for, dbt's own and those sent
                         before the node's code started included
    runtime_work         the node's code ran, outside its queries; missing when the code
                         never started
    runtime              in place of the three before it while the attempt goes on, and
                         when it ended with no breakdown: nobody told how the time of its
                         runtime splits up
    continuo_end         until continuo recorded the attempt's end
  state is one of ended|current|unknown. current is the stage the attempt is in now,
  with its milliseconds so far. unknown means continuo was not told when the stage
  started, when it ended or whether the attempt got to it, as when the attempt's pod
  was gone before continuo saw its main container end: it has no milliseconds and does
  not mean 0. A stage the attempt did not reach is not listed. The times of telemetry
  are when the task was ready, its Job was created, its pod got its machine, its main
  container started, the node's code started, its runtime exited and continuo recorded its
  end, each omitted while unknown. They have milliseconds, and so do dispatched_at and
  queued_at; started_at and finished_at, the main container's, are in whole seconds, as
  Kubernetes tells them.
  cpu_time_milliseconds is the CPU time the main container used (one second on two cores
  is 2000) and memory_peak_bytes the most memory it used at once. Each is omitted when it
  was not measured, which does not mean 0. query_totals are the attempt's queries that
  ended, as its pod told them, added up per kind, the first SQL keyword of a query; rows
  is omitted when the warehouse reported none. query_totals is omitted when the pod told
  of no query and when there is no breakdown. All three come with the attempt's end.
  memory_limit_bytes is the memory limit the main container of this attempt had: Kubernetes
  ends a container that needs more. It is known once the attempt's Job was created, also
  while the attempt goes on, and is omitted when continuo was not told it.
  telemetry is omitted for an attempt that was refused before its dispatch.
  memory_notes has one entry for each task of which an attempt was killed for its memory
  (failure_reason oom_killed or oom_killed_at_maximum), also when a later attempt
  succeeded. After such a kill the task's next attempt gets twice the memory, up to the
  maximum of its project; a kill at that maximum is not retried. note says how much memory
  the attempts had, such as "Try 1 was killed at 1 GiB. Try 2 ran with 2 GiB and used
  1.3 GiB.", and which setting to change, such as memory: 2Gi. Try 1 is attempt 0.
  Tell the user to change that setting: without it, the next run of the node starts with
  the smaller memory again. memory_notes is omitted when it is empty. While a task goes on,
  it has a note as soon as the memory limit of an attempt after the first kill is known.
  The output is ONE page of at most 200 attempts, in that order. total_count counts every
  attempt the filter matches: when it exceeds the length of "attempts", the list is
  truncated, so name a task-id to read one task's attempts; memory_notes then leaves out
  the last task of the page, whose later attempts may be missing.
  An unknown run, or a task the run does not have, lists nothing and exits 0.

Errors:
  usage      (exit 2)  wrong number of arguments, a blank task id, or an id that is not a UUID
  unavailable(exit 5)  run-controller is unreachable
  internal   (exit 6)  unexpected server error`,
		Example: "  continuo run attempts 0b6f4a52-3c1d-4d7e-9a0b-1f2e3d4c5b6a\n  continuo run attempts 0b6f4a52-3c1d-4d7e-9a0b-1f2e3d4c5b6a 7c9e6679-7425-40de-944b-e07fc1f90ae7",
		Annotations: map[string]string{
			"output_schema": `{"attempts":[{"task_id":"string","project_name":"string","attempt":"number","job_name":"string","status":"string","failure_class":"string","failure_reason":"string","exit_code":"number","dispatched_at":"string","queued_at":"string","started_at":"string","finished_at":"string","execution_seconds":"number","telemetry":{"stages":[{"stage":"string","state":"string","milliseconds":"number"}],"whole_milliseconds":"number","task_ready_at":"string","job_created_at":"string","pod_has_machine_at":"string","main_container_started_at":"string","code_started_at":"string","runtime_exited_at":"string","end_recorded_at":"string","pod_name":"string","machine_name":"string","cpu_time_milliseconds":"number","memory_peak_bytes":"number","memory_limit_bytes":"number","query_totals":[{"kind":"string","count":"number","milliseconds":"number","rows":"number"}]},"error_message":"string","log_s3_key":"string","run_results_uri":"string"}],"memory_notes":[{"task_id":"string","note":"string"}],"total_count":"number"}`,
			"exit_codes":    `[0,2,5,6]`,
		},
		Args: func(cmd *cobra.Command, args []string) error {
			if len(args) < 1 || len(args) > 2 {
				return emit(stdout, stderr, humanOutput(cmd), output.NewUsageError("attempts requires <run-id> and an optional [task-id]"))
			}
			if len(args) == 2 && strings.TrimSpace(args[1]) == "" {
				return emit(stdout, stderr, humanOutput(cmd), output.NewUsageError("[task-id] must not be blank; omit it to list every task's attempts"))
			}
			return nil
		},
		RunE: func(cmd *cobra.Command, args []string) error {
			taskID := ""
			if len(args) == 2 {
				taskID = args[1]
			}

			c, err := factory(cmd.Context(), cfg.RunControllerEndpoint)
			if err != nil {
				return emit(stdout, stderr, cfg.Human, output.FromGRPC(err))
			}
			defer func() { _ = c.Close() }()

			ctx, cancel := context.WithTimeout(cmd.Context(), cfg.Timeout)
			defer cancel()
			resp, err := c.ListRunAttempts(ctx, args[0], taskID, attemptsPageSize, 0)
			if err != nil {
				return emit(stdout, stderr, cfg.Human, output.FromGRPC(err))
			}

			payload := toAttemptsPayload(resp)
			if cfg.Human {
				return humanAttempts(stderr, payload)
			}
			return output.EmitSuccess(stdout, payload)
		},
	}
	cmd.SilenceErrors = true
	cmd.SilenceUsage = true
	return cmd
}

// toAttemptsPayload converts the response into the JSON payload; the list is
// never nil, so it prints as [] and not null.
func toAttemptsPayload(resp *runv1.ListRunAttemptsResponse) attemptsPayload {
	p := attemptsPayload{
		Attempts:   make([]attemptEntry, 0, len(resp.GetAttempts())),
		TotalCount: resp.GetTotalCount(),
	}
	for _, a := range resp.GetAttempts() {
		p.Attempts = append(p.Attempts, attemptEntry{
			TaskID:           a.GetTaskId(),
			ProjectName:      a.GetProjectName(),
			Attempt:          a.GetAttempt(),
			JobName:          a.GetJobName(),
			Status:           a.GetStatus(),
			FailureClass:     a.GetFailureClass(),
			FailureReason:    a.GetFailureReason(),
			ExitCode:         a.GetExitCode(),
			DispatchedAt:     moment(a.GetDispatchedAt()),
			QueuedAt:         moment(a.GetQueuedAt()),
			StartedAt:        runview.Timestamp(a.GetStartedAt()),
			FinishedAt:       runview.Timestamp(a.GetFinishedAt()),
			ExecutionSeconds: a.GetExecutionSeconds(),
			Telemetry:        toTelemetryEntry(a.GetTelemetry()),
			ErrorMessage:     a.GetErrorMessage(),
			LogS3Key:         a.GetLogS3Key(),
			RunResultsURI:    a.GetRunResultsUri(),
		})
	}
	p.MemoryNotes = memoryNotes(wholeTasks(p))
	return p
}

// wholeTasks are the attempts of p without those of its last task when p is truncated: the
// rest of that task's attempts may be on the next page.
func wholeTasks(p attemptsPayload) []attemptEntry {
	n := len(p.Attempts)
	if n == 0 || int(p.TotalCount) <= n {
		return p.Attempts
	}
	last := p.Attempts[n-1].TaskID
	return p.Attempts[:slices.IndexFunc(p.Attempts, func(a attemptEntry) bool { return a.TaskID == last })]
}

// humanAttempts writes one line per attempt to w, and under it where its time
// went, what its main container used and might use, its queries added up and where
// its pod ran. The memory note of a task follows its last attempt.
func humanAttempts(w io.Writer, p attemptsPayload) error {
	if _, err := fmt.Fprintf(w, "%d of %d attempts\n", len(p.Attempts), p.TotalCount); err != nil {
		return err
	}
	notes := p.MemoryNotes
	for i, a := range p.Attempts {
		line := fmt.Sprintf("  %s  attempt %d  %s", a.TaskID, a.Attempt, a.Status)
		if a.FailureClass != "" {
			line += fmt.Sprintf("  %s %s", a.FailureClass, a.FailureReason)
		}
		if a.Telemetry != nil {
			for _, l := range a.Telemetry.lines(a.goesOn()) {
				line += "\n    " + l
			}
		}
		endsTask := i == len(p.Attempts)-1 || p.Attempts[i+1].TaskID != a.TaskID
		if endsTask && len(notes) > 0 && notes[0].TaskID == a.TaskID {
			line += fmt.Sprintf("\n  %s  %s", a.TaskID, notes[0].Note)
			notes = notes[1:]
		}
		if _, err := fmt.Fprintln(w, line); err != nil {
			return err
		}
	}
	return nil
}
