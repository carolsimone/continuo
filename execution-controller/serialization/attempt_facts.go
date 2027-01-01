package serialization

import (
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
)

// AttemptFactsDTO is the JSON shape of model.AttemptFacts as stored in the
// deployments.facts JSONB column. Every field is omitted while unknown;
// failure_class is written from failure_reason and ignored on reading.
type AttemptFactsDTO struct {
	JobCreatedAt           *time.Time                         `json:"job_created_at,omitempty"`
	PodHasMachineAt        *time.Time                         `json:"pod_has_machine_at,omitempty"`
	PodName                string                             `json:"pod_name,omitempty"`
	MachineName            string                             `json:"machine_name,omitempty"`
	MemoryLimitBytes       int64                              `json:"memory_limit_bytes,omitempty"`
	MainContainerStartedAt *time.Time                         `json:"main_container_started_at,omitempty"`
	CodeStartedAt          *time.Time                         `json:"code_started_at,omitempty"`
	RuntimeExitedAt        *time.Time                         `json:"runtime_exited_at,omitempty"`
	NodeTelemetry          *pkgevents.NodeTelemetry           `json:"node_telemetry,omitempty"`
	StartedAt              *time.Time                         `json:"started_at,omitempty"`
	FinishedAt             *time.Time                         `json:"finished_at,omitempty"`
	ExitCode               *int32                             `json:"exit_code,omitempty"`
	FailedContainer        string                             `json:"failed_container,omitempty"`
	TerminationReason      string                             `json:"termination_reason,omitempty"`
	JobSucceeded           bool                               `json:"job_succeeded,omitempty"`
	Message                string                             `json:"message,omitempty"`
	NothingToDo            bool                               `json:"nothing_to_do,omitempty"`
	LogKey                 string                             `json:"log_s3_key,omitempty"`
	RunResultsKey          string                             `json:"run_results_uri,omitempty"`
	LogMessage             string                             `json:"log_message,omitempty"`
	CustomerLog            string                             `json:"customer_log,omitempty"`
	CustomerLogComplete    bool                               `json:"customer_log_complete,omitempty"`
	ParseCache             string                             `json:"parse_cache,omitempty"`
	ParseCacheReason       string                             `json:"parse_cache_reason,omitempty"`
	DependentsCheck        *pkgevents.DependentsCheckFindings `json:"dependents_check,omitempty"`
	Tables                 []pkgevents.TableAnswer            `json:"tables,omitempty"`
	Warnings               []string                           `json:"warnings,omitempty"`
	StopRequestedAt        *time.Time                         `json:"stop_requested_at,omitempty"`
	FailureClass           string                             `json:"failure_class,omitempty"`
	FailureReason          string                             `json:"failure_reason,omitempty"`
	EndingReason           string                             `json:"ending_reason,omitempty"`
	WorkerStop             string                             `json:"worker_stop,omitempty"`
}

// AttemptFactsFromDomain maps attempt facts to their DTO.
func AttemptFactsFromDomain(f model.AttemptFacts) AttemptFactsDTO {
	return AttemptFactsDTO{
		JobCreatedAt: f.Telemetry.JobCreatedAt, PodHasMachineAt: f.Telemetry.PodHasMachineAt,
		PodName: f.Telemetry.PodName, MachineName: f.Telemetry.MachineName, MemoryLimitBytes: f.Telemetry.MemoryLimitBytes,
		MainContainerStartedAt: f.Telemetry.MainContainerStartedAt,
		CodeStartedAt:          f.Telemetry.CodeStartedAt, RuntimeExitedAt: f.Telemetry.RuntimeExitedAt,
		NodeTelemetry: pkgevents.NodeTelemetryOf(f.NodeTelemetry),
		StartedAt:     f.StartedAt, FinishedAt: f.FinishedAt, ExitCode: f.ExitCode, FailedContainer: f.FailedContainer,
		TerminationReason: f.TerminationReason,
		JobSucceeded:      f.JobSucceeded,
		Message:           f.Message, NothingToDo: f.NothingToDo,
		LogKey: f.LogKey, RunResultsKey: f.RunResultsKey, LogMessage: f.LogMessage,
		CustomerLog: f.CustomerLog, CustomerLogComplete: f.CustomerLogComplete,
		ParseCache: f.ParseCache, ParseCacheReason: f.ParseCacheReason,
		DependentsCheck: pkgevents.DependentsCheckFindingsOf(f.DependentsCheck),
		Tables:          tableAnswersOf(f.Tables),
		Warnings:        f.Warnings,
		StopRequestedAt: f.StopRequestedAt,
		FailureClass:    string(f.Class()), FailureReason: string(f.Reason), EndingReason: string(f.EndingReason),
		WorkerStop: string(f.WorkerStop),
	}
}

// ToDomain maps a decoded DTO back to attempt facts.
func (d AttemptFactsDTO) ToDomain() model.AttemptFacts {
	return model.AttemptFacts{
		Telemetry: workerconn.Telemetry{JobCreatedAt: d.JobCreatedAt, PodHasMachineAt: d.PodHasMachineAt,
			PodName: d.PodName, MachineName: d.MachineName, MemoryLimitBytes: d.MemoryLimitBytes,
			MainContainerStartedAt: d.MainContainerStartedAt,
			CodeStartedAt:          d.CodeStartedAt, RuntimeExitedAt: d.RuntimeExitedAt},
		NodeTelemetry: d.NodeTelemetry.ToDomain(),
		StartedAt:     d.StartedAt, FinishedAt: d.FinishedAt, ExitCode: d.ExitCode, FailedContainer: d.FailedContainer,
		TerminationReason: d.TerminationReason,
		JobSucceeded:      d.JobSucceeded,
		Message:           d.Message, NothingToDo: d.NothingToDo,
		LogKey: d.LogKey, RunResultsKey: d.RunResultsKey, LogMessage: d.LogMessage,
		CustomerLog: d.CustomerLog, CustomerLogComplete: d.CustomerLogComplete,
		ParseCache: d.ParseCache, ParseCacheReason: d.ParseCacheReason,
		DependentsCheck: d.DependentsCheck.ToDomain(),
		Tables:          tableAnswersFrom(d.Tables),
		Warnings:        d.Warnings,
		StopRequestedAt: d.StopRequestedAt,
		Reason:          pkgmodel.FailureReason(d.FailureReason), EndingReason: pkgmodel.FailureReason(d.EndingReason),
		WorkerStop: model.WorkerStop(d.WorkerStop),
	}
}

// tableAnswersOf renders a table check's answer for storage; nil stays nil.
func tableAnswersOf(in []model.TableAnswer) []pkgevents.TableAnswer {
	if in == nil {
		return nil
	}
	out := make([]pkgevents.TableAnswer, len(in))
	for i, t := range in {
		out[i] = pkgevents.TableAnswer(t)
	}
	return out
}

// tableAnswersFrom reads a stored table check answer; nil stays nil.
func tableAnswersFrom(in []pkgevents.TableAnswer) []model.TableAnswer {
	if in == nil {
		return nil
	}
	out := make([]model.TableAnswer, len(in))
	for i, t := range in {
		out[i] = model.TableAnswer(t)
	}
	return out
}
