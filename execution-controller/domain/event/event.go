package event

// Event is a marker interface for all events
type Event interface {
	isEvent()
}

// Outbox event types. Each names the typed payload stored in an execution_outbox
// row; the publisher routes on it.
const (
	// EventTypeTaskStatusReport names a task.status.updated:v1 report: its
	// row stores the report with its tenant (outbox.WrapTenant), and the
	// envelope is rendered on publish.
	EventTypeTaskStatusReport = "task_status_report"
	// EventTypeMaxJobSizeTold names a worker.max_job_size.told:v1 event, the
	// maximum Job size a worker told: its row stores the payload with its tenant
	// (outbox.WrapTenant), and the envelope is rendered on publish.
	EventTypeMaxJobSizeTold = "max_job_size_told"
)
