package events

import "github.com/google/uuid"

// TableCheckProject is one project's part of a table check: the tables its
// own login is asked about, each "<schema>.<table>".
type TableCheckProject struct {
	Project string
	Tables  []string
}

// TableCheckRequested is the parsed table.check.requested:v1 stream payload:
// release-controller asks, before it plans a release check's candidate build,
// which of the tables the check may build from their production shape
// production holds. execution-controller enqueues one table check deployment
// per project of Projects.
//
// TenantID is the tenant of the request's envelope, which the leg's
// deployments are stored under and its result published under; OutboxEntryID
// is the release-controller outbox row ID, carried through as provenance
// (uuid.Nil when the message carries none). Project is the project the
// release check releases, and Fix is true for a fix's release check; neither
// changes which login a table check Job runs with, which is always its own
// project's.
type TableCheckRequested struct {
	TenantID      string
	OutboxEntryID uuid.UUID
	ReleaseID     string
	Project       string
	Fix           bool
	Projects      []TableCheckProject
}
