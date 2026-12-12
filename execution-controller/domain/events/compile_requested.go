// execution-controller/domain/events/compile_requested.go
package events

import "github.com/google/uuid"

// CompileRequested is the parsed compile.requested:v1 stream payload — a typed,
// in-process representation of the compile request emitted by release-controller.
// execution-controller enqueues exactly one compile Deployment for the named project.
//
// OutboxEntryID is the release-controller outbox row ID, carried through as
// provenance. Zero value (uuid.Nil) means the inbound message did not carry
// the field.
//
// TenantID is the tenant of the request's envelope: the tenant the leg runs
// for, which its deployment is stored under and its result published under.
type CompileRequested struct {
	TenantID      string
	OutboxEntryID uuid.UUID
	ReleaseID     string
	Project       string
	ImageTag      string
	// ImageDigest is the digest of the project's image when the release named
	// one; the compile Job then runs the team image by it. Empty otherwise.
	ImageDigest string
	Bucket      string
	// CandidateSchema is the release's candidate schema, echoed by
	// release-controller for the parse-export leg of the compile Job. Absent on
	// the wire (older messages) parses to empty, and the compile Job runs
	// without parse-export containers.
	CandidateSchema string
	// SourceOverlayURI locates the source-overlay tarball a fix's
	// release check's compile Job lays over the project before compiling; empty for
	// every production release.
	SourceOverlayURI string
	// Fix is true for a fix's release check, whose compile runs dbt with the
	// project's verify login.
	Fix bool
}
