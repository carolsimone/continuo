// execution-controller/domain/events/seed_build_requested.go
package events

import (
	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/google/uuid"
)

// SeedBuildNode is one seed entry in a SeedBuildRequested.Seeds slice. Seeds
// are dbt roots and have no upstream dependencies or candidate SQL URI — they
// are built directly into the candidate schema via `dbt seed`.
type SeedBuildNode struct {
	NodeID      string // dbt unique_id
	ProjectName string
	SchemaName  string
	TableName   string
	NodeType    pkg_model.NodeType // always NodeTypeDbtSeed
	ImageTag    string
	// ImageDigest is the digest of the seed's image when the release named
	// one; the seed-build Job then runs the team image by it.
	ImageDigest string
	// DependentsCheck is the report-mode check the seed's pod runs against the
	// production table it stands for, whose findings the leg's result
	// returns; nil when the request asks for none.
	DependentsCheck *seedreload.DependentsCheck
	// ChangedByFix is true for a seed a fix's release check builds from the
	// code the fix changed: only its Job lays the fix's overlay and runs with
	// the releasing project's verify login.
	ChangedByFix bool
	// Asked is the memory and the CPU the seed's contract asks for its Jobs; a
	// field it does not ask for is 0.
	Asked pkg_model.JobAmounts
}

// SeedBuildRequested is the parsed seed.build.requested:v1 stream payload — a
// typed, in-process representation of a candidate-release seed-build request
// emitted by release-controller. execution-controller enqueues one seed-build
// deployment per seed in Seeds.
//
// OutboxEntryID is the release-controller outbox row ID, carried through as
// provenance. Zero value (uuid.Nil) means the inbound message did not carry
// the field.
//
// SeedIDsInOrder lists the same dbt unique_ids as Seeds[].NodeID. The parser
// guarantees the two agree as a set.
//
// SourceOverlayURI locates the tarball of proposed source files a
// fix's release check lays over the checked-in project before running its
// seeds; it is empty for every production release.
//
// TenantID is the tenant of the request's envelope: the tenant the leg runs
// for, which its deployments are stored under and its result published under.
type SeedBuildRequested struct {
	TenantID      string
	OutboxEntryID uuid.UUID
	ReleaseID     string
	// Project is the project the release check releases, whose roles every
	// Job of the leg runs with; Fix is true for a fix's release check, whose
	// seed loads run with the project's verify login. Empty when the request
	// names none: the handler then takes the project of the release's compile.
	Project          string
	Fix              bool
	Mode             string
	Seeds            []SeedBuildNode
	SeedIDsInOrder   []string
	ImageTags        map[string]string
	CandidateSchema  string
	SourceOverlayURI string
}
