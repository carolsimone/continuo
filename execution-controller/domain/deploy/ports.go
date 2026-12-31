// Package deploy holds the JobSpec value object that describes the Job of
// one attempt of a task, and the errors of a dispatch that can never run. The
// recipe builder reads a JobSpec. No infrastructure types leak here.
package deploy

import (
	"errors"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/seedreload"
)

// Errors the recipe builder returns for a dispatch it can never run. Each wraps
// pkg/events.ErrPermanent, so no creation try is repeated.
var (
	// ErrInvalidNodeType: the node type is not one the vocabulary declares, or
	// is `unknown-external`, which no command builds.
	ErrInvalidNodeType = errors.New("the dispatch names a node type that cannot run")
	// ErrMalformedDispatch: another field of the dispatch cannot run (its
	// operation, image or timeout, or a node type that has no command for the
	// requested operation, such as a full refresh of a type that cannot be
	// rebuilt from scratch). The recipe builder wraps it itself only for a timeout
	// below one second; the other refusals carry just pkg/events.ErrPermanent,
	// which the dispatcher reports under the same reason.
	ErrMalformedDispatch = errors.New("the dispatch cannot run")
)

// JobSpec is the domain description of the Job of one attempt of a task. It
// carries only what the domain knows about the work, never how the worker
// creates the Job.
type JobSpec struct {
	// TenantID is the tenant whose worker runs the Job: its files sit in the
	// tenant's folder.
	TenantID     string
	JobName      string
	TaskID       string
	RunID        string
	ScheduleName string
	ProjectName  string
	SchemaName   string
	TableName    string
	NodeType     string
	ImageTag     string
	// ImageDigest is the digest (sha256:<64 hex>) of the image ImageTag names,
	// when the run's release named one: the Job then runs the image by digest.
	// Empty otherwise.
	ImageDigest string
	// SecretRef names the continuo-api-* Secret a python-api node's pod
	// receives as env vars; empty for every other node.
	SecretRef string
	// Operation selects the dbt verb execution-controller runs for this node. Empty
	// is the default: dbt run/seed/snapshot by NodeType. "test" runs
	// `dbt test --select <node>`.
	Operation string
	// Attempt is which attempt of the task the Job runs.
	Attempt int
	// TimeoutSeconds is how long the attempt's container may run once the
	// Job has started its pod.
	TimeoutSeconds int64
	// Asked is the memory and the CPU the node's contract asks for its Jobs; a
	// field it does not ask for is 0.
	Asked pkgmodel.JobAmounts
	// MemoryKills is how many earlier attempts of the task, in the run, were
	// killed at their memory limit.
	MemoryKills int32
	// ContentHash is the node's content hash; a python node's pod receives it
	// as CONTENT_HASH. Empty when the dispatch carries none.
	ContentHash string
	// DependentsCheck is the check a seed's pod runs against the warehouse
	// before dbt loads the seed; nil when the dispatch asks for none.
	DependentsCheck *seedreload.DependentsCheck
	// OverridesFullRefreshSetting is true when the seed's load overrides its
	// +full_refresh: false for this task: the team container runs the plain
	// seed command over a copy of the project that holds the full refresh
	// macro, so dbt creates the table again: on Postgres and DuckDB it drops it, on
	// Trino the seed load macro replaces it. False on every other task.
	OverridesFullRefreshSetting bool
	// SeedLoadMacro is true when the team container runs the task's command
	// over a copy of the project that holds the seed load macro, continuo's
	// seed materialization for Trino, which loads the seed without dropping
	// its table. False on every other task.
	SeedLoadMacro bool
}

// ValidationJobSpec is the domain description of a single validation deploy.
// It mirrors JobSpec for the production fields a validation node still needs
// (project/schema/table, node type, image tag, job name) and adds the
// validation-only fields (release/node identity, candidate schema). Like
// JobSpec it carries no adapter concerns such as the namespace; NodeType is
// the string the request names, which the recipe builder parses.
type ValidationJobSpec struct {
	// TenantID is the tenant of the release check: the leg's files sit in the
	// tenant's folder.
	TenantID  string
	JobName   string
	ReleaseID string
	NodeID    string
	// ProjectName is the project the leg's node belongs to (a compile's: the
	// releasing project), whose secret roles its Job runs with;
	// ReleaseProject is the project the release check releases, whose roles
	// the Jobs that run the fix's code and the schema Jobs run with.
	ProjectName    string
	ReleaseProject string
	// Fix is true for a leg of a fix's release check: the containers that run
	// the fix's code run with the releasing project's verify login.
	// ChangedByFix is true for a validation node or a seed the fix changed,
	// whose Job runs the fix's code.
	Fix          bool
	ChangedByFix bool
	SchemaName   string
	TableName    string
	NodeType     string
	ImageTag     string
	// ImageDigest is the digest of the team image, when the release named one:
	// every Job of the release check that runs the team image runs it by its
	// digest. Empty otherwise.
	ImageDigest          string
	CandidateSchema      string
	CandidateArtifactURI string
	// CandidateTables are the [schema, relation] pairs of the node's upstream
	// tables the release check built in the candidate schema; the validation
	// runtime points each of them at the candidate schema in the node's SQL.
	CandidateTables [][2]string
	ValidationOp    string
	ProdSchema      string
	// WorkerProtocol is the version of the worker protocol spoken with the
	// worker that runs the Job, 0 when none is recorded: a Job names nothing a
	// worker of an earlier version refuses.
	WorkerProtocol uint32
	// ManifestUniqueID, OriginalFilePath and DbtName are dbt's own names of a
	// validation's dbt model or snapshot: its unique id, the path of its file in
	// its project (or package) and the name --select takes, which differs from
	// TableName when the node sets an alias. Empty for every other node, and
	// when the request carries none.
	ManifestUniqueID string
	OriginalFilePath string
	DbtName          string
	// ManifestS3URI is the S3 destination where the compile Job uploads the
	// compiled manifest.json. Populated only for mode=compile dispatches; empty
	// for validation and seed-build dispatches.
	ManifestS3URI string
	// ParseProdS3URI / ParseCandidateS3URI are the S3 destinations for the
	// compile Job's exported partial-parse artifacts. Empty (older
	// compile.requested messages without candidate_schema) disables the
	// parse-export leg for this release. A fix's compile keeps no production
	// parse cache whatever ParseProdS3URI says.
	ParseProdS3URI      string
	ParseCandidateS3URI string
	// SourceOverlayURI locates the source-overlay tarball a leg of a fix's
	// release check lays over the project before dbt runs: the compile, and the
	// seed build or validation of a dbt node of the project it fixes. Empty
	// otherwise.
	SourceOverlayURI string
	// DependentsCheck is the report-mode check a seed-build pod runs against the
	// seed's production table before dbt; nil when the dispatch asks for none.
	DependentsCheck *seedreload.DependentsCheck
	// Tables are the tables a table check asks production about, each
	// "<schema>.<table>"; empty for every other leg.
	Tables []string
	// Asked is the memory and the CPU the seed of a seed build, or the dbt model
	// or snapshot of a validation, asks for its Jobs; zero for every other leg.
	Asked pkgmodel.JobAmounts
}
