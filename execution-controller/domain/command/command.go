// Package command holds execution-controller's domain commands — instructions
// to perform work, distinct from the events that announce work has happened.
package command

import (
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/deploy"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/seedreload"
)

// Command is a marker interface for all commands.
type Command interface {
	isCommand()
}

// DeployTask is the command to run one attempt of one task as a Kubernetes
// Job. It is the payload of a queued deployment and carries everything needed
// both to create the Job and to report the attempt afterwards.
type DeployTask struct {
	// TenantID is the tenant of the dispatch the attempt came from; its
	// reports are published under it.
	TenantID     string
	TaskID       string
	RunID        string
	ScheduleName string
	ProjectName  string
	SchemaName   string
	TableName    string
	JobName      string
	NodeType     string
	ImageTag     string
	// ImageDigest is the digest (sha256:<64 hex>) of the image ImageTag names,
	// when the run's release named one: the Job runs the image by digest.
	// Empty otherwise.
	ImageDigest string
	// SecretRef names the continuo-api-* Secret a python-api node's pod
	// receives as env vars; empty for every other node.
	SecretRef string
	// Attempt is which attempt of the task this is, as run-controller numbered it.
	Attempt int
	// Operation selects the dbt verb execution-controller runs for this node. Empty
	// (pkg_model.OperationRun) is the default: dbt run/seed/snapshot by
	// NodeType. "test" runs `dbt test --select <node>`.
	Operation string
	// TimeoutSeconds is how long the attempt's container may run once its
	// Job has started its pod.
	TimeoutSeconds int64
	// Asked is the memory and the CPU the node's contract asks for its Jobs,
	// each of which the worker puts in the place of the one of the Job's size
	// group; a field it does not ask for is 0.
	Asked pkgmodel.JobAmounts
	// MemoryKills is how many earlier attempts of the task, in the run, were
	// killed at their memory limit; the worker gives this one twice the memory
	// for each.
	MemoryKills int32
	// ContentHash is the node's content hash as the release recorded it; a
	// python node's pod receives it as CONTENT_HASH to check its image
	// against. Empty when the dispatch carries none.
	ContentHash string
	// DependentsCheck is the check a seed's pod runs against the warehouse, in
	// an init container after every other one and before dbt, ahead of the
	// load that creates the seed's table again; nil when the dispatch asks for none.
	DependentsCheck *seedreload.DependentsCheck
	// OverridesFullRefreshSetting is true when the seed's load overrides its
	// +full_refresh: false for this task: the team container runs the plain
	// seed command over a copy of the project that holds the full refresh
	// macro, so dbt creates the table again: on Postgres and DuckDB it drops it, on
	// Trino the seed load macro replaces it. False on every other task.
	OverridesFullRefreshSetting bool
	// SeedLoadMacro is true when the task loads a seed on an install whose
	// seed tasks get the seed load macro (a Trino warehouse): the team
	// container runs the task's command over a copy of the project that holds
	// continuo's seed materialization, which replaces the seed's table in one
	// commit and never drops it. execution-controller sets it when it accepts
	// the dispatch (model.MarkSeedLoadMacro); it is not on the wire.
	SeedLoadMacro bool
	// ReleaseID is the release the run runs on, TaskReadyAt when the attempt's
	// task was ready to be dispatched (nil on an attempt with no continuo lease wait) and
	// DispatchedAt when it was dispatched, both on run-controller's clock. They
	// are for the attempt's node telemetry: the Run intent hands them to the
	// worker, and nothing is decided from them. Each is empty when the dispatch
	// did not tell it.
	ReleaseID    string
	TaskReadyAt  *time.Time
	DispatchedAt *time.Time
}

func (DeployTask) isCommand() {}

// ValidationDeployTask is the command to deploy one validation node's dbt
// --empty job. Parallel to DeployTask: production fields stay on DeployTask;
// validation-only fields (ReleaseID, NodeID, CandidateSchema, UpstreamNodeIDs)
// live here. The dispatcher branches on which command sits behind the
// deployments row's mode column.
//
// UpstreamNodeIDs lists the dbt unique_ids of intra-project nodes that gate
// dispatch of this node. It is persisted in job_params and read back by the
// dispatcher to evaluate whether all upstreams have completed successfully.
//
// The whole struct is stored in the deployments.job_params JSONB
// column and read back on dispatch; the JSON shape lives on
// serialization.ValidationDeployTaskDTO, which the postgres repository maps to
// and from this type.
type ValidationDeployTask struct {
	// TenantID is the tenant of the leg request the deployment came from; the
	// leg's result is published under it. It is stored in the deployments
	// row's tenant_id column, not in job_params.
	TenantID  string
	ReleaseID string
	NodeID    string
	// ProjectName is the project the node belongs to (a compile's: the
	// releasing project), whose secret roles its Job runs with;
	// ReleaseProject is the project the release check releases, whose roles
	// the Jobs that run the fix's code and the schema Jobs run with.
	ProjectName    string
	ReleaseProject string
	// Fix is true for a leg of a fix's release check, whose containers that
	// run the fix's code run with the releasing project's verify login;
	// ChangedByFix is true for a validation node or a seed the fix changed,
	// whose Job runs the fix's code.
	Fix          bool
	ChangedByFix bool
	SchemaName   string
	TableName    string
	NodeType     string
	ImageTag     string
	// ImageDigest is the digest of the team image, when the release named one:
	// a leg's Job that runs the team image runs it by its digest. Empty
	// otherwise.
	ImageDigest          string
	JobName              string
	CandidateSchema      string
	CandidateArtifactURI string
	// CandidateTables are the [schema, relation] pairs of the node's upstream
	// tables the release check built in the candidate schema; the validation
	// runtime points each of them at the candidate schema in the node's SQL.
	CandidateTables [][2]string
	ValidationOp    string
	ProdSchema      string
	UpstreamNodeIDs []string
	// ManifestUniqueID, OriginalFilePath and DbtName are dbt's own names of a
	// validation's dbt model or snapshot: its unique id, the path of its file and
	// the name --select takes. Empty for every other leg, and when the request
	// carries none.
	ManifestUniqueID string
	OriginalFilePath string
	DbtName          string
	ManifestS3URI    string
	// ParseProdS3URI / ParseCandidateS3URI are the S3 destinations for the
	// compile Job's exported partial-parse artifacts. Empty (older
	// compile.requested messages without candidate_schema) disables the
	// parse-export leg for this release; a fix's compile keeps no production
	// parse cache whatever ParseProdS3URI says. Their DTO fields are
	// omitempty so an absent value keeps the job_params JSON byte-identical.
	ParseProdS3URI      string
	ParseCandidateS3URI string
	// SourceOverlayURI locates the source-overlay tarball a leg of a fix's
	// release check lays over the project before dbt runs: the compile, and the
	// seed build or validation of a node of the project it fixes; empty
	// otherwise. Its DTO field is omitempty so an absent value keeps the job_params JSON
	// byte-identical.
	SourceOverlayURI string
	// DependentsCheck is the report-mode check a seed-build pod runs against
	// the seed's production table, ahead of dbt; nil for every other leg and
	// for a seed whose request asks for none.
	DependentsCheck *seedreload.DependentsCheck
	// Tables are the tables a table check asks production about, each
	// "<schema>.<table>"; empty for every other leg.
	Tables []string
	// Asked is the memory and the CPU the seed of a seed build, or the dbt model
	// or snapshot of a validation, asks for its Jobs, which its build here gets
	// as its Job in a run does; zero for every other leg.
	Asked pkgmodel.JobAmounts
}

func (ValidationDeployTask) isCommand() {}

// WorkerJob is one try of one of continuo's own Jobs that the worker runs
// like any attempt: a schema Job, which creates or drops a release check's
// candidate schema, or a dependents drop, which drops, after a late-binding
// seed load, the objects an operator acknowledged that still read the seed.
type WorkerJob struct {
	// TenantID is the tenant whose worker runs the Job: the release check's,
	// or the seed load's.
	TenantID string
	JobName  string
	// Project is the project whose secret roles the Job runs with: the
	// releasing project of a schema Job's release check, the seed's project of
	// a dependents drop.
	Project string
	// Try numbers the tries of one schema Job or dependents drop from 1.
	Try int

	// ReleaseID names the release, or the fix's release check, whose
	// candidate schema a schema Job creates or drops; CandidateSchema is that
	// schema. Gates is the leg (validation or seed_build) whose rows wait for
	// the schema a create makes; empty for a drop.
	ReleaseID       string
	CandidateSchema string
	Gates           string

	// DropFor is the id of the seed load attempt a dependents drop answers
	// for, Schema and Table the seed's relation and Objects the lowercased
	// "<schema>.<name>" of each object to drop.
	DropFor string
	Schema  string
	Table   string
	Objects []string
}

// Relation is the seed's relation a dependents drop acts on,
// "<schema>.<table>".
func (j WorkerJob) Relation() string { return j.Schema + "." + j.Table }

func (WorkerJob) isCommand() {}

// ToJobSpec projects the command onto the domain deploy.JobSpec the Deployer
// port consumes. The mapping is a pure field copy — no infrastructure concern.
func (c DeployTask) ToJobSpec() deploy.JobSpec {
	return deploy.JobSpec{
		TenantID:        c.TenantID,
		JobName:         c.JobName,
		TaskID:          c.TaskID,
		RunID:           c.RunID,
		ScheduleName:    c.ScheduleName,
		ProjectName:     c.ProjectName,
		SchemaName:      c.SchemaName,
		TableName:       c.TableName,
		NodeType:        c.NodeType,
		ImageTag:        c.ImageTag,
		ImageDigest:     c.ImageDigest,
		SecretRef:       c.SecretRef,
		Operation:       c.Operation,
		Attempt:         c.Attempt,
		TimeoutSeconds:  c.TimeoutSeconds,
		Asked:           c.Asked,
		MemoryKills:     c.MemoryKills,
		ContentHash:     c.ContentHash,
		DependentsCheck: c.DependentsCheck,

		OverridesFullRefreshSetting: c.OverridesFullRefreshSetting,
		SeedLoadMacro:               c.SeedLoadMacro,
	}
}

// ToValidationJobSpec projects the command onto the domain
// deploy.ValidationJobSpec the Deployer port consumes for mode=validation
// rows. The mapping is a pure field copy — no infrastructure concern.
// UpstreamNodeIDs is intentionally not forwarded: gating lives in the
// dispatcher, not in the K8s Job pod.
func (c ValidationDeployTask) ToValidationJobSpec() deploy.ValidationJobSpec {
	return deploy.ValidationJobSpec{
		TenantID:             c.TenantID,
		JobName:              c.JobName,
		ReleaseID:            c.ReleaseID,
		NodeID:               c.NodeID,
		ProjectName:          c.ProjectName,
		ReleaseProject:       c.ReleaseProject,
		Fix:                  c.Fix,
		ChangedByFix:         c.ChangedByFix,
		SchemaName:           c.SchemaName,
		TableName:            c.TableName,
		NodeType:             c.NodeType,
		ImageTag:             c.ImageTag,
		ImageDigest:          c.ImageDigest,
		CandidateSchema:      c.CandidateSchema,
		CandidateArtifactURI: c.CandidateArtifactURI,
		CandidateTables:      c.CandidateTables,
		ValidationOp:         c.ValidationOp,
		ProdSchema:           c.ProdSchema,
		ManifestS3URI:        c.ManifestS3URI,
		ParseProdS3URI:       c.ParseProdS3URI,
		ParseCandidateS3URI:  c.ParseCandidateS3URI,
		SourceOverlayURI:     c.SourceOverlayURI,
		ManifestUniqueID:     c.ManifestUniqueID,
		OriginalFilePath:     c.OriginalFilePath,
		DbtName:              c.DbtName,
		DependentsCheck:      c.DependentsCheck,
		Tables:               c.Tables,
		Asked:                c.Asked,
	}
}
