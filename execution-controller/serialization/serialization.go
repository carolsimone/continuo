// Package serialization holds the wire- and persistence-facing DTOs for
// execution-controller's json-tagged boundary types, keeping the domain packages
// (command, model) free of struct tags. It sits outside adapters/ so the
// application layer (service/reports, which writes the task.status.updated:v1
// report payloads to the outbox) may map through it without importing an
// adapter, and outside domain/ so the tags live away from the domain types.
// service/reports and the postgres repository (the deployments columns
// job_params, facts and last_report) map through it, fixing the byte shapes
// here.
package serialization

import (
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/command"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
)

// DeployTaskDTO is the JSON shape of command.DeployTask as stored in the
// deployments.job_params JSONB column for a production deployment.
type DeployTaskDTO struct {
	TaskID       string `json:"task_id"`
	RunID        string `json:"run_id"`
	ScheduleName string `json:"schedule_name"`
	ProjectName  string `json:"project_name"`
	SchemaName   string `json:"schema_name"`
	TableName    string `json:"table_name"`
	JobName      string `json:"job_name"`
	NodeType     string `json:"node_type"`
	ImageTag     string `json:"image_tag"`
	// ImageDigest is stored so a Job created or adopted after a restart still
	// runs the image by digest.
	ImageDigest    string `json:"image_digest,omitempty"`
	SecretRef      string `json:"secret_ref,omitempty"`
	Attempt        int    `json:"attempt"`
	Operation      string `json:"operation"`
	TimeoutSeconds int64  `json:"timeout_seconds,omitempty"`
	// MemoryBytes and CPUMillicores are the memory and the CPU the node asks
	// for, stored so the attempt's recipe, written only once the attempt has
	// Job capacity, names them.
	MemoryBytes   int64 `json:"memory_bytes,omitempty"`
	CPUMillicores int64 `json:"cpu_millicores,omitempty"`
	// MemoryKills is stored for the same reason: the attempt's recipe names it.
	MemoryKills int32  `json:"memory_kills,omitempty"`
	ContentHash string `json:"content_hash,omitempty"`
	// DependentsCheck is stored in the shape the dispatch carried it, so a Job
	// created or adopted after a restart still runs the check.
	DependentsCheck *pkgevents.DependentsCheck `json:"dependents_check,omitempty"`
	// OverridesFullRefreshSetting is stored so a Job created or adopted after a
	// restart still makes dbt drop the seed's table.
	OverridesFullRefreshSetting bool `json:"overrides_full_refresh_setting,omitempty"`
	// SeedLoadMacro is stored so a Job created or adopted after a restart
	// loads the seed as the dispatch was accepted.
	SeedLoadMacro bool `json:"seed_load_macro,omitempty"`
	// ReleaseID, TaskReadyAt and DispatchedAt are stored so the attempt's Run,
	// sent only once the attempt has Job capacity and again after a reconnect,
	// names them.
	ReleaseID    string     `json:"release_id,omitempty"`
	TaskReadyAt  *time.Time `json:"task_ready_at,omitempty"`
	DispatchedAt *time.Time `json:"dispatched_at,omitempty"`
}

// DeployTaskFromDomain maps a domain command to its DTO.
func DeployTaskFromDomain(c command.DeployTask) DeployTaskDTO {
	return DeployTaskDTO{
		TaskID:          c.TaskID,
		RunID:           c.RunID,
		ScheduleName:    c.ScheduleName,
		ProjectName:     c.ProjectName,
		SchemaName:      c.SchemaName,
		TableName:       c.TableName,
		JobName:         c.JobName,
		NodeType:        c.NodeType,
		ImageTag:        c.ImageTag,
		ImageDigest:     c.ImageDigest,
		SecretRef:       c.SecretRef,
		Attempt:         c.Attempt,
		Operation:       c.Operation,
		TimeoutSeconds:  c.TimeoutSeconds,
		MemoryBytes:     c.Asked.MemoryBytes,
		CPUMillicores:   c.Asked.CPUMillicores,
		MemoryKills:     c.MemoryKills,
		ContentHash:     c.ContentHash,
		DependentsCheck: pkgevents.DependentsCheckOf(c.DependentsCheck),

		OverridesFullRefreshSetting: c.OverridesFullRefreshSetting,
		SeedLoadMacro:               c.SeedLoadMacro,

		ReleaseID:    c.ReleaseID,
		TaskReadyAt:  c.TaskReadyAt,
		DispatchedAt: c.DispatchedAt,
	}
}

// ToDomain maps a decoded DTO back to the domain command.
func (d DeployTaskDTO) ToDomain() command.DeployTask {
	return command.DeployTask{
		TaskID:          d.TaskID,
		RunID:           d.RunID,
		ScheduleName:    d.ScheduleName,
		ProjectName:     d.ProjectName,
		SchemaName:      d.SchemaName,
		TableName:       d.TableName,
		JobName:         d.JobName,
		NodeType:        d.NodeType,
		ImageTag:        d.ImageTag,
		ImageDigest:     d.ImageDigest,
		SecretRef:       d.SecretRef,
		Attempt:         d.Attempt,
		Operation:       d.Operation,
		TimeoutSeconds:  d.TimeoutSeconds,
		Asked:           pkgmodel.JobAmounts{MemoryBytes: d.MemoryBytes, CPUMillicores: d.CPUMillicores},
		MemoryKills:     d.MemoryKills,
		ContentHash:     d.ContentHash,
		DependentsCheck: d.DependentsCheck.ToDomain(),

		OverridesFullRefreshSetting: d.OverridesFullRefreshSetting,
		SeedLoadMacro:               d.SeedLoadMacro,

		ReleaseID:    d.ReleaseID,
		TaskReadyAt:  d.TaskReadyAt,
		DispatchedAt: d.DispatchedAt,
	}
}

// ValidationDeployTaskDTO is the JSON shape of command.ValidationDeployTask as
// stored in the deployments.job_params JSONB column for a validation,
// seed-build, or compile deployment.
type ValidationDeployTaskDTO struct {
	ReleaseID            string `json:"release_id"`
	NodeID               string `json:"node_id"`
	ProjectName          string `json:"project_name"`
	ReleaseProject       string `json:"release_project"`
	Fix                  bool   `json:"fix,omitempty"`
	ChangedByFix         bool   `json:"changed_by_fix,omitempty"`
	SchemaName           string `json:"schema_name"`
	TableName            string `json:"table_name"`
	NodeType             string `json:"node_type"`
	ImageTag             string `json:"image_tag"`
	ImageDigest          string `json:"image_digest,omitempty"`
	JobName              string `json:"job_name"`
	CandidateSchema      string `json:"candidate_schema"`
	CandidateArtifactURI string `json:"candidate_artifact_uri"`
	// CandidateTables is stored as the request carried it, so a validation Job
	// created after a restart points the same tables at the candidate schema.
	CandidateTables     [][2]string `json:"candidate_tables,omitempty"`
	ValidationOp        string      `json:"validation_op"`
	ProdSchema          string      `json:"prod_schema"`
	UpstreamNodeIDs     []string    `json:"upstream_node_ids"`
	ManifestS3URI       string      `json:"manifest_s3_uri"`
	ParseProdS3URI      string      `json:"parse_prod_s3_uri,omitempty"`
	ParseCandidateS3URI string      `json:"parse_candidate_s3_uri,omitempty"`
	SourceOverlayURI    string      `json:"source_overlay_uri,omitempty"`
	// ManifestUniqueID, OriginalFilePath and DbtName are dbt's own names of a
	// model or snapshot the project's own dbt builds; omitted for every other
	// node and leg.
	ManifestUniqueID string `json:"manifest_unique_id,omitempty"`
	OriginalFilePath string `json:"original_file_path,omitempty"`
	DbtName          string `json:"dbt_name,omitempty"`
	// DependentsCheck is stored in the shape the request carried it, so a
	// seed-build Job created after a restart runs the same dependents check.
	DependentsCheck *pkgevents.DependentsCheck `json:"dependents_check,omitempty"`
	// Tables are a table check's tables; omitted for every other leg.
	Tables []string `json:"tables,omitempty"`
	// MemoryBytes and CPUMillicores are the memory and the CPU the seed of a
	// seed build, or the dbt model or snapshot of a validation, asks for;
	// omitted for every other leg.
	MemoryBytes   int64 `json:"memory_bytes,omitempty"`
	CPUMillicores int64 `json:"cpu_millicores,omitempty"`
}

// ValidationDeployTaskFromDomain maps a domain command to its DTO.
func ValidationDeployTaskFromDomain(c command.ValidationDeployTask) ValidationDeployTaskDTO {
	return ValidationDeployTaskDTO{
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
		JobName:              c.JobName,
		CandidateSchema:      c.CandidateSchema,
		CandidateArtifactURI: c.CandidateArtifactURI,
		CandidateTables:      c.CandidateTables,
		ValidationOp:         c.ValidationOp,
		ProdSchema:           c.ProdSchema,
		UpstreamNodeIDs:      c.UpstreamNodeIDs,
		ManifestS3URI:        c.ManifestS3URI,
		ParseProdS3URI:       c.ParseProdS3URI,
		ParseCandidateS3URI:  c.ParseCandidateS3URI,
		SourceOverlayURI:     c.SourceOverlayURI,
		ManifestUniqueID:     c.ManifestUniqueID,
		OriginalFilePath:     c.OriginalFilePath,
		DbtName:              c.DbtName,
		DependentsCheck:      pkgevents.DependentsCheckOf(c.DependentsCheck),
		Tables:               c.Tables,
		MemoryBytes:          c.Asked.MemoryBytes,
		CPUMillicores:        c.Asked.CPUMillicores,
	}
}

// ToDomain maps a decoded DTO back to the domain command.
func (d ValidationDeployTaskDTO) ToDomain() command.ValidationDeployTask {
	return command.ValidationDeployTask{
		ReleaseID:            d.ReleaseID,
		NodeID:               d.NodeID,
		ProjectName:          d.ProjectName,
		ReleaseProject:       d.ReleaseProject,
		Fix:                  d.Fix,
		ChangedByFix:         d.ChangedByFix,
		SchemaName:           d.SchemaName,
		TableName:            d.TableName,
		NodeType:             d.NodeType,
		ImageTag:             d.ImageTag,
		ImageDigest:          d.ImageDigest,
		JobName:              d.JobName,
		CandidateSchema:      d.CandidateSchema,
		CandidateArtifactURI: d.CandidateArtifactURI,
		CandidateTables:      d.CandidateTables,
		ValidationOp:         d.ValidationOp,
		ProdSchema:           d.ProdSchema,
		UpstreamNodeIDs:      d.UpstreamNodeIDs,
		ManifestS3URI:        d.ManifestS3URI,
		ParseProdS3URI:       d.ParseProdS3URI,
		ParseCandidateS3URI:  d.ParseCandidateS3URI,
		SourceOverlayURI:     d.SourceOverlayURI,
		ManifestUniqueID:     d.ManifestUniqueID,
		OriginalFilePath:     d.OriginalFilePath,
		DbtName:              d.DbtName,
		DependentsCheck:      d.DependentsCheck.ToDomain(),
		Tables:               d.Tables,
		Asked:                pkgmodel.JobAmounts{MemoryBytes: d.MemoryBytes, CPUMillicores: d.CPUMillicores},
	}
}

// WorkerJobDTO is the JSON shape of command.WorkerJob as stored in the
// deployments.job_params JSONB column of a schema Job's or a dependents drop's
// try. Its tenant lives in the row's tenant_id column.
type WorkerJobDTO struct {
	JobName         string   `json:"job_name"`
	Project         string   `json:"project"`
	Try             int      `json:"try"`
	ReleaseID       string   `json:"release_id,omitempty"`
	CandidateSchema string   `json:"candidate_schema,omitempty"`
	Gates           string   `json:"gates,omitempty"`
	DropFor         string   `json:"drop_for,omitempty"`
	Schema          string   `json:"schema,omitempty"`
	Table           string   `json:"table,omitempty"`
	Objects         []string `json:"objects,omitempty"`
}

// WorkerJobFromDomain maps a domain command to its DTO.
func WorkerJobFromDomain(c command.WorkerJob) WorkerJobDTO {
	return WorkerJobDTO{JobName: c.JobName, Project: c.Project, Try: c.Try, ReleaseID: c.ReleaseID, CandidateSchema: c.CandidateSchema,
		Gates: c.Gates, DropFor: c.DropFor, Schema: c.Schema, Table: c.Table, Objects: c.Objects}
}

// ToDomain maps a decoded DTO back to the domain command, with tenantID, the
// tenant of the row.
func (d WorkerJobDTO) ToDomain(tenantID string) command.WorkerJob {
	return command.WorkerJob{TenantID: tenantID, JobName: d.JobName, Project: d.Project, Try: d.Try, ReleaseID: d.ReleaseID,
		CandidateSchema: d.CandidateSchema, Gates: d.Gates, DropFor: d.DropFor, Schema: d.Schema, Table: d.Table, Objects: d.Objects}
}
