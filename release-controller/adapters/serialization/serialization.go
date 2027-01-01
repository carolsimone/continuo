// Package serialization holds the wire- and persistence-facing DTOs for
// release-controller's boundary types, keeping the domain packages (releasecheck,
// release) free of json struct tags. The Postgres repositories (JSONB columns),
// the HTTP read handlers (response bodies) and the release.rejected:v1 encoder
// map through these DTOs, so the on-disk and on-the-wire byte shapes are fixed
// here rather than on the domain types.
package serialization

import (
	"time"

	"github.com/carolsimone/continuo/release-controller/domain/releasecheck"
)

// NodeValidationResultDTO is the JSON shape of one releasecheck.NodeValidationResult
// as it is stored in the release_checks.per_node_results JSONB column and
// returned in the GET /releases and GET /release-checks response bodies.
type NodeValidationResultDTO struct {
	Stage         string   `json:"stage,omitempty"`
	NodeID        string   `json:"node_id"`
	Status        string   `json:"status"`
	DBTLogURI     string   `json:"dbt_log_uri,omitempty"`
	RunResultsURI string   `json:"run_results_uri,omitempty"`
	AttemptID     string   `json:"attempt_id,omitempty"`
	DurationMS    int64    `json:"duration_ms,omitempty"`
	FilePath      string   `json:"file_path,omitempty"`
	NodeType      string   `json:"node_type,omitempty"`
	Detail        string   `json:"detail,omitempty"`
	Warnings      []string `json:"warnings,omitempty"`
}

// NodeValidationResultsFromDomain maps a slice of domain results to DTOs. A nil
// input maps to a nil slice so it serialises as JSON null, exactly as a marshal
// of the domain slice did; a non-nil empty slice stays a non-nil empty slice so
// it serialises as [].
func NodeValidationResultsFromDomain(in []releasecheck.NodeValidationResult) []NodeValidationResultDTO {
	if in == nil {
		return nil
	}
	out := make([]NodeValidationResultDTO, len(in))
	for i, n := range in {
		out[i] = NodeValidationResultDTO{
			Stage:         n.Stage,
			NodeID:        n.NodeID,
			Status:        n.Status,
			DBTLogURI:     n.DBTLogURI,
			RunResultsURI: n.RunResultsURI,
			AttemptID:     n.AttemptID,
			DurationMS:    n.DurationMS,
			FilePath:      n.FilePath,
			NodeType:      n.NodeType,
			Detail:        n.Detail,
			Warnings:      n.Warnings,
		}
	}
	return out
}

// NodeValidationResultsToDomain maps decoded DTOs back to domain results, with
// the same nil/empty distinction as NodeValidationResultsFromDomain.
func NodeValidationResultsToDomain(in []NodeValidationResultDTO) []releasecheck.NodeValidationResult {
	if in == nil {
		return nil
	}
	out := make([]releasecheck.NodeValidationResult, len(in))
	for i, d := range in {
		out[i] = releasecheck.NodeValidationResult{
			Stage:         d.Stage,
			NodeID:        d.NodeID,
			Status:        d.Status,
			DBTLogURI:     d.DBTLogURI,
			RunResultsURI: d.RunResultsURI,
			AttemptID:     d.AttemptID,
			DurationMS:    d.DurationMS,
			FilePath:      d.FilePath,
			NodeType:      d.NodeType,
			Detail:        d.Detail,
			Warnings:      d.Warnings,
		}
	}
	return out
}

// TransitionDTO is the JSON shape of one releasecheck.Transition as it is stored in
// the release_checks.transitions JSONB column and returned in the
// transitions field of the GET /releases and GET /release-checks responses.
// To is a plain string: releasecheck.Status marshals identically, and the DTO keeps
// the domain type out of the wire contract.
type TransitionDTO struct {
	To string    `json:"to"`
	At time.Time `json:"at"`
}

// TransitionsFromDomain maps domain transitions to DTOs, preserving the nil vs
// non-nil-empty distinction so the marshalled bytes are unchanged.
func TransitionsFromDomain(in []releasecheck.Transition) []TransitionDTO {
	if in == nil {
		return nil
	}
	out := make([]TransitionDTO, len(in))
	for i, t := range in {
		out[i] = TransitionDTO{To: string(t.To), At: t.At}
	}
	return out
}

// TransitionsToDomain maps decoded DTOs back to domain transitions.
func TransitionsToDomain(in []TransitionDTO) []releasecheck.Transition {
	if in == nil {
		return nil
	}
	out := make([]releasecheck.Transition, len(in))
	for i, d := range in {
		out[i] = releasecheck.Transition{To: releasecheck.Status(d.To), At: d.At}
	}
	return out
}
