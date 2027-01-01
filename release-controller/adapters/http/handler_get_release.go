package http

import (
	"encoding/json"
	"net/http"

	"github.com/carolsimone/continuo/release-controller/adapters/serialization"
	"github.com/carolsimone/continuo/release-controller/domain/releasecheck"
)

// getReleaseResponse builds the JSON object returned by GET /releases/{id}.
func getReleaseResponse(rel *releasecheck.Check) map[string]any {
	body := map[string]any{
		"release_id":          rel.ID(),
		"status":              string(rel.Status()),
		"changed_project":     rel.ChangedProject(),
		"manifest_kind":       string(rel.ManifestKind()),
		"transitions":         serialization.TransitionsFromDomain(rel.Transitions()),
		"validation_node_ids": rel.ValidationNodeIDs(),
		"reject_reason":       rel.FailReason(),
		"reject_detail":       rel.FailDetail(),
		"failing_nodes":       rel.FailingNodes(),
		"per_node_results":    serialization.NodeValidationResultsFromDomain(rel.PerNodeResults()),
		"image_tags":          rel.ImageTags(),
		"image_digests":       rel.ImageDigests(),
		"bootstrap":           rel.IsBootstrap(),
		"rebaseline":          rel.IsRebaseline(),
		"repo":                rel.Repo(),
		"commit_sha":          rel.CommitSHA(),
		"round":               rel.Round(),
		"notices":             serialization.NoticesFromDomain(rel.Notices()),
		"warnings":            serialization.WarningsFromDomain(rel.Warnings()),
		// continuo_contracts is the version of the continuo-contracts library that
		// read the release's contracts, empty until the parse ends. The contract
		// bundle is empty until a parse that ended ok names one.
		"continuo_contracts":     rel.ContinuoContracts(),
		"contract_bundle_uri":    rel.CandidateContractBundle().URI,
		"contract_bundle_sha256": rel.CandidateContractBundle().SHA256,
	}
	addParseTimings(body, rel.ParseTimings())
	return body
}

func (s *Server) handleGetRelease(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	// Each request gets its own UoW; no Begin is called — the repo uses the
	// connection pool directly for this read-only path.
	u := s.deps.NewUoW()
	rel, err := u.ReleaseCheckRepo().Get(r.Context(), id)
	if err != nil || rel == nil || rel.Kind() != releasecheck.KindCandidate {
		http.Error(w, "release not found", http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(getReleaseResponse(rel))
}
