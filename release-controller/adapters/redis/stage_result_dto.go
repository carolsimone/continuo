package redis

import (
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/release-controller/service/handlers"
)

// stageNodeResultDTO is the JSON shape of one per_node entry on the aggregate
// events of the compile and seed-build legs (compile.completed:v1 and
// seed.build.completed:v1). The validation leg tells its nodes' results on
// validation.result:v1 in a shape of its own (handlers.NodeValidationResultInput).
type stageNodeResultDTO struct {
	NodeID        string `json:"node_id"`
	Status        string `json:"status"` // "ok" or "failed"
	DBTLogURI     string `json:"dbt_log_uri,omitempty"`
	RunResultsURI string `json:"run_results_uri,omitempty"`
	AttemptID     string `json:"attempt_id,omitempty"`
	DurationMS    int64  `json:"duration_ms,omitempty"`

	// FailedContainer attributes a compile-leg failure to the pod container
	// that failed first, one of the names pkg/compileleg declares. Empty for
	// successes and for non-compile legs.
	FailedContainer string `json:"failed_container,omitempty"`

	// FailureReason is the failure_reason the failed container named on its
	// termination message, sent only when it named one.
	FailureReason string `json:"failure_reason,omitempty"`

	// DependentsCheck is what the dependents check of a seed found in the warehouse,
	// sent on the seed-build leg's entry of a seed that asked for one.
	DependentsCheck *events.DependentsCheckFindings `json:"dependents_check,omitempty"`
}

// stageNodeResultsToInput maps the decoded per-node wire entries to the
// handler's input values, preserving the nil vs non-nil-empty distinction: an
// absent per_node key decodes to a nil slice, and an explicit empty array
// decodes to a non-nil empty slice.
func stageNodeResultsToInput(in []stageNodeResultDTO) []handlers.NodeResult {
	if in == nil {
		return nil
	}
	out := make([]handlers.NodeResult, len(in))
	for i, n := range in {
		out[i] = handlers.NodeResult{
			NodeID:          n.NodeID,
			Status:          n.Status,
			DBTLogURI:       n.DBTLogURI,
			RunResultsURI:   n.RunResultsURI,
			AttemptID:       n.AttemptID,
			DurationMS:      n.DurationMS,
			FailedContainer: n.FailedContainer,
			FailureReason:   pkgmodel.FailureReason(n.FailureReason),
			DependentsCheck: n.DependentsCheck.ToDomain(),
		}
	}
	return out
}
