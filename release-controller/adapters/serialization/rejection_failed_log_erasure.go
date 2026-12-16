package serialization

import (
	"encoding/json"
	"fmt"

	"github.com/carolsimone/continuo/release-controller/domain/releasecheck"
	"github.com/carolsimone/continuo/release-controller/service/ports"
)

var _ ports.RejectionPayloadEraser = ReleaseRejectedJSON{}

// failureTextKeys are the keys of a per_node entry, in any rejection shape,
// that hold a node's failure text or the address of a log.
var failureTextKeys = []string{"detail", "dbt_log_uri", "run_results_uri"}

// EraseFailureText blanks the failure text and log addresses of each per_node
// entry scope covers, and error_detail when eraseErrorDetail is set. A key is
// blanked to "" rather than removed, so every shape keeps its keys and a reader
// decodes an erased body as it decodes any other. Keys are re-encoded in sorted
// order; every value the failed-log erasure does not blank keeps its bytes.
func (ReleaseRejectedJSON) EraseFailureText(payload []byte, scope releasecheck.FailedLogErasureScope, eraseErrorDetail bool) ([]byte, bool, error) {
	var body map[string]json.RawMessage
	if err := json.Unmarshal(payload, &body); err != nil {
		return nil, false, fmt.Errorf("decode rejection payload: %w", err)
	}
	changed := eraseErrorDetail && blankString(body, "error_detail")
	if raw, ok := body["per_node"]; ok && string(raw) != "null" {
		var nodes []map[string]json.RawMessage
		if err := json.Unmarshal(raw, &nodes); err != nil {
			return nil, false, fmt.Errorf("decode rejection payload per_node: %w", err)
		}
		nodesChanged := false
		for _, n := range nodes {
			var id string
			if err := json.Unmarshal(n["node_id"], &id); err != nil {
				return nil, false, fmt.Errorf("decode rejection payload node_id: %w", err)
			}
			if !scope.Covers(id) {
				continue
			}
			for _, key := range failureTextKeys {
				if blankString(n, key) {
					nodesChanged = true
				}
			}
		}
		if nodesChanged {
			encoded, err := json.Marshal(nodes)
			if err != nil {
				return nil, false, fmt.Errorf("encode rejection payload per_node: %w", err)
			}
			body["per_node"] = encoded
			changed = true
		}
	}
	if !changed {
		return payload, false, nil
	}
	out, err := json.Marshal(body)
	if err != nil {
		return nil, false, fmt.Errorf("encode rejection payload: %w", err)
	}
	return out, true, nil
}

// blankString sets obj[key] to "" when it holds a non-empty string, and
// reports whether it did.
func blankString(obj map[string]json.RawMessage, key string) bool {
	raw, ok := obj[key]
	if !ok {
		return false
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil || s == "" {
		return false
	}
	obj[key] = json.RawMessage(`""`)
	return true
}
