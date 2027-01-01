package serialization

import "github.com/carolsimone/continuo/release-controller/domain/releasecheck"

// WarningDTO is the JSON shape of one releasecheck.Warning in the warnings field of the
// GET /releases and GET /release-checks response bodies.
type WarningDTO struct {
	NodeID  string `json:"node_id"`
	Message string `json:"message"`
}

// WarningsFromDomain maps a check's warnings to DTOs. It returns an empty list, never a
// nil one, so a check with no warnings serialises as [].
func WarningsFromDomain(in []releasecheck.Warning) []WarningDTO {
	out := make([]WarningDTO, 0, len(in))
	for _, w := range in {
		out = append(out, WarningDTO{NodeID: w.NodeID, Message: w.Message})
	}
	return out
}
