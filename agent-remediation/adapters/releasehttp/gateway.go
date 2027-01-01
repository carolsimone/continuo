// Package releasehttp implements ports.ReleaseChecks and
// ports.ReleaseReader over release-controller's public HTTP API.
package releasehttp

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/carolsimone/continuo/agent-remediation/domain/fix"
	"github.com/carolsimone/continuo/agent-remediation/service/ports"
)

// maxReleaseBodyBytes bounds how much of a release-controller response this
// gateway reads. A release holds the result of every node its release check
// validated, with the node's failure message and its release check warnings, so
// the answer grows with the project: a node with the longest message and the most
// warnings takes about 10 KiB of it, and the cap leaves room for 3,000 of those, or
// for 25,000 nodes with three warnings each. Reading an answer takes about four times
// its size in memory, and two can be read at once, which the cap keeps well inside
// the 512 MiB the chart gives the pod. An answer over the cap is an error (getJSON).
const maxReleaseBodyBytes = 32 << 20 // 32 MiB

// Gateway implements ports.ReleaseChecks and ports.ReleaseReader
// against a release-controller HTTP endpoint.
type Gateway struct {
	baseURL  string
	hc       *http.Client
	evidence ports.EvidenceReader
}

var (
	_ ports.ReleaseChecks = (*Gateway)(nil)
	_ ports.ReleaseReader = (*Gateway)(nil)
)

// NewGateway builds a Gateway. baseURL is release-controller's HTTP root
// (e.g. http://release-controller:8088); evidence resolves a validation
// node's run_results_uri to the sentinel JSON a failed check's NodeErrors is
// built from.
func NewGateway(baseURL string, evidence ports.EvidenceReader, hc *http.Client) *Gateway {
	if hc == nil {
		hc = http.DefaultClient
	}
	return &Gateway{baseURL: strings.TrimRight(baseURL, "/"), hc: hc, evidence: evidence}
}

// releaseCheckBody is the POST /release-checks wire shape.
type releaseCheckBody struct {
	CheckID           string `json:"check_id"`
	Project           string `json:"project"`
	ImageTag          string `json:"image_tag"`
	ImageDigest       string `json:"image_digest,omitempty"`
	Kind              string `json:"kind"`
	VerifiesReleaseID string `json:"verifies_release_id"`
	Round             int    `json:"round"`
	Try               int    `json:"try"`
	SourceOverlayURI  string `json:"source_overlay_uri,omitempty"`
}

// Submit posts a release check. 202 — including release-controller's
// idempotent already-known case — is success; any other status is an error
// carrying the response body.
func (g *Gateway) Submit(ctx context.Context, r ports.ReleaseCheckRequest) error {
	if r.Kind == "" {
		return fmt.Errorf("submit release check %s: kind is required", r.CheckID)
	}
	raw, err := json.Marshal(releaseCheckBody{
		CheckID: r.CheckID, Project: r.Project, ImageTag: r.Image.Tag, ImageDigest: r.Image.Digest, Kind: r.Kind,
		VerifiesReleaseID: r.VerifiesReleaseID, Round: r.Round, Try: r.Try, SourceOverlayURI: r.SourceOverlayURI,
	})
	if err != nil {
		return fmt.Errorf("marshal release check %s: %w", r.CheckID, err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, g.baseURL+"/release-checks", bytes.NewReader(raw))
	if err != nil {
		return fmt.Errorf("build release check request %s: %w", r.CheckID, err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := g.hc.Do(req)
	if err != nil {
		return fmt.Errorf("submit release check %s: %w", r.CheckID, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusAccepted {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("submit release check %s: status %d: %s", r.CheckID, resp.StatusCode, errBody)
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxReleaseBodyBytes))
	return nil
}

// checkNodeResult mirrors a per_node_results entry, narrowed to what Status reads.
type checkNodeResult struct {
	Stage         string `json:"stage"`
	NodeID        string `json:"node_id"`
	Status        string `json:"status"`
	RunResultsURI string `json:"run_results_uri"`
	// Detail is the leg's own diagnostic, populated only for a parse-stage
	// entry: the parser rejected the node before any Job ran, so there is no
	// run_results_uri to read and this text is the only error the failure
	// produces.
	Detail string `json:"detail"`
}

// checkResponse mirrors GET /release-checks/{id}, narrowed to what Status reads.
type checkResponse struct {
	Status         string            `json:"status"`
	ActivatedAt    string            `json:"activated_at"`
	FailReason     string            `json:"fail_reason"`
	FailDetail     string            `json:"fail_detail"`
	FailingNodes   []string          `json:"failing_nodes"`
	PerNodeResults []checkNodeResult `json:"per_node_results"`
}

// phaseOf maps a check status onto the phase the fix records.
func phaseOf(status string) fix.Phase {
	switch status {
	case "received":
		return fix.PhaseQueued
	case "passed":
		return fix.PhasePassed
	case "failed":
		return fix.PhaseFailed
	default: // compiling, parsing, checking_tables, seed_building, validating
		return fix.PhaseRunning
	}
}

// Status reads a release check and reports its phase, when it started,
// and — for a failed check — the error text of each node the failure names and
// the check's own reason and detail.
func (g *Gateway) Status(ctx context.Context, checkID string) (ports.ReleaseCheckStatus, error) {
	var check checkResponse
	if err := g.getJSON(ctx, "/release-checks/"+checkID, &check); err != nil {
		return ports.ReleaseCheckStatus{}, err
	}
	st := ports.ReleaseCheckStatus{Phase: phaseOf(check.Status)}
	if check.ActivatedAt != "" {
		at, err := time.Parse(time.RFC3339, check.ActivatedAt)
		if err != nil {
			return ports.ReleaseCheckStatus{}, fmt.Errorf("release check %s: activated_at %q: %w", checkID, check.ActivatedAt, err)
		}
		st.ActivatedAt = at
	}
	if st.Phase == fix.PhaseFailed {
		st.NodeErrors = g.nodeErrors(ctx, check)
		st.CheckError = failFallback(check)
	}
	return st, nil
}

// failFallback is the check's own "reason — detail" text: the error of a node
// the failure names without a text of its own, and the check error of a failure
// that names no node.
func failFallback(check checkResponse) string {
	switch {
	case check.FailDetail == "":
		return check.FailReason
	case check.FailReason == "":
		return check.FailDetail
	}
	return check.FailReason + " — " + check.FailDetail
}

// nodeErrors builds the failing-node -> error-text map for a failed check, so a
// rejected try records why each node it addressed failed and the next
// try is shown it. Every node release-controller names in failing_nodes
// starts out with the check-level fail reason and detail: a rejection that
// release-controller decides itself (duplicate_table) names its nodes there
// and records no failing per-node result at all. Each per-node result that did
// not pass then sets its node's text from its own stage:
//   - validation: the error is the sentinel JSON's message, read from the
//     entry's run_results_uri through the EvidenceReader.
//   - parse: the parser rejected the node before any Job ran, so there is no
//     run_results_uri; the error is the entry's inline detail.
//   - compile and seed_build carry their error only in a raw dbt log, which is
//     not a per-node text, so the node keeps the check-level reason and detail.
//
// Either source falls back to the check-level reason and detail when it yields
// no text (an empty or missing URI, an unreadable body, an empty detail).
func (g *Gateway) nodeErrors(ctx context.Context, check checkResponse) map[string]string {
	fallback := failFallback(check)
	out := make(map[string]string)
	if fallback != "" {
		for _, id := range check.FailingNodes {
			if id != "" {
				out[id] = fallback
			}
		}
	}
	for _, n := range check.PerNodeResults {
		if n.Status == "ok" {
			continue
		}
		var msg string
		switch n.Stage {
		case "validation":
			msg = g.fetchMessage(ctx, n.RunResultsURI)
		case "parse":
			msg = n.Detail
		}
		if msg == "" {
			msg = fallback
		}
		out[n.NodeID] = msg
	}
	return out
}

// sentinelResult is the cross-language structured validation-result contract
// (continuo_validation_contract/result.py on the python side, pkg/validationresult
// in Go): the JSON execution-controller extracts from a validation pod's sentinel-framed
// stdout block and uploads verbatim to run_results_uri.
type sentinelResult struct {
	Status  string `json:"status"`
	Message string `json:"message"`
}

// parseSentinelResult locates the structured validation-result record inside an
// uploaded run-results object.
//
// What is stored at run_results_uri is the raw text captured between the
// validation pod's sentinel markers, so it can carry a stderr/log preamble
// before the JSON and further output after it. Unmarshalling the whole body
// strictly fails on any of that and costs the caller the node's real error
// text, so the object is located instead: scan from each '{', decode a single
// JSON value (ignoring trailing content), and accept the first that yields a
// status-bearing record. A preamble containing braces of its own therefore
// decodes to a record with no status and is skipped rather than accepted.
//
// ok is false for a body holding no such object, which is a genuine miss the
// caller answers by falling back to the check-level fail text.
func parseSentinelResult(raw []byte) (sentinelResult, bool) {
	for start := bytes.IndexByte(raw, '{'); start >= 0; {
		var sr sentinelResult
		if err := json.NewDecoder(bytes.NewReader(raw[start:])).Decode(&sr); err == nil && sr.Status != "" {
			return sr, true
		}
		next := bytes.IndexByte(raw[start+1:], '{')
		if next < 0 {
			break
		}
		start += next + 1
	}
	return sentinelResult{}, false
}

// fetchMessage resolves a validation node's run_results_uri to its sentinel
// JSON's message. Any failure to fetch or parse degrades to "" rather than an
// error, since a missing/unreadable structured result is not itself the
// caller's fault — nodeErrors falls back to the check-level fail detail.
func (g *Gateway) fetchMessage(ctx context.Context, uri string) string {
	if uri == "" {
		return ""
	}
	raw, err := g.evidence.Fetch(ctx, uri)
	if err != nil {
		return ""
	}
	sr, ok := parseSentinelResult([]byte(raw))
	if !ok {
		return ""
	}
	return sr.Message
}

// releaseNodeResult mirrors a per_node_results entry of GET /releases/{id}
// (release-controller's release.NodeValidationResult), narrowed to what
// FailingNodes reads.
type releaseNodeResult struct {
	Stage         string `json:"stage"`
	NodeID        string `json:"node_id"`
	Status        string `json:"status"`
	RunResultsURI string `json:"run_results_uri"`
}

// releaseResponse mirrors GET /releases/{id}, narrowed to what Image,
// FailingNodes and ContractBundle read.
type releaseResponse struct {
	ImageTags            map[string]string   `json:"image_tags"`
	ImageDigests         map[string]string   `json:"image_digests"`
	ContractBundleURI    string              `json:"contract_bundle_uri"`
	ContractBundleSHA256 string              `json:"contract_bundle_sha256"`
	RejectReason         string              `json:"reject_reason"`
	RejectDetail         string              `json:"reject_detail"`
	FailingNodes         []string            `json:"failing_nodes"`
	PerNode              []releaseNodeResult `json:"per_node_results"`
}

// Image returns image_tags[project] and image_digests[project] of the
// candidate release releaseID; the digest is empty when the release named
// none for the project.
func (g *Gateway) Image(ctx context.Context, releaseID, project string) (ports.Image, error) {
	rel, err := g.getRelease(ctx, releaseID)
	if err != nil {
		return ports.Image{}, err
	}
	tag, ok := rel.ImageTags[project]
	if !ok || tag == "" {
		return ports.Image{}, fmt.Errorf("release %s has no image tag for project %q", releaseID, project)
	}
	return ports.Image{Tag: tag, Digest: rel.ImageDigests[project]}, nil
}

// ContractBundle returns contract_bundle_uri and contract_bundle_sha256 of the
// candidate release releaseID, both empty while no parse of the release ended
// ok.
func (g *Gateway) ContractBundle(ctx context.Context, releaseID string) (string, string, error) {
	rel, err := g.getRelease(ctx, releaseID)
	if err != nil {
		return "", "", err
	}
	return rel.ContractBundleURI, rel.ContractBundleSHA256, nil
}

// getRelease fetches and decodes GET /releases/{releaseID}.
func (g *Gateway) getRelease(ctx context.Context, releaseID string) (releaseResponse, error) {
	var rel releaseResponse
	if err := g.getJSON(ctx, "/releases/"+releaseID, &rel); err != nil {
		return releaseResponse{}, err
	}
	return rel, nil
}

// releaseFailFallback combines the release's reject_reason and reject_detail
// into one human-readable string, the same "reason — detail" shape ui's
// ReleaseDetailPage renders, so a node whose own structured result can't be
// resolved — or that release-controller named only in failing_nodes, with no
// per_node_results entry of its own — still carries a meaningful error text.
func releaseFailFallback(rel releaseResponse) string {
	switch {
	case rel.RejectDetail == "":
		return rel.RejectReason
	case rel.RejectReason == "":
		return rel.RejectDetail
	}
	return rel.RejectReason + " — " + rel.RejectDetail
}

// FailingNodes returns the ORIGINAL candidate release's failing validation
// nodes: node_id -> error text, one entry per node release-controller
// recorded as failing. Every id in failing_nodes starts out mapped to the
// release-level fallback text; per_node_results then overwrites each
// validation-stage entry that did not pass with its own text — the sentinel
// JSON's message, read from its run_results_uri through the EvidenceReader,
// or the same fallback when that read yields nothing. A node
// release-controller named in failing_nodes without a validation-stage result
// of its own (a compile or duplicate_table rejection, which reports failing
// nodes with no per-node validation detail) is left at the fallback.
func (g *Gateway) FailingNodes(ctx context.Context, releaseID string) (map[string]string, error) {
	rel, err := g.getRelease(ctx, releaseID)
	if err != nil {
		return nil, err
	}
	fallback := releaseFailFallback(rel)
	out := make(map[string]string, len(rel.FailingNodes))
	for _, id := range rel.FailingNodes {
		out[id] = fallback
	}
	for _, n := range rel.PerNode {
		if n.Stage != "validation" || n.Status == "ok" {
			continue
		}
		msg := g.fetchMessage(ctx, n.RunResultsURI)
		if msg == "" {
			msg = fallback
		}
		out[n.NodeID] = msg
	}
	return out, nil
}

// getJSON fetches and decodes one release-controller resource.
func (g *Gateway) getJSON(ctx context.Context, path string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, g.baseURL+path, nil)
	if err != nil {
		return fmt.Errorf("build request %s: %w", path, err)
	}
	resp, err := g.hc.Do(req)
	if err != nil {
		return fmt.Errorf("get %s: %w", path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("get %s: status %d: %s", path, resp.StatusCode, errBody)
	}
	body := &io.LimitedReader{R: resp.Body, N: maxReleaseBodyBytes}
	if err := json.NewDecoder(body).Decode(out); err != nil {
		if body.N == 0 {
			return fmt.Errorf("get %s: the answer is over the %d MiB this gateway reads", path, maxReleaseBodyBytes>>20)
		}
		return fmt.Errorf("get %s: decode: %w", path, err)
	}
	return nil
}
