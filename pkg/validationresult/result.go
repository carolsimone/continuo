package validationresult

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
)

// Result is the structured validation-result contract's JSON body, decoded
// from between the sentinel markers. The validation pod and the python
// production harness both emit it via
// continuo_engine_contract/result.py's result_block(); execution-controller
// uploads it as run_results_uri and prefers its message as a failed task's
// error_message, and remediation reads it back to classify the failure.
// status uses dbt's RunStatus vocabulary.
type Result struct {
	SchemaVersion int    `json:"schema_version"`
	Status        string `json:"status"`
	Message       string `json:"message"`
	Failures      int    `json:"failures"`
	UniqueID      string `json:"unique_id"`
	// Reason is a machine-readable cause the pod names, empty when it names none;
	// the python harness writes image_contract_mismatch when its image does not
	// hash to the dispatched content_hash, and continuo-dbt empty_run_refused
	// when a release check cannot run the project's dbt with no rows.
	Reason string `json:"reason"`
	// Warnings are what the pod warns about its node, one sentence each. They
	// fail nothing, and a block of any status can carry them; read_columns names
	// each column of a dbt contract that can be too small for its model's SQL.
	Warnings []string `json:"warnings,omitempty"`
}

// supportedRunStatuses is the structured-result contract's status
// vocabulary — dbt's RunStatus, per continuo_engine_contract/result.py's
// docstring. Parse accepts a candidate only when its status is one of these.
var supportedRunStatuses = map[string]bool{
	"success": true,
	"error":   true,
	"fail":    true,
	"skipped": true,
}

// Split removes the result block from a container's log and returns the log
// without it and the text between the block's markers, trimmed of the white
// space at its ends. The block runs from the first begin marker to the first
// end marker that starts after that begin marker ends: the two markers share
// their "===", so an end marker can start inside the begin marker, and that
// one is not the block's end. The log has no block when an end marker starts
// before the first begin marker, or when no end marker starts after it ends
// (a production dbt Job, an image that prints no block, a log cut short):
// Split then returns the log unchanged and an empty block, and the caller
// keeps only the text log.
func Split(log string) (cleanLog, structuredJSON string) {
	bi := strings.Index(log, SentinelBegin)
	if bi < 0 {
		return log, ""
	}
	if ei := strings.Index(log, SentinelEnd); ei < bi {
		// The log holds no end marker, or one that starts before the begin marker.
		return log, ""
	}
	blockStart := bi + len(SentinelBegin)
	blockLen := strings.Index(log[blockStart:], SentinelEnd)
	if blockLen < 0 {
		return log, ""
	}
	ei := blockStart + blockLen
	return log[:bi] + log[ei+len(SentinelEnd):], strings.TrimSpace(log[blockStart:ei])
}

// Block is r as a Go program prints it: its JSON on one line between the
// markers, each on a line of its own, with SchemaVersion in place of r's.
// Characters HTML reads as its own stay as they are, so a secret in the message
// keeps the form the masking of the container's output looks for.
func Block(r Result) string {
	r.SchemaVersion = SchemaVersion
	var out strings.Builder
	out.WriteString(SentinelBegin + "\n")
	enc := json.NewEncoder(&out)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(r) // a Result holds only strings and numbers, which always encode
	out.WriteString(SentinelEnd + "\n")
	return out.String()
}

// Parse decodes the JSON object inside a structured validation-result block
// (typically the string Split already isolated between the sentinel
// markers). Real pod logs can carry a stderr preamble before the JSON
// object, and/or trailing text after it, inside those markers, so this scans
// for the object rather than unmarshalling the whole body: try each '{' in
// turn, decode a single JSON value from there (ignoring anything after it),
// and accept the first candidate whose schema_version matches SchemaVersion
// and whose status is one of supportedRunStatuses. Because the scan
// tolerates arbitrary preamble text, it can otherwise reach an unrelated
// status-bearing JSON object before the real result; requiring both checks
// is what tells the two apart — a candidate that decodes but fails either
// one is not the contract's block, so scanning continues to the next '{'
// rather than accepting it. An error is returned when no such object is
// found, so callers can fall back to a text-log-only path rather than
// misclassifying.
//
// This guard is only as good as SchemaVersion: a future contract schema
// bump must update that constant too, or every block from the new schema is
// silently rejected here.
func Parse(raw []byte) (*Result, error) {
	if r, ok := scanBlock(raw, func(r *Result) bool {
		return r.SchemaVersion == SchemaVersion && supportedRunStatuses[r.Status]
	}); ok {
		return r, nil
	}
	return nil, fmt.Errorf("no structured validation-result JSON object found in %d bytes", len(raw))
}

// The values of a warehouse-read block's op field, which are the VALIDATION_OP
// values of the runs that print one.
const (
	// OpDependentsCheck is the block of the check that lists what depends on a
	// seed's table before the seed loads.
	OpDependentsCheck = "dependents_check"
	// OpDropDependents is the block of the op that drops, after a seed's load
	// on a late_binding engine, the objects an operator acknowledged.
	OpDropDependents = "drop_dependents"
	// OpTablesExist is the block of the op that answers which of a list of
	// tables the warehouse holds, as the pod's login sees them.
	OpTablesExist = "tables_exist"
)

// ReasonDropFailed is the reason of a drop_dependents block in which at least
// one object could not be dropped: its Failed names each of them, and the
// other objects were still dropped or skipped.
const ReasonDropFailed = "drop_failed"

// WarehouseRead is the result block of an op on what reads a seed's table, a
// dependents check or a drop of the dependents: a Result (its Status, Message,
// Failures and Reason) plus what the op found or did in the warehouse. A
// check-mode dependents check that stops the load has status error, failures 1
// and the reason that stopped it.
type WarehouseRead struct {
	Result
	// Op is OpDependentsCheck or OpDropDependents.
	Op string `json:"op"`
	// DropSemantics is how the engine treats a drop of a table that views read.
	DropSemantics string `json:"drop_semantics"`
	// Completeness is exact or best_effort: whether Dependents lists every dependant.
	Completeness string `json:"completeness"`
	// Checked is true when the warehouse was queried to the end.
	Checked bool `json:"checked"`
	// Dependents are the objects that depend on the seed's table.
	Dependents []Dependent `json:"dependents"`
	// Dropped are the objects a drop of the dependents dropped, in the order
	// dropped (deepest first).
	Dropped []DroppedObject `json:"dropped"`
	// Skipped are the objects, as requested, that a drop of the dependents
	// left because the warehouse no longer lists them as reading the seed.
	Skipped []string `json:"skipped"`
	// Failed are the objects a drop of the dependents could not drop.
	Failed []FailedDrop `json:"failed"`
}

// Dependent is one object of a dependents check's findings.
type Dependent struct {
	Schema  string `json:"schema"`
	Name    string `json:"name"`
	Kind    string `json:"kind"`
	Owner   string `json:"owner"`
	Depth   int    `json:"depth"`
	Allowed bool   `json:"allowed"`
}

// DroppedObject is one object a drop of the dependents dropped.
type DroppedObject struct {
	Schema string `json:"schema"`
	Name   string `json:"name"`
	Kind   string `json:"kind"`
	Depth  int    `json:"depth"`
}

// FailedDrop is one object a drop of the dependents could not drop, and the
// first line of why.
type FailedDrop struct {
	Schema string `json:"schema"`
	Name   string `json:"name"`
	Kind   string `json:"kind"`
	Depth  int    `json:"depth"`
	Error  string `json:"error"`
}

// ParseWarehouseRead decodes the dependents check or drop block in raw with
// the scan Parse uses, and accepts the first candidate that Parse would accept
// and whose op is OpDependentsCheck or OpDropDependents. An error is returned
// when there is none.
func ParseWarehouseRead(raw []byte) (*WarehouseRead, error) {
	if p, ok := scanBlock(raw, func(p *WarehouseRead) bool {
		return p.SchemaVersion == SchemaVersion && supportedRunStatuses[p.Status] &&
			(p.Op == OpDependentsCheck || p.Op == OpDropDependents)
	}); ok {
		return p, nil
	}
	return nil, fmt.Errorf("no dependents check or dependents drop JSON object found in %d bytes", len(raw))
}

// scanBlock decodes a T from each '{' of raw in turn, ignoring what follows
// each object, and returns the first that accept approves.
func scanBlock[T any](raw []byte, accept func(*T) bool) (*T, bool) {
	for start := bytes.IndexByte(raw, '{'); start >= 0; {
		var candidate T
		if err := json.NewDecoder(bytes.NewReader(raw[start:])).Decode(&candidate); err == nil && accept(&candidate) {
			return &candidate, true
		}
		next := bytes.IndexByte(raw[start+1:], '{')
		if next < 0 {
			break
		}
		start += next + 1
	}
	return nil, false
}

// TablesExistRead is the result block of tables_exist: a Result plus, when the
// op ran to its end, the answer for each table it was asked about, in the
// order asked. A block whose status is error lists no table.
type TablesExistRead struct {
	Result
	// Op is OpTablesExist.
	Op     string        `json:"op"`
	Tables []TableAnswer `json:"tables"`
}

// TableAnswer is whether the warehouse holds one table.
type TableAnswer struct {
	Schema  string `json:"schema"`
	Name    string `json:"name"`
	Present bool   `json:"present"`
}

// ParseTablesExist decodes the tables_exist block in raw with the scan Parse
// uses, and accepts the first candidate that Parse would accept and whose op
// is OpTablesExist. An error is returned when there is none.
func ParseTablesExist(raw []byte) (*TablesExistRead, error) {
	if p, ok := scanBlock(raw, func(p *TablesExistRead) bool {
		return p.SchemaVersion == SchemaVersion && supportedRunStatuses[p.Status] && p.Op == OpTablesExist
	}); ok {
		return p, nil
	}
	return nil, fmt.Errorf("no tables_exist JSON object found in %d bytes", len(raw))
}
