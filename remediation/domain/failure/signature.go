package failure

import (
	"crypto/sha256"
	"encoding/hex"
	"regexp"
	"strings"
)

var (
	// The database's echoed statement context: everything from a "LINE <n>:"
	// marker that opens its own line to the end of the message. Postgres appends
	// the statement that failed, which for a model build is
	// `CREATE TABLE "<schema>"."<node>" AS (SELECT ...)` — so the text embeds
	// the failing node's OWN relation name, plus a caret line whose indentation
	// tracks that name's length. Two models broken by one upstream change then
	// produce different error text and sign differently, and the shared-upstream
	// grouping downstream (which clusters only on identical signatures) can
	// never form a cluster. The marker onwards is echoed context, not diagnosis,
	// so it is cut. Spans newlines so the caret line goes with it.
	//
	// The leading newline is what makes it echoed context rather than diagnosis:
	// only a marker that opens its own line is the statement Postgres appends.
	// Engines that state the position inline instead — Trino's
	// "Query failed: line 5:8: <diagnosis>" — keep their whole message, and the
	// position itself is normalized later by reLineCol like any other one.
	reEchoedStatement = regexp.MustCompile(`(?is)\n\s*line\s+\d+:.*$`)
	// What dbt says about the node around the message of the database: the
	// heading "Database Error in model <name> (<path>)", the closing line
	// "compiled code at <path>", and the node's own line in the list of what the
	// failure came through ("> called by model <name> (<path>)"). They name the
	// node that failed, not the reason, so two nodes broken by one cause differ
	// in them. A macro in that list stays, because it is part of the reason.
	//
	// The heading loses the node only when a message follows it on the next line:
	// a heading alone holds nothing else that tells two failures apart.
	reDbtHeading       = regexp.MustCompile(`^([a-z ]*error) in (?:model|snapshot|seed|test) [^\n]*\n(\s*\S)`)
	reDbtCompiledCode  = regexp.MustCompile(`(?m)^\s*compiled code at .*$`)
	reDbtNodeInTheList = regexp.MustCompile(`(?m)^\s*> (?:in|called by) (?:model|snapshot|seed|test) .*$`)
	// candidate_<hex|digits> — the per-release validation schema name.
	reCandidateSchema = regexp.MustCompile(`candidate_[a-z0-9]+`)
	// UUIDs / invocation ids.
	reUUID = regexp.MustCompile(`[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}`)
	// ISO-ish timestamps and clock times.
	reTimestamp = regexp.MustCompile(`\d{4}-\d{2}-\d{2}[t ]\d{2}:\d{2}:\d{2}[.,0-9]*z?`)
	// "got 14 results" → "got N results".
	reGotResults = regexp.MustCompile(`got \d+ results?`)
	// "line N" / "col N" / "column N" position markers anywhere in the error text.
	reLineCol = regexp.MustCompile(`(line|col(umn)?)\s+\d+`)
	// any standalone run of digits left over.
	reDigits = regexp.MustCompile(`\d+`)
	// collapse whitespace runs.
	reWhitespace = regexp.MustCompile(`\s+`)
)

// NormalizeSignature produces a stable dedup key for a failed node. It folds
// the category together with the error text after stripping the parts that do
// not identify the failure itself: the database's echoed statement, the node
// dbt names around the message, and the volatile tokens that differ
// release-to-release (candidate schema name, UUIDs, timestamps, row counts,
// line/column numbers, leftover digits). The same
// underlying error yields the same signature in two different releases, and
// also across two different nodes that failed for the same reason.
func NormalizeSignature(category Category, rawErrorLine string) string {
	s := strings.ToLower(rawErrorLine)
	// Cut the echoed statement and dbt's own lines first: they carry the failing
	// node's name, so leaving them in would key the signature on the victim
	// rather than on the fault.
	s = reEchoedStatement.ReplaceAllString(s, "")
	s = reDbtCompiledCode.ReplaceAllString(s, "")
	s = reDbtNodeInTheList.ReplaceAllString(s, "")
	s = reDbtHeading.ReplaceAllString(strings.TrimSpace(s), "$1\n$2")
	s = reCandidateSchema.ReplaceAllString(s, "candidate_schema")
	s = reUUID.ReplaceAllString(s, "uuid")
	s = reTimestamp.ReplaceAllString(s, "ts")
	s = reGotResults.ReplaceAllString(s, "got n results")
	s = reLineCol.ReplaceAllString(s, "$1 n")
	s = reDigits.ReplaceAllString(s, "n")
	s = reWhitespace.ReplaceAllString(s, " ")
	s = strings.TrimSpace(s)

	sum := sha256.Sum256([]byte(string(category) + "|" + s))
	return hex.EncodeToString(sum[:])
}
