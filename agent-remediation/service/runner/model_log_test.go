package runner_test

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/agent-remediation/domain/prompt"
	"github.com/carolsimone/continuo/agent-remediation/domain/remediation"
	"github.com/carolsimone/continuo/agent-remediation/serialization"
	"github.com/carolsimone/continuo/agent-remediation/service/ports"
	"github.com/carolsimone/continuo/agent-remediation/service/runner/step"
)

// tableRow matches one row of the table rowDump prints, its email address
// cleaned or not.
var tableRow = regexp.MustCompile(`(?m)^\| [0-9]+ \| .* \| DE \|$`)

// rowDump is n rows of a table a test printed, each holding an email address.
func rowDump(n int) string {
	rows := make([]string, n)
	for i := range n {
		rows[i] = fmt.Sprintf("| %d | user%d@acme.de | DE |", 1000+i, i)
	}
	return strings.Join(rows, "\n")
}

// longSQL is n lines of compiled SQL, none of them a row.
func longSQL(n int) string {
	lines := make([]string, n)
	for i := range n {
		lines[i] = fmt.Sprintf("  select order_id, amount from analytics.orders_%06d where 1=1", i)
	}
	return strings.Join(lines, "\n")
}

func TestRunner_NoModelRequestCarriesALogOverTheCapOrAWholeRowDump(t *testing.T) {
	const uri = "s3://logs/svc-a/orders.log"
	h := newHarness(t)
	h.evidence.objects[uri] = strings.Join([]string{
		"LOG-START dbt=1.9.0",
		rowDump(10000),
		`Database Error in model orders: invalid input syntax for type integer: "N/A"`,
		longSQL(5000),
		"contact ops@acme.com about this run",
		"LOG-END Done. PASS=0 ERROR=1",
	}, "\n")
	require.Greater(t, len(h.evidence.objects[uri]), 4*remediation.ModelLogCap)
	node := compileNode("svc-a")
	node.DBTLogURI = uri
	id := h.accept(trigger("compile", node))

	require.NoError(t, h.runner.Drive(ctx, id))

	reqs := h.llm.all()
	require.NotEmpty(t, reqs)
	for i, req := range reqs {
		start, end := strings.Index(req.User, "LOG-START"), strings.Index(req.User, "LOG-END")
		require.True(t, start >= 0 && end > start, "request %d shows the log", i)
		log := req.User[start:end]
		assert.LessOrEqual(t, len(log)+len("LOG-END Done. PASS=0 ERROR=1"), remediation.ModelLogCap, "request %d shows the log capped", i)
		assert.Equal(t, 5, len(tableRow.FindAllString(log, -1)), "request %d shows 5 rows of the dump", i)
		assert.Contains(t, log, "\n… 9,995 more rows like these were cut\n", "request %d counts the rows cut", i)
		assert.Contains(t, log, `Database Error in model orders: invalid input syntax for type integer: "N/A"`, "request %d keeps the error line", i)
		assert.Regexp(t, `\n… [0-9]+ bytes cut from the middle of this log\n`, log, "request %d states the bytes the cap cut", i)
		assert.Contains(t, req.User, "LOG-END Done. PASS=0 ERROR=1", "request %d keeps the end of the log", i)
		assert.Contains(t, req.User, "contact [redacted:email:10001] about this run",
			"request %d numbers each value as the Redactor numbers the whole log, so the cut moves no placeholder", i)
	}
}

// dumpingCheck stands in for confidence_not_low: it refuses draft 1 with a
// finding that quotes a tool's output holding a row dump, and passes draft 2.
type dumpingCheck struct {
	orig  step.Check
	draft *int
}

func (c dumpingCheck) Meta() step.Meta { return c.orig.Meta() }

func (c dumpingCheck) Check(context.Context, step.CheckInput) (step.CheckOutput, error) {
	*c.draft++
	res := remediation.CheckResult{Check: "confidence_not_low"}
	if *c.draft == 1 {
		res.Findings = []remediation.Finding{{Code: "contract_rejected", Message: "the tool refused the answer:\n" + rowDump(1000)}}
	}
	return step.CheckOutput{Result: res}, nil
}

func TestRunner_ARevisionShowsTheFindingsOfTheDraftBeforeWithTheirRowDumpsCut(t *testing.T) {
	h := newHarness(t, withDrafts(2))
	draft := 0
	orig, _, ok := h.registry().Lookup("confidence_not_low")
	require.True(t, ok)
	h.replaceStep(dumpingCheck{orig: orig.(step.Check), draft: &draft})
	h.llm.answer = func(req prompt.ProposeRequest) ports.ProposeResult { return fixAnswer(req) }
	id := h.accept(trigger("compile", compileNode("svc-a")))

	require.NoError(t, h.runner.Drive(ctx, id))

	reqs := h.llm.all()
	require.Len(t, reqs, 2)
	assert.Equal(t, 5, len(tableRow.FindAllString(reqs[1].User, -1)), "the revision shows 5 rows of the finding's dump")
	assert.Contains(t, reqs[1].User, "\n… 995 more rows like these were cut", "the revision counts the rows cut")
	assert.Equal(t, 1000, len(tableRow.FindAllString(h.draftRows(id, 1, "preflight")[1].Findings[0].Message, -1)), "the journal keeps the finding whole")
}

func TestRunner_APrivateKeyTheCapCutsInTwoNeverReachesTheModel(t *testing.T) {
	const uri = "s3://logs/svc-a/orders.log"
	// The armour lines are joined at run time, so this file holds no key a
	// secret scanner would report.
	key := []string{"-----BEGIN RSA " + "PRIVATE KEY-----"}
	for i := range 1200 {
		key = append(key, fmt.Sprintf("MIIEowIBAAKCAQEA%048d", i))
	}
	key = append(key, "-----END RSA "+"PRIVATE KEY-----")
	cases := []struct{ name, log string }{
		{"a key the kept start opens", strings.Join([]string{longSQL(400), strings.Join(key, "\n"), longSQL(2000)}, "\n")},
		{"a key the kept end closes", strings.Join([]string{longSQL(2000), strings.Join(key, "\n"), longSQL(400)}, "\n")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			h.evidence.objects[uri] = tc.log
			node := compileNode("svc-a")
			node.DBTLogURI = uri
			id := h.accept(trigger("compile", node))

			require.NoError(t, h.runner.Drive(ctx, id))

			reqs := h.llm.all()
			require.NotEmpty(t, reqs)
			for i, req := range reqs {
				assert.Regexp(t, `\n… [0-9]+ bytes cut from the middle of this log\n`, req.User, "request %d shows the log capped", i)
				assert.NotContains(t, req.User, "MIIEowIBAAKCAQEA", "request %d shows no line of the key", i)
				assert.NotContains(t, req.User, "PRIVATE KEY-----", "request %d shows no edge of the key", i)
			}
		})
	}
}

// refuseFirstDraft stands in for confidence_not_low: it refuses draft 1 and
// passes every later draft.
type refuseFirstDraft struct {
	orig  step.Check
	draft *int
}

func (c refuseFirstDraft) Meta() step.Meta { return c.orig.Meta() }

func (c refuseFirstDraft) Check(context.Context, step.CheckInput) (step.CheckOutput, error) {
	*c.draft++
	res := remediation.CheckResult{Check: "confidence_not_low"}
	if *c.draft == 1 {
		res.Findings = []remediation.Finding{{Code: "low_confidence", Message: "the answer is not sure"}}
	}
	return step.CheckOutput{Result: res}, nil
}

// TestRunner_ARevisionOfARequestSentWithItsLogsWholeShowsThemCut covers a try
// whose draft 1 was sent before the runner cut logs: its prompt row holds the
// log whole, and the revision built on that request shows it cut.
func TestRunner_ARevisionOfARequestSentWithItsLogsWholeShowsThemCut(t *testing.T) {
	const uri = "s3://logs/svc-a/orders.log"
	rows := make([]string, 10000)
	for i := range rows {
		rows[i] = fmt.Sprintf("| %d | anna | DE |", 1000+i)
	}
	log := strings.Join(append(append([]string{"LOG-START dbt=1.9.0"}, rows...), "LOG-END Done. PASS=0 ERROR=1"), "\n")
	h := newHarness(t, withDrafts(2))
	h.evidence.objects[uri] = log
	draft := 0
	orig, _, ok := h.registry().Lookup("confidence_not_low")
	require.True(t, ok)
	h.replaceStep(refuseFirstDraft{orig: orig.(step.Check), draft: &draft})
	armed := false
	h.afterCommit = func() {
		if armed {
			return
		}
		if row, ok := h.draftRows(h.store.Remediations()[0].ID, 1, "dbt-compile")[1]; ok && row.Status == remediation.StepDone {
			armed = true
			h.store.FailNextCommit()
		}
	}
	node := compileNode("svc-a")
	node.DBTLogURI = uri
	id := h.accept(trigger("compile", node))
	require.Error(t, h.runner.Drive(ctx, id), "draft 1's pre-flight commit fails")
	h.afterCommit = nil
	draft = 0

	row := h.draftRows(id, 1, "dbt-compile")[1]
	rec, err := serialization.DecodeRecord[serialization.PromptRecord](row.Output)
	require.NoError(t, err)
	sent := rec.LastRequest.Request()
	require.Contains(t, sent.User, remediation.ModelLog(log))
	sent.User = strings.Replace(sent.User, remediation.ModelLog(log), log, 1)
	whole := serialization.RequestOf(sent)
	rec.LastRequest = &whole
	row.Output, err = serialization.EncodeRecord(rec)
	require.NoError(t, err)
	h.saveStep(row)
	h.reclaim(id)

	require.NoError(t, h.runnerOver(h.files).Drive(ctx, id))

	reqs := h.llm.all()
	require.Len(t, reqs, 2)
	assert.Equal(t, 5, len(tableRow.FindAllString(reqs[1].User, -1)), "the revision shows 5 rows of the dump")
	assert.Contains(t, reqs[1].User, "\n… 9,995 more rows like these were cut\n", "the revision counts the rows cut")
	assert.Contains(t, reqs[1].User, "## What the checks found\n- low_confidence: the answer is not sure", "the revision still carries the findings")
	stored, err := serialization.DecodeRecord[serialization.PromptRecord](h.draftRows(id, 1, "dbt-compile")[1].Output)
	require.NoError(t, err)
	assert.Contains(t, stored.LastRequest.Request().User, log, "the journal keeps draft 1's request as it was sent")
}
