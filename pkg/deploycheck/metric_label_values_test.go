package deploycheck

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// The two documents that list every metric series with its labels: the
// operator guide and the architecture pack.
const (
	observabilityGuide = "deploy/OBSERVABILITY.md"
	archMetrics        = "docs/arch/metrics.md"
)

// metricRow matches one row of a metrics table: | `name` | type | labels | ... |
var metricRow = regexp.MustCompile("^\\| `(continuo_[a-z0-9_]+)` \\| [^|]+ \\| ([^|]+) \\|")

// labelList matches a label followed by a parenthesised list: `label` (...).
var labelList = regexp.MustCompile("`([a-z_]+)` \\(([^()]*)\\)")

// closedValues matches a list that names its values and nothing else:
// `a`, `b`, `timed-out`.
var closedValues = regexp.MustCompile("^`[^`]+`(, `[^`]+`)*$")

// labelValues reads the labels cell of a metrics table row and returns, for
// each label written with a closed list of values, those values. A list that
// holds prose (`up` to the destination, `none` or a reject reason) is open and
// left out.
func labelValues(cell string) map[string][]string {
	out := map[string][]string{}
	for _, m := range labelList.FindAllStringSubmatch(cell, -1) {
		inner := strings.TrimSpace(m[2])
		if !closedValues.MatchString(inner) {
			continue
		}
		var values []string
		for _, v := range strings.Split(inner, ", ") {
			values = append(values, strings.Trim(v, "`"))
		}
		out[m[1]] = values
	}
	return out
}

// metricLabelValues reads every metrics table row of the document at path
// (from the repository root) and returns metric → label → closed values.
func metricLabelValues(t *testing.T, path string) map[string]map[string][]string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(repoRoot(t), path)) //nolint:gosec // G304: path is one of the fixed document paths above, under repoRoot(t), not external input
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	out := map[string]map[string][]string{}
	for _, line := range strings.Split(string(data), "\n") {
		m := metricRow.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		if lv := labelValues(m[2]); len(lv) > 0 {
			out[m[1]] = lv
		}
	}
	return out
}

func sorted(values []string) []string {
	out := slices.Clone(values)
	slices.Sort(out)
	return out
}

func TestLabelValues_ReadsClosedListsOnly(t *testing.T) {
	got := labelValues("`flow`, `type`, `result` (`passed`, `gate_failed`), `reason` (`none` or a reject reason), " +
		"`direction` (`up` to the destination, `down` to the agent), `kind` (`node`), `outcome` (`timed-out`, `ok`)")
	want := map[string][]string{"result": {"passed", "gate_failed"}, "kind": {"node"}, "outcome": {"timed-out", "ok"}}
	if len(got) != len(want) {
		t.Fatalf("labelValues = %v, want %v", got, want)
	}
	for label, values := range want {
		if !slices.Equal(got[label], values) {
			t.Errorf("labelValues[%s] = %v, want %v", label, got[label], values)
		}
	}
}

// Every metric label whose values one document lists, the other lists too,
// with the same values, so a value added to one table and not the other, or a
// list written in one table only, fails here.
func TestMetricLabelValues_AgreeBetweenTheGuideAndThePack(t *testing.T) {
	guide := metricLabelValues(t, observabilityGuide)
	pack := metricLabelValues(t, archMetrics)
	if len(guide) == 0 || len(pack) == 0 {
		t.Fatal("a document lists no closed label values; the table format changed")
	}
	compare := func(one, other map[string]map[string][]string, oneDoc, otherDoc string) {
		for metric, labels := range one {
			for label, values := range labels {
				theirs, ok := other[metric][label]
				if !ok {
					t.Errorf("%s{%s}: %s lists %v, %s lists no values for it", metric, label, oneDoc, values, otherDoc)
					continue
				}
				if oneDoc == observabilityGuide && !slices.Equal(sorted(values), sorted(theirs)) {
					t.Errorf("%s{%s}: %s lists %v, %s lists %v", metric, label, oneDoc, values, otherDoc, theirs)
				}
			}
		}
	}
	compare(guide, pack, observabilityGuide, archMetrics)
	compare(pack, guide, archMetrics, observabilityGuide)
}

// The constant reader takes every string constant of the type and refuses an
// initializer it cannot read, so a value written as an expression never slips
// past the guard.
func TestConstantsOf_ReadsLiteralsAndRefusesOtherInitializers(t *testing.T) {
	read := func(src string) ([]string, error) {
		f, err := parser.ParseFile(token.NewFileSet(), "x.go", src, 0)
		if err != nil {
			t.Fatal(err)
		}
		return constantsOf(f, "Kind")
	}
	got, err := read("package x\ntype Kind string\nconst (\n\tA Kind = \"a\"\n\tB Kind = `b`\n\tNone Kind = \"\"\n\tOther = \"c\"\n)\nconst D Kind = \"d\"\n")
	if err != nil || !slices.Equal(got, []string{"a", "b", "d"}) {
		t.Fatalf("constantsOf = %v, %v; want [a b d], no error", got, err)
	}
	if _, err := read("package x\ntype Kind string\nconst prefix = \"p_\"\nconst E Kind = prefix + \"e\"\n"); err == nil {
		t.Fatal("an expression initializer was read without an error")
	}
	if _, err := read("package x\ntype Kind string\nconst F, G Kind = \"f\", Kind(\"g\")\n"); err == nil {
		t.Fatal("a conversion initializer was read without an error")
	}
}

// labelSet is a metric label whose values a component declares as the string
// constants of one type.
type labelSet struct {
	metric, label string
	// file holds the constants, from the repository root; typeName is their
	// type.
	file, typeName string
}

// declaredLabelSets are the metric labels whose values the code declares as
// typed constants. Add one when a metric's label values become a type; a
// label whose values are untyped constants (most of agent-remediation's) is
// held only by the two documents agreeing.
var declaredLabelSets = []labelSet{
	{"continuo_worker_disconnects_total", "reason", "execution-controller/domain/workerconn/monitoring.go", "DisconnectReason"},
	{"continuo_worker_connections_total", "result", "worker/service/ports/ports.go", "ConnectionResult"},
	{"continuo_views_missing", "state", "run-controller/domain/seeds/outage.go", "OutageState"},
	{"continuo_remediation_classified_total", "decision", "remediation/domain/failure/evidence.go", "Decision"},
	{"continuo_remediation_system_failures_total", "reason", "agent-remediation/service/runner/stuck.go", "stuckKind"},
	{"continuo_chat_model_answers_total", "stop_reason", "agent-chat/service/ports/ports.go", "StopReason"},
}

// typedConstants returns the non-empty string constants of typeName that the
// Go file at path (from the repository root) declares, and fails the test on
// one it cannot read.
func typedConstants(t *testing.T, path, typeName string) []string {
	t.Helper()
	f, err := parser.ParseFile(token.NewFileSet(), filepath.Join(repoRoot(t), path), nil, 0)
	if err != nil {
		t.Fatalf("parse %s: %v", path, err)
	}
	values, err := constantsOf(f, typeName)
	if err != nil {
		t.Fatalf("%s: %v", path, err)
	}
	return values
}

// constantsOf returns the non-empty string constants f declares with the type
// typeName, and an error for one whose initializer is not a string literal
// (an expression, a conversion, iota), which the guard cannot read.
func constantsOf(f *ast.File, typeName string) ([]string, error) {
	var out []string
	for _, decl := range f.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok || gen.Tok != token.CONST {
			continue
		}
		for _, spec := range gen.Specs {
			vs, ok := spec.(*ast.ValueSpec)
			if !ok {
				continue
			}
			ident, ok := vs.Type.(*ast.Ident)
			if !ok || ident.Name != typeName {
				continue
			}
			if len(vs.Values) != len(vs.Names) {
				return nil, fmt.Errorf("constant %s of type %s has no initializer of its own", vs.Names[0].Name, typeName)
			}
			for i, v := range vs.Values {
				lit, ok := v.(*ast.BasicLit)
				if !ok || lit.Kind != token.STRING {
					return nil, fmt.Errorf("constant %s of type %s is not a string literal, which this guard cannot read", vs.Names[i].Name, typeName)
				}
				s, err := strconv.Unquote(lit.Value)
				if err != nil {
					return nil, fmt.Errorf("constant %s of type %s: %w", vs.Names[i].Name, typeName, err)
				}
				if s != "" {
					out = append(out, s)
				}
			}
		}
	}
	return out, nil
}

// The values the code declares for a metric label are the values both
// documents' tables list, so a value added or removed in code and not in the
// docs fails here.
func TestMetricLabelValues_MatchTheValuesTheCodeDeclares(t *testing.T) {
	guide := metricLabelValues(t, observabilityGuide)
	pack := metricLabelValues(t, archMetrics)
	for _, set := range declaredLabelSets {
		t.Run(set.metric+"/"+set.label, func(t *testing.T) {
			code := typedConstants(t, set.file, set.typeName)
			if len(code) == 0 {
				t.Fatalf("%s declares no string constant of type %s", set.file, set.typeName)
			}
			for _, doc := range []struct {
				path   string
				values map[string]map[string][]string
			}{{observabilityGuide, guide}, {archMetrics, pack}} {
				listed, ok := doc.values[set.metric][set.label]
				if !ok {
					t.Errorf("%s lists no values for %s{%s}; the code declares %v", doc.path, set.metric, set.label, code)
					continue
				}
				if !slices.Equal(sorted(code), sorted(listed)) {
					t.Errorf("%s{%s}: %s declares %v, %s lists %v", set.metric, set.label, set.file, code, doc.path, listed)
				}
			}
		})
	}
}
