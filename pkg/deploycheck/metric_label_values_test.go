package deploycheck

import (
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
// `a`, `b`, `c`.
var closedValues = regexp.MustCompile("^`[a-z0-9_]+`(, `[a-z0-9_]+`)*$")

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
	data, err := os.ReadFile(filepath.Join(repoRoot(t), path))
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
		"`direction` (`up` to the destination, `down` to the agent), `kind` (`node`)")
	want := map[string][]string{"result": {"passed", "gate_failed"}, "kind": {"node"}}
	if len(got) != len(want) {
		t.Fatalf("labelValues = %v, want %v", got, want)
	}
	for label, values := range want {
		if !slices.Equal(got[label], values) {
			t.Errorf("labelValues[%s] = %v, want %v", label, got[label], values)
		}
	}
}

// Every metric label whose values both documents list names the same values
// in each, so a value added to one table and not the other fails here.
func TestMetricLabelValues_AgreeBetweenTheGuideAndThePack(t *testing.T) {
	guide := metricLabelValues(t, observabilityGuide)
	pack := metricLabelValues(t, archMetrics)
	compared := 0
	for metric, labels := range guide {
		for label, values := range labels {
			other, ok := pack[metric][label]
			if !ok {
				continue
			}
			compared++
			if !slices.Equal(sorted(values), sorted(other)) {
				t.Errorf("%s{%s}: %s lists %v, %s lists %v", metric, label, observabilityGuide, values, archMetrics, other)
			}
		}
	}
	if compared == 0 {
		t.Fatal("no metric label lists its values in both documents; the table format changed")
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
// typed constants. Add one when a metric's label values become a type.
var declaredLabelSets = []labelSet{
	{"continuo_worker_disconnects_total", "reason", "execution-controller/domain/workerconn/monitoring.go", "DisconnectReason"},
	{"continuo_worker_connections_total", "result", "worker/service/ports/ports.go", "ConnectionResult"},
	{"continuo_views_missing", "state", "run-controller/domain/seeds/outage.go", "OutageState"},
	{"continuo_remediation_classified_total", "decision", "remediation/domain/failure/evidence.go", "Decision"},
}

// typedConstants returns the non-empty string constants of typeName that the
// Go file at path (from the repository root) declares.
func typedConstants(t *testing.T, path, typeName string) []string {
	t.Helper()
	f, err := parser.ParseFile(token.NewFileSet(), filepath.Join(repoRoot(t), path), nil, 0)
	if err != nil {
		t.Fatalf("parse %s: %v", path, err)
	}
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
			for _, v := range vs.Values {
				lit, ok := v.(*ast.BasicLit)
				if !ok || lit.Kind != token.STRING {
					continue
				}
				s, err := strconv.Unquote(lit.Value)
				if err == nil && s != "" {
					out = append(out, s)
				}
			}
		}
	}
	return out
}

// labelMeaning returns the text of the label-meanings row of docs/arch/metrics.md
// for label on metric (| `label` on `metric` | text |), empty when it has none.
func labelMeaning(t *testing.T, label, metric string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(repoRoot(t), archMetrics))
	if err != nil {
		t.Fatalf("read %s: %v", archMetrics, err)
	}
	prefix := "| `" + label + "` on `" + metric + "` |"
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, prefix) {
			return strings.TrimPrefix(line, prefix)
		}
	}
	return ""
}

// The values the code declares for a metric label are the values the guide's
// table lists, and the pack lists them too, in its series table or in the
// label's meaning, so a value added or removed in code and not in the docs
// fails here.
func TestMetricLabelValues_MatchTheValuesTheCodeDeclares(t *testing.T) {
	guide := metricLabelValues(t, observabilityGuide)
	pack := metricLabelValues(t, archMetrics)
	for _, set := range declaredLabelSets {
		t.Run(set.metric+"/"+set.label, func(t *testing.T) {
			code := typedConstants(t, set.file, set.typeName)
			if len(code) == 0 {
				t.Fatalf("%s declares no string constant of type %s", set.file, set.typeName)
			}
			listed, ok := guide[set.metric][set.label]
			if !ok {
				t.Fatalf("%s lists no values for %s{%s}; the code declares %v", observabilityGuide, set.metric, set.label, code)
			}
			if !slices.Equal(sorted(code), sorted(listed)) {
				t.Errorf("%s{%s}: %s declares %v, %s lists %v", set.metric, set.label, set.file, code, observabilityGuide, listed)
			}
			if values, ok := pack[set.metric][set.label]; ok {
				if !slices.Equal(sorted(code), sorted(values)) {
					t.Errorf("%s{%s}: %s declares %v, %s lists %v", set.metric, set.label, set.file, code, archMetrics, values)
				}
				return
			}
			meaning := labelMeaning(t, set.label, set.metric)
			if meaning == "" {
				t.Fatalf("%s lists no values for %s{%s}, in its series table or a label meaning", archMetrics, set.metric, set.label)
			}
			for _, v := range code {
				if !strings.Contains(meaning, "`"+v+"`") {
					t.Errorf("%s: the meaning of %s on %s does not name `%s`", archMetrics, set.label, set.metric, v)
				}
			}
		})
	}
}
