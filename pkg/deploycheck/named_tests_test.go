package deploycheck

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// namedTest matches a Go test, benchmark or fuzz test name in prose: Test,
// Benchmark or Fuzz, a capital letter, then letters, digits and underscores.
var namedTest = regexp.MustCompile(`\b(?:Test|Benchmark|Fuzz)[A-Z][A-Za-z0-9_]*`)

// goTestDeclaration matches the declaration of a Go test, benchmark or fuzz
// test, and pythonTestClass a pytest class.
var (
	goTestDeclaration = regexp.MustCompile(`(?m)^func ((?:Test|Benchmark|Fuzz)[A-Za-z0-9_]+)\(`)
	pythonTestClass   = regexp.MustCompile(`(?m)^class (Test[A-Za-z0-9_]+)\b`)
)

// exampleTestNames are names a document uses as an example, never as a
// reference to a test of this repository.
var exampleTestNames = map[string]string{
	"TestA": "the example of a go test -run pattern in CONTRIBUTING.md and the Makefile",
}

// checksTestNamesIn reports whether the test names in path must exist:
// Markdown, YAML and Makefiles, but not retired-names.yaml, whose patterns
// name tests that no longer exist on purpose. Scripts are left out: their
// tests feed made-up test names to the scripts as fixtures.
func checksTestNamesIn(path string) bool {
	if path == "retired-names.yaml" {
		return false
	}
	if filepath.Base(path) == "Makefile" {
		return true
	}
	switch filepath.Ext(path) {
	case ".md", ".yaml", ".yml":
		return true
	}
	return false
}

// checkedLines returns the lines of path whose test names are checked, with
// every other line left empty so line numbers stay right: every line, but in a
// changelog (releasedSectionFiles) not the released sections, which keep the
// names of tests as they were when that version shipped. A released section
// starts at a releasedHeading and runs to the next sectionHeading.
func checkedLines(path, content string) []string {
	lines := strings.Split(content, "\n")
	if !releasedSectionFiles[path] {
		return lines
	}
	released := false
	for i, line := range lines {
		if sectionHeading.MatchString(line) {
			released = releasedHeading.MatchString(line)
		}
		if released {
			lines[i] = ""
		}
	}
	return lines
}

// declaredTests returns the tests the file at path declares: Go tests,
// benchmarks and fuzz tests of a _test.go file, and pytest classes of a
// Python test file (test_*.py or *_test.py).
func declaredTests(path, content string) []string {
	var pattern *regexp.Regexp
	base := filepath.Base(path)
	switch {
	case strings.HasSuffix(base, "_test.go"):
		pattern = goTestDeclaration
	case strings.HasSuffix(base, ".py") && (strings.HasPrefix(base, "test_") || strings.HasSuffix(base, "_test.py")):
		pattern = pythonTestClass
	default:
		return nil
	}
	var names []string
	for _, m := range pattern.FindAllStringSubmatch(content, -1) {
		names = append(names, m[1])
	}
	return names
}

// testNameResolves reports whether name, as a document writes it, names a
// test of defined: the test itself, or a family of tests, written as the
// common start of their names up to an underscore (TestE2E_ReleasePromote
// for TestE2E_ReleasePromote_ValidatesAndSwapsTopology, or
// TestMetricLabelValues_ for TestMetricLabelValues_MatchTheEmittedValues).
func testNameResolves(name string, defined map[string]bool) bool {
	if defined[name] {
		return true
	}
	family := name
	if !strings.HasSuffix(family, "_") {
		family += "_"
	}
	for d := range defined {
		if strings.HasPrefix(d, family) {
			return true
		}
	}
	return false
}

// Every test a document, a manifest or a Makefile names exists, so a renamed
// or removed test cannot leave a sentence that sends the reader to a guard
// that no longer runs.
func TestDocumentsNameOnlyTestsThatExist(t *testing.T) {
	root := repoRoot(t)
	files, err := trackedFiles(root)
	if err != nil {
		t.Fatal(err)
	}
	read := func(f string) string {
		content, err := os.ReadFile(filepath.Join(root, f)) //nolint:gosec // G304: f is a path git ls-files listed under the repository root
		if err != nil {
			t.Fatal(err)
		}
		return string(content)
	}
	defined := map[string]bool{}
	for _, f := range files {
		base := filepath.Base(f)
		if !strings.HasSuffix(base, "_test.go") && !strings.HasSuffix(base, ".py") {
			continue
		}
		for _, name := range declaredTests(f, read(f)) {
			defined[name] = true
		}
	}
	if len(defined) == 0 {
		t.Fatal("found no test in the repository: the discovery of declared tests is broken")
	}
	for _, f := range files {
		if !checksTestNamesIn(f) {
			continue
		}
		for i, line := range checkedLines(f, read(f)) {
			for _, name := range namedTest.FindAllString(line, -1) {
				if _, example := exampleTestNames[name]; example || testNameResolves(name, defined) {
					continue
				}
				t.Errorf("%s:%d: names %s, which no test file declares: name the test that checks this now, or drop the reference", f, i+1, name)
			}
		}
	}
}

func TestTestNameResolvesATestOrAFamily(t *testing.T) {
	defined := map[string]bool{
		"TestE2E_ReleasePromote_ValidatesAndSwapsTopology": true,
		"TestMetricLabelValues_MatchTheEmittedValues":      true,
		"TestNoRetiredNames":                               true,
	}
	for name, want := range map[string]bool{
		"TestNoRetiredNames":     true,
		"TestE2E_ReleasePromote": true,
		"TestMetricLabelValues_": true,
		"TestNoRetired":          false,
		"TestE2E_Release":        false,
		"TestNoRetiredNamesAt":   false,
		"TestMetricLabel":        false,
	} {
		if got := testNameResolves(name, defined); got != want {
			t.Errorf("testNameResolves(%q) = %v, want %v", name, got, want)
		}
	}
}

func TestChecksTestNamesInCoversDocumentsManifestsAndMakefiles(t *testing.T) {
	for path, want := range map[string]bool{
		"docs/arch/components/catalog.md":      true,
		"tests/e2e/k8s/worker-deployment.yaml": true,
		".github/workflows/ci-sharded.yml":     true,
		"Makefile":                             true,
		"worker/Makefile":                      true,
		"deploy/continuo/CHANGELOG.md":         true,
		"retired-names.yaml":                   false,
		"scripts/e2e-shards_test.sh":           false,
		"worker/main.go":                       false,
	} {
		if got := checksTestNamesIn(path); got != want {
			t.Errorf("checksTestNamesIn(%q) = %v, want %v", path, got, want)
		}
	}
}

func TestCheckedLinesLeaveOutTheReleasedSectionsOfAChangelog(t *testing.T) {
	changelog := "# Changelog\n## [Unreleased]\n- TestNew\n## [0.27.0]\n- TestOld\n"
	got := strings.Join(checkedLines("deploy/continuo/CHANGELOG.md", changelog), "\n")
	if !strings.Contains(got, "TestNew") || strings.Contains(got, "TestOld") {
		t.Errorf("checkedLines kept %q, want the Unreleased section only", got)
	}
	notes := "# Release notes\n## 0.27.0\n- TestOld\n"
	if got := strings.Join(checkedLines("docs/release-notes.md", notes), "\n"); strings.Contains(got, "TestOld") {
		t.Errorf("checkedLines kept %q from a released section", got)
	}
	if got := checkedLines("README.md", changelog); !strings.Contains(strings.Join(got, "\n"), "TestOld") {
		t.Errorf("checkedLines dropped lines of a file that is no changelog: %q", got)
	}
}

func TestDeclaredTestsReadsGoAndPythonTestFiles(t *testing.T) {
	goFile := "func TestA(t *testing.T) {}\nfunc BenchmarkB(b *testing.B) {}\nfunc FuzzC(f *testing.F) {}\nfunc (s *x) TestNot(t *testing.T) {}\nfunc helper() {}\n"
	if got := strings.Join(declaredTests("pkg/x_test.go", goFile), ","); got != "TestA,BenchmarkB,FuzzC" {
		t.Errorf("declaredTests(go) = %q, want TestA,BenchmarkB,FuzzC", got)
	}
	pyFile := "class TestCliCompile:\n    def test_one(self): pass\nclass Helper:\n    pass\n"
	if got := strings.Join(declaredTests("dbt/tests/test_cli.py", pyFile), ","); got != "TestCliCompile" {
		t.Errorf("declaredTests(py) = %q, want TestCliCompile", got)
	}
	if got := declaredTests("dbt/macros/cli.py", pyFile); got != nil {
		t.Errorf("declaredTests read a Python file that is no test file: %q", got)
	}
	if got := declaredTests("pkg/x.go", goFile); got != nil {
		t.Errorf("declaredTests read a Go file that is no test file: %q", got)
	}
}
