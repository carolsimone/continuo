package deploycheck

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// namedTest matches a Go test name in prose: Test, a capital letter, then
// letters, digits and underscores.
var namedTest = regexp.MustCompile(`\bTest[A-Z][A-Za-z0-9_]*`)

// definedTest matches the declaration of a Go test function.
var definedTest = regexp.MustCompile(`(?m)^func (Test[A-Za-z0-9_]+)\(`)

// historyFiles keep the names of tests as they were when a version shipped,
// so they are not checked.
var historyFiles = map[string]bool{
	"deploy/continuo/CHANGELOG.md": true,
	"docs/release-notes.md":        true,
}

// exampleTestNames are names a document uses as an example, never as a
// reference to a test of this repository.
var exampleTestNames = map[string]string{
	"TestA": "CONTRIBUTING.md's example of a go test -run pattern",
}

// documentsNamingTests reports whether path is a document whose test names
// must exist: Markdown, and YAML other than retired-names.yaml, whose
// patterns name tests that no longer exist on purpose. Scripts are left out:
// their tests feed made-up test names to the scripts as fixtures.
func documentsNamingTests(path string) bool {
	if historyFiles[path] || path == "retired-names.yaml" {
		return false
	}
	switch filepath.Ext(path) {
	case ".md", ".yaml", ".yml":
		return true
	}
	return false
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

// Every Go test a document or a manifest names exists, so a renamed or removed
// test cannot leave a sentence that sends the reader to a guard that no longer
// runs.
func TestDocumentsNameOnlyTestsThatExist(t *testing.T) {
	root := repoRoot(t)
	files, err := trackedFiles(root)
	if err != nil {
		t.Fatal(err)
	}
	defined := map[string]bool{}
	for _, f := range files {
		if !strings.HasSuffix(f, "_test.go") {
			continue
		}
		content, err := os.ReadFile(filepath.Join(root, f)) //nolint:gosec // G304: f is a path git ls-files listed under the repository root
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range definedTest.FindAllStringSubmatch(string(content), -1) {
			defined[m[1]] = true
		}
	}
	if len(defined) == 0 {
		t.Fatal("found no Go test in the repository: the discovery of defined tests is broken")
	}
	for _, f := range files {
		if !documentsNamingTests(f) {
			continue
		}
		content, err := os.ReadFile(filepath.Join(root, f)) //nolint:gosec // G304: f is a path git ls-files listed under the repository root
		if err != nil {
			t.Fatal(err)
		}
		for i, line := range strings.Split(string(content), "\n") {
			for _, name := range namedTest.FindAllString(line, -1) {
				if _, example := exampleTestNames[name]; example || testNameResolves(name, defined) {
					continue
				}
				t.Errorf("%s:%d: names %s, which no _test.go file declares: name the test that checks this now, or drop the reference", f, i+1, name)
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

func TestDocumentsNamingTestsCoversDocumentsOnly(t *testing.T) {
	for path, want := range map[string]bool{
		"docs/arch/components/catalog.md":  true,
		"tests/e2e/k8s/worker-proxy.yaml":  true,
		".github/workflows/ci-sharded.yml": true,
		"deploy/continuo/CHANGELOG.md":     false,
		"docs/release-notes.md":            false,
		"retired-names.yaml":               false,
		"scripts/e2e-shards_test.sh":       false,
		"worker/main.go":                   false,
	} {
		if got := documentsNamingTests(path); got != want {
			t.Errorf("documentsNamingTests(%q) = %v, want %v", path, got, want)
		}
	}
}
