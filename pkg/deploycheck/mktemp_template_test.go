package deploycheck

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// bareMktemp matches a mktemp call that names no template: `mktemp` or
// `mktemp -d` followed by the end of the command. macOS's mktemp then creates
// its file under the system folder and ignores TMPDIR, which a sandboxed
// session cannot write, so the script fails there. With a template under
// "${TMPDIR:-/tmp}" it works on macOS and Linux alike.
var bareMktemp = regexp.MustCompile(`\bmktemp( -[a-z]+)*\s*($|\)|;|\||&)`)

// Every tracked shell script gives mktemp a template under TMPDIR, such as
// `mktemp -d "${TMPDIR:-/tmp}/<script>.XXXXXX"`.
func TestShellScriptsGiveMktempATemplate(t *testing.T) {
	root := repoRoot(t)
	files, err := trackedFiles(root)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		if !strings.HasSuffix(f, ".sh") {
			continue
		}
		content, err := os.ReadFile(filepath.Join(root, f)) //nolint:gosec // G304: f is a path git ls-files listed under the repository root
		if err != nil {
			t.Fatal(err)
		}
		for i, line := range strings.Split(string(content), "\n") {
			if bareMktemp.MatchString(line) {
				t.Errorf(`%s:%d: mktemp names no template; write mktemp [-d] "${TMPDIR:-/tmp}/<name>.XXXXXX": %s`, f, i+1, strings.TrimSpace(line))
			}
		}
	}
}

func TestBareMktempMatchesOnlyCallsWithoutATemplate(t *testing.T) {
	for line, want := range map[string]bool{
		`tmp="$(mktemp -d)"`: true,
		`OUT="$(mktemp)"`:    true,
		`tmp="$(mktemp -d)"; trap 'rm -rf "$tmp"' EXIT`: true,
		`work=$(mktemp -d "${TMPDIR:-/tmp}/x.XXXXXX")`:  false,
		`f="$(mktemp "${TMPDIR:-/tmp}/y.XXXXXX")"`:      false,
		`# mktemp ignores TMPDIR on macOS`:              false,
	} {
		if got := bareMktemp.MatchString(line); got != want {
			t.Errorf("bareMktemp.MatchString(%q) = %v, want %v", line, got, want)
		}
	}
}
