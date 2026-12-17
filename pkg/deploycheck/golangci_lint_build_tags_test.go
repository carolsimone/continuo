package deploycheck

import (
	"fmt"
	"go/build/constraint"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// tagsTheLintSkips are the build tags golangci-lint is meant not to set, each
// with the reason. A Go file whose //go:build line names one of them may stay
// unread; the tags of run.build-tags in .golangci.yml must satisfy the
// //go:build line of every other tracked Go file, so golangci-lint reads it.
var tagsTheLintSkips = map[string]string{
	"tools": "tools/golangci-lint/tools.go is a blank import that makes golangci-lint a direct requirement of its module; no build compiles it",
}

// buildConstraint returns the expression of a Go file's //go:build line, or
// nil when the file has none. A //go:build line counts only before the package
// clause, where Go reads it.
func buildConstraint(content string) (constraint.Expr, error) {
	for line := range strings.SplitSeq(content, "\n") {
		if strings.HasPrefix(line, "package ") {
			break
		}
		if constraint.IsGoBuild(line) {
			return constraint.Parse(line)
		}
	}
	return nil, nil
}

// constraintTags returns the build tags expr names, negated ones included.
func constraintTags(expr constraint.Expr) []string {
	var tags []string
	// Eval calls the function on every tag of the expression, whatever the
	// result.
	expr.Eval(func(tag string) bool {
		tags = append(tags, tag)
		return true
	})
	return tags
}

// filesTheLintDoesNotRead evaluates the //go:build line of each Go file of
// files (path to content) with lintTags, the run.build-tags of .golangci.yml,
// set and every other tag unset, as the go command does when golangci-lint
// loads the packages. It returns, for each line that evaluates false, the files
// that carry it, sorted, keyed by the line's expression. A line that names a
// tag of tagsTheLintSkips is left out.
func filesTheLintDoesNotRead(files map[string]string, lintTags []string) (map[string][]string, error) {
	unread := map[string][]string{}
	for path, content := range files {
		expr, err := buildConstraint(content)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		if expr == nil || expr.Eval(func(tag string) bool { return slices.Contains(lintTags, tag) }) {
			continue
		}
		if slices.ContainsFunc(constraintTags(expr), func(tag string) bool {
			_, skipped := tagsTheLintSkips[tag]
			return skipped
		}) {
			continue
		}
		unread[expr.String()] = append(unread[expr.String()], path)
	}
	for _, paths := range unread {
		sort.Strings(paths)
	}
	return unread, nil
}

// golangciBuildTags reads the run.build-tags of .golangci.yml: the build tags
// golangci-lint sets when it loads the packages.
func golangciBuildTags(t *testing.T) []string {
	t.Helper()
	var cfg struct {
		Run struct {
			BuildTags []string `yaml:"build-tags"`
		} `yaml:"run"`
	}
	if err := yaml.Unmarshal([]byte(readRepoFile(t, ".golangci.yml")), &cfg); err != nil {
		t.Fatalf("parse .golangci.yml: %v", err)
	}
	return cfg.Run.BuildTags
}

// The cases evaluate each file's //go:build line with the tags the lint sets,
// as the go command does when golangci-lint loads the packages.
func TestFilesTheLintDoesNotRead(t *testing.T) {
	file := func(line string) string { return line + "\n\npackage a\n" }
	for name, tc := range map[string]struct {
		files    map[string]string
		lintTags []string
		want     map[string][]string
	}{
		"a tag the lint does not set": {
			files: map[string]string{"a.go": file("//go:build integration")},
			want:  map[string][]string{"integration": {"a.go"}},
		},
		"a tag the lint sets": {
			files:    map[string]string{"a.go": file("//go:build integration")},
			lintTags: []string{"integration"},
		},
		"a negated tag the lint sets": {
			files:    map[string]string{"a.go": file("//go:build !integration")},
			lintTags: []string{"integration"},
			want:     map[string][]string{"!integration": {"a.go"}},
		},
		"a negated tag the lint does not set": {
			files: map[string]string{"a.go": file("//go:build !integration")},
		},
		"an and the lint sets one side of": {
			files:    map[string]string{"a.go": file("//go:build integration && e2e")},
			lintTags: []string{"integration"},
			want:     map[string][]string{"integration && e2e": {"a.go"}},
		},
		"an or the lint sets one side of": {
			files:    map[string]string{"a.go": file("//go:build integration || e2e")},
			lintTags: []string{"integration"},
		},
		"files with one build line, listed together": {
			files: map[string]string{"b.go": file("//go:build integration"), "a.go": file("//go:build integration")},
			want:  map[string][]string{"integration": {"a.go", "b.go"}},
		},
		"a tag the lint skips on purpose": {
			files: map[string]string{"a.go": file("//go:build tools")},
		},
		"a //go:build line after the package clause": {
			files: map[string]string{"a.go": "package a\n\nconst header = `\n//go:build e2e\n`\n"},
		},
		"a file with no build line": {
			files: map[string]string{"a.go": "// Package a is a fixture.\npackage a\n"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := filesTheLintDoesNotRead(tc.files, tc.lintTags)
			if err != nil {
				t.Fatal(err)
			}
			if tc.want == nil {
				tc.want = map[string][]string{}
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("filesTheLintDoesNotRead = %q, want %q", got, tc.want)
			}
		})
	}
}

// golangci-lint reads only the files whose //go:build line the tags it sets
// satisfy, so a tracked Go file whose line the run.build-tags of .golangci.yml
// leave unsatisfied is never linted, locally or in CI.
func TestGolangciLintReadsEveryTaggedFile(t *testing.T) {
	root := repoRoot(t)
	tracked, err := trackedFiles(root)
	if err != nil {
		t.Fatal(err)
	}
	files := map[string]string{}
	named := map[string]bool{}
	for _, f := range tracked {
		if !strings.HasSuffix(f, ".go") {
			continue
		}
		content, err := os.ReadFile(filepath.Join(root, f)) //nolint:gosec // G304: f is a path git ls-files listed under the repository root
		if err != nil {
			t.Fatal(err)
		}
		files[f] = string(content)
		expr, err := buildConstraint(string(content))
		if err != nil {
			t.Fatalf("%s: %v", f, err)
		}
		if expr != nil {
			for _, tag := range constraintTags(expr) {
				named[tag] = true
			}
		}
	}
	if !named["integration"] {
		t.Fatal("no tracked Go file names the integration tag: the reading of //go:build lines is broken")
	}
	lintTags := golangciBuildTags(t)
	unread, err := filesTheLintDoesNotRead(files, lintTags)
	if err != nil {
		t.Fatal(err)
	}
	for line, paths := range unread {
		t.Errorf("golangci-lint never reads the %d tracked Go files whose //go:build line is %q, such as %s, because the run.build-tags of .golangci.yml, %q, leave it unsatisfied; set the tags it needs there, or add a tag the lint must not set, such as a GOOS, GOARCH or cgo tag the Go toolchain sets itself, to tagsTheLintSkips with the reason",
			len(paths), line, paths[0], lintTags)
	}
	for tag := range tagsTheLintSkips {
		if !named[tag] {
			t.Errorf("no tracked Go file names the build tag %q; remove it from tagsTheLintSkips", tag)
		}
	}
}
