package deploycheck

import (
	"fmt"
	"go/build"
	"go/build/constraint"
	"io"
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
// with the reason. A Go file the lint does not read is left out only when
// setting these tags as well would have it read; golangci-lint must read every
// other tracked Go file.
var tagsTheLintSkips = map[string]string{
	"tools": "tools/golangci-lint/tools.go is a blank import that makes golangci-lint a direct requirement of its module; no build compiles it",
	"race": "a race_on_test.go file only sets a test package's raceEnabled under the race detector; its race_off_test.go twin, which the lint reads, declares the same constant",
}

// noBuildLine is the key filesTheLintDoesNotRead lists a file under when the
// file has no //go:build line, so its name or a // +build line keeps it out.
const noBuildLine = "no //go:build line: its file name or a // +build line"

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

// lintReads reports whether golangci-lint, loading the packages with tags set,
// reads the file at path, which holds content: whether the go command builds
// it on the lint gate of CI, the checks job of ci-sharded.yml, which runs on
// linux/arm64 with cgo on. go/build reads the //go:build or // +build lines
// and the file name's GOOS and GOARCH suffix, as the go command does.
func lintReads(path, content string, tags []string) (bool, error) {
	ctxt := build.Default
	ctxt.GOOS, ctxt.GOARCH, ctxt.CgoEnabled = "linux", "arm64", true
	ctxt.BuildTags = tags
	ctxt.OpenFile = func(string) (io.ReadCloser, error) { return io.NopCloser(strings.NewReader(content)), nil }
	dir, name := filepath.Split(path)
	return ctxt.MatchFile(dir, name)
}

// filesTheLintDoesNotRead returns the Go files of files (path to content) that
// golangci-lint, setting lintTags (the run.build-tags of .golangci.yml), does
// not read, sorted and keyed by their //go:build line, or by noBuildLine. A
// file it would read with the tags of tagsTheLintSkips set as well is left out.
func filesTheLintDoesNotRead(files map[string]string, lintTags []string) (map[string][]string, error) {
	withSkipped := slices.Clone(lintTags)
	for tag := range tagsTheLintSkips {
		withSkipped = append(withSkipped, tag)
	}
	unread := map[string][]string{}
	for path, content := range files {
		read, err := lintReads(path, content, lintTags)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		if read {
			continue
		}
		if read, err = lintReads(path, content, withSkipped); err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		} else if read {
			continue
		}
		expr, err := buildConstraint(content)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		key := noBuildLine
		if expr != nil {
			key = expr.String()
		}
		unread[key] = append(unread[key], path)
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

// The cases ask whether the go command builds each file with the tags the lint
// sets, on the linux/arm64 runner of CI's lint gate.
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
		"a tag the lint skips on purpose and a tag it does not set": {
			files: map[string]string{"a.go": file("//go:build tools && e2e")},
			want:  map[string][]string{"tools && e2e": {"a.go"}},
		},
		"a GOOS tag of the platform the lint runs on in CI": {
			files: map[string]string{"a.go": file("//go:build linux || windows")},
		},
		"a negated GOOS tag of the platform the lint runs on in CI": {
			files: map[string]string{"a.go": file("//go:build !linux")},
			want:  map[string][]string{"!linux": {"a.go"}},
		},
		"a file name suffix of another platform": {
			files: map[string]string{"a_windows.go": "package a\n"},
			want:  map[string][]string{noBuildLine: {"a_windows.go"}},
		},
		"a // +build line with no //go:build line": {
			files: map[string]string{"a.go": "// +build e2e\n\npackage a\n"},
			want:  map[string][]string{noBuildLine: {"a.go"}},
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

// golangci-lint reads only the files the go command builds with the tags it
// sets, so a tracked Go file the run.build-tags of .golangci.yml leave out is
// never linted, locally or in CI.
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
	// lintReads decides on linux/arm64, the platform of the job that runs
	// scripts/lint-go.sh --ci.
	if runner := readCIShardedWorkflow(t).Jobs["checks"].RunsOn.Value; !strings.HasPrefix(runner, "ubuntu-") || !strings.HasSuffix(runner, "-arm") {
		t.Errorf("the checks job of ci-sharded.yml, which runs scripts/lint-go.sh --ci, runs on %q, not on a linux/arm64 runner; set the platform lintReads decides on to the runner's", runner)
	}
	lintTags := golangciBuildTags(t)
	unread, err := filesTheLintDoesNotRead(files, lintTags)
	if err != nil {
		t.Fatal(err)
	}
	for line, paths := range unread {
		which := fmt.Sprintf("whose //go:build line is %q", line)
		if line == noBuildLine {
			which = "that have no //go:build line, kept out by their file name or a // +build line"
		}
		t.Errorf("golangci-lint never reads the %d tracked Go files %s, such as %s, with the run.build-tags of .golangci.yml, %q, on linux/arm64; set the tags they need there, or add a tag the lint must not set to tagsTheLintSkips with the reason",
			len(paths), which, paths[0], lintTags)
	}
	for tag := range tagsTheLintSkips {
		if !named[tag] {
			t.Errorf("no tracked Go file names the build tag %q; remove it from tagsTheLintSkips", tag)
		}
	}
}
