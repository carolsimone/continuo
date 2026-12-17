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
// with the reason. Every other tag a tracked Go file names must be in the
// run.build-tags of .golangci.yml, so golangci-lint reads that file.
var tagsTheLintSkips = map[string]string{
	"tools": "tools/golangci-lint/tools.go is a blank import that makes golangci-lint a direct requirement of its module; no build compiles it",
}

// buildConstraintTags returns the build tags that the //go:build line of a Go
// file names, negated ones included. A //go:build line counts only before the
// package clause, where Go reads it.
func buildConstraintTags(content string) ([]string, error) {
	var tags []string
	for line := range strings.SplitSeq(content, "\n") {
		if strings.HasPrefix(line, "package ") {
			break
		}
		if !constraint.IsGoBuild(line) {
			continue
		}
		expr, err := constraint.Parse(line)
		if err != nil {
			return nil, err
		}
		// Eval calls the function on every tag of the expression, whatever the
		// result.
		expr.Eval(func(tag string) bool {
			tags = append(tags, tag)
			return true
		})
	}
	return tags, nil
}

// tagsTheLintDoesNotRead returns, for each build tag that a Go file of files
// (path to content) names and that is neither in lintTags, the run.build-tags
// of .golangci.yml, nor in tagsTheLintSkips, the files that name it, sorted.
func tagsTheLintDoesNotRead(files map[string]string, lintTags []string) (map[string][]string, error) {
	unread := map[string][]string{}
	for path, content := range files {
		tags, err := buildConstraintTags(content)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		for _, tag := range tags {
			if _, skipped := tagsTheLintSkips[tag]; skipped || slices.Contains(lintTags, tag) {
				continue
			}
			if !slices.Contains(unread[tag], path) {
				unread[tag] = append(unread[tag], path)
			}
		}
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

func TestTagsTheLintDoesNotRead(t *testing.T) {
	for name, tc := range map[string]struct {
		content  string
		lintTags []string
		want     map[string][]string
	}{
		"a tag the lint does not set": {
			content: "//go:build integration\n\npackage a\n",
			want:    map[string][]string{"integration": {"a.go"}},
		},
		"a tag the lint sets": {
			content:  "//go:build integration\n\npackage a\n",
			lintTags: []string{"integration"},
		},
		"a negated tag": {
			content: "//go:build !integration\n\npackage a\n",
			want:    map[string][]string{"integration": {"a.go"}},
		},
		"each tag of an expression": {
			content:  "//go:build integration && (e2e || !slow)\n\npackage a\n",
			lintTags: []string{"integration"},
			want:     map[string][]string{"e2e": {"a.go"}, "slow": {"a.go"}},
		},
		"a file that names a tag twice is listed once under it": {
			content:  "//go:build e2e || (e2e && linux)\n\npackage a\n",
			lintTags: []string{"linux"},
			want:     map[string][]string{"e2e": {"a.go"}},
		},
		"a tag the lint skips on purpose": {
			content: "//go:build tools\n\npackage a\n",
		},
		"a //go:build line after the package clause": {
			content: "package a\n\nconst header = `\n//go:build e2e\n`\n",
		},
		"a file with no build line": {
			content: "// Package a is a fixture.\npackage a\n",
		},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := tagsTheLintDoesNotRead(map[string]string{"a.go": tc.content}, tc.lintTags)
			if err != nil {
				t.Fatal(err)
			}
			if tc.want == nil {
				tc.want = map[string][]string{}
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("tagsTheLintDoesNotRead = %q, want %q", got, tc.want)
			}
		})
	}
}

// golangci-lint reads only the files whose build constraints the tags it sets
// satisfy, so a file behind a tag of the repository's own that run.build-tags
// of .golangci.yml lacks is never linted, locally or in CI.
func TestGolangciLintReadsEveryBuildTag(t *testing.T) {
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
		tags, err := buildConstraintTags(string(content))
		if err != nil {
			t.Fatalf("%s: %v", f, err)
		}
		for _, tag := range tags {
			named[tag] = true
		}
	}
	if !named["integration"] {
		t.Fatal("no tracked Go file names the integration tag: the reading of //go:build lines is broken")
	}
	unread, err := tagsTheLintDoesNotRead(files, golangciBuildTags(t))
	if err != nil {
		t.Fatal(err)
	}
	for tag, paths := range unread {
		t.Errorf("golangci-lint never reads the %d tracked Go files that name the build tag %q, such as %s; add the tag to run.build-tags in .golangci.yml, or, for a tag the lint must not set, such as a GOOS, GOARCH or cgo tag the Go toolchain sets itself, to tagsTheLintSkips with the reason",
			len(paths), tag, paths[0])
	}
	for tag := range tagsTheLintSkips {
		if !named[tag] {
			t.Errorf("no tracked Go file names the build tag %q; remove it from tagsTheLintSkips", tag)
		}
	}
}
