package deploycheck

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// enolaConfigFile is enola's config: its `repos` are the folders enola indexes
// as the services of one linked graph.
const enolaConfigFile = "mcp-arch.yaml"

// enolaRepoFaults compares the `repos` of enola's config with the tracked
// files. Each component, a top-level folder that holds an AGENTS.md, must be
// listed, and each listed folder must hold a tracked file. A folder whose name
// starts with a dot holds a tool's settings and is no component.
func enolaRepoFaults(config []byte, files []string) ([]string, error) {
	var enola struct {
		Repos []string `yaml:"repos"`
	}
	if err := yaml.Unmarshal(config, &enola); err != nil {
		return nil, fmt.Errorf("parse %s: %w", enolaConfigFile, err)
	}
	folders := map[string]bool{}
	var components []string
	for _, f := range files {
		folder, rest, nested := strings.Cut(f, "/")
		if !nested {
			continue
		}
		folders[folder] = true
		if rest == "AGENTS.md" && !strings.HasPrefix(folder, ".") {
			components = append(components, folder)
		}
	}
	if len(components) == 0 {
		return nil, errors.New("no component: no top-level folder holds an AGENTS.md")
	}

	var faults []string
	for _, c := range components {
		if !slices.Contains(enola.Repos, c) {
			faults = append(faults, fmt.Sprintf("component %s is not listed under repos", c))
		}
	}
	for _, r := range enola.Repos {
		if !folders[r] {
			faults = append(faults, fmt.Sprintf("repos lists %s, which holds no tracked file", r))
		}
	}
	return faults, nil
}

// A component enola does not index is missing from every answer about what
// calls it and what a change breaks, with no error to say so.
func TestEnolaConfigListsEveryComponent(t *testing.T) {
	root := repoRoot(t)
	config, err := os.ReadFile(filepath.Join(root, enolaConfigFile)) //nolint:gosec // G304: a fixed file under the repository root
	if err != nil {
		t.Fatal(err)
	}
	files, err := trackedFiles(root)
	if err != nil {
		t.Fatal(err)
	}
	faults, err := enolaRepoFaults(config, files)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range faults {
		t.Errorf("%s: %s", enolaConfigFile, f)
	}
}

func TestEnolaRepoFaultsNamesEachFault(t *testing.T) {
	files := []string{"AGENTS.md", ".tool/AGENTS.md", "alpha/AGENTS.md", "beta/AGENTS.md", "beta/sub/AGENTS.md", "lib/go.mod"}
	for _, tc := range []struct {
		name, config string
		want         []string
	}{
		{"every component and another folder", "repos: [alpha, beta, lib]", nil},
		{"a component is missing", "repos: [alpha, lib]", []string{"component beta is not listed under repos"}},
		{"a listed folder is gone", "repos: [alpha, beta, gamma]", []string{"repos lists gamma, which holds no tracked file"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := enolaRepoFaults([]byte(tc.config), files)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("got %q, want %q", got, tc.want)
			}
		})
	}
}
