package deploycheck

import (
	"errors"
	"fmt"
	"os"
	"path"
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

// enolaIgnoresGRPCCode returns the `ignore` patterns of enola's config that
// name the files protoc-gen-go-grpc writes. A pattern that ends in `**` names a
// folder.
func enolaIgnoresGRPCCode(config []byte) ([]string, error) {
	var enola struct {
		Ignore []string `yaml:"ignore"`
	}
	if err := yaml.Unmarshal(config, &enola); err != nil {
		return nil, fmt.Errorf("parse %s: %w", enolaConfigFile, err)
	}
	var found []string
	for _, pattern := range enola.Ignore {
		file := path.Base(pattern)
		if file == "**" {
			continue
		}
		matches, err := path.Match(file, "catalog_grpc.pb.go")
		if err != nil {
			return nil, fmt.Errorf("ignore pattern %q: %w", pattern, err)
		}
		if matches {
			found = append(found, pattern)
		}
	}
	return found, nil
}

// enola reads the path of a Go gRPC call from the generated client. Without
// that code it finds no Go gRPC call between the services, with no error to
// say so.
func TestEnolaConfigKeepsGeneratedGRPCCode(t *testing.T) {
	config, err := os.ReadFile(filepath.Join(repoRoot(t), enolaConfigFile)) //nolint:gosec // G304: a fixed file under the repository root
	if err != nil {
		t.Fatal(err)
	}
	found, err := enolaIgnoresGRPCCode(config)
	if err != nil {
		t.Fatal(err)
	}
	for _, pattern := range found {
		t.Errorf("%s: ignore lists %q, which hides the generated gRPC clients", enolaConfigFile, pattern)
	}
}

func TestEnolaIgnoresGRPCCodeNamesEachPattern(t *testing.T) {
	config := `ignore: ["**/vendor/**", "**/*_test.go", "**/*.pb.go", "**/*_grpc.pb.go"]`
	got, err := enolaIgnoresGRPCCode([]byte(config))
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"**/*.pb.go", "**/*_grpc.pb.go"}; !slices.Equal(got, want) {
		t.Errorf("got %q, want %q", got, want)
	}
}
