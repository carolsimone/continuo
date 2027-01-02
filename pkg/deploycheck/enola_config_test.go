package deploycheck

import (
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"regexp"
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

// grpcClientSuffix ends the name of each file protoc-gen-go-grpc writes. The
// file holds the client of a service.
const grpcClientSuffix = "_grpc.pb.go"

// enolaPattern compiles a pattern of enola's `ignore` list, which is matched
// against a whole path: `**` stands for any number of folders, `*` and `?` stay
// within one path segment. It matches every path enola's own matcher does, and
// some more: enola applies only a few forms of `**`, and a pattern such as
// `**/catalog/v1/**` hides less than it says.
func enolaPattern(pattern string) (*regexp.Regexp, error) {
	var re strings.Builder
	for rest := pattern; rest != ""; {
		switch {
		case strings.HasPrefix(rest, "**/"):
			re.WriteString("(?:.*/)?")
			rest = rest[len("**/"):]
		case rest == "/**":
			re.WriteString("(?:/.*)?")
			rest = ""
		case strings.HasPrefix(rest, "**"):
			re.WriteString(".*")
			rest = rest[len("**"):]
		case rest[0] == '*':
			re.WriteString("[^/]*")
			rest = rest[1:]
		case rest[0] == '?':
			re.WriteString("[^/]")
			rest = rest[1:]
		case rest[0] == '[' && strings.Contains(rest, "]"):
			end := strings.Index(rest, "]") + 1
			re.WriteString(rest[:end])
			rest = rest[end:]
		default:
			re.WriteString(regexp.QuoteMeta(rest[:1]))
			rest = rest[1:]
		}
	}
	return regexp.Compile("^(?:" + re.String() + ")$")
}

// enolaHiddenGRPCClients names each `ignore` pattern of enola's config that
// hides a generated gRPC client of files, with the first client it hides. enola
// matches a pattern against a path from the repository root in the graph of the
// whole repository, and from the service's folder in the linked graph. A folder
// that matches hides all it holds.
func enolaHiddenGRPCClients(config []byte, files []string) ([]string, error) {
	var enola struct {
		Ignore []string `yaml:"ignore"`
	}
	if err := yaml.Unmarshal(config, &enola); err != nil {
		return nil, fmt.Errorf("parse %s: %w", enolaConfigFile, err)
	}
	var clients []string
	for _, f := range files {
		if strings.HasSuffix(f, grpcClientSuffix) {
			clients = append(clients, f)
		}
	}
	if len(clients) == 0 {
		return nil, fmt.Errorf("no generated gRPC client: no file ends with %s", grpcClientSuffix)
	}

	var faults []string
	for _, pattern := range enola.Ignore {
		re, err := enolaPattern(pattern)
		if err != nil {
			return nil, fmt.Errorf("ignore pattern %q: %w", pattern, err)
		}
		hides := func(client string) bool {
			_, inService, _ := strings.Cut(client, "/")
			for _, entry := range []string{client, inService} {
				for ; entry != "." && entry != ""; entry = path.Dir(entry) {
					if re.MatchString(entry) {
						return true
					}
				}
			}
			return false
		}
		if i := slices.IndexFunc(clients, hides); i >= 0 {
			faults = append(faults, fmt.Sprintf("ignore pattern %q hides the generated gRPC client %s", pattern, clients[i]))
		}
	}
	return faults, nil
}

// enola reads the path of a Go gRPC call from the generated client. Without
// that code it finds no Go gRPC call between the services, with no error to
// say so.
func TestEnolaConfigKeepsGeneratedGRPCCode(t *testing.T) {
	root := repoRoot(t)
	config, err := os.ReadFile(filepath.Join(root, enolaConfigFile)) //nolint:gosec // G304: a fixed file under the repository root
	if err != nil {
		t.Fatal(err)
	}
	files, err := trackedFiles(root)
	if err != nil {
		t.Fatal(err)
	}
	faults, err := enolaHiddenGRPCClients(config, files)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range faults {
		t.Errorf("%s: %s", enolaConfigFile, f)
	}
}

func TestEnolaHiddenGRPCClientsNamesEachPattern(t *testing.T) {
	const catalog, run = "catalog/api/catalog/v1/catalog_grpc.pb.go", "run-controller/proto/run/v1/run_grpc.pb.go"
	files := []string{"catalog/main.go", catalog, "catalog/api/catalog/v1/catalog.pb.go", run}
	for _, tc := range []struct {
		pattern string
		hides   string // the first client the pattern hides, "" for none
	}{
		{"**/*.pb.go", catalog},
		{"**/*_grpc.pb.go", catalog},
		{"**/run_grpc.pb.go", run},
		{"**/api/**", catalog},
		{"**/api", catalog},
		{"run-controller/**", run},
		{"proto/**", run},
		{"**/proto/**/*.go", run},
		{"**/run/v?/**", run},
		{"**/[a-d]atalog/**", catalog},
		{"**/vendor/**", ""},
		{"**/vendor/*.pb.go", ""},
		{"**/*_test.go", ""},
		{"*.pb.go", ""},
		{"api", catalog},
		{"v1/**", ""},
		{"catalog/api/catalog/v1/catalog.pb.go", ""},
	} {
		t.Run(tc.pattern, func(t *testing.T) {
			got, err := enolaHiddenGRPCClients(fmt.Appendf(nil, "ignore: [%q]", tc.pattern), files)
			if err != nil {
				t.Fatal(err)
			}
			var want []string
			if tc.hides != "" {
				want = []string{fmt.Sprintf("ignore pattern %q hides the generated gRPC client %s", tc.pattern, tc.hides)}
			}
			if !slices.Equal(got, want) {
				t.Errorf("got %q, want %q", got, want)
			}
		})
	}
}
