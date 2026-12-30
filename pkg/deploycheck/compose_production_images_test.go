package deploycheck

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// containerTestsProfile is the compose profile of the test images: the two
// services that run a component's own tests in an image that holds them.
const containerTestsProfile = "container-tests"

// privateFolders are the checkout's folders of keys and credentials. Only the
// user of the checkout may read their files, and an image's user is another one.
var privateFolders = []string{"compose/worker-pki", "kubeconfig"}

// isPrivate reports whether the host path is one of privateFolders, lies in one
// or holds one.
func isPrivate(hostPath string) bool {
	p := path.Clean(hostPath) + "/"
	return slices.ContainsFunc(privateFolders, func(folder string) bool {
		return strings.HasPrefix(p, folder+"/") || strings.HasPrefix(folder+"/", p)
	})
}

// stackService is the part of a docker-compose.yml service that says which
// image it runs, as which user and with which of the host's files.
type stackService struct {
	Build    composeBuild    `yaml:"build"`
	Image    string          `yaml:"image"`
	User     string          `yaml:"user"`
	Profiles []string        `yaml:"profiles"`
	Volumes  []composeVolume `yaml:"volumes"`
}

// composeBuild is a service's build, in either of compose's two forms.
type composeBuild struct {
	Context    string
	Dockerfile string
	Target     string
	Args       map[string]string
}

func (b *composeBuild) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind == yaml.ScalarNode {
		b.Context = node.Value
		return nil
	}
	var long struct {
		Context    string            `yaml:"context"`
		Dockerfile string            `yaml:"dockerfile"`
		Target     string            `yaml:"target"`
		Args       map[string]string `yaml:"args"`
	}
	if err := node.Decode(&long); err != nil {
		return err
	}
	b.Context, b.Dockerfile, b.Target, b.Args = long.Context, long.Dockerfile, long.Target, long.Args
	return nil
}

// file returns the Dockerfile's path from the repository root, or "" for a
// service that builds no image.
func (b composeBuild) file() string {
	if b.Context == "" {
		return ""
	}
	name := b.Dockerfile
	if name == "" {
		name = "Dockerfile"
	}
	return path.Join(b.Context, name)
}

// composeVolume is the source of a service's volume, in either of compose's
// two forms.
type composeVolume struct {
	Source string
}

func (v *composeVolume) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind == yaml.ScalarNode {
		v.Source, _, _ = strings.Cut(node.Value, ":")
		return nil
	}
	var long struct {
		Source string `yaml:"source"`
	}
	if err := node.Decode(&long); err != nil {
		return err
	}
	v.Source = long.Source
	return nil
}

// sourceFile returns the first file at or under the host path, taken from
// root, that is source code or names a module, or "" when none is. A path that
// does not exist holds none: tests/e2e/.image-tags, for one, is there only
// after scripts/setup.sh.
func sourceFile(root, hostPath string) (string, error) {
	found := ""
	err := filepath.WalkDir(filepath.Join(root, filepath.FromSlash(hostPath)), func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		if slices.Contains([]string{".go", ".py", ".ts", ".tsx", ".js"}, filepath.Ext(p)) ||
			slices.Contains([]string{"go.mod", "go.work", "pyproject.toml", "package.json"}, d.Name()) {
			found, err = filepath.Rel(root, p)
			if err != nil {
				return err
			}
			return fs.SkipAll
		}
		return nil
	})
	if errors.Is(err, fs.ErrNotExist) {
		return "", nil
	}
	return filepath.ToSlash(found), err
}

// isRoot reports whether a container user, such as 65532:65532, is root or is
// not named at all, which leaves the container to run as root.
func isRoot(user string) bool {
	name, _, _ := strings.Cut(user, ":")
	return name == "" || name == "root" || strings.Trim(name, "0") == ""
}

// productionDockerfiles returns the Dockerfile each component's image is built
// from in an install, as a path from root: the Dockerfile.prod of its folder,
// and ui/Dockerfile, the only one the ui has.
func productionDockerfiles(root string) ([]string, error) {
	var found []string
	for _, pattern := range []string{"*/Dockerfile.prod", "ui/Dockerfile"} {
		files, err := filepath.Glob(filepath.Join(root, filepath.FromSlash(pattern)))
		if err != nil {
			return nil, err
		}
		for _, f := range files {
			rel, err := filepath.Rel(root, f)
			if err != nil {
				return nil, err
			}
			found = append(found, filepath.ToSlash(rel))
		}
	}
	return found, nil
}

// componentServiceFaults returns what keeps a service of the docker-compose.yml
// under root from running its component as an install does. A component is a
// top-level folder that holds a production Dockerfile (productionDockerfiles).
//   - Each component has a service of its name, built from that Dockerfile's
//     last stage.
//   - No service is built from a Dockerfile.dev, except those of the
//     container-tests profile, which run tests and no component.
//   - A service that runs a component's image, by its build or by its image
//     name, runs as a user that is not root, and mounts no source code and
//     none of privateFolders.
func componentServiceFaults(root string) ([]string, error) {
	raw, err := os.ReadFile(filepath.Join(root, "docker-compose.yml")) //nolint:gosec // G304: root is the repository root or a test's temporary directory
	if err != nil {
		return nil, err
	}
	var compose struct {
		Services map[string]stackService `yaml:"services"`
	}
	if err := yaml.Unmarshal(raw, &compose); err != nil {
		return nil, fmt.Errorf("parse docker-compose.yml: %w", err)
	}
	dockerfiles, err := productionDockerfiles(root)
	if err != nil {
		return nil, err
	}
	if len(dockerfiles) == 0 {
		return nil, fmt.Errorf("%s holds no component: no folder has a Dockerfile.prod", root)
	}

	var faults []string
	fault := func(format string, args ...any) { faults = append(faults, fmt.Sprintf(format, args...)) }
	users := map[string]string{}
	for _, dockerfile := range dockerfiles {
		component := path.Dir(dockerfile)
		raw, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(dockerfile))) //nolint:gosec // G304: a glob match under root
		if err != nil {
			return nil, err
		}
		users[dockerfile] = lastUser(string(raw))
		if svc, ok := compose.Services[component]; !ok {
			fault("component %s has no service of its name", component)
		} else if svc.Build.file() == "" {
			fault("service %s builds no image, want %s", component, dockerfile)
		} else if svc.Build.file() != dockerfile {
			fault("service %s is built from %s, want %s", component, svc.Build.file(), dockerfile)
		} else if svc.Build.Target != "" {
			fault("service %s is built from the stage %s of %s, want its last stage", component, svc.Build.Target, dockerfile)
		}
	}

	imageUsers := map[string]string{}
	for _, svc := range compose.Services {
		if user, ok := users[svc.Build.file()]; ok && svc.Image != "" {
			imageUsers[svc.Image] = user
		}
	}
	names := make([]string, 0, len(compose.Services))
	for name := range compose.Services {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		svc := compose.Services[name]
		if path.Base(svc.Build.file()) == "Dockerfile.dev" && !slices.Equal(svc.Profiles, []string{containerTestsProfile}) {
			fault("service %s is built from %s, a test image, outside the profile %s", name, svc.Build.file(), containerTestsProfile)
		}
		user, ok := users[svc.Build.file()]
		if !ok {
			user, ok = imageUsers[svc.Image]
		}
		if !ok {
			continue // it runs no component
		}
		if svc.User != "" {
			user = svc.User
		}
		if isRoot(user) {
			fault("service %s runs as root", name)
		}
		for _, v := range svc.Volumes {
			if isPrivate(v.Source) {
				fault("service %s mounts %s, which only the checkout's user may read: mount a copy (x-private-files)", name, v.Source)
			}
			source, err := sourceFile(root, v.Source)
			if err != nil {
				return nil, fmt.Errorf("service %s, volume %s: %w", name, v.Source, err)
			}
			if source != "" {
				fault("service %s mounts source code: %s holds %s", name, v.Source, source)
			}
		}
	}
	return faults, nil
}

// The local stack and the e2e suite run each component from the image an
// install runs, as its own user and with no code but the image's.
func TestComposeRunsEveryComponentAsAnInstallDoes(t *testing.T) {
	faults, err := componentServiceFaults(repoRoot(t))
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range faults {
		t.Errorf("docker-compose.yml: %s", f)
	}
}

func TestComponentServiceFaultsNamesEachFault(t *testing.T) {
	const good = `
services:
  alpha:
    build: {context: ., dockerfile: alpha/Dockerfile.prod}
    image: alpha:latest
    volumes: &alpha-volumes
      - ./config/settings.yaml:/etc/settings.yaml:ro
      - ./keys:/etc/keys:ro
  alpha-2:
    image: alpha:latest
    volumes: *alpha-volumes
  beta:
    build: {context: ./beta, dockerfile: Dockerfile.prod}
  ui:
    build: {context: ./ui}
  beta-tests:
    profiles: [container-tests]
    build: {context: ./beta, dockerfile: Dockerfile.dev}
    volumes: [./alpha:/app/alpha]
  runner:
    build: {context: ., dockerfile: runner/Dockerfile}
    user: root
    volumes: [./alpha:/app/alpha]
  redis:
    image: redis:7
    user: root
`
	for _, tc := range []struct {
		name, old, new string
		betaUser       string
		want           []string
	}{
		{name: "production images, their user and only settings mounted"},
		{name: "a component built from its dev image", old: "dockerfile: alpha/Dockerfile.prod", new: "dockerfile: alpha/Dockerfile.dev",
			want: []string{
				"service alpha is built from alpha/Dockerfile.dev, want alpha/Dockerfile.prod",
				"service alpha is built from alpha/Dockerfile.dev, a test image, outside the profile container-tests",
			}},
		{name: "a component with no service", old: "  beta:\n    build: {context: ./beta, dockerfile: Dockerfile.prod}\n",
			want: []string{"component beta has no service of its name"}},
		{name: "a component that names an image and builds none", old: "    build: {context: ./beta, dockerfile: Dockerfile.prod}\n  ui:", new: "    image: beta:latest\n  ui:",
			want: []string{"service beta builds no image, want beta/Dockerfile.prod"}},
		{name: "a component built from an earlier stage of its Dockerfile", old: "build: {context: ./ui}", new: "build: {context: ./ui, target: builder}",
			want: []string{"service ui is built from the stage builder of ui/Dockerfile, want its last stage"}},
		{name: "the ui with source mounted, as root", old: "    build: {context: ./ui}\n", new: "    build: {context: ./ui}\n    user: root\n    volumes: [./ui/src:/app/src]\n",
			want: []string{
				"service ui runs as root",
				"service ui mounts source code: ./ui/src holds ui/src/index.ts",
			}},
		{name: "a service with root as its user", old: "    image: alpha:latest\n    volumes: *alpha-volumes", new: "    image: alpha:latest\n    user: \"0:0\"",
			want: []string{"service alpha-2 runs as root"}},
		{name: "an image that names no user", betaUser: "\n",
			want: []string{"service beta runs as root"}},
		{name: "a folder of source mounted, by both services that share the volumes", old: "./keys:/etc/keys:ro", new: "./alpha:/app/alpha",
			want: []string{
				"service alpha mounts source code: ./alpha holds alpha/cmd/main.go",
				"service alpha-2 mounts source code: ./alpha holds alpha/cmd/main.go",
			}},
		{name: "a folder only the checkout's user may read", old: "./keys:/etc/keys:ro", new: "./kubeconfig:/app/kubeconfig:ro",
			want: []string{
				"service alpha mounts ./kubeconfig, which only the checkout's user may read: mount a copy (x-private-files)",
				"service alpha-2 mounts ./kubeconfig, which only the checkout's user may read: mount a copy (x-private-files)",
			}},
		{name: "a file of such a folder", old: "    volumes: *alpha-volumes", new: "    volumes: [./kubeconfig/kubeconfig.yaml:/etc/kubeconfig:ro]",
			want: []string{"service alpha-2 mounts ./kubeconfig/kubeconfig.yaml, which only the checkout's user may read: mount a copy (x-private-files)"}},
		{name: "a folder that holds such a folder", old: "    volumes: *alpha-volumes", new: "    volumes: [./compose:/etc/compose:ro]",
			want: []string{"service alpha-2 mounts ./compose, which only the checkout's user may read: mount a copy (x-private-files)"}},
		{name: "a file of source mounted, in the long form", old: "- ./keys:/etc/keys:ro", new: "- {type: bind, source: ./go.work, target: /app/go.work}",
			want: []string{
				"service alpha mounts source code: ./go.work holds go.work",
				"service alpha-2 mounts source code: ./go.work holds go.work",
			}},
		{name: "a test image outside its profile", old: "    profiles: [container-tests]\n",
			want: []string{"service beta-tests is built from beta/Dockerfile.dev, a test image, outside the profile container-tests"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			compose := good
			if tc.old != "" {
				if !strings.Contains(good, tc.old) {
					t.Fatalf("the good file does not hold %q", tc.old)
				}
				compose = strings.Replace(good, tc.old, tc.new, 1)
			}
			betaUser := "USER 65532:65532\n"
			if tc.betaUser != "" {
				betaUser = tc.betaUser
			}
			for file, content := range map[string]string{
				"docker-compose.yml":    compose,
				"alpha/Dockerfile.prod": "FROM scratch\nUSER 65532:65532\n",
				"alpha/Dockerfile.dev":  "FROM scratch\n",
				"alpha/cmd/main.go":     "package main\n",
				"beta/Dockerfile.prod":  "FROM scratch\n" + betaUser,
				"beta/Dockerfile.dev":   "FROM scratch\n",
				"ui/Dockerfile":         "FROM scratch\nUSER node\n",
				"ui/src/index.ts":       "export {};\n",
				"config/settings.yaml":  "a: 1\n",
				"go.work":               "go 1.27\n",
			} {
				p := filepath.Join(root, filepath.FromSlash(file))
				if err := os.MkdirAll(filepath.Dir(p), 0o750); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			got, err := componentServiceFaults(root)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("faults:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(tc.want, "\n"))
			}
		})
	}
}
