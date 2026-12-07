package deploycheck

import (
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// golangciToolModule is the folder of the Go module whose go.mod names the
// golangci-lint version scripts/lint-go.sh runs, locally and in CI.
const golangciToolModule = "tools/golangci-lint"

// dependabotGomod is the gomod entry of .github/dependabot.yml: the
// directories it lists and, in the order the file gives them, its groups.
type dependabotGomod struct {
	Directories   []string
	GroupNames    []string
	GroupPatterns map[string][]string
}

// readDependabotGomod parses the gomod entry of .github/dependabot.yml.
func readDependabotGomod(t *testing.T) dependabotGomod {
	t.Helper()
	var cfg struct {
		Updates []struct {
			Ecosystem   string    `yaml:"package-ecosystem"`
			Directory   string    `yaml:"directory"`
			Directories []string  `yaml:"directories"`
			Groups      yaml.Node `yaml:"groups"`
		} `yaml:"updates"`
	}
	if err := yaml.Unmarshal([]byte(readRepoFile(t, ".github", "dependabot.yml")), &cfg); err != nil {
		t.Fatalf("parse dependabot.yml: %v", err)
	}
	for _, u := range cfg.Updates {
		if u.Ecosystem != "gomod" {
			continue
		}
		entry := dependabotGomod{Directories: u.Directories, GroupPatterns: map[string][]string{}}
		if u.Directory != "" {
			entry.Directories = append(entry.Directories, u.Directory)
		}
		// A mapping node keeps the order of its keys, which decides the group a
		// dependency joins.
		for i := 0; i+1 < len(u.Groups.Content); i += 2 {
			name := u.Groups.Content[i].Value
			var group struct {
				Patterns []string `yaml:"patterns"`
			}
			if err := u.Groups.Content[i+1].Decode(&group); err != nil {
				t.Fatalf("parse the dependabot group %s: %v", name, err)
			}
			entry.GroupNames = append(entry.GroupNames, name)
			entry.GroupPatterns[name] = group.Patterns
		}
		return entry
	}
	t.Fatal("dependabot.yml has no gomod entry")
	return dependabotGomod{}
}

// A golangci-lint release can report findings that its pull request has to
// fix, so the gomod entry gives it a group of its own, listed before
// go-minor-patch: a dependency joins the first group it matches, so a later
// position would leave it in the grouped pull request of unrelated bumps.
func TestGolangciLintHasItsOwnDependabotGroup(t *testing.T) {
	gomod := readDependabotGomod(t)
	first := slices.Index(gomod.GroupNames, "golangci-lint")
	if first < 0 {
		t.Fatalf("the gomod entry of dependabot.yml has no golangci-lint group; its groups are %v", gomod.GroupNames)
	}
	if grouped := slices.Index(gomod.GroupNames, "go-minor-patch"); grouped >= 0 && first > grouped {
		t.Errorf("the golangci-lint group comes after go-minor-patch, which takes golangci-lint first: groups are %v", gomod.GroupNames)
	}
	if !slices.Contains(gomod.GroupPatterns["golangci-lint"], "github.com/golangci/golangci-lint/*") {
		t.Errorf("the golangci-lint group's patterns %v do not match github.com/golangci/golangci-lint/v2", gomod.GroupPatterns["golangci-lint"])
	}
}

// goVersion is a Go release as the three numbers of its version, 1.26 being
// 1.26.0 (the first release of a minor version carries its .0).
type goVersion [3]int

// goDirectiveRe matches a go or toolchain line of a go.mod or go.work file.
var goDirectiveRe = regexp.MustCompile(`(?m)^[ \t]*(go|toolchain)[ \t]+(?:go)?(\d+)\.(\d+)(?:\.(\d+))?[ \t]*$`)

// goVersions reads the go and toolchain lines of a go.mod or go.work file.
func goVersions(t *testing.T, content, where string) (goLine, toolchain *goVersion) {
	t.Helper()
	for _, m := range goDirectiveRe.FindAllStringSubmatch(content, -1) {
		var v goVersion
		for i := range v {
			if m[2+i] != "" {
				n, err := strconv.Atoi(m[2+i])
				if err != nil {
					t.Fatalf("%s: %q is no Go version: %v", where, m[0], err)
				}
				v[i] = n
			}
		}
		if m[1] == "go" && goLine == nil {
			goLine = &v
		}
		if m[1] == "toolchain" && toolchain == nil {
			toolchain = &v
		}
	}
	return goLine, toolchain
}

// A directory with a go.mod that Dependabot does not list gets no update pull
// request for its dependencies, so every tracked go.mod's directory is listed.
// A listed directory with no go.mod is a Dependabot error that stops its entry.
func TestEveryGoModuleIsListedForDependabot(t *testing.T) {
	root := repoRoot(t)
	files, err := trackedFiles(root)
	if err != nil {
		t.Fatal(err)
	}
	var modules []string
	for _, f := range files {
		if path.Base(f) == "go.mod" {
			modules = append(modules, "/"+path.Dir(f))
		}
	}
	listed := readDependabotGomod(t).Directories
	for _, m := range modules {
		if !slices.Contains(listed, m) {
			t.Errorf("%s/go.mod is tracked but .github/dependabot.yml's gomod directories do not list %s", strings.TrimPrefix(m, "/"), m)
		}
	}
	for _, d := range listed {
		if !slices.Contains(modules, d) {
			t.Errorf(".github/dependabot.yml's gomod directories list %s, which holds no tracked go.mod", d)
		}
	}
}

// goWorkUses returns the module directories the use lines of a go.work file
// name, each as a clean path with no ./ in front, whether the file writes them
// as one use line or a use block, quoted or not, with a comment or without.
func goWorkUses(content string) []string {
	clean := func(dir string) string {
		return path.Clean(strings.Trim(strings.TrimSpace(dir), "\"`"))
	}
	var uses []string
	inBlock := false
	for _, line := range strings.Split(content, "\n") {
		if i := strings.Index(line, "//"); i >= 0 {
			line = line[:i]
		}
		line = strings.TrimSpace(line)
		switch {
		case inBlock && line == ")":
			inBlock = false
		case inBlock && line != "":
			uses = append(uses, clean(line))
		case line == "use (":
			inBlock = true
		case strings.HasPrefix(line, "use ") && line != "use (":
			uses = append(uses, clean(strings.TrimPrefix(line, "use ")))
		}
	}
	return uses
}

func TestGoWorkUsesReadsEveryFormOfAUseLine(t *testing.T) {
	work := "go 1.26.11\n\nuse ./a // one line\nuse \"tools/b\"\nuse (\n\t./c\n\t// a comment\n\t`d/e` // quoted\n)\nuse f\n"
	want := []string{"a", "tools/b", "c", "d/e", "f"}
	if got := goWorkUses(work); !slices.Equal(got, want) {
		t.Errorf("goWorkUses = %v, want %v", got, want)
	}
}

// The golangci-lint version is the one tools/golangci-lint/go.mod requires, and
// nothing else names it, so a Dependabot pull request that changes that go.mod
// and go.sum is the whole bump.
func TestGolangciLintVersionComesFromItsModule(t *testing.T) {
	gomod := readRepoFile(t, filepath.FromSlash(golangciToolModule), "go.mod")

	t.Run("the module names golangci-lint as a tool", func(t *testing.T) {
		if !regexp.MustCompile(`(?m)^tool[ \t]+github\.com/golangci/golangci-lint/v2/cmd/golangci-lint[ \t]*$`).MatchString(gomod) {
			t.Errorf("%s/go.mod has no `tool github.com/golangci/golangci-lint/v2/cmd/golangci-lint` line, which `go tool` in scripts/lint-go.sh needs", golangciToolModule)
		}
	})

	// Dependabot gives a requirement marked // indirect no updates, and
	// `go mod tidy` marks a module that only a tool line uses so. A blank
	// import in tools.go is what makes the requirement direct.
	t.Run("the requirement is direct, so Dependabot updates it", func(t *testing.T) {
		m := regexp.MustCompile(`(?m)^[ \t]*(?:require[ \t]+)?github\.com/golangci/golangci-lint/v2[ \t]+v\S+([ \t]*//[ \t]*indirect)?[ \t]*$`).FindStringSubmatch(gomod)
		if m == nil {
			t.Fatalf("%s/go.mod requires no github.com/golangci/golangci-lint/v2", golangciToolModule)
		}
		if m[1] != "" {
			t.Errorf("%s/go.mod requires golangci-lint as `// indirect`, which Dependabot never updates: keep the blank import of tools.go and run `go mod tidy`", golangciToolModule)
		}
	})

	// The Go version go.work names builds the tool (lint-go.sh sets GOTOOLCHAIN
	// to it), and a go.mod that asks for a newer one cannot be built.
	t.Run("go.work's Go version can build the module", func(t *testing.T) {
		work := readRepoFile(t, "go.work")
		workGo, workToolchain := goVersions(t, work, "go.work")
		if workGo == nil {
			t.Fatal("go.work has no go line")
		}
		effective := *workGo
		if workToolchain != nil {
			effective = *workToolchain
		}
		moduleGo, _ := goVersions(t, gomod, golangciToolModule+"/go.mod")
		if moduleGo == nil {
			t.Fatalf("%s/go.mod has no go line", golangciToolModule)
		}
		if slices.Compare(moduleGo[:], effective[:]) > 0 {
			t.Errorf("%s/go.mod needs Go %d.%d.%d, but go.work builds it with Go %d.%d.%d: raise go.work's Go version in the pull request that moves golangci-lint",
				golangciToolModule, moduleGo[0], moduleGo[1], moduleGo[2], effective[0], effective[1], effective[2])
		}
	})

	// A go.work member shares its dependency versions with the other members,
	// which would pull golangci-lint's dependencies into every component.
	t.Run("the module is no go.work member", func(t *testing.T) {
		if slices.Contains(goWorkUses(readRepoFile(t, "go.work")), golangciToolModule) {
			t.Errorf("go.work uses ./%s: golangci-lint's dependencies would join every component's", golangciToolModule)
		}
	})

	t.Run("lint-go.sh pins no version and installs nothing", func(t *testing.T) {
		script := readRepoFile(t, "scripts", "lint-go.sh")
		for _, banned := range []string{"GOLANGCI_VERSION", "install.sh", "go install", "curl "} {
			if strings.Contains(script, banned) {
				t.Errorf("scripts/lint-go.sh holds %q: the version is the one %s/go.mod requires, and `go tool` builds it", banned, golangciToolModule)
			}
		}
		if !strings.Contains(script, "tool -n golangci-lint") {
			t.Errorf("scripts/lint-go.sh does not run the tool %s/go.mod names (`go tool -n golangci-lint`)", golangciToolModule)
		}
	})
}
