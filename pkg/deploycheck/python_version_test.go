package deploycheck

import (
	"fmt"
	"maps"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
)

var (
	// requiresPython is the requires-python line of a pyproject.toml.
	requiresPython = regexp.MustCompile(`(?m)^requires-python\s*=\s*"([^"]*)"`)
	// pinnedMinor is the one form a requires-python may take: a single minor
	// version, such as ==3.14.*.
	pinnedMinor = regexp.MustCompile(`^==\s*([0-9]+\.[0-9]+)\.\*$`)
	// pythonImageTag is the tag of the `python` image: 3.14-slim, 3.12.4-bookworm.
	pythonImageTag = regexp.MustCompile(`^([0-9]+\.[0-9]+)(?:[.-]|$)`)
	// uvImageTag is the tag of an image that carries a Python beside uv:
	// python3.12-bookworm-slim, 0.9-python3.12-bookworm.
	uvImageTag = regexp.MustCompile(`(?:^|-)python([0-9]+\.[0-9]+)(?:[.-]|$)`)
)

// baseImagePython returns the Python minor version a FROM line names, or "".
// Options (--platform=...), the AS name and a digest are skipped.
func baseImagePython(line string) string {
	fields := strings.Fields(line)
	if len(fields) < 2 || !strings.EqualFold(fields[0], "FROM") {
		return ""
	}
	image := ""
	for _, f := range fields[1:] {
		if !strings.HasPrefix(f, "--") {
			image = f
			break
		}
	}
	image, _, _ = strings.Cut(image, "@")
	name, tag, ok := strings.Cut(path.Base(image), ":")
	if !ok {
		return ""
	}
	if name == "python" {
		if m := pythonImageTag.FindStringSubmatch(tag); m != nil {
			return m[1]
		}
		return ""
	}
	if m := uvImageTag.FindStringSubmatch(tag); m != nil {
		return m[1]
	}
	return ""
}

func isDockerfilePath(file string) bool {
	base := path.Base(file)
	return base == "Dockerfile" || strings.HasPrefix(base, "Dockerfile.") || strings.HasSuffix(base, ".Dockerfile")
}

// readTracked returns the content of a file git lists under root.
func readTracked(root, file string) (string, error) {
	content, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(file))) //nolint:gosec // G304: root joined with a path git ls-files listed
	return string(content), err
}

// pinnedPython returns the minor version a pyproject.toml's requires-python
// pins, or why it pins none.
func pinnedPython(pyproject, content string) (minor, problem string) {
	m := requiresPython.FindStringSubmatch(content)
	if m == nil || m[1] == "" {
		return "", pyproject + " has no requires-python; name the one Python minor version the project runs, such as requires-python = \"==3.14.*\""
	}
	pin := pinnedMinor.FindStringSubmatch(m[1])
	if pin == nil {
		return "", fmt.Sprintf("%s: requires-python = %q is a range; name one minor version, such as \"==3.14.*\", so the machine's Python cannot differ from the image's", pyproject, m[1])
	}
	return pin[1], ""
}

// projectOf returns the folder of the deepest pyproject.toml that holds file,
// or "" when none does. A folder named "." holds every file.
func projectOf(projects []string, file string) string {
	best, bestRank := "", -1
	for _, p := range projects {
		rank := len(p)
		if p == "." {
			rank = 0
		}
		if (p == "." || strings.HasPrefix(file, p+"/")) && rank > bestRank {
			best, bestRank = p, rank
		}
	}
	return best
}

// checkPythonVersions compares, for every pyproject.toml git tracks under
// root, the Python its requires-python pins with the Python of every
// Dockerfile of its folder that starts FROM an image naming one, and returns
// one message per disagreement and how many FROM lines it compared. A folder
// with a pyproject.toml of its own belongs to that project. A project with no
// Dockerfile naming a Python is run by the machine's uv and is only held to
// pinning one minor version.
func checkPythonVersions(root string) (found []string, compared int, err error) {
	files, err := trackedFiles(root)
	if err != nil {
		return nil, 0, err
	}
	var projects []string
	for _, f := range files {
		if path.Base(f) == "pyproject.toml" {
			projects = append(projects, path.Dir(f))
		}
	}
	for _, dir := range projects {
		pyproject := path.Join(dir, "pyproject.toml")
		content, err := readTracked(root, pyproject)
		if err != nil {
			return nil, 0, err
		}
		minor, problem := pinnedPython(pyproject, content)
		if problem != "" {
			found = append(found, problem)
			continue
		}
		for _, f := range files {
			if !isDockerfilePath(f) || projectOf(projects, f) != dir {
				continue
			}
			dockerfile, err := readTracked(root, f)
			if err != nil {
				return nil, 0, err
			}
			for i, line := range strings.Split(dockerfile, "\n") {
				v := baseImagePython(line)
				if v == "" {
					continue
				}
				compared++
				if v != minor {
					found = append(found, fmt.Sprintf("%s: requires-python names Python %s but %s:%d runs Python %s; change one so both name the same minor version", pyproject, minor, f, i+1, v))
				}
			}
		}
	}
	sort.Strings(found)
	return found, compared, nil
}

// Every Python project of the repository runs, in its image, the minor version
// its pyproject.toml names. Changing a component's Python is one line in its
// pyproject.toml and the FROM lines of its Dockerfiles, and this test fails
// until both agree.
func TestPythonProjectsRunTheVersionOfTheirImages(t *testing.T) {
	found, compared, err := checkPythonVersions(repoRoot(t))
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range found {
		t.Error(f)
	}
	if compared == 0 {
		t.Error("the guard compared no FROM line with a requires-python; it reads nothing")
	}
}

func TestBaseImagePythonReadsTheMinorVersionAFromLineNames(t *testing.T) {
	for line, want := range map[string]string{
		"FROM python:3.14-slim":                   "3.14",
		"FROM python:3.12.4-bookworm AS builder":  "3.12",
		"FROM python:3.15":                        "3.15",
		"FROM docker.io/library/python:3.13-slim": "3.13",
		"FROM --platform=$BUILDPLATFORM python:3.14-slim@sha256:9aaa474097d094040649f2162a627c0049b408f52138d980916788d80f04802f AS builder": "3.14",
		"FROM ghcr.io/astral-sh/uv:python3.12-bookworm-slim":                         "3.12",
		"FROM ghcr.io/astral-sh/uv:0.9.2-python3.13-bookworm":                        "3.13",
		"from python:3.11-slim":                                                      "3.11",
		"FROM continuo-dbt:latest AS program":                                        "",
		"FROM ghcr.io/carolsimone/continuo-python-runtime-postgres:v0.18.0 AS probe": "",
		"FROM golang:1.26-alpine":                                                    "",
		"FROM python:slim":                                                           "",
		"FROM python:${PYTHON_VERSION}":                                              "",
		"FROM scratch":                                                               "",
		"RUN pip install python:3.14":                                                "",
		"# FROM python:3.9":                                                          "",
	} {
		if got := baseImagePython(line); got != want {
			t.Errorf("baseImagePython(%q) = %q, want %q", line, got, want)
		}
	}
}

const (
	pyprojectFor = "[project]\nname = \"x\"\nversion = \"0.1.0\"\nrequires-python = %q\n"
	pyFrom314    = "FROM python:3.14-slim\nCMD [\"python\", \"main.py\"]\n"
)

func pythonFixture(requires string, extra map[string]string) map[string]string {
	files := map[string]string{
		"svc/pyproject.toml": fmt.Sprintf(pyprojectFor, requires),
		"svc/Dockerfile":     pyFrom314,
	}
	maps.Copy(files, extra)
	return files
}

func TestPythonVersionGuardPassesWhenPyprojectAndDockerfileAgree(t *testing.T) {
	found, compared, err := checkPythonVersions(trackedRepo(t, pythonFixture("==3.14.*", nil)))
	if err != nil {
		t.Fatal(err)
	}
	if len(found) != 0 || compared != 1 {
		t.Errorf("findings = %v, compared = %d, want none and 1", found, compared)
	}
}

func TestPythonVersionGuardNamesBothFilesOnAMismatch(t *testing.T) {
	found, _, err := checkPythonVersions(trackedRepo(t, pythonFixture("==3.12.*", nil)))
	if err != nil {
		t.Fatal(err)
	}
	if len(found) != 1 || !strings.Contains(found[0], "svc/pyproject.toml") || !strings.Contains(found[0], "svc/Dockerfile:1") ||
		!strings.Contains(found[0], "3.12") || !strings.Contains(found[0], "3.14") {
		t.Errorf("findings = %v, want one naming svc/pyproject.toml, svc/Dockerfile:1, 3.12 and 3.14", found)
	}
}

func TestPythonVersionGuardChecksEveryDockerfileOfTheProject(t *testing.T) {
	found, compared, err := checkPythonVersions(trackedRepo(t, pythonFixture("==3.14.*", map[string]string{
		"svc/Dockerfile.dev":        "FROM python:3.14-slim\n",
		"svc/Dockerfile.prod":       "FROM --platform=$BUILDPLATFORM python:3.13-slim@sha256:abc AS builder\nRUN x\nFROM python:3.14-slim@sha256:abc\n",
		"svc/docker/app.Dockerfile": "FROM ghcr.io/astral-sh/uv:python3.12-bookworm-slim\n",
	})))
	if err != nil {
		t.Fatal(err)
	}
	if compared != 5 || len(found) != 2 || !strings.Contains(found[0], "svc/Dockerfile.prod:1") || !strings.Contains(found[1], "svc/docker/app.Dockerfile:1") {
		t.Errorf("findings = %v, compared = %d, want the builder stage of svc/Dockerfile.prod and svc/docker/app.Dockerfile among 5 FROM lines", found, compared)
	}
}

func TestPythonVersionGuardRefusesARangeAndAMissingRequirement(t *testing.T) {
	for _, requires := range []string{">=3.14", ">=3.12,<3.15", "==3.14.2", "~=3.14", "3.14"} {
		found, _, err := checkPythonVersions(trackedRepo(t, pythonFixture(requires, nil)))
		if err != nil {
			t.Fatal(err)
		}
		if len(found) != 1 || !strings.Contains(found[0], "svc/pyproject.toml") || !strings.Contains(found[0], "one minor version") {
			t.Errorf("requires-python %q: findings = %v, want one asking for a single minor version in svc/pyproject.toml", requires, found)
		}
	}
	for name, pyproject := range map[string]string{
		"no requires-python":   "[project]\nname = \"x\"\n",
		"an empty requirement": fmt.Sprintf(pyprojectFor, ""),
	} {
		found, _, err := checkPythonVersions(trackedRepo(t, map[string]string{"svc/pyproject.toml": pyproject, "svc/Dockerfile": pyFrom314}))
		if err != nil {
			t.Fatal(err)
		}
		if len(found) != 1 || !strings.Contains(found[0], "svc/pyproject.toml has no requires-python") {
			t.Errorf("%s: findings = %v, want one for the missing requires-python", name, found)
		}
	}
}

// A folder with a pyproject.toml can hold a Dockerfile that is not the
// project's image: the chart test fixture under scripts/ is a Go program.
func TestPythonVersionGuardLeavesAProjectWithoutAPythonImageToItsPin(t *testing.T) {
	found, compared, err := checkPythonVersions(trackedRepo(t, map[string]string{
		"tools/pyproject.toml":                    fmt.Sprintf(pyprojectFor, "==3.14.*"),
		"tools/fixtures/echo/Dockerfile":          "FROM golang:1.26-alpine\n",
		"tools/fixtures/derived/Dockerfile.local": "FROM $BASE\n",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if len(found) != 0 || compared != 0 {
		t.Errorf("findings = %v, compared = %d, want none and 0 for a project whose Dockerfiles name no Python", found, compared)
	}
}

func TestPythonVersionGuardGivesANestedProjectItsOwnDockerfiles(t *testing.T) {
	found, compared, err := checkPythonVersions(trackedRepo(t, map[string]string{
		"svc/pyproject.toml":             fmt.Sprintf(pyprojectFor, "==3.14.*"),
		"svc/Dockerfile":                 pyFrom314,
		"svc/tests/probe/pyproject.toml": fmt.Sprintf(pyprojectFor, "==3.12.*"),
		"svc/tests/probe/Dockerfile":     "FROM ghcr.io/astral-sh/uv:python3.12-bookworm-slim\n",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if len(found) != 0 || compared != 2 {
		t.Errorf("findings = %v, compared = %d, want none and 2: each project's Dockerfile is compared with its own pyproject.toml", found, compared)
	}
}
