package deploycheck

import (
	"fmt"
	"maps"
	"path"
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

// baseImagePython reads a FROM line. It returns the Python minor version the
// base image names, or floating when the image is the `python` image and its
// tag names no minor version (slim, latest, 3, none, or a build argument),
// which leaves nothing to compare with requires-python. A line that starts
// from another image returns "" and false. Options (--platform=...), the AS
// name and a digest are skipped.
func baseImagePython(line string) (minor string, floating bool) {
	fields := strings.Fields(line)
	if len(fields) < 2 || !strings.EqualFold(fields[0], "FROM") {
		return "", false
	}
	image := ""
	for _, f := range fields[1:] {
		if !strings.HasPrefix(f, "--") {
			image = f
			break
		}
	}
	image, _, _ = strings.Cut(image, "@")
	name, tag, _ := strings.Cut(path.Base(image), ":")
	if name == "python" {
		if m := pythonImageTag.FindStringSubmatch(tag); m != nil {
			return m[1], false
		}
		return "", true
	}
	if m := uvImageTag.FindStringSubmatch(tag); m != nil {
		return m[1], false
	}
	return "", false
}

// isDockerfilePath reports whether file is a Dockerfile: one named
// Dockerfile, Dockerfile.<anything>, <anything>.Dockerfile, Containerfile or
// Containerfile.<anything>.
func isDockerfilePath(file string) bool {
	base := path.Base(file)
	for _, name := range []string{"Dockerfile", "Containerfile"} {
		if base == name || strings.HasPrefix(base, name+".") {
			return true
		}
	}
	return strings.HasSuffix(base, ".Dockerfile")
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
// one message per disagreement and per `python` image whose tag names no minor
// version, and how many FROM lines it compared. A folder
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
		content, ok, err := readTrackedFile(root, pyproject)
		if err != nil {
			return nil, 0, err
		}
		if !ok {
			continue
		}
		minor, problem := pinnedPython(pyproject, string(content))
		if problem != "" {
			found = append(found, problem)
			continue
		}
		for _, f := range files {
			if !isDockerfilePath(f) || projectOf(projects, f) != dir {
				continue
			}
			dockerfile, ok, err := readTrackedFile(root, f)
			if err != nil {
				return nil, 0, err
			}
			if !ok {
				continue
			}
			for i, line := range strings.Split(string(dockerfile), "\n") {
				v, floating := baseImagePython(line)
				if floating {
					found = append(found, fmt.Sprintf("%s: %s:%d starts FROM a python image whose tag names no minor version, so requires-python cannot be compared with it; write python:%s-<variant>", pyproject, f, i+1, minor))
					continue
				}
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
	type result struct {
		minor    string
		floating bool
	}
	for line, want := range map[string]result{
		"FROM python:3.14-slim":                   {"3.14", false},
		"FROM python:3.12.4-bookworm AS builder":  {"3.12", false},
		"FROM python:3.15":                        {"3.15", false},
		"FROM docker.io/library/python:3.13-slim": {"3.13", false},
		"FROM --platform=$BUILDPLATFORM python:3.14-slim@sha256:9aaa474097d094040649f2162a627c0049b408f52138d980916788d80f04802f AS builder": {"3.14", false},
		"FROM ghcr.io/astral-sh/uv:python3.12-bookworm-slim":  {"3.12", false},
		"FROM ghcr.io/astral-sh/uv:0.9.2-python3.13-bookworm": {"3.13", false},
		"from python:3.11-slim":                               {"3.11", false},
		// A python image whose tag names no minor version cannot be compared.
		"FROM python:slim":                    {"", true},
		"FROM python:latest":                  {"", true},
		"FROM python:3":                       {"", true},
		"FROM python":                         {"", true},
		"FROM python@sha256:abc":              {"", true},
		"FROM python:${PYTHON_VERSION}":       {"", true},
		"FROM docker.io/library/python:3":     {"", true},
		"FROM continuo-dbt:latest AS program": {"", false},
		"FROM ghcr.io/carolsimone/continuo-python-runtime-postgres:v0.18.0 AS probe": {"", false},
		"FROM ghcr.io/astral-sh/uv:bookworm-slim":                                    {"", false},
		"FROM golang:1.26-alpine":                                                    {"", false},
		"FROM scratch":                                                               {"", false},
		"RUN pip install python:3.14":                                                {"", false},
		"# FROM python:3.9":                                                          {"", false},
	} {
		minor, floating := baseImagePython(line)
		if minor != want.minor || floating != want.floating {
			t.Errorf("baseImagePython(%q) = %q, %v, want %q, %v", line, minor, floating, want.minor, want.floating)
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

func TestPythonVersionGuardRefusesAFloatingPythonTag(t *testing.T) {
	for _, from := range []string{"FROM python:slim", "FROM python:latest", "FROM python:3", "FROM python:${PYTHON_VERSION}"} {
		found, _, err := checkPythonVersions(trackedRepo(t, pythonFixture("==3.14.*", map[string]string{
			"svc/Dockerfile.prod": from + "\n",
		})))
		if err != nil {
			t.Fatal(err)
		}
		if len(found) != 1 || !strings.Contains(found[0], "svc/pyproject.toml") || !strings.Contains(found[0], "svc/Dockerfile.prod:1") ||
			!strings.Contains(found[0], "names no minor version") {
			t.Errorf("%q: findings = %v, want one naming svc/pyproject.toml, svc/Dockerfile.prod:1 and a tag with no minor version", from, found)
		}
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
