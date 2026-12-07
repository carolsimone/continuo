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
	// imagePythonTag is the Python minor version a base image's tag names: the
	// `python` image's tag (3.14-slim, 3.12.4-bookworm) or the tag of an image
	// that carries a Python (uv:python3.12-bookworm-slim, uv:0.9-python3.12-bookworm).
	imagePythonTag = regexp.MustCompile(`^([0-9]+\.[0-9]+)(?:[.-]|$)`)
	uvPythonTag    = regexp.MustCompile(`(?:^|-)python([0-9]+\.[0-9]+)(?:[.-]|$)`)
)

// baseImagePython returns the Python minor version a FROM line names, or "".
// Options (--platform=...) and the AS name are skipped, and so is a digest.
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
		if m := imagePythonTag.FindStringSubmatch(tag); m != nil {
			return m[1]
		}
		return ""
	}
	if m := uvPythonTag.FindStringSubmatch(tag); m != nil {
		return m[1]
	}
	return ""
}

func isDockerfile(file string) bool {
	base := path.Base(file)
	return base == "Dockerfile" || strings.HasPrefix(base, "Dockerfile.") || strings.HasSuffix(base, ".Dockerfile")
}

// checkPythonVersions compares, for every pyproject.toml git tracks under
// root, the Python its requires-python names with the Python of every
// Dockerfile of its folder (a nested folder with a pyproject.toml of its own
// is that project's), and returns one message per disagreement. A project with
// no Dockerfile is run by the machine's uv and is only held to naming one
// minor version.
func checkPythonVersions(root string) ([]string, error) {
	files, err := trackedFiles(root)
	if err != nil {
		return nil, err
	}
	var projects []string
	for _, f := range files {
		if path.Base(f) == "pyproject.toml" {
			projects = append(projects, path.Dir(f))
		}
	}
	// owner is the project a file belongs to: the deepest project folder that
	// holds it, "" when no project does.
	owner := func(file string) string {
		best, bestDepth := "", -1
		for _, p := range projects {
			depth := strings.Count(p, "/") + 1
			if p == "." {
				depth = 0
			}
			if (p == "." || strings.HasPrefix(file, p+"/")) && depth > bestDepth {
				best, bestDepth = p, depth
			}
		}
		return best
	}
	var found []string
	for _, dir := range projects {
		pyproject := path.Join(dir, "pyproject.toml")
		raw, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(pyproject))) //nolint:gosec // G304: root joined with a path git ls-files listed
		if err != nil {
			return nil, err
		}
		m := requiresPython.FindStringSubmatch(string(raw))
		if m == nil {
			found = append(found, pyproject+" has no requires-python; name the one Python minor version the project runs, such as requires-python = \"==3.14.*\"")
			continue
		}
		pin := pinnedMinor.FindStringSubmatch(m[1])
		if pin == nil {
			found = append(found, fmt.Sprintf("%s: requires-python = %q is a range; name one minor version, such as \"==3.14.*\", so the machine's Python cannot differ from the image's", pyproject, m[1]))
			continue
		}
		dockerfiles, compared := 0, 0
		for _, f := range files {
			if !isDockerfile(f) || owner(f) != dir {
				continue
			}
			dockerfiles++
			content, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(f))) //nolint:gosec // G304: root joined with a path git ls-files listed
			if err != nil {
				return nil, err
			}
			for i, line := range strings.Split(string(content), "\n") {
				v := baseImagePython(line)
				if v == "" {
					continue
				}
				compared++
				if v != pin[1] {
					found = append(found, fmt.Sprintf("%s: requires-python names Python %s but %s:%d runs Python %s; change one so both name the same minor version", pyproject, pin[1], f, i+1, v))
				}
			}
		}
		if dockerfiles > 0 && compared == 0 {
			found = append(found, fmt.Sprintf("%s: none of the project's Dockerfiles starts FROM a python image or an image tag that names one, so nothing ties requires-python to the Python its image runs", pyproject))
		}
	}
	sort.Strings(found)
	return found, nil
}

// Every Python project of the repository runs, in its image, the minor version
// its pyproject.toml names. Changing a component's Python is one line in its
// pyproject.toml and one in its Dockerfile, and this test fails until both
// agree.
func TestPythonProjectsRunTheVersionOfTheirImages(t *testing.T) {
	found, err := checkPythonVersions(repoRoot(t))
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range found {
		t.Error(f)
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
		"FROM python:slim":              "",
		"FROM python:${PYTHON_VERSION}": "",
		"FROM scratch":                  "",
		"RUN pip install python:3.14":   "",
		"# FROM python:3.9":             "",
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
	found, err := checkPythonVersions(trackedRepo(t, pythonFixture("==3.14.*", nil)))
	if err != nil {
		t.Fatal(err)
	}
	if len(found) != 0 {
		t.Errorf("findings = %v, want none", found)
	}
}

func TestPythonVersionGuardNamesBothFilesOnAMismatch(t *testing.T) {
	found, err := checkPythonVersions(trackedRepo(t, pythonFixture("==3.12.*", nil)))
	if err != nil {
		t.Fatal(err)
	}
	if len(found) != 1 || !strings.Contains(found[0], "svc/pyproject.toml") || !strings.Contains(found[0], "svc/Dockerfile:1") ||
		!strings.Contains(found[0], "3.12") || !strings.Contains(found[0], "3.14") {
		t.Errorf("findings = %v, want one naming svc/pyproject.toml, svc/Dockerfile:1, 3.12 and 3.14", found)
	}
}

func TestPythonVersionGuardChecksEveryDockerfileOfTheProject(t *testing.T) {
	found, err := checkPythonVersions(trackedRepo(t, pythonFixture("==3.14.*", map[string]string{
		"svc/Dockerfile.dev":        "FROM python:3.14-slim\n",
		"svc/Dockerfile.prod":       "FROM --platform=$BUILDPLATFORM python:3.13-slim@sha256:abc AS builder\nRUN x\nFROM python:3.14-slim@sha256:abc\n",
		"svc/docker/app.Dockerfile": "FROM ghcr.io/astral-sh/uv:python3.12-bookworm-slim\n",
	})))
	if err != nil {
		t.Fatal(err)
	}
	if len(found) != 2 || !strings.Contains(found[0], "svc/Dockerfile.prod:1") || !strings.Contains(found[1], "svc/docker/app.Dockerfile:1") {
		t.Errorf("findings = %v, want the builder stage of svc/Dockerfile.prod and svc/docker/app.Dockerfile", found)
	}
}

func TestPythonVersionGuardRefusesARangeAndAMissingRequirement(t *testing.T) {
	for _, requires := range []string{">=3.14", ">=3.12,<3.15", "==3.14.2", "~=3.14", "3.14", ""} {
		found, err := checkPythonVersions(trackedRepo(t, pythonFixture(requires, nil)))
		if err != nil {
			t.Fatal(err)
		}
		if len(found) != 1 || !strings.Contains(found[0], "svc/pyproject.toml") || !strings.Contains(found[0], "one minor version") {
			t.Errorf("requires-python %q: findings = %v, want one asking for a single minor version in svc/pyproject.toml", requires, found)
		}
	}
	found, err := checkPythonVersions(trackedRepo(t, map[string]string{
		"svc/pyproject.toml": "[project]\nname = \"x\"\n",
		"svc/Dockerfile":     pyFrom314,
	}))
	if err != nil {
		t.Fatal(err)
	}
	if len(found) != 1 || !strings.Contains(found[0], "svc/pyproject.toml has no requires-python") {
		t.Errorf("findings = %v, want one for the missing requires-python", found)
	}
}

func TestPythonVersionGuardLeavesAProjectWithoutAnImageToItsPin(t *testing.T) {
	found, err := checkPythonVersions(trackedRepo(t, map[string]string{
		"tools/pyproject.toml": fmt.Sprintf(pyprojectFor, "==3.14.*"),
	}))
	if err != nil {
		t.Fatal(err)
	}
	if len(found) != 0 {
		t.Errorf("findings = %v, want none for a project that ships no image", found)
	}
}

func TestPythonVersionGuardWantsTheImageToNameItsPython(t *testing.T) {
	found, err := checkPythonVersions(trackedRepo(t, pythonFixture("==3.14.*", map[string]string{
		"svc/Dockerfile": "FROM base:latest\n",
	})))
	if err != nil {
		t.Fatal(err)
	}
	if len(found) != 1 || !strings.Contains(found[0], "svc/pyproject.toml") || !strings.Contains(found[0], "nothing ties requires-python") {
		t.Errorf("findings = %v, want one saying nothing ties requires-python to the image", found)
	}
}

func TestPythonVersionGuardGivesANestedProjectItsOwnDockerfiles(t *testing.T) {
	found, err := checkPythonVersions(trackedRepo(t, map[string]string{
		"svc/pyproject.toml":             fmt.Sprintf(pyprojectFor, "==3.14.*"),
		"svc/Dockerfile":                 pyFrom314,
		"svc/tests/probe/pyproject.toml": fmt.Sprintf(pyprojectFor, "==3.12.*"),
		"svc/tests/probe/Dockerfile":     "FROM ghcr.io/astral-sh/uv:python3.12-bookworm-slim\n",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if len(found) != 0 {
		t.Errorf("findings = %v, want none: each project's Dockerfile is compared with its own pyproject.toml", found)
	}
}
