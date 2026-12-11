package deploycheck

import (
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"
	"testing"
)

// latestInstalls returns, as "<file>:<line>", each line of a tracked
// Dockerfile outside a comment that installs something at @latest: an image
// build that resolves @latest downloads whatever was published last, so the
// same Dockerfile builds another image on another day, and the build fails
// whenever the registry or its checksum database cannot be reached.
func latestInstalls(root string) ([]string, error) {
	files, err := trackedFiles(root)
	if err != nil {
		return nil, err
	}
	var found []string
	for _, f := range files {
		if !isDockerfile(path.Base(f)) {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(f))) //nolint:gosec // G304: a tracked file of the repository
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", f, err)
		}
		for i, line := range strings.Split(string(raw), "\n") {
			if strings.HasPrefix(strings.TrimSpace(line), "#") {
				continue
			}
			if strings.Contains(line, "@latest") {
				found = append(found, fmt.Sprintf("%s:%d", f, i+1))
			}
		}
	}
	return found, nil
}

// isDockerfile reports whether name is the name of a Dockerfile:
// Dockerfile, Dockerfile.<anything>, <anything>.Dockerfile or Containerfile.
func isDockerfile(name string) bool {
	return strings.HasPrefix(name, "Dockerfile") || strings.HasSuffix(name, ".Dockerfile") || strings.HasPrefix(name, "Containerfile")
}

// No tracked Dockerfile installs anything at @latest: each names the version
// it installs, or takes it from a file the repository pins, such as
// tools/golangci-lint/go.mod.
func TestNoDockerfileInstallsAnythingAtLatest(t *testing.T) {
	found, err := latestInstalls(repoRoot(t))
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range found {
		t.Errorf("%s installs at @latest; name the version", f)
	}
}

// The guard finds an install at @latest in any Dockerfile, a comment that
// names @latest aside, and leaves other files alone.
func TestLatestInstallsFindsAnInstallAtLatest(t *testing.T) {
	root := trackedRepo(t, map[string]string{
		"Dockerfile.base":       "FROM golang:1.27.5\n# go install x@latest is not used here\nRUN go install github.com/example/tool@latest\n",
		"worker/Dockerfile":     "FROM golang:1.27.5\nRUN go install github.com/example/tool@v1.2.3\n",
		"scripts/install.sh":    "go install github.com/example/tool@latest\n",
		"ui/Dockerfile.build":   "FROM node:24\nRUN npm install -g some-cli@latest\n",
		"tools/lint.Dockerfile": "FROM golang:1.27.5\nRUN go install github.com/example/lint@latest\n",
		"Containerfile":         "FROM alpine\nRUN apk add tool@latest\n",
	})
	found, err := latestInstalls(root)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"Containerfile:2", "Dockerfile.base:3", "tools/lint.Dockerfile:2", "ui/Dockerfile.build:2"}
	if strings.Join(found, " ") != strings.Join(want, " ") {
		t.Fatalf("found %v, want %v", found, want)
	}
}
