package deploycheck

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// rebuildsEverything matches a `go build` or `go install` command, up to the
// next command of its line, that carries -a or -installsuffix.
var rebuildsEverything = regexp.MustCompile(`\bgo\s+(?:build|install)\b[^&|;]*\s--?(?:a|installsuffix)(?:[\s=]|$)`)

// fullRebuilds returns the commands of a Dockerfile that compile every package
// again. A command continued over several lines is read as one, and comment
// lines are skipped, as Docker does.
func fullRebuilds(dockerfile string) []string {
	var kept []string
	for line := range strings.SplitSeq(dockerfile, "\n") {
		if !strings.HasPrefix(strings.TrimSpace(line), "#") {
			kept = append(kept, line)
		}
	}
	joined := strings.ReplaceAll(strings.Join(kept, "\n"), "\\\n", " ")
	var found []string
	for line := range strings.SplitSeq(joined, "\n") {
		for _, m := range rebuildsEverything.FindAllString(line, -1) {
			found = append(found, strings.Join(strings.Fields(m), " "))
		}
	}
	return found
}

// The images of one build run share a Go build cache
// (--mount=type=cache,target=/root/.cache/go-build). -a compiles every
// package again whatever that cache holds, and -installsuffix keys the
// packages apart, so with either each image compiles the whole of pkg and
// every dependency by itself.
func TestNoDockerfileCompilesEveryGoPackageAgain(t *testing.T) {
	root := repoRoot(t)
	files, err := trackedFiles(root)
	if err != nil {
		t.Fatal(err)
	}
	checked := 0
	for _, f := range files {
		if !isDockerfilePath(f) {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(f))) //nolint:gosec // G304: a tracked file of the repository
		if err != nil {
			t.Fatal(err)
		}
		checked++
		for _, command := range fullRebuilds(string(raw)) {
			t.Errorf("%s compiles every Go package again (%s): drop -a and -installsuffix, so the images share their build cache", f, command)
		}
	}
	if checked == 0 {
		t.Fatal("the repository tracks no Dockerfile")
	}
}

func TestFullRebuildsReadsEveryFormOfTheFlags(t *testing.T) {
	for _, tc := range []struct {
		dockerfile string
		want       string
	}{
		{"RUN go build -a -o /out .", "[go build -a]"},
		{"RUN CGO_ENABLED=0 go build -installsuffix cgo -o /out .", "[go build -installsuffix]"},
		{"RUN go build -installsuffix=cgo -o /out .", "[go build -installsuffix=]"},
		{"RUN --mount=type=cache,target=/c \\\n    CGO_ENABLED=0 \\\n    go build -o /out \\\n    -a .", "[go build -o /out -a]"},
		{"RUN go mod download && go install -a ./cmd/x", "[go install -a]"},
		{"RUN go build -o /out .", "[]"},
		{"RUN go build -tags a -ldflags=-s -o /app/bin/a-b .", "[]"},
		{"RUN go build -o /out . && ls -a", "[]"},
		{"# go build -a would ignore the cache\nRUN go build -o /out .", "[]"},
	} {
		if got := fmt.Sprint(fullRebuilds(tc.dockerfile)); got != tc.want {
			t.Errorf("fullRebuilds(%q) = %s, want %s", tc.dockerfile, got, tc.want)
		}
	}
}
