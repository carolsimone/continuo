package deploycheck

import (
	"archive/zip"
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// goModuleServer is the public server Go downloads modules from.
const goModuleServer = "https://proxy.golang.org"

// baseImageGOPROXY is the line of Dockerfile.base that sets Go's list of module servers.
var baseImageGOPROXY = regexp.MustCompile(`(?m)^ENV GOPROXY="?([^"\s]+)"?$`)

// The images of the Go components run `go mod download` on top of continuo-base. Go asks a
// module server once for each file and fails the build when the answer breaks off, unless the
// list of servers of GOPROXY names another one after a "|". The test runs `go mod download`
// with the list of the base image, against a server that breaks off its first answer for every
// file.
func TestTheBaseImageDownloadsAModuleAgainWhenTheAnswerBreaksOff(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(repoRoot(t), "Dockerfile.base"))
	if err != nil {
		t.Fatal(err)
	}
	setting := baseImageGOPROXY.FindSubmatch(raw)
	if setting == nil {
		t.Fatal("Dockerfile.base sets no GOPROXY, so one broken answer of the module server fails the build of an image")
	}
	servers := string(setting[1])
	if !strings.HasPrefix(servers, goModuleServer) {
		t.Fatalf("GOPROXY of Dockerfile.base is %q, which does not start with %s", servers, goModuleServer)
	}

	server, broken := brokenModuleServer(t)
	project := t.TempDir()
	goMod := "module example.test/project\n\ngo 1.21\n\nrequire example.test/library v1.0.0\n"
	if err := os.WriteFile(filepath.Join(project, "go.mod"), []byte(goMod), 0o600); err != nil {
		t.Fatal(err)
	}
	download := exec.Command("go", "mod", "download")
	download.Dir = project
	download.Env = append(os.Environ(),
		"GOPROXY="+strings.ReplaceAll(servers, goModuleServer, server),
		"GOMODCACHE="+t.TempDir(), "GOFLAGS=-modcacherw",
		"GOSUMDB=off", "GOPRIVATE=", "GONOPROXY=", "GOWORK=off", "GOTOOLCHAIN=local")
	if out, err := download.CombinedOutput(); err != nil {
		t.Fatalf("go mod download with GOPROXY=%s: %v\n%s", servers, err, out)
	}
	for _, file := range []string{"v1.0.0.info", "v1.0.0.mod", "v1.0.0.zip"} {
		if !broken(file) {
			t.Errorf("the server broke off no answer for %s, so the test shows nothing for it", file)
		}
	}
}

// brokenModuleServer serves the module example.test/library v1.0.0 and breaks off its first
// answer for each file. It returns its address and a function that says whether it broke off
// an answer for a file.
func brokenModuleServer(t *testing.T) (address string, broken func(file string) bool) {
	t.Helper()
	goMod := []byte("module example.test/library\n\ngo 1.21\n")
	var archive bytes.Buffer
	w := zip.NewWriter(&archive)
	f, err := w.Create("example.test/library@v1.0.0/go.mod")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(goMod); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	files := map[string][]byte{
		"v1.0.0.info": []byte(`{"Version":"v1.0.0","Time":"2026-01-01T00:00:00Z"}`),
		"v1.0.0.mod":  goMod,
		"v1.0.0.zip":  archive.Bytes(),
	}

	var mu sync.Mutex
	asked := map[string]bool{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		name := strings.TrimPrefix(r.URL.Path, "/example.test/library/@v/")
		body, known := files[name]
		if !known {
			http.NotFound(w, r)
			return
		}
		mu.Lock()
		again := asked[name]
		asked[name] = true
		mu.Unlock()
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		if again {
			_, _ = w.Write(body)
			return
		}
		_, _ = w.Write(body[:len(body)/2])
		_ = http.NewResponseController(w).Flush()
		panic(http.ErrAbortHandler)
	}))
	t.Cleanup(server.Close)
	return server.URL, func(file string) bool {
		mu.Lock()
		defer mu.Unlock()
		return asked[file]
	}
}
