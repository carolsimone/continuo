package stage_test

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/adapters/stage"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// port is the worker's file port: it serves "cache" and "spec", answers
// "absent" with 404, "refused" with 403 and "changed" with 422, as it answers
// an input that does not match its stamp, fails "busy" once with 503, and
// takes every PUT.
type port struct {
	busy atomic.Int32
	got  map[string]string
}

func (p *port) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	name := strings.TrimPrefix(r.URL.Path, "/files/")
	if r.Method == http.MethodPut {
		data, _ := io.ReadAll(r.Body)
		p.got[name] = string(data)
		w.WriteHeader(http.StatusNoContent)
		return
	}
	switch name {
	case "cache":
		_, _ = io.WriteString(w, "cache bytes")
	case "spec":
		_, _ = io.WriteString(w, "spec bytes")
	case "absent":
		http.Error(w, "no file", http.StatusNotFound)
	case "refused":
		http.Error(w, "only a pod of Job x may use its links", http.StatusForbidden)
	case "changed":
		http.Error(w, "the input does not match its stamp", http.StatusUnprocessableEntity)
	case "busy":
		if p.busy.Add(1) == 1 {
			http.Error(w, "execution-controller cannot be reached", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("busy bytes"))
	}
}

func setup(t *testing.T, files []stage.File) (*port, string) {
	t.Helper()
	p := &port{got: map[string]string{}}
	srv := httptest.NewServer(p)
	t.Cleanup(srv.Close)
	dir := t.TempDir()
	for i := range files {
		files[i].URL = srv.URL + "/files/" + files[i].URL
		files[i].Path = filepath.Join(dir, files[i].Path)
	}
	t.Setenv(stage.Env, stage.Encode(files))
	stage.Backoff = time.Millisecond
	return p, dir
}

func TestStageInStagesEachInputAndSaysWhatBecameOfIt(t *testing.T) {
	_, dir := setup(t, []stage.File{
		{ID: "parse-cache", URL: "cache", Path: "partial_parse.msgpack", Optional: true},
		{ID: "overlay", URL: "absent", Path: "overlay.tar", Optional: true},
		{ID: "retried", URL: "busy", Path: "busy.bin"},
	})
	var out bytes.Buffer
	require.NoError(t, stage.In(context.Background(), &out))

	data, err := os.ReadFile(filepath.Join(dir, "partial_parse.msgpack")) //nolint:gosec // G304: a file under the test's own temporary folder.
	require.NoError(t, err)
	assert.Equal(t, "cache bytes", string(data))
	info, err := os.Stat(filepath.Join(dir, "partial_parse.msgpack"))
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o666), info.Mode().Perm(), "the team container's own user may rewrite it")
	_, err = os.Stat(filepath.Join(dir, "overlay.tar"))
	assert.ErrorIs(t, err, os.ErrNotExist)

	assert.Equal(t, []attempt.FileEnd{
		{File: "parse-cache", State: pkgmodel.WorkerFileStateStaged},
		{File: "overlay", State: pkgmodel.WorkerFileStateAbsent},
		{File: "retried", State: pkgmodel.WorkerFileStateStaged},
	}, printedFiles(t, out.String()))
}

// A required input that cannot be staged fails the step, so the recipe's
// containers never run without it; an optional one only says why.
func TestStageInFailsOnARequiredInputItCouldNotStage(t *testing.T) {
	setup(t, []stage.File{
		{ID: "parse-cache", URL: "refused", Path: "partial_parse.msgpack", Optional: true},
		{ID: "compiled-sql", URL: "absent", Path: "compiled.sql"},
	})
	var out bytes.Buffer
	err := stage.In(context.Background(), &out)
	require.ErrorContains(t, err, "compiled-sql")
	ends := printedFiles(t, out.String())
	require.Len(t, ends, 2)
	assert.Equal(t, pkgmodel.WorkerFileStateFailed, ends[0].State)
	assert.Contains(t, ends[0].Detail, "only a pod of Job x may use its links")
	assert.Equal(t, pkgmodel.WorkerFileStateAbsent, ends[1].State)
}

// An input the worker refuses because it does not match its stamp is printed
// refused, with the worker's reason, and never tried again: an optional one
// is left out, and a required one fails the step.
func TestStageInPrintsAnInputThatDoesNotMatchItsStampAsRefused(t *testing.T) {
	_, dir := setup(t, []stage.File{
		{ID: "parse-cache", URL: "changed", Path: "partial_parse.msgpack", Optional: true},
		{ID: "candidate", URL: "spec", Path: "compiled.sql"},
	})
	var out bytes.Buffer
	require.NoError(t, stage.In(context.Background(), &out), "an optional input that does not match is left out")
	_, err := os.Stat(filepath.Join(dir, "partial_parse.msgpack"))
	assert.ErrorIs(t, err, os.ErrNotExist)
	ends := printedFiles(t, out.String())
	require.Len(t, ends, 2)
	assert.Equal(t, pkgmodel.WorkerFileStateRefused, ends[0].State)
	assert.Contains(t, ends[0].Detail, "the input does not match its stamp")
	assert.Equal(t, pkgmodel.WorkerFileStateStaged, ends[1].State)

	setup(t, []stage.File{{ID: "candidate", URL: "changed", Path: "compiled.sql"}})
	out.Reset()
	require.ErrorContains(t, stage.In(context.Background(), &out), "candidate")
	ends = printedFiles(t, out.String())
	require.Len(t, ends, 1)
	assert.Equal(t, pkgmodel.WorkerFileStateRefused, ends[0].State)
}

func TestStageOutHandsOverEachOutputAndNamesTheOnesNotWritten(t *testing.T) {
	p, dir := setup(t, []stage.File{
		{ID: "manifest", URL: "manifest", Path: "manifest.json"},
		{ID: "extras", URL: "extras", Path: "extras.json"},
	})
	require.NoError(t, os.WriteFile(filepath.Join(dir, "manifest.json"), []byte("{}"), 0o600))
	var out bytes.Buffer
	require.NoError(t, stage.Out(context.Background(), &out))

	assert.Equal(t, map[string]string{"manifest": "{}"}, p.got)
	ends := printedFiles(t, out.String())
	require.Len(t, ends, 1)
	assert.Equal(t, "extras", ends[0].File)
	assert.True(t, ends[0].Output)
	assert.Equal(t, pkgmodel.WorkerFileStateAbsent, ends[0].State, "the containers did not write it")
	assert.Equal(t, "the containers did not write "+filepath.Join(dir, "extras.json"), ends[0].Detail)
}

func TestAStepWithNoListOfFilesFails(t *testing.T) {
	t.Setenv(stage.Env, "")
	require.Error(t, stage.In(context.Background(), io.Discard))
	require.Error(t, stage.Out(context.Background(), io.Discard))
}

// printedFiles reads the files a stage step's log says what became of.
func printedFiles(t *testing.T, log string) []attempt.FileEnd {
	t.Helper()
	files, err := attempt.PrintedFiles(strings.NewReader(log))
	require.NoError(t, err)
	return files
}
