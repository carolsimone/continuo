package attempt_test

import (
	"strings"
	"testing"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The stage-in and stage-out steps print one line for each file; the worker
// reads those lines back from the step's log, whatever else it printed.
func TestTheFilesAStepPrintedAreReadBackFromItsLog(t *testing.T) {
	staged := attempt.FileEnd{File: "parse-cache", State: pkgmodel.WorkerFileStateStaged}
	absent := attempt.FileEnd{File: "overlay", State: pkgmodel.WorkerFileStateAbsent, Detail: "no file is stored for it"}
	log := strings.Join([]string{
		"stage-in: 2 files",
		attempt.StageLine(staged),
		"continuo-file not a line",
		attempt.StageLine(absent),
		attempt.StageLine(attempt.FileEnd{State: pkgmodel.WorkerFileStateStaged}),
		attempt.StageLine(attempt.FileEnd{File: "x", State: "lost"}),
		`continuo-file x in staged unquoted`,
	}, "\n")
	assert.Equal(t, []attempt.FileEnd{staged, absent}, attempt.PrintedFiles(log),
		"a line that does not parse, names no file or holds a word outside worker_file_state is left out")
	assert.Empty(t, attempt.PrintedFiles("dbt ran\n"))

	odd := attempt.FileEnd{File: "manifest", Output: true, State: pkgmodel.WorkerFileStateMissing,
		Detail: "the worker answered 503 Service Unavailable: \"busy\"\nretry"}
	assert.Equal(t, []attempt.FileEnd{odd}, attempt.PrintedFiles(attempt.StageLine(odd)+"\r\n"),
		"a detail with quotes and line breaks survives its line")
}

// A file's detail keeps its start within the record's budget, and the digest
// covers what became of every file.
func TestARecordBoundsAndSealsItsFiles(t *testing.T) {
	rec := attempt.Record{Attempt: "a", Ending: pkgmodel.WorkerEndingNone, Files: []attempt.FileEnd{
		{File: "parse-cache", State: pkgmodel.WorkerFileStateFailed, Detail: strings.Repeat("x", 5000)},
	}}
	bounded := rec.Bounded()
	require.Len(t, bounded.Files, 1)
	assert.Len(t, bounded.Files[0].Detail, attempt.MaxFileDetailBytes)
	assert.Len(t, rec.Files[0].Detail, 5000, "Bounded does not change the record it was called on")

	other := bounded
	other.Files = []attempt.FileEnd{{File: "parse-cache", State: pkgmodel.WorkerFileStateStaged}}
	assert.NotEqual(t, bounded.Sealed().Digest, other.Sealed().Digest)
	stored := attempt.Record{Attempt: "a", Files: []attempt.FileEnd{{File: "manifest", Output: true, State: pkgmodel.WorkerFileStateStored, Location: "s3://b/k"}}}
	moved := stored
	moved.Files = []attempt.FileEnd{{File: "manifest", Output: true, State: pkgmodel.WorkerFileStateStored, Location: "s3://b/other"}}
	assert.NotEqual(t, stored.Sealed().Digest, moved.Sealed().Digest)
}
