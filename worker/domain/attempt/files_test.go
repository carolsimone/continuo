package attempt_test

import (
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"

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
	assert.Equal(t, []attempt.FileEnd{staged, absent}, printedFiles(t, log),
		"a line that does not parse, names no file or holds a word outside worker_file_state is left out")
	assert.Empty(t, printedFiles(t, "dbt ran\n"))

	odd := attempt.FileEnd{File: "manifest", Output: true, State: pkgmodel.WorkerFileStateMissing,
		Detail: "the worker answered 503 Service Unavailable: \"busy\"\nretry"}
	assert.Equal(t, []attempt.FileEnd{odd}, printedFiles(t, attempt.StageLine(odd)+"\r\n"),
		"a detail with quotes and line breaks survives its line")
}

// printedFiles reads the files a stage step's log says what became of.
func printedFiles(t *testing.T, log string) []attempt.FileEnd {
	t.Helper()
	files, err := attempt.PrintedFiles(strings.NewReader(log))
	require.NoError(t, err)
	return files
}

// A stage step's log is read line by line: a line longer than a stage step
// prints for a file is skipped, and the lines after it are read; a read that
// fails returns the files read before it.
func TestAStageStepsLogIsReadLineByLine(t *testing.T) {
	staged := attempt.FileEnd{File: "parse-cache", State: pkgmodel.WorkerFileStateStaged}
	log := strings.Repeat("x", 200<<10) + "\n" + attempt.StageLine(staged) + "\n"
	assert.Equal(t, []attempt.FileEnd{staged}, printedFiles(t, log))

	broken := io.MultiReader(strings.NewReader(attempt.StageLine(staged)+"\n"), iotest.ErrReader(errors.New("connection reset")))
	files, err := attempt.PrintedFiles(broken)
	assert.ErrorContains(t, err, "connection reset")
	assert.Equal(t, []attempt.FileEnd{staged}, files)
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
