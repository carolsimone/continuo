package attempt_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/validationresult"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A failing attempt that prints a long row dump before its error: the
// record's last lines hold the dump's first 5 rows, the count line and the
// error line, never the rows that crowd the error out.
func TestTheLastLinesCutALongRowDumpAndKeepTheError(t *testing.T) {
	var lines []string
	lines = append(lines, "Running with dbt=1.9.1", "| id | amount |")
	for i := 1; i <= 1000; i++ {
		lines = append(lines, fmt.Sprintf("| %d | %d |", i, i*10))
	}
	lines = append(lines, "Database Error in model fct_orders: division by zero")

	_, last := attempt.Printed(strings.Join(lines, "\n"))

	got := strings.Split(last, "\n")
	assert.LessOrEqual(t, len(got), workerprotocol.ExitTailLines)
	assert.Equal(t, []string{"Running with dbt=1.9.1", "| id | amount |", "| 1 | 10 |", "| 2 | 20 |", "| 3 | 30 |", "| 4 | 40 |",
		"… 996 more rows like these were cut", "Database Error in model fct_orders: division by zero"}, got)
}

// The last lines are the last 50 of a long log without row dumps.
func TestTheLastLinesAreTheLast50(t *testing.T) {
	var lines []string
	for i := 1; i <= 80; i++ {
		lines = append(lines, fmt.Sprintf("step %d done", i))
	}
	_, last := attempt.Printed(strings.Join(lines, "\n"))
	got := strings.Split(last, "\n")
	require.Len(t, got, workerprotocol.ExitTailLines)
	assert.Equal(t, "step 31 done", got[0])
	assert.Equal(t, "step 80 done", got[49])
}

// The result block the main container printed travels as it is, and stays
// out of the last lines.
func TestTheResultBlockTravelsApart(t *testing.T) {
	block := `{"schema_version":1,"status":"failed","message":"bad"}`
	log := "before\n" + validationresult.SentinelBegin + "\n" + block + "\n" + validationresult.SentinelEnd + "\nafter"
	got, last := attempt.Printed(log)
	assert.Equal(t, block, got)
	assert.NotContains(t, last, "schema_version")
}

// The record names every container of the pod that decides the attempt, and
// its digest changes with what it says.
func TestTheRecordNamesItsContainersAndCarriesADigest(t *testing.T) {
	started, finished := time.Date(2026, 12, 6, 10, 2, 9, 0, time.UTC), time.Date(2026, 12, 6, 10, 4, 51, 0, time.UTC)
	o := attempt.Observation{JobPresent: true, JobFailed: true, Pods: []attempt.Pod{{Phase: attempt.PhaseFailed,
		Inits: []attempt.Container{{Name: "setup", StartedAt: &started, Terminated: true, FinishedAt: &started}},
		Main:  attempt.Container{Name: "dbt-job", StartedAt: &started, Terminated: true, ExitCode: 1, Reason: "Error", FinishedAt: &finished}}}}
	ends := o.ContainerEnds()
	require.Len(t, ends, 2)
	assert.Equal(t, attempt.ContainerEnd{Name: "setup", Init: true, Terminated: true, StartedAt: &started, FinishedAt: &started}, ends[0])
	assert.Equal(t, attempt.ContainerEnd{Name: "dbt-job", Terminated: true, ExitCode: 1, Reason: "Error", StartedAt: &started, FinishedAt: &finished}, ends[1])

	rec := attempt.Record{Attempt: "a-1", Intent: 7, Ending: pkgmodel.WorkerEndingNone, Containers: ends, LastLines: "boom"}.Sealed()
	assert.True(t, strings.HasPrefix(rec.Digest, "sha256:"))
	assert.Equal(t, rec.Digest, rec.Sealed().Digest, "sealing again gives the same digest")
	other := rec
	other.LastLines = "bang"
	assert.NotEqual(t, rec.Digest, other.Sealed().Digest)
}

// A record fits the Job's annotations whatever the pod printed: its last
// lines keep the end of the log within their budget, a result block too
// large to carry is left out with a note, and the platform text is cut.
func TestABoundedRecordFitsTheAnnotations(t *testing.T) {
	long := strings.Repeat("x", 10_000)
	var lines []string
	for i := 0; i < 50; i++ {
		lines = append(lines, fmt.Sprintf("%02d %s", i, long))
	}
	_, last := attempt.Printed(strings.Join(lines, "\n"))
	assert.LessOrEqual(t, attempt.TextCost(last), attempt.MaxLastLinesBytes)
	assert.True(t, strings.HasPrefix(last, "49 ") || strings.Contains(last, "\n49 "), "the end of the log stays")

	rec := attempt.Record{ResultBlock: strings.Repeat("{", attempt.MaxResultBlockBytes+1),
		PlatformText: strings.Repeat("p", attempt.MaxPlatformTextBytes+1)}.Bounded()
	assert.Empty(t, rec.ResultBlock)
	assert.Contains(t, rec.PlatformText, "result block")
	assert.LessOrEqual(t, attempt.TextCost(rec.PlatformText), attempt.MaxPlatformTextBytes+200)
	assert.Equal(t, 6, attempt.TextCost("\x1b"), "a control character escapes to six bytes")

	small := attempt.Record{ResultBlock: "{}", PlatformText: "ok"}
	assert.Equal(t, small, small.Bounded())
}

// The init containers' result blocks travel while together they fit what
// the main container's block leaves of MaxResultBlocksBytes, in the order
// the containers run; a block that does not fit is left out with a note
// naming its container, and a main container's end carries none. A block
// takes part in the digest.
func TestInitResultBlocksShareTheResultBlockBudget(t *testing.T) {
	half := strings.Repeat("{", (attempt.MaxResultBlocksBytes-attempt.MaxResultBlockBytes)/2)
	rec := attempt.Record{ResultBlock: strings.Repeat("{", attempt.MaxResultBlockBytes), Containers: []attempt.ContainerEnd{
		{Name: "first", Init: true, ResultBlock: half},
		{Name: "second", Init: true, ResultBlock: half + "{"},
		{Name: "third", Init: true, ResultBlock: half},
		{Name: "dbt-job", ResultBlock: "{}"},
	}}.Bounded()

	assert.Equal(t, half, rec.Containers[0].ResultBlock)
	assert.Empty(t, rec.Containers[1].ResultBlock, "over what the budget has left")
	assert.Equal(t, half, rec.Containers[2].ResultBlock, "a later block that fits still travels")
	assert.Empty(t, rec.Containers[3].ResultBlock, "the main container's block is the record's")
	assert.Contains(t, rec.PlatformText, "the result block of init container second was")

	sealed := rec.Sealed()
	other := rec
	other.Containers = append([]attempt.ContainerEnd(nil), rec.Containers...)
	other.Containers[2].ResultBlock = "{ }"
	assert.NotEqual(t, sealed.Digest, other.Sealed().Digest)

	// A record whose main container printed no block leaves the whole budget
	// to the init containers: a dependents check that lists many objects.
	large := strings.Repeat("{", attempt.MaxResultBlocksBytes-1)
	alone := attempt.Record{Containers: []attempt.ContainerEnd{{Name: "dependents-check", Init: true, ResultBlock: large},
		{Name: "dbt-job"}}}.Bounded()
	assert.Equal(t, large, alone.Containers[0].ResultBlock)
}

// Text that is not valid UTF-8, and the line and paragraph separators, cost
// what they take escaped, so invalid bytes cannot push a record past the
// annotation limit.
func TestTextCostCountsWhatEscapingWrites(t *testing.T) {
	assert.Equal(t, 6, attempt.TextCost("\xff"), "an invalid byte is written as \\ufffd")
	assert.Equal(t, 6, attempt.TextCost("\u2028"), "a line separator is escaped")
	assert.Equal(t, 3, attempt.TextCost("€"), "a valid character costs its bytes")
	_, last := attempt.Printed(strings.Repeat("\xff", attempt.MaxLastLinesBytes))
	assert.LessOrEqual(t, attempt.TextCost(last), attempt.MaxLastLinesBytes)
}
