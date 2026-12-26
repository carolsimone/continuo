package attempt_test

import (
	"io"
	"strings"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The record names every container of the pod that decides the attempt, and
// its digest changes with what it says.
func TestTheRecordNamesItsContainersAndCarriesADigest(t *testing.T) {
	started, finished := time.Date(2026, 12, 6, 10, 2, 9, 0, time.UTC), time.Date(2026, 12, 6, 10, 4, 51, 0, time.UTC)
	o := attempt.Observation{JobPresent: true, JobFailed: true, Pods: []attempt.Pod{{Phase: attempt.PhaseFailed,
		Inits: []attempt.Container{{Name: "setup", StartedAt: &started, Terminated: true, FinishedAt: &started}},
		Main:  attempt.Container{Name: "dbt-job", StartedAt: &started, Terminated: true, ExitCode: 1, Reason: "Error", FinishedAt: &finished}}}}
	ends := o.ContainerEnds(nil)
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

// A record fits the Job's annotations whatever the pod printed: a result
// block too large to carry is left out with a note, and the platform text is
// cut.
func TestABoundedRecordFitsTheAnnotations(t *testing.T) {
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

// A result block the pass over a log could not hold is left out of the record
// with a note that gives its size, the main container's and an init
// container's alike.
func TestABlockTooLargeToHoldIsLeftOutWithItsSize(t *testing.T) {
	rec := attempt.Record{ResultBlockBytes: 300000, Containers: []attempt.ContainerEnd{
		{Name: "dependents-check", Init: true, ResultBlockBytes: 200000}, {Name: "dbt-job"}}}.Bounded()
	assert.Contains(t, rec.PlatformText, "the result block was 300000 bytes, more than an exit record carries")
	assert.Contains(t, rec.PlatformText, "the result block of init container dependents-check was 200000 bytes")
	assert.Empty(t, rec.ResultBlock)
	assert.Zero(t, rec.ResultBlockBytes, "the size is no part of the sealed record")
	assert.Zero(t, rec.Containers[0].ResultBlockBytes)
}

// Text that is not valid UTF-8, and the line and paragraph separators, cost
// what they take escaped, so invalid bytes cannot push a record past the
// annotation limit.
func TestTextCostCountsWhatEscapingWrites(t *testing.T) {
	assert.Equal(t, 6, attempt.TextCost("\xff"), "an invalid byte is written as \\ufffd")
	assert.Equal(t, 6, attempt.TextCost("\u2028"), "a line separator is escaped")
	assert.Equal(t, 3, attempt.TextCost("€"), "a valid character costs its bytes")
	p := attempt.NewPass(io.Discard)
	_, _ = p.Write([]byte(strings.Repeat("\xff", attempt.MaxLastLinesBytes)))
	printed, err := p.End()
	require.NoError(t, err)
	assert.LessOrEqual(t, attempt.TextCost(printed.LastLines), attempt.MaxLastLinesBytes)
}
