package filefolder_test

import (
	"testing"

	"github.com/carolsimone/continuo/worker/domain/filefolder"
	"github.com/stretchr/testify/assert"
)

const gib = int64(1) << 30

// use is a folder of a 10 GiB limit that holds bytes in logs and 1 KiB in cache.
func use(logs int64) filefolder.Use {
	return filefolder.Use{Limit: 10 * gib, Bytes: map[string]int64{filefolder.Logs: logs - 1024, filefolder.Cache: 1024}}
}

// The parts are the worker's top-level folders, then other, in the order the
// worker lists them.
func TestThePartsAreTheTopLevelFoldersThenOther(t *testing.T) {
	assert.Equal(t, []string{"cache", "buffers", "outputs", "logs", "failed-logs"}, filefolder.Folders())
	assert.Equal(t, []string{"cache", "buffers", "outputs", "logs", "failed-logs", "other"}, filefolder.Parts())
	assert.Equal(t, filefolder.Logs, filefolder.PartOf("logs"))
	assert.Equal(t, filefolder.Other, filefolder.PartOf("lost+found"), "a folder the worker does not keep is other")
}

// The folder becomes full at 90% of its limit, not a byte before.
func TestTheFolderIsFullAtNinetyPercent(t *testing.T) {
	assert.False(t, filefolder.Full(use(9*gib-1), false), "one byte under 90%")
	assert.True(t, filefolder.Full(use(9*gib), false), "exactly 90%")
	assert.True(t, filefolder.Full(use(11*gib), false), "over the limit")
}

// A full folder stays full while it holds 75% of its limit or more, and has
// room again below 75%: a folder that hovers at 90% does not turn the check
// on and off at each measure.
func TestAFullFolderStaysFullUntilItHoldsLessThanSeventyFivePercent(t *testing.T) {
	limit := 10 * gib
	assert.True(t, filefolder.Full(use(85*limit/100), true), "85%, between the two")
	assert.True(t, filefolder.Full(use(75*limit/100), true), "exactly 75%")
	assert.False(t, filefolder.Full(use(75*limit/100-1), true), "one byte under 75%")
	assert.False(t, filefolder.Full(use(85*limit/100), false), "85% on the way up is not full")
}

// The text names how much the folder holds of its limit, as a share, and the
// part that holds the most.
func TestTheTextNamesHowFullTheFolderIsAndItsLargestPart(t *testing.T) {
	u := filefolder.Use{Limit: 6 * gib, Bytes: map[string]int64{
		filefolder.Logs: 4 * gib, filefolder.Cache: gib + gib/2, filefolder.Other: 10,
	}}
	assert.Equal(t, filefolder.Logs, u.Largest())
	assert.Equal(t, int64(91), u.Percent(), "5.5 GiB of 6 GiB is 91.7%, rounded down")
	assert.Equal(t, "the file folder holds 5.5 GiB of its 6 GiB limit (91%), most in logs", u.Text())
}

// The share is rounded down, so a folder shown at 90% holds 90% at least.
func TestTheShareIsRoundedDown(t *testing.T) {
	u := filefolder.Use{Limit: 100, Bytes: map[string]int64{filefolder.Logs: 29}}
	assert.Equal(t, int64(29), u.Percent())
	u.Bytes[filefolder.Logs] = 89
	u.Bytes[filefolder.Cache] = 1
	assert.Equal(t, int64(90), u.Percent())
	u.Bytes[filefolder.Cache] = 0
	assert.Equal(t, int64(89), u.Percent())
}

// Sizes read in binary units with one decimal at most, rounded down, so the
// folder never reads as holding more than it does.
func TestSizesReadInBinaryUnits(t *testing.T) {
	for bytes, want := range map[int64]string{
		0: "0 B", 1023: "1023 B", 1024: "1 KiB", 1536: "1.5 KiB", 5 << 20: "5 MiB",
		6 * gib: "6 GiB", 6*gib - 1: "5.9 GiB", 1 << 40: "1 TiB",
	} {
		assert.Equal(t, want, filefolder.Size(bytes), bytes)
	}
}

// On a tie the part listed first is the largest, so the text does not change
// from one measure to the next.
func TestOnATieTheFirstPartIsTheLargest(t *testing.T) {
	u := filefolder.Use{Limit: gib, Bytes: map[string]int64{filefolder.FailedLogs: 7, filefolder.Outputs: 7, filefolder.Other: 7}}
	assert.Equal(t, filefolder.Outputs, u.Largest())
	assert.Equal(t, "", filefolder.Use{Limit: gib}.Largest(), "an empty folder has no largest part")
}

// The problem of a full folder says how full it is, and that the worker
// takes new Runs again only below 75%, which a folder between 75% and 90%
// still needs.
func TestTheProblemOfAFullFolderSaysWhenTheWorkerTakesWorkAgain(t *testing.T) {
	u := filefolder.Use{Limit: 6 * gib, Bytes: map[string]int64{filefolder.Logs: 5 * gib}}
	assert.Equal(t, "the file folder holds 5 GiB of its 6 GiB limit (83%), most in logs; the worker takes new Runs again once it holds less than 75%", filefolder.Problem(u))
}

// A full folder must free what it holds at 75% of its limit or more, one byte
// past it, to hold less than 75%; one under that has nothing to free.
func TestAboveRoomIsWhatAFolderMustFreeToHoldLessThanSeventyFivePercent(t *testing.T) {
	u := filefolder.Use{Limit: 100, Bytes: map[string]int64{filefolder.Logs: 80, filefolder.Cache: 10}}
	assert.Equal(t, int64(16), u.AboveRoom(), "90 bytes of 100 hold less than 75% at 74")
	u.Bytes[filefolder.Cache] = 0
	assert.Equal(t, int64(6), u.AboveRoom())
	u.Bytes[filefolder.Logs] = 74
	assert.Equal(t, int64(0), u.AboveRoom())
	odd := filefolder.Use{Limit: 10, Bytes: map[string]int64{filefolder.Logs: 8}}
	assert.Equal(t, int64(1), odd.AboveRoom(), "7 bytes of 10 hold 70%")
	assert.Less(t, filefolder.Use{Limit: 10, Bytes: map[string]int64{filefolder.Logs: 8 - odd.AboveRoom()}}.Percent(), int64(filefolder.RoomPercent))
}
