package diskfiles_test

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/carolsimone/continuo/worker/adapters/diskfiles"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func readAll(t *testing.T, body io.ReadCloser) string {
	t.Helper()
	defer func() { _ = body.Close() }()
	data, err := io.ReadAll(body)
	require.NoError(t, err)
	return string(data)
}

func TestTheCacheKeepsACopyAndReplacesItWithANewerVersion(t *testing.T) {
	c, err := diskfiles.NewCache(filepath.Join(t.TempDir(), "cache"), 100)
	require.NoError(t, err)
	_, _, ok, err := c.Open("parse-cache/sales")
	require.NoError(t, err)
	assert.False(t, ok)

	require.NoError(t, c.Keep("parse-cache/sales", "v1", 5, strings.NewReader("first")))
	old, version, ok, err := c.Open("parse-cache/sales")
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, "v1", version)

	require.NoError(t, c.Keep("parse-cache/sales", "v2", 6, strings.NewReader("second")))
	assert.Equal(t, "first", readAll(t, old), "a copy already open keeps reading what it opened")
	body, version, ok, err := c.Open("parse-cache/sales")
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, "v2", version)
	assert.Equal(t, "second", readAll(t, body))

	require.NoError(t, c.Drop("parse-cache/sales"))
	_, _, ok, _ = c.Open("parse-cache/sales")
	assert.False(t, ok)
}

// Over its limit the cache drops the copies used longest ago, and a file
// larger than the limit is not kept.
func TestTheCacheStaysWithinItsLimit(t *testing.T) {
	c, err := diskfiles.NewCache(filepath.Join(t.TempDir(), "cache"), 10)
	require.NoError(t, err)
	require.NoError(t, c.Keep("a", "v1", 4, strings.NewReader("aaaa")))
	require.NoError(t, c.Keep("b", "v1", 4, strings.NewReader("bbbb")))
	body, _, ok, _ := c.Open("a")
	require.True(t, ok)
	_ = body.Close()
	require.NoError(t, c.Keep("c", "v1", 4, strings.NewReader("cccc")))

	_, _, keptA, _ := c.Open("a")
	_, _, keptB, _ := c.Open("b")
	_, _, keptC, _ := c.Open("c")
	assert.True(t, keptA, "a was used last")
	assert.False(t, keptB, "b was used longest ago")
	assert.True(t, keptC)

	err = c.Keep("d", "v1", 11, bytes.NewReader(make([]byte, 11)))
	require.ErrorIs(t, err, ports.ErrTooLargeToKeep)
	_, _, keptD, _ := c.Open("d")
	assert.False(t, keptD)
}

func TestACacheStartsEmpty(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "cache")
	c, err := diskfiles.NewCache(dir, 100)
	require.NoError(t, err)
	require.NoError(t, c.Keep("a", "v1", 1, strings.NewReader("a")))
	again, err := diskfiles.NewCache(dir, 100)
	require.NoError(t, err)
	_, _, ok, _ := again.Open("a")
	assert.False(t, ok)
}

func TestTheSpoolHoldsOutputsPerAttemptUntilReleased(t *testing.T) {
	s, err := diskfiles.NewSpool(filepath.Join(t.TempDir(), "outputs"))
	require.NoError(t, err)
	require.NoError(t, s.Hold("a1", "manifest", strings.NewReader("{}"), 10))
	require.NoError(t, s.Hold("a2", "manifest", strings.NewReader("[]"), 10))

	body, ok, err := s.Open("a1", "manifest")
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, "{}", readAll(t, body))

	held, err := s.Attempts()
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"a1", "a2"}, held)
	require.NoError(t, s.Release("a1"))
	_, ok, err = s.Open("a1", "manifest")
	require.NoError(t, err)
	assert.False(t, ok)
	_, ok, _ = s.Open("a2", "manifest")
	assert.True(t, ok, "another attempt's outputs stay")
}

func TestTheSpoolRefusesWhatItCannotHold(t *testing.T) {
	s, err := diskfiles.NewSpool(filepath.Join(t.TempDir(), "outputs"))
	require.NoError(t, err)
	require.ErrorIs(t, s.Hold("a", "big", strings.NewReader("12345678901"), 10), ports.ErrTooLarge)
	_, ok, _ := s.Open("a", "big")
	assert.False(t, ok, "nothing of a file over the limit is held")
	require.Error(t, s.Hold("a", "../escape", strings.NewReader("x"), 10))
	require.Error(t, s.Hold("..", "x", strings.NewReader("x"), 10))
}

// Outputs held before the worker's container started again are still held,
// so an attempt that ended meanwhile hands them on.
func TestTheSpoolKeepsWhatItHeldAcrossARestart(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "outputs")
	s, err := diskfiles.NewSpool(dir)
	require.NoError(t, err)
	require.NoError(t, s.Hold("a1", "manifest", strings.NewReader("{}"), 10))
	again, err := diskfiles.NewSpool(dir)
	require.NoError(t, err)
	body, ok, err := again.Open("a1", "manifest")
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, "{}", readAll(t, body))
}

// Replacing a copy frees its room first, and room for a new copy is made
// before it is kept, so the copies never take more than the limit.
func TestTheCacheNeverHoldsMoreThanItsLimit(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "cache")
	c, err := diskfiles.NewCache(dir, 10)
	require.NoError(t, err)
	require.NoError(t, c.Keep("a", "v1", 6, strings.NewReader("aaaaaa")))
	require.NoError(t, c.Keep("a", "v2", 8, strings.NewReader("aaaaaaaa")))
	_, version, ok, _ := c.Open("a")
	require.True(t, ok, "a newer copy of the same key replaces the older one within the limit")
	assert.Equal(t, "v2", version)
	require.NoError(t, c.Keep("b", "v1", 6, strings.NewReader("bbbbbb")))
	_, _, keptA, _ := c.Open("a")
	assert.False(t, keptA, "a made room for b")
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	total := int64(0)
	for _, e := range entries {
		info, err := e.Info()
		require.NoError(t, err)
		total += info.Size()
	}
	assert.LessOrEqual(t, total, int64(10))
}

// Copies of different keys are written side by side, each within the room
// it reserved: while one is written, another that fits is kept, and one the
// reservations leave no room for is not.
func TestCopiesOfDifferentKeysAreWrittenSideBySideWithinTheLimit(t *testing.T) {
	c, err := diskfiles.NewCache(filepath.Join(t.TempDir(), "cache"), 10)
	require.NoError(t, err)
	slowR, slowW := io.Pipe()
	done := make(chan error, 1)
	go func() { done <- c.Keep("slow", "v1", 6, slowR) }()
	_, _ = slowW.Write([]byte("sss"))

	require.NoError(t, c.Keep("quick", "v1", 4, strings.NewReader("qqqq")), "a copy that fits beside the reserved room is kept at once")
	err = c.Keep("big", "v1", 5, strings.NewReader("bbbbb"))
	require.ErrorIs(t, err, ports.ErrNoRoomNow, "the copy being written keeps its room")
	_, _, quick, _ := c.Open("quick")
	assert.True(t, quick, "a copy that is not kept throws out no kept copy")
	err = c.Keep("quick", "v2", 5, strings.NewReader("QQQQQ"))
	require.ErrorIs(t, err, ports.ErrNoRoomNow)
	_, version, quick, _ := c.Open("quick")
	assert.True(t, quick, "a newer copy that finds no room leaves the earlier one of its key")
	assert.Equal(t, "v1", version)

	_, _ = slowW.Write([]byte("sss"))
	require.NoError(t, slowW.Close())
	require.NoError(t, <-done)
	_, _, ok, _ := c.Open("slow")
	assert.True(t, ok)
}

// A body that holds another number of bytes than it was said to keeps
// nothing.
func TestACopyOfTheWrongSizeIsNotKept(t *testing.T) {
	c, err := diskfiles.NewCache(filepath.Join(t.TempDir(), "cache"), 10)
	require.NoError(t, err)
	require.Error(t, c.Keep("a", "v1", 3, strings.NewReader("aaaa")))
	require.Error(t, c.Keep("a", "v1", 5, strings.NewReader("aaaa")))
	_, _, ok, _ := c.Open("a")
	assert.False(t, ok)
	require.NoError(t, c.Keep("b", "v1", 10, strings.NewReader("bbbbbbbbbb")), "a failed copy gave its room back")
}

// Two copies of one key and version written at once share their place, and
// the one kept last stays readable.
func TestTwoCopiesOfOneVersionWrittenAtOnceStayReadable(t *testing.T) {
	c, err := diskfiles.NewCache(filepath.Join(t.TempDir(), "cache"), 100)
	require.NoError(t, err)
	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() { assert.NoError(t, c.Keep("a", "v1", 4, strings.NewReader("aaaa"))) })
	}
	wg.Wait()
	body, _, ok, err := c.Open("a")
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, "aaaa", readAll(t, body))
}

// A buffer holds an input the worker checks before it serves it: it reads
// whole from its start, again after a seek, and its file goes once it is
// closed; a body over the limit is refused, leaving nothing behind.
func TestABufferHoldsAnInputUntilItIsClosed(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "buffers")
	require.NoError(t, os.MkdirAll(dir, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "left-by-an-earlier-run"), []byte("x"), 0o600))
	b, err := diskfiles.NewBuffers(dir, 64<<20)
	require.NoError(t, err)
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	assert.Empty(t, entries, "a buffer left by an earlier run goes when the worker starts")

	held, err := b.Buffer(strings.NewReader("select 1"), 8, 64)
	require.NoError(t, err)
	first, err := io.ReadAll(held)
	require.NoError(t, err)
	assert.Equal(t, "select 1", string(first))
	_, err = held.Seek(0, io.SeekStart)
	require.NoError(t, err)
	again, err := io.ReadAll(held)
	require.NoError(t, err)
	assert.Equal(t, "select 1", string(again))
	require.NoError(t, held.Close())
	entries, err = os.ReadDir(dir)
	require.NoError(t, err)
	assert.Empty(t, entries, "a closed buffer leaves no file")

	_, err = b.Buffer(strings.NewReader("select 1"), 8, 4)
	require.ErrorIs(t, err, ports.ErrTooLarge)
	entries, err = os.ReadDir(dir)
	require.NoError(t, err)
	assert.Empty(t, entries)

	// A body larger than what a buffer keeps in memory goes to the disk, and
	// reads the same from its start.
	big := strings.Repeat("parse cache ", diskfiles.MemoryBufferBytes/10)
	held, err = b.Buffer(strings.NewReader(big), int64(len(big)), int64(len(big)))
	require.NoError(t, err)
	got, err := io.ReadAll(held)
	require.NoError(t, err)
	assert.Equal(t, big, string(got))
	_, err = held.Seek(0, io.SeekStart)
	require.NoError(t, err)
	got, err = io.ReadAll(held)
	require.NoError(t, err)
	assert.Equal(t, big, string(got))
	require.NoError(t, held.Close())
	_, err = b.Buffer(strings.NewReader(big), int64(len(big)), int64(len(big))-1)
	require.ErrorIs(t, err, ports.ErrTooLarge)
}

// The buffers on disk stay within the bytes they were given: room for an
// input's size is reserved before any byte is written, an input that does not
// fit beside the buffers open now is ErrNoBufferRoomNow until one of them is
// closed, and one larger than all of those bytes is ErrTooLarge. A body held
// in memory takes none of them, and a body longer than its size is refused.
func TestBuffersOnDiskStayWithinTheirBytes(t *testing.T) {
	b, err := diskfiles.NewBuffers(t.TempDir(), 1<<20)
	require.NoError(t, err)
	input := strings.Repeat("p", 600<<10)

	first, err := b.Buffer(strings.NewReader(input), int64(len(input)), 1<<30)
	require.NoError(t, err)
	_, err = b.Buffer(strings.NewReader(input), int64(len(input)), 1<<30)
	require.ErrorIs(t, err, ports.ErrNoBufferRoomNow, "600 KiB more does not fit in 1 MiB beside the first")
	small, err := b.Buffer(strings.NewReader("select 1"), 8, 1<<30)
	require.NoError(t, err, "a body held in memory takes no room on the disk")
	require.NoError(t, small.Close())

	require.NoError(t, first.Close())
	second, err := b.Buffer(strings.NewReader(input), int64(len(input)), 1<<30)
	require.NoError(t, err, "closing the first gave its room back")
	require.NoError(t, second.Close())

	huge := strings.Repeat("p", 2<<20)
	_, err = b.Buffer(strings.NewReader(huge), int64(len(huge)), 1<<30)
	require.ErrorIs(t, err, ports.ErrTooLarge, "larger than every byte the buffers have")

	_, err = b.Buffer(strings.NewReader(input), int64(len(input))-1, 1<<30)
	require.Error(t, err, "a body longer than its size")
	require.NotErrorIs(t, err, ports.ErrTooLarge)
	again, err := b.Buffer(strings.NewReader(input), int64(len(input)), 1<<30)
	require.NoError(t, err, "a refused body gave its room back")
	require.NoError(t, again.Close())
}
