package diskfiles_test

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"strings"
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

	require.NoError(t, c.Keep("parse-cache/sales", "v1", strings.NewReader("first")))
	old, version, ok, err := c.Open("parse-cache/sales")
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, "v1", version)

	require.NoError(t, c.Keep("parse-cache/sales", "v2", strings.NewReader("second")))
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
	require.NoError(t, c.Keep("a", "v1", strings.NewReader("aaaa")))
	require.NoError(t, c.Keep("b", "v1", strings.NewReader("bbbb")))
	body, _, ok, _ := c.Open("a")
	require.True(t, ok)
	_ = body.Close()
	require.NoError(t, c.Keep("c", "v1", strings.NewReader("cccc")))

	_, _, keptA, _ := c.Open("a")
	_, _, keptB, _ := c.Open("b")
	_, _, keptC, _ := c.Open("c")
	assert.True(t, keptA, "a was used last")
	assert.False(t, keptB, "b was used longest ago")
	assert.True(t, keptC)

	err = c.Keep("d", "v1", bytes.NewReader(make([]byte, 11)))
	require.ErrorIs(t, err, ports.ErrTooLargeToKeep)
	_, _, keptD, _ := c.Open("d")
	assert.False(t, keptD)
}

func TestACacheStartsEmpty(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "cache")
	c, err := diskfiles.NewCache(dir, 100)
	require.NoError(t, err)
	require.NoError(t, c.Keep("a", "v1", strings.NewReader("a")))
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
	require.NoError(t, c.Keep("a", "v1", strings.NewReader("aaaaaa")))
	require.NoError(t, c.Keep("a", "v2", strings.NewReader("aaaaaaaa")))
	_, version, ok, _ := c.Open("a")
	require.True(t, ok, "a newer copy of the same key replaces the older one within the limit")
	assert.Equal(t, "v2", version)
	require.NoError(t, c.Keep("b", "v1", strings.NewReader("bbbbbb")))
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
