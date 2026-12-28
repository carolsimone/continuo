package logtail_test

import (
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/carolsimone/continuo/worker/service/logtail"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// tailOf is the tail of read, written piece bytes at a time.
func tailOf(t *testing.T, read string, piece int) *logtail.Tail {
	t.Helper()
	var tail logtail.Tail
	for rest := read; rest != ""; {
		n := min(piece, len(rest))
		_, err := tail.Write([]byte(rest[:n]))
		require.NoError(t, err)
		rest = rest[n:]
	}
	return &tail
}

// A log opened again stands to what was read by its own bytes, whatever the
// size of the pieces it was read in.
func TestStands(t *testing.T) {
	long := strings.Repeat("a line of a loud model\n", 1000)
	for name, tc := range map[string]struct {
		read, log string
		want      logtail.Standing
	}{
		"nothing new":                       {"one\n", "one\n", logtail.GoesOn},
		"more printed":                      {"one\n", "one\ntwo\n", logtail.GoesOn},
		"nothing read yet":                  {"", "one\n", logtail.GoesOn},
		"nothing read and nothing printed":  {"", "", logtail.GoesOn},
		"a long log goes on":                {long, long + "two\n", logtail.GoesOn},
		"rotated, a short newest file":      {"one\ntwo\n", "two\n", logtail.Another},
		"rotated, 4 KiB less a byte":        {long, long[len(long)-logtail.Bytes+1:], logtail.Another},
		"rotated, 4 KiB of the newest file": {long, long[len(long)-logtail.Bytes:], logtail.EndsTheSame},
		"rotated, a long newest file read":  {"one\n" + long, long, logtail.EndsTheSame},
		"rotated, an empty newest file":     {"one\n", "", logtail.Another},
		"rotated, a shorter newest file":    {"one\ntwo\n", "three\n", logtail.Another},
		"rotated, a newest file as long":    {"one\n", "two\n", logtail.Another},
		"rotated, a longer newest file":     {"one\n", "three\nfour\n", logtail.Another},
		"rotated, a long file not all read": {long, long[:len(long)-23] + "one more line, missed\n\n\n", logtail.Another},
	} {
		t.Run(name, func(t *testing.T) {
			for _, piece := range []int{1, 100, logtail.Bytes, len(tc.read) + 1} {
				got, err := tailOf(t, tc.read, piece).Stands(strings.NewReader(tc.log), int64(len(tc.read)))
				require.NoError(t, err)
				assert.Equal(t, tc.want, got, "read %d bytes at a time", piece)
			}
		})
	}
}

// After a log that goes on, the next byte read is the first new one.
func TestALogThatGoesOnIsReadOnFromTheFirstNewByte(t *testing.T) {
	log := strings.NewReader("one\ntwo\n")
	_, err := tailOf(t, "one\n", 100).Stands(log, 4)
	require.NoError(t, err)
	rest, err := io.ReadAll(log)
	require.NoError(t, err)
	assert.Equal(t, "two\n", string(rest))
}

// A read that breaks tells nothing of the log.
func TestAReadThatBreaksIsAnError(t *testing.T) {
	broken := errors.New("the connection dropped")
	log := io.MultiReader(strings.NewReader("on"), iotest.ErrReader(broken))
	_, err := tailOf(t, "one\n", 100).Stands(log, 4)
	assert.ErrorIs(t, err, broken)
}
