package rowdump_test

import (
	"bytes"
	"fmt"
	"io"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/rowdump"
)

// cutInPieces hands text to a Cutter in pieces of size bytes and returns what
// it wrote.
func cutInPieces(t *testing.T, text string, size int) string {
	t.Helper()
	var out bytes.Buffer
	c := rowdump.NewCutter(&out)
	for p := []byte(text); len(p) > 0; {
		n := min(size, len(p))
		written, err := c.Write(p[:n])
		require.NoError(t, err)
		require.Equal(t, n, written)
		p = p[n:]
	}
	require.NoError(t, c.Close())
	return out.String()
}

// logs are texts with every kind of line Cut tells apart: row dumps of each
// separator, error lines inside and beside a run, runs of 20 and 21 lines,
// CRLF line endings, a traceback, an empty text and texts that end in a line
// ending or in a row.
func logs() map[string]string {
	cut := func(lines ...string) string { return strings.Join(lines, "\n") }
	pandas := make([]string, 40)
	for i := range pandas {
		pandas[i] = fmt.Sprintf("%5d  %6d  user%04d@acme.de  DE", i, 1000+i, i)
	}
	traceback := []string{"Traceback (most recent call last):"}
	for i := range 30 {
		traceback = append(traceback, fmt.Sprintf(`  File "/app/nodes/orders/step_%02d.py", line %d, in step_%02d`, i, 10+i, i))
	}
	return map[string]string{
		"a row dump and an error":       cut(append(append([]string{"Running test"}, rows(10000)...), "Failure in test: Got 10000 results")...),
		"an error line inside a run":    cut(append(append(rows(30), "| 1042 | ERROR: value too long | DE |"), rows(30)...)...),
		"a run of 20 lines":             cut(rows(20)...),
		"a run of 21 lines":             cut(rows(21)...),
		"a run that ends in a newline":  cut(rows(30)...) + "\n",
		"a CRLF run a line follows":     strings.Join(rows(30), "\r\n") + "\r\nDone. PASS=0 ERROR=1",
		"a CRLF run that ends the text": strings.Join(rows(30), "\r\n") + "\r\n",
		"a pandas frame":                cut(pandas...),
		"a traceback":                   cut(append(traceback, "ValueError: could not convert string to float")...),
		"two runs of other shapes":      cut(append(rows(25), strings.Split(strings.Repeat("a,b,c\n", 25), "\n")...)...),
		"empty lines between rows":      cut(rows(3)...) + "\n\n\n" + cut(rows(30)...) + "\n\n",
		"an empty text":                 "",
		"only line endings":             "\n\n\n",
		"a text with no line ending":    "one line",
	}
}

// The Cutter writes what Cut returns, whatever the pieces it is handed: one
// byte at a time, pieces that end inside a line, and the whole text at once.
func TestCutter_WritesWhatCutReturnsWhateverThePieces(t *testing.T) {
	for name, log := range logs() {
		want := rowdump.Cut(log)
		for _, size := range []int{1, 2, 3, 7, 64, 4096, len(log) + 1} {
			assert.Equal(t, want, cutInPieces(t, log, size), "%s, in pieces of %d bytes", name, size)
		}
	}
}

// widerRows is n table rows of about size bytes each.
func widerRows(n, size int) []string {
	out := make([]string, n)
	for i := range n {
		out[i] = fmt.Sprintf("| %d | %s |", i, strings.Repeat("v", size))
	}
	return out
}

// A run whose held rows would pass HoldBytes is a row dump at once, before
// it reaches RunLength rows: rows of 300 KiB hold 3 rows past the first 5
// within 1 MiB, and the 9th row cuts the run.
func TestCutter_CutsARunOnceItsHeldRowsPassTheHoldBudget(t *testing.T) {
	run := widerRows(10, 300<<10)
	log := strings.Join(append(append([]string{"Running test"}, run...), "Failure in test"), "\n")

	want := strings.Join(append(append(append([]string{"Running test"}, run[:5]...), "… 5 more rows like these were cut"),
		"Failure in test"), "\n")
	assert.Equal(t, want, rowdump.Cut(log))
	assert.Equal(t, want, cutInPieces(t, log, 32<<10))

	short := strings.Join(widerRows(8, 300<<10), "\n")
	assert.Equal(t, short, rowdump.Cut(short), "a run whose held rows stay within the budget is kept whole")
}

// A line longer than HoldBytes, whose shape the Cutter cannot read whole, is
// no row: it goes through whole, in pieces, and ends the run before it, so an
// error past its first HoldBytes bytes is never cut, even in a line that
// starts like the rows before it.
func TestCutter_KeepsALineLongerThanTheHoldBudgetWhole(t *testing.T) {
	rows := strings.Split(strings.Repeat("a,b,c\n", 30), "\n")[:30]
	long := "a,b," + strings.Repeat("v", 3<<19) + " ERROR: value too long"
	log := strings.Join(append(append(append([]string{}, rows...), long), rows...), "\n")
	want := strings.Join(append(append(append(append(append([]string{}, rows[:5]...), "… 25 more rows like these were cut"), long),
		rows[:5]...), "… 25 more rows like these were cut"), "\n")
	assert.Equal(t, want, cutInPieces(t, log, 32<<10))

	text := strings.Repeat("x", 3<<20) + "\nDone\n"
	assert.Equal(t, text, cutInPieces(t, text, 32<<10), "a long line that is no row")
}

// countingWriter counts the bytes written to it and keeps none.
type countingWriter struct{ n int }

func (w *countingWriter) Write(p []byte) (int, error) {
	w.n += len(p)
	return len(p), nil
}

// allocated returns the bytes Go allocated while f ran.
func allocated(f func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// Cutting 10 MB of 1 KB lines and row dumps, handed over in pieces of
// 32 KiB, allocates less than 1 MiB in all: the Cutter holds no whole copy of
// the text.
func TestCutter_HoldsNoWholeCopyOfTheText(t *testing.T) {
	var text bytes.Buffer
	for i := 0; text.Len() < 10<<20; i++ {
		if i%100 == 99 {
			text.WriteString(strings.Join(rows(50), "\n") + "\n")
			continue
		}
		fmt.Fprintf(&text, "%05d %s\n", i, strings.Repeat("shout ", 170))
	}
	data := text.Bytes()
	var out countingWriter
	c := rowdump.NewCutter(&out)
	used := allocated(func() {
		for p := data; len(p) > 0; {
			n := min(32<<10, len(p))
			_, _ = c.Write(p[:n])
			p = p[n:]
		}
		_ = c.Close()
	})
	if !raceEnabled {
		assert.Less(t, used, uint64(1<<20), "bytes allocated to cut %d bytes", len(data))
	}
	assert.Less(t, out.n, len(data), "the row dumps were cut")
	assert.Greater(t, out.n, len(data)*9/10, "the other lines were kept")
}

// A write that fails stops the Cutter: it returns the error, and every later
// call returns it too.
func TestCutter_ReturnsTheErrorOfItsWriter(t *testing.T) {
	c := rowdump.NewCutter(failingWriter{})
	_, err := c.Write([]byte("a line\n"))
	require.ErrorIs(t, err, io.ErrShortWrite)
	_, err = c.Write([]byte("another\n"))
	assert.ErrorIs(t, err, io.ErrShortWrite)
	assert.ErrorIs(t, c.Close(), io.ErrShortWrite)
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, io.ErrShortWrite }
