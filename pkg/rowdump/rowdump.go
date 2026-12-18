// Package rowdump cuts the row dumps out of a log: the long runs of printed
// table rows that a test, a `dbt show` or a Python print leaves in it. A run
// is a sequence of lines next to each other that have the same shape. Inside a
// run longer than RunLength lines, the first RowsKept lines stay, so a reader
// still sees the columns and some example values, and the rest of the run
// becomes one line that counts the rows cut. An error line is never cut.
//
// Cutter cuts a text it is handed in pieces, holding at most HoldBytes of a
// run's rows and the first HoldBytes of the line it reads, whatever the
// text's size; Cut cuts a whole text with it. A line longer than HoldBytes,
// whose shape it cannot read whole, is no row, so an error in it is never
// cut.
package rowdump

import (
	"bytes"
	"io"
	"regexp"
	"strconv"
	"strings"
)

const (
	// RunLength is the longest run of same-shaped lines kept whole.
	RunLength = 20
	// RowsKept is how many lines of a longer run stay.
	RowsKept = 5
	// HoldBytes bounds what a Cutter holds: the rows past the first RowsKept
	// of a run it has not decided yet, with their line endings, and the
	// first bytes of the line it reads, which it reads the line's shape
	// from: a longer line is no row.
	HoldBytes = 1 << 20
)

// Cut returns text with every run of more than RunLength same-shaped lines cut
// to its first RowsKept lines, followed by one line that counts the rest:
// "… 9,995 more rows like these were cut", which ends the way the last row it
// stands for does, CRLF or LF. Every other line, and the line endings, stay as
// they are. It cuts as a Cutter does, so a run whose rows past the first
// RowsKept would take more than HoldBytes is cut at once, and a line longer
// than HoldBytes is no row.
func Cut(text string) string {
	var b strings.Builder
	b.Grow(len(text))
	c := NewCutter(&b)
	// A strings.Builder never fails a write.
	_, _ = c.Write([]byte(text))
	_ = c.Close()
	return b.String()
}

// Cutter cuts the row dumps out of a text it is handed in pieces of any size,
// as Cut does, and writes the rest to its writer as soon as it is decided: a
// line once its shape is known, and the rows of a run once the run ended or
// passed RunLength rows. It holds the rows past the first RowsKept of the run
// it reads while the run may still be kept whole, at most HoldBytes of them:
// a run whose held rows would pass HoldBytes is a row dump at once, cut even
// before it reaches RunLength rows. A line longer than HoldBytes is no row:
// it ends the run before it and goes through whole. It is not safe for
// concurrent use.
type Cutter struct {
	w   io.Writer
	err error

	// head is the start of the line being read, at most HoldBytes of it;
	// lineBytes is how much of the line was read, and lastByte its last byte.
	head      []byte
	lineBytes int
	lastByte  byte
	// decided is set once the line's shape is known; keep says whether the
	// rest of the line goes to the writer, and row whether the line is a row
	// of the run.
	decided, keep, row bool

	// run is the shape of the run being read, rows how many rows it has,
	// held the rows past the first RowsKept with their line endings while
	// the run may still be kept whole, and dump whether it is a row dump,
	// whose rows past the first RowsKept are counted and dropped.
	run  shape
	rows int
	held []byte
	dump bool
	// lastCR and lastEnded say how the run's last row ends: in a carriage
	// return before its line ending, and in a line ending at all.
	lastCR, lastEnded bool
}

// NewCutter returns a Cutter that writes the cut text to w.
func NewCutter(w io.Writer) *Cutter { return &Cutter{w: w} }

// Write cuts p, the next piece of the text. It returns the first error of
// the writer, and every later call returns it too.
func (c *Cutter) Write(p []byte) (int, error) {
	if c.err != nil {
		return 0, c.err
	}
	n := len(p)
	for len(p) > 0 && c.err == nil {
		i := bytes.IndexByte(p, '\n')
		if i < 0 {
			c.read(p)
			break
		}
		c.read(p[:i])
		c.endLine(true)
		p = p[i+1:]
	}
	if c.err != nil {
		return 0, c.err
	}
	return n, nil
}

// Close ends the text: it decides its last line and its last run, and writes
// what is left of them.
func (c *Cutter) Close() error {
	if c.err != nil {
		return c.err
	}
	c.endLine(false)
	c.endRun()
	return c.err
}

// read takes part of the line being read, which holds no line ending.
func (c *Cutter) read(part []byte) {
	if len(part) == 0 {
		return
	}
	c.lineBytes += len(part)
	c.lastByte = part[len(part)-1]
	if c.decided {
		if c.keep {
			c.write(part)
		}
		return
	}
	room := HoldBytes - len(c.head)
	if len(part) <= room {
		c.head = append(c.head, part...)
		return
	}
	c.head = append(c.head, part[:room]...)
	c.decide(false)
	if c.keep {
		c.write(part[room:])
	}
}

// endLine ends the line being read, with a line ending when ended is true.
func (c *Cutter) endLine(ended bool) {
	if !c.decided {
		c.decide(true)
	}
	if c.keep && ended {
		c.write(newline)
	}
	if c.row {
		c.lastCR, c.lastEnded = c.lastByte == '\r', ended
		if c.rows > RowsKept && !c.dump {
			c.held = append(c.held, c.head...)
			if ended {
				c.held = append(c.held, '\n')
			}
		}
	}
	c.head, c.lineBytes, c.lastByte = c.head[:0], 0, 0
	c.decided, c.keep, c.row = false, false, false
}

// decide decides the line being read from the shape of its head: whether it
// is a row of the run, and whether it goes to the writer. complete is true
// when the head holds the whole line; a longer line has no shape.
func (c *Cutter) decide(complete bool) {
	c.decided = true
	var s shape
	if complete {
		s = shapeOf(c.head)
	}
	if !s.ok() || s != c.run {
		c.endRun()
		if s.ok() {
			c.run, c.rows = s, 1
			c.row = true
		}
		c.keep = true
		c.write(c.head)
		return
	}
	c.row = true
	c.rows++
	switch {
	case c.rows <= RowsKept:
		c.keep = true
		c.write(c.head)
	case c.dump:
	case c.rows > RunLength || len(c.held)+c.lineBytes+1 > HoldBytes:
		c.dump = true
		c.held = c.held[:0]
	}
}

// endRun ends the run being read: it writes the rows it held, or, for a row
// dump, the line that counts the rows cut.
func (c *Cutter) endRun() {
	switch {
	case c.dump:
		line := countLine(c.rows - RowsKept)
		if c.lastCR {
			line += "\r"
		}
		if c.lastEnded {
			line += "\n"
		}
		c.writeString(line)
	case len(c.held) > 0:
		c.write(c.held)
	}
	c.run, c.rows, c.held, c.dump = shape{}, 0, c.held[:0], false
}

var newline = []byte{'\n'}

func (c *Cutter) write(p []byte) {
	if c.err != nil || len(p) == 0 {
		return
	}
	if _, err := c.w.Write(p); err != nil {
		c.err = err
	}
}

func (c *Cutter) writeString(s string) {
	if c.err != nil {
		return
	}
	if _, err := io.WriteString(c.w, s); err != nil {
		c.err = err
	}
}

// countLine is the line that stands for n rows cut from a run.
func countLine(n int) string {
	return "… " + thousands(n) + " more rows like these were cut"
}

// thousands writes n in decimal with a comma between each group of three
// digits.
func thousands(n int) string {
	s := strconv.Itoa(n)
	var b strings.Builder
	for i, r := range s {
		if i > 0 && (len(s)-i)%3 == 0 {
			b.WriteByte(',')
		}
		b.WriteRune(r)
	}
	return b.String()
}

// shape is what makes two lines rows of one table: the column separator the
// line uses and how many of it the line holds, or, for columns aligned with
// spaces, how many columns the line has. The width of an aligned line is no
// part of its shape, since a value replaced by a placeholder of another length
// changes it. The zero shape is a line that is no row.
type shape struct {
	sep   byte
	count int
}

func (s shape) ok() bool { return s.count > 0 }

// separators are the column separators a row can use, in the order a line is
// read for them: a line that holds two or more of one is a row of that
// separator, whatever the later ones in the list.
var separators = [][]byte{{'|'}, {'\t'}, {','}, {';'}}

// errorLine matches a line that reports an error: the words error,
// exception, traceback, fatal and failure in any case, dbt's FAIL, and an
// exception class name such as ValueError, OSError, HTTPError or
// UndefinedColumnException.
var errorLine = regexp.MustCompile(`(?i:\b(?:errors?|exceptions?|traceback|fatal|failures?)\b)|\bFAIL\b|[A-Za-z0-9](?:Error|Exception)\b`)

// tracebackFrame matches a frame of a Python traceback, such as
// `  File "/app/orders.py", line 12, in load`, whose two commas would
// otherwise read as a row, after any prefix a logger puts before it.
var tracebackFrame = regexp.MustCompile(`\bFile ".*", line [0-9]+, in `)

// shapeOf returns the shape of line. An error line and a traceback frame have
// no shape, so they are never part of a run, even when they look like a row.
func shapeOf(line []byte) shape {
	if errorLine.Match(line) || tracebackFrame.Match(line) {
		return shape{}
	}
	for _, sep := range separators {
		if n := bytes.Count(line, sep); n >= 2 {
			return shape{sep: sep[0], count: n}
		}
	}
	if n := columns(bytes.TrimSpace(line)); n >= 3 {
		return shape{sep: ' ', count: n}
	}
	return shape{}
}

// columns is how many columns line, trimmed of the white space at its ends,
// holds when its columns are aligned with spaces: one more than its gaps of
// two or more spaces.
func columns(line []byte) int {
	n, spaces := 1, 0
	for _, b := range line {
		if b == ' ' {
			spaces++
			continue
		}
		if spaces >= 2 {
			n++
		}
		spaces = 0
	}
	return n
}
