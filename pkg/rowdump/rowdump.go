// Package rowdump cuts the row dumps out of a log: the long runs of printed
// table rows that a test, a `dbt show` or a Python print leaves in it. A run
// is a sequence of lines next to each other that have the same shape. Inside a
// run longer than RunLength lines, the first RowsKept lines stay, so a reader
// still sees the columns and some example values, and the rest of the run
// becomes one line that counts the rows cut. An error line is never cut.
package rowdump

import (
	"regexp"
	"strconv"
	"strings"
)

const (
	// RunLength is the longest run of same-shaped lines kept whole.
	RunLength = 20
	// RowsKept is how many lines of a longer run stay.
	RowsKept = 5
)

// Cut returns text with every run of more than RunLength same-shaped lines cut
// to its first RowsKept lines, followed by one line that counts the rest:
// "… 9,995 more rows like these were cut", which ends the way the last row it
// stands for does, CRLF or LF. Every other line, and the line endings, stay as
// they are.
func Cut(text string) string {
	lines := strings.Split(text, "\n")
	shapes := make([]shape, len(lines))
	for i, l := range lines {
		shapes[i] = shapeOf(l)
	}
	out := make([]string, 0, len(lines))
	for i := 0; i < len(lines); {
		j := i + 1
		if shapes[i].ok() {
			for j < len(lines) && shapes[j] == shapes[i] {
				j++
			}
		}
		if n := j - i; n > RunLength {
			out = append(out, lines[i:i+RowsKept]...)
			count := countLine(n - RowsKept)
			if strings.HasSuffix(lines[j-1], "\r") {
				count += "\r"
			}
			out = append(out, count)
		} else {
			out = append(out, lines[i:j]...)
		}
		i = j
	}
	return strings.Join(out, "\n")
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
var separators = []byte{'|', '\t', ',', ';'}

// columnGap is the gap between two columns aligned with spaces, as pandas and
// other plain-text tables print them.
var columnGap = regexp.MustCompile(` {2,}`)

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
func shapeOf(line string) shape {
	if errorLine.MatchString(line) || tracebackFrame.MatchString(line) {
		return shape{}
	}
	for _, sep := range separators {
		if n := strings.Count(line, string(sep)); n >= 2 {
			return shape{sep: sep, count: n}
		}
	}
	if n := len(columnGap.Split(strings.TrimSpace(line), -1)); n >= 3 {
		return shape{sep: ' ', count: n}
	}
	return shape{}
}
