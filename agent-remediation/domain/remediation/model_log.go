package remediation

import (
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/carolsimone/continuo/pkg/rowdump"
)

// ModelLogCap is the most bytes of one log the model is shown.
const ModelLogCap = 64 << 10

// ModelLog returns a log as the model may see it. First every row dump is cut
// (rowdump.Cut): a run of more than 20 same-shaped lines keeps its first 5
// and the rest becomes one line that counts them, and an error line is never
// cut. Then a log still longer than ModelLogCap keeps its start and its end,
// in whole lines, around one line that states how many bytes were cut from
// the middle: a tool prints the command it ran at the start of its log, and
// the error and the summary at the end. A log of one line longer than the cap
// is cut on rune boundaries instead.
func ModelLog(text string) string {
	return capLog(rowdump.Cut(text))
}

// capLog returns text cut to at most ModelLogCap bytes, as ModelLog describes.
func capLog(text string) string {
	if len(text) <= ModelLogCap {
		return text
	}
	// The cut line can state at most len(text) bytes, and takes a newline on
	// each side.
	budget := ModelLogCap - len(capLine(len(text))) - 2
	start := text[:keptStart(text, budget/2)]
	end := text[keptEnd(text, budget-budget/2):]
	var b strings.Builder
	b.WriteString(start)
	if !strings.HasSuffix(start, "\n") {
		b.WriteByte('\n')
	}
	b.WriteString(capLine(len(text) - len(start) - len(end)))
	b.WriteByte('\n')
	b.WriteString(end)
	return b.String()
}

// keptStart is the length of the start of text that the cap keeps, at most
// n bytes: up to the last newline within them, or up to a rune boundary
// when they hold no newline.
func keptStart(text string, n int) int {
	if i := strings.LastIndexByte(text[:n], '\n'); i >= 0 {
		return i + 1
	}
	for n > 0 && !utf8.RuneStart(text[n]) {
		n--
	}
	return n
}

// keptEnd is the offset where the end of text that the cap keeps begins, at
// most n bytes from the end: just after the first newline within them, or at
// a rune boundary when they hold no newline.
func keptEnd(text string, n int) int {
	from := len(text) - n
	if i := strings.IndexByte(text[from:], '\n'); i >= 0 {
		return from + i + 1
	}
	for from < len(text) && !utf8.RuneStart(text[from]) {
		from++
	}
	return from
}

// capLine is the line that stands for n bytes cut from the middle of a log.
func capLine(n int) string {
	return fmt.Sprintf("… %d bytes cut from the middle of this log", n)
}
