package attempt

import (
	"bytes"
	"io"
	"strings"

	"github.com/carolsimone/continuo/pkg/rowdump"
	"github.com/carolsimone/continuo/pkg/validationresult"
)

// Printed is what the pass over one container's full log found for the exit
// record.
type Printed struct {
	// ResultBlock is the text the container printed between the result block
	// markers (pkg/validationresult), trimmed of the white space at its
	// ends: the first begin marker and the first end marker after it, as
	// validationresult.Split finds it. It is empty when the log holds no such
	// pair, when an end marker comes before every begin marker, or when the
	// block was too large to hold, which ResultBlockBytes then says.
	ResultBlock string
	// ResultBlockBytes is the size of a result block over holdBlockBytes,
	// which the pass does not hold; 0 for a block it holds.
	ResultBlockBytes int
	// LastLines are the last workerprotocol.ExitTailLines lines of the log
	// outside the result block, once every long run of rows in it was cut
	// (pkg/rowdump), within MaxLastLinesBytes (TextCost): lines from the
	// start of the tail are dropped first, and a last line over the budget
	// keeps its end. The row-dump cut never cuts an error line.
	LastLines string
	// Bytes is how many bytes of the log the pass read.
	Bytes uint64
}

// holdBlockBytes is the most of a result block a pass holds: a larger block
// is over every budget of the record (MaxResultBlocksBytes), with room for
// the white space Printed trims.
const holdBlockBytes = MaxResultBlocksBytes + 1<<10

// tailBytes is how much of the end of the log, outside the result block and
// row dumps cut, a pass holds for its last lines: more than their budget, so
// a tail cut inside a line drops that line, as a whole log would.
const tailBytes = MaxLastLinesBytes + 1<<10

// Pass is the one pass over the full log of one container of an attempt,
// which the worker reads once as the container prints it, in pieces of any
// size (Write), and which gives what the exit record carries of the log
// (End: Printed) and writes the failed-log copy, which the worker hands
// continuo when the attempt failed (Record.Failed): the whole log with every
// long run of rows cut to its first rows and one line counting the rest
// (pkg/rowdump), and the result block between its markers kept whole, so
// execution-controller reads it from the copy as the container printed it.
// The customer's bucket keeps the full log.
//
// The result block ends a run of rows: the text before it and the text after
// it are cut apart. Text after a begin marker that no end marker follows is
// no result block: it is cut like any other text, in the copy and in the last
// lines, and so is a block too large to hold (over holdBlockBytes), whose
// markers stay in the copy around its cut text. A log with an end marker
// before every begin marker has no result block, as validationresult.Split,
// which execution-controller reads the failed-log copy with, finds none: its
// markers are text like any other. A pass holds a fixed amount whatever the
// log's size: the held rows and line start of each of its two cuts
// (rowdump.HoldBytes each), a result block and its cut text within
// holdBlockBytes each, and two tails of the log within tailBytes each. It is
// not safe for concurrent use.
type Pass struct {
	copied  io.Writer
	copyErr error
	bytes   uint64

	// cut cuts the text before the result block, then the text after it.
	cut *rowdump.Cutter
	// begin and end find the result block's markers; inBlock is set from its
	// begin marker until its end marker, and done once its end marker was
	// read. early finds an end marker in the text before any begin marker,
	// which sets noBlock: the log has no result block.
	begin, end, early      marker
	inBlock, done, noBlock bool
	endFirst               bool
	// block holds the text between the markers, within holdBlockBytes, and
	// blockBytes counts all of it.
	block      []byte
	blockBytes int
	// blockCut cuts the text from the begin marker on, which is the copy's
	// and the last lines' when no end marker follows; until the text passes
	// holdBlockBytes (spilled), its cut text for the copy waits in
	// blockCopy, since an end marker makes the block go whole instead.
	blockCut  *rowdump.Cutter
	blockCopy []byte
	spilled   bool
	// tail is the end of the cut text outside the result block, and
	// blockTail the end of the cut text from the begin marker on, which are
	// the log's last lines when no end marker follows.
	tail, blockTail tailRing
}

// NewPass returns a Pass that writes the failed-log copy to copied.
func NewPass(copied io.Writer) *Pass {
	p := &Pass{copied: copied, begin: newMarker(validationresult.SentinelBegin), end: newMarker(validationresult.SentinelEnd),
		early: newMarker(validationresult.SentinelEnd)}
	p.cut = rowdump.NewCutter(cutSink{p})
	return p
}

// Write reads the next piece of the log. It never fails: a write of the
// failed-log copy that fails stops the copy, and End returns its error.
func (p *Pass) Write(b []byte) (int, error) {
	n := len(b)
	p.bytes += uint64(n)
	for len(b) > 0 {
		switch {
		case p.done || p.noBlock:
			p.text(b)
			return n, nil
		case !p.inBlock:
			at := p.begin.scan(b, p.beforeBlock)
			if p.endFirst {
				// An end marker came first: the begin marker, if this piece
				// completed one, is text, and so is the rest of the log.
				p.noBlock = true
				if at < 0 {
					p.text(p.begin.held())
					return n, nil
				}
				p.text(p.begin.text)
				b = b[at:]
				continue
			}
			if at < 0 {
				return n, nil
			}
			p.openBlock()
			b = b[at:]
		default:
			at := p.end.scan(b, p.blockText)
			if at < 0 {
				return n, nil
			}
			p.closeBlock()
			b = b[at:]
		}
	}
	return n, nil
}

// End ends the log and returns what the pass found, and the first error of
// a write of the failed-log copy, which leaves the copy incomplete.
func (p *Pass) End() (Printed, error) {
	printed := Printed{Bytes: p.bytes}
	if !p.inBlock && !p.done && !p.noBlock {
		p.text(p.begin.held())
	}
	_ = p.cut.Close()
	text := p.tail.text()
	if p.inBlock {
		// No end marker followed the begin marker: the text from it on is
		// text like any other.
		p.blockText(p.end.held())
		_ = p.blockCut.Close()
		if !p.spilled {
			p.copy(p.blockCopy)
		}
		text = lastBytes(text+strings.Repeat("\n", min(p.tail.newlines, tailBytes))+p.blockTail.text(), tailBytes)
	}
	printed.LastLines = lastLines(text)
	if p.done {
		if p.blockBytes > holdBlockBytes {
			printed.ResultBlockBytes = p.blockBytes
		} else {
			printed.ResultBlock = strings.TrimSpace(string(p.block))
		}
	}
	return printed, p.copyErr
}

// text cuts text outside the result block.
func (p *Pass) text(b []byte) { _, _ = p.cut.Write(b) }

// beforeBlock cuts text before any begin marker, and notes an end marker in
// it (endFirst).
func (p *Pass) beforeBlock(b []byte) {
	if !p.endFirst && p.early.scan(b, ignore) >= 0 {
		p.endFirst = true
	}
	p.text(b)
}

// ignore is the text of a marker scan that only finds the marker.
func ignore([]byte) {}

// blockText takes text between the result block's markers: it holds it
// within holdBlockBytes and cuts it, and once the text passes what it holds
// it hands the copy the cut text from then on.
func (p *Pass) blockText(b []byte) {
	p.blockBytes += len(b)
	if room := holdBlockBytes + 1 - len(p.block); room > 0 {
		p.block = append(p.block, b[:min(room, len(b))]...)
	}
	_, _ = p.blockCut.Write(b)
	if !p.spilled && p.blockBytes > holdBlockBytes {
		p.spilled = true
		p.copy(p.blockCopy)
		p.blockCopy = nil
	}
}

// openBlock ends the text before the result block, whose begin marker was
// just read, and starts the cut of the text from it on.
func (p *Pass) openBlock() {
	_ = p.cut.Close()
	p.inBlock = true
	p.blockCut = rowdump.NewCutter(blockSink{p})
	_, _ = p.blockCut.Write(p.begin.text)
}

// closeBlock writes the result block, whose end marker was just read, to the
// copy between its markers, whole when the pass held it and cut when it did
// not, and starts the text after it.
func (p *Pass) closeBlock() {
	if p.spilled {
		_ = p.blockCut.Close()
	} else {
		p.copy(p.begin.text)
		p.copy(p.block)
	}
	p.copy(p.end.text)
	p.inBlock, p.done = false, true
	p.blockCut, p.blockCopy, p.blockTail = nil, nil, tailRing{}
	p.cut = rowdump.NewCutter(cutSink{p})
}

// copy writes b to the failed-log copy until a write fails.
func (p *Pass) copy(b []byte) {
	if p.copyErr != nil || len(b) == 0 {
		return
	}
	if _, err := p.copied.Write(b); err != nil {
		p.copyErr = err
	}
}

// cutSink takes the cut text outside the result block: the failed-log copy
// and the tail of the log.
type cutSink struct{ p *Pass }

func (s cutSink) Write(b []byte) (int, error) {
	s.p.copy(b)
	s.p.tail.write(b)
	return len(b), nil
}

// blockSink takes the cut text from the begin marker on: the tail of the
// log's last lines when no end marker follows, and the copy, held back while
// an end marker may still make the block go whole.
type blockSink struct{ p *Pass }

func (s blockSink) Write(b []byte) (int, error) {
	s.p.blockTail.write(b)
	if s.p.spilled {
		s.p.copy(b)
	} else {
		s.p.blockCopy = append(s.p.blockCopy, b...)
	}
	return len(b), nil
}

// tailRing holds the last tailBytes bytes written to it, but the line endings
// at the end of what was written, which it counts in newlines instead, so
// its text ends in no line ending.
type tailRing struct {
	buf      []byte
	pos      int
	full     bool
	newlines int
}

func (t *tailRing) write(b []byte) {
	end := len(b)
	for end > 0 && b[end-1] == '\n' {
		end--
	}
	if end == 0 {
		t.newlines += len(b)
		return
	}
	if t.buf == nil {
		t.buf = make([]byte, tailBytes)
	}
	for range min(t.newlines, tailBytes) {
		t.put([]byte{'\n'})
	}
	t.put(b[:end])
	t.newlines = len(b) - end
}

// put writes b into the ring.
func (t *tailRing) put(b []byte) {
	if len(b) >= len(t.buf) {
		copy(t.buf, b[len(b)-len(t.buf):])
		t.pos, t.full = 0, true
		return
	}
	n := copy(t.buf[t.pos:], b)
	if n < len(b) {
		t.pos, t.full = copy(t.buf, b[n:]), true
		return
	}
	if t.pos += n; t.pos == len(t.buf) {
		t.pos, t.full = 0, true
	}
}

// text is what the ring holds, oldest byte first.
func (t *tailRing) text() string {
	if !t.full {
		return string(t.buf[:t.pos])
	}
	return string(t.buf[t.pos:]) + string(t.buf[:t.pos])
}

// lastBytes is the last n bytes of s.
func lastBytes(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[len(s)-n:]
}

// marker finds a marker in a text read in pieces, with the
// Knuth-Morris-Pratt automaton: it holds the bytes at the end of what it read
// that may start the marker, which are always the marker's first held bytes.
type marker struct {
	text []byte
	// fail[i] is the length of the longest proper prefix of text[:i+1] that
	// is also its suffix.
	fail []int
	// matched is how many of the marker's first bytes the text read ends in.
	matched int
}

func newMarker(s string) marker {
	m := marker{text: []byte(s), fail: make([]int, len(s))}
	for i, k := 1, 0; i < len(s); i++ {
		for k > 0 && s[i] != s[k] {
			k = m.fail[k-1]
		}
		if s[i] == s[k] {
			k++
		}
		m.fail[i] = k
	}
	return m
}

// held is the start of the marker the text read ends in, which scan has not
// handed on yet.
func (m *marker) held() []byte { return m.text[:m.matched] }

// scan reads b, the next piece of the text, and hands text, in order, every
// byte before the marker that it knows is no part of it, from this piece or
// held from the ones before. It returns the index in b just past the marker,
// or -1 when b does not complete it.
func (m *marker) scan(b []byte, text func([]byte)) int {
	held := m.matched
	for i := 0; i < len(b); i++ {
		if m.matched == 0 {
			j := bytes.IndexByte(b[i:], m.text[0])
			if j < 0 {
				break
			}
			i += j
		}
		c := b[i]
		for m.matched > 0 && m.text[m.matched] != c {
			m.matched = m.fail[m.matched-1]
		}
		if m.text[m.matched] == c {
			m.matched++
		}
		if m.matched == len(m.text) {
			m.matched = 0
			if start := i + 1 - len(m.text); start >= 0 {
				emit(text, m.text[:held])
				emit(text, b[:start])
			} else {
				emit(text, m.text[:held+start])
			}
			return i + 1
		}
	}
	if n := held + len(b) - m.matched; n <= held {
		emit(text, m.text[:n])
	} else {
		emit(text, m.text[:held])
		emit(text, b[:n-held])
	}
	return -1
}

func emit(text func([]byte), b []byte) {
	if len(b) > 0 {
		text(b)
	}
}
