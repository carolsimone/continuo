package main

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

// replacement is what every secret value and every match of an extra
// pattern becomes.
const replacement = "[MASKED]"

// minValueLength is the length below which a secret value is left alone:
// a port, a short word or a number of a Secret would otherwise be masked in
// every line that holds it.
const minValueLength = 8

// masker replaces the secret values it knows, and their encoded forms, and
// every match of its extra patterns, in a text.
type masker struct {
	// needles are the texts replaced, longest first.
	needles  []string
	patterns []*regexp.Regexp
}

// newMasker builds the masker of values and patterns. Each value of at least
// minValueLength characters, with and without a trailing line break, and each
// line of a value of several lines (a private key, say, which leaves the pod
// one line at a time) is replaced as it is, in its Base64 forms (the standard
// and URL alphabets, padded and not, and the part of it that stays the same
// inside a longer Base64 text at each of the three byte offsets), in its
// URL-encoded forms (query and path escaping) and in its JSON-escaped form,
// which a program that prints JSON writes.
func newMasker(values []string, patterns []*regexp.Regexp) *masker {
	seen := map[string]bool{}
	var needles []string
	add := func(s string) {
		if len(s) >= minValueLength && !seen[s] {
			seen[s] = true
			needles = append(needles, s)
		}
	}
	for _, v := range values {
		trimmed := strings.TrimRight(v, "\r\n")
		forms := []string{v, trimmed}
		if strings.Contains(trimmed, "\n") {
			for _, line := range strings.Split(trimmed, "\n") {
				forms = append(forms, strings.TrimRight(line, "\r"))
			}
		}
		for _, w := range forms {
			if len(w) < minValueLength {
				continue
			}
			add(w)
			add(url.QueryEscape(w))
			add(url.PathEscape(w))
			add(jsonEscaped(w))
			for _, enc := range []*base64.Encoding{base64.StdEncoding, base64.URLEncoding} {
				add(enc.EncodeToString([]byte(w)))
				add(enc.WithPadding(base64.NoPadding).EncodeToString([]byte(w)))
				for offset := range 3 {
					add(base64Core(enc, w, offset))
				}
			}
		}
	}
	slices.SortFunc(needles, func(a, b string) int {
		if len(a) != len(b) {
			return len(b) - len(a)
		}
		return strings.Compare(a, b)
	})
	return &masker{needles: needles, patterns: patterns}
}

// jsonEscaped is s as it stands inside a JSON string, without the quotes.
func jsonEscaped(s string) string {
	var b strings.Builder
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	// A string always encodes.
	_ = enc.Encode(s)
	return strings.TrimSuffix(strings.TrimPrefix(strings.TrimSuffix(b.String(), "\n"), `"`), `"`)
}

// base64Core is the part of the Base64 encoding of value that stays the same
// whatever surrounds value in a longer text, when value starts offset bytes
// past a multiple of three: the characters every bit of which comes from
// value.
func base64Core(enc *base64.Encoding, value string, offset int) string {
	text := enc.WithPadding(base64.NoPadding).EncodeToString(append(make([]byte, offset), value...))
	first := (8*offset + 5) / 6
	last := 8 * (offset + len(value)) / 6
	if first >= last {
		return ""
	}
	return text[first:last]
}

// span is the part of a text from start up to end.
type span struct{ start, end int }

// spans are the parts of s that needles cover: every place each needle
// occurs, overlapping places included, joined where they overlap or touch,
// in order.
func (m *masker) spans(s string) []span {
	var found []span
	for _, n := range m.needles {
		for from := 0; from+len(n) <= len(s); {
			i := strings.Index(s[from:], n)
			if i < 0 {
				break
			}
			found = append(found, span{from + i, from + i + len(n)})
			from += i + 1
		}
	}
	if len(found) == 0 {
		return nil
	}
	slices.SortFunc(found, func(a, b span) int { return a.start - b.start })
	joined := found[:1]
	for _, sp := range found[1:] {
		last := &joined[len(joined)-1]
		if sp.start <= last.end {
			last.end = max(last.end, sp.end)
			continue
		}
		joined = append(joined, sp)
	}
	return joined
}

// mask returns s with every part needles cover replaced, a run of parts that
// overlap or touch as one, then every match of every pattern.
func (m *masker) mask(s string) string {
	if sp := m.spans(s); len(sp) > 0 {
		var b strings.Builder
		b.Grow(len(s))
		at := 0
		for _, p := range sp {
			b.WriteString(s[at:p.start])
			b.WriteString(replacement)
			at = p.end
		}
		b.WriteString(s[at:])
		s = b.String()
	}
	for _, p := range m.patterns {
		s = p.ReplaceAllLiteralString(s, replacement)
	}
	return s
}

// longestNeedle is the length of the longest needle, 0 when there is none.
func (m *masker) longestNeedle() int {
	if len(m.needles) == 0 {
		return 0
	}
	return len(m.needles[0])
}

// safeCut returns a place to cut text, near cut, at which no part needles
// cover is split, so text can be masked in two pieces there as it is masked
// whole: cut itself, or, when a covered part holds it, that part's start, or
// its end when the part starts the text. A covered part that reaches the end
// of text is cut at its end: a run of matches longer than the writer's limit
// is written in pieces.
func (m *masker) safeCut(text string, cut int) int {
	for _, sp := range m.spans(text) {
		if sp.start < cut && cut < sp.end {
			if sp.start > 0 {
				return sp.start
			}
			return sp.end
		}
	}
	return cut
}

// maskingWriter writes what it is given to out masked, one line at a time:
// a line is written once its line break arrives, and a line longer than
// limit is written in pieces, each cut where no needle crosses it. An extra
// pattern is matched within each piece. Flush writes what is left.
type maskingWriter struct {
	out    io.Writer
	masker *masker
	limit  int
	buf    []byte
}

func newMaskingWriter(out io.Writer, m *masker, limit int) *maskingWriter {
	// A piece must hold the longest needle whole, beside a cut kept back.
	return &maskingWriter{out: out, masker: m, limit: max(limit, 2*m.longestNeedle())}
}

// Write masks and writes every whole line of what it holds, and the pieces
// of a line past the limit.
func (w *maskingWriter) Write(p []byte) (int, error) {
	w.buf = append(w.buf, p...)
	for {
		if i := bytes.IndexByte(w.buf, '\n'); i >= 0 {
			if err := w.emit(i + 1); err != nil {
				return len(p), err
			}
			continue
		}
		if len(w.buf) <= w.limit {
			return len(p), nil
		}
		keep := max(w.masker.longestNeedle()-1, 0)
		cut := w.masker.safeCut(string(w.buf), len(w.buf)-keep)
		if cut <= 0 {
			return len(p), nil
		}
		if err := w.emit(cut); err != nil {
			return len(p), err
		}
	}
}

// Flush masks and writes what is left, a last line with no line break.
func (w *maskingWriter) Flush() error {
	if len(w.buf) == 0 {
		return nil
	}
	return w.emit(len(w.buf))
}

// emit masks and writes the first n bytes it holds.
func (w *maskingWriter) emit(n int) error {
	_, err := io.WriteString(w.out, w.masker.mask(string(w.buf[:n])))
	w.buf = append(w.buf[:0], w.buf[n:]...)
	return err
}

// readSecretValues returns the value of every key of every Secret mounted
// under root, one folder per role, as Kubernetes lays a Secret volume out:
// each key a file, or a link to one, and hidden entries ("..data" and the
// timestamped folder it links to) that hold the same values again, which it
// skips. A root it cannot read is an error.
func readSecretValues(root string) ([]string, error) {
	var values []string
	var walk func(dir string) error
	walk = func(dir string) error {
		entries, err := os.ReadDir(dir)
		if err != nil {
			return err
		}
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), "..") {
				continue
			}
			p := filepath.Join(dir, e.Name())
			info, err := os.Stat(p)
			if err != nil {
				return err
			}
			if info.IsDir() {
				if err := walk(p); err != nil {
					return err
				}
				continue
			}
			raw, err := os.ReadFile(p) //nolint:gosec // G304: a key of a Secret Kubernetes mounted for this container
			if err != nil {
				return err
			}
			values = append(values, string(raw))
		}
		return nil
	}
	if err := walk(root); err != nil {
		return nil, fmt.Errorf("cannot read the secrets under %s: %w", root, err)
	}
	return values, nil
}
