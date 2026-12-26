// Package masking replaces secret values, and the matches of extra patterns,
// in the text continuo's programs let out of a Job's pod: mask (cmd/mask)
// masks every line of a command's output with a Writer, and continuo-dbt
// (cmd/continuo-dbt) masks its termination message with Mask, so the two mask
// alike. A Masker holds the values of the Secrets the worker mounts
// (ReadSecretValues), the pod token, which a List reads again while a command
// runs, and the extra patterns of CONTINUO_MASK_PATTERNS, which each program
// reads with recipe.ParseMaskPatterns.
package masking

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

// Replacement is what every secret value and every match of an extra
// pattern becomes.
const Replacement = "[MASKED]"

// LineLimit is the longest piece of a line mask holds back in its Writer
// before it writes it.
const LineLimit = 64 << 10

// minValueLength is the length below which a secret value is left alone:
// a port, a short word or a number of a Secret would otherwise be masked in
// every line that holds it.
const minValueLength = 8

// Masker replaces the secret values it knows, and their encoded forms, and
// every match of its extra patterns, in a text.
type Masker struct {
	// needles are the texts replaced, longest first.
	needles  []string
	patterns []*regexp.Regexp
}

// New builds the masker of values and patterns. Each value of at least
// minValueLength characters, with and without a trailing line break, and each
// line of a value of several lines (a private key, say, which leaves the pod
// one line at a time) is replaced as it is, in its Base64 forms (the standard
// and URL alphabets, padded and not, and the part of it that stays the same
// inside a longer Base64 text at each of the three byte offsets), in its
// URL-encoded forms (query and path escaping) and in its JSON-escaped form,
// which a program that prints JSON writes.
func New(values []string, patterns []*regexp.Regexp) *Masker {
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
	return &Masker{needles: needles, patterns: patterns}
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

// spans are the parts of s that are secret: every place each needle occurs,
// overlapping places included, every match of each extra pattern in s as
// printed, and the first lead bytes, which count as secret, joined where they
// overlap or touch, in order. A line break is no secret: a part that ends in
// one, or between its "\r" and its "\n", stops before it, so what follows a
// secret on the next line stays there.
func (m *Masker) spans(s string, lead int) []span {
	var found []span
	add := func(start, end int) {
		stop := start + len(strings.TrimRight(s[start:end], "\r\n"))
		if strings.Contains(s[stop:min(end+1, len(s))], "\n") {
			end = stop
		}
		if start < end {
			found = append(found, span{start, end})
		}
	}
	add(0, lead)
	for _, p := range m.patterns {
		for _, loc := range p.FindAllStringIndex(s, -1) {
			add(loc[0], loc[1])
		}
	}
	for _, n := range m.needles {
		for from := 0; from+len(n) <= len(s); {
			i := strings.Index(s[from:], n)
			if i < 0 {
				break
			}
			add(from+i, from+i+len(n))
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

// Mask returns s with every secret value, each of its encoded forms and
// every match of an extra pattern replaced by Replacement, parts that overlap
// or touch as one.
func (m *Masker) Mask(s string) string { return m.mask(s, 0) }

// mask returns s with every secret part (spans) replaced, a run of parts
// that overlap or touch as one. The first lead bytes of s count as secret
// whatever they hold.
func (m *Masker) mask(s string, lead int) string {
	sp := m.spans(s, lead)
	if len(sp) == 0 {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	at := 0
	for _, p := range sp {
		b.WriteString(s[at:p.start])
		b.WriteString(Replacement)
		at = p.end
	}
	b.WriteString(s[at:])
	return b.String()
}

// longestNeedle is the length of the longest needle, 0 when there is none.
func (m *Masker) longestNeedle() int {
	if len(m.needles) == 0 {
		return 0
	}
	return len(m.needles[0])
}

// covering returns the part of text that needles cover, its first lead
// bytes included, which holds cut inside it, and whether one does.
func (m *Masker) covering(text string, lead, cut int) (span, bool) {
	for _, sp := range m.spans(text, lead) {
		if sp.start < cut && cut < sp.end {
			return sp, true
		}
	}
	return span{}, false
}

// Writer writes what it is given to out masked, one line at a time:
// a line is written once its line break arrives, and a line longer than
// limit is written in pieces. A piece is cut where no needle crosses it; when
// a covered part runs from the start of what it holds past the cut, it writes
// that part up to the cut as [MASKED] and keeps the rest as known to be
// secret (lead), so no byte of a secret leaves unmasked whichever bytes come
// next. An extra pattern is matched within each piece. What arrives while its
// list cannot read the pod token counts as secret, its line breaks apart. Flush
// writes what is left.
type Writer struct {
	out   io.Writer
	list  *List
	limit int
	buf   []byte
	// masker is the list's since the last text arrived.
	masker *Masker
	// lead is how many bytes at the start of buf count as secret.
	lead int
	// podTokenErr is why the pod token could not be read, or nil.
	podTokenErr error
}

// NewWriter returns a Writer that writes to out what list leaves unmasked,
// holding back at most limit bytes of a line, or twice the longest secret form
// when that is more.
func NewWriter(out io.Writer, list *List, limit int) *Writer {
	return &Writer{out: out, list: list, limit: limit}
}

// Write masks and writes every whole line of what it holds, and the pieces
// of a line past the limit.
func (w *Writer) Write(p []byte) (int, error) {
	w.buf = append(w.buf, p...)
	readable := w.refresh()
	// A piece must hold the longest needle whole, beside a cut kept back.
	limit := max(w.limit, 2*w.masker.longestNeedle())
	for {
		if i := bytes.IndexByte(w.buf, '\n'); i >= 0 {
			if err := w.emit(i + 1); err != nil {
				return len(p), err
			}
			continue
		}
		if len(w.buf) <= limit {
			return len(p), nil
		}
		// Every needle that crosses cut starts before it and is at most
		// keep+1 bytes long, so it lies whole in buf, where covering sees it.
		keep := max(w.masker.longestNeedle()-1, 0)
		if !readable {
			// A pod token that is no needle yet can be longer than all of them.
			keep = limit / 2
		}
		cut := len(w.buf) - keep
		sp, covered := w.masker.covering(string(w.buf), w.lead, cut)
		var err error
		switch {
		case !covered:
			err = w.emit(cut)
		case sp.start > 0:
			err = w.emit(sp.start)
		default:
			err = w.emitSecret(cut, sp.end)
		}
		if err != nil {
			return len(p), err
		}
	}
}

// Flush masks and writes what is left, a last line with no line break.
func (w *Writer) Flush() error {
	if len(w.buf) == 0 {
		return nil
	}
	return w.emit(len(w.buf))
}

// PodTokenErr returns why the pod token could not be read for some of what w
// wrote, which it wrote as [MASKED] whole, or nil.
func (w *Writer) PodTokenErr() error { return w.podTokenErr }

// refresh refreshes the list now that a text has arrived, so a pod token in
// the text is one the list knows. When the pod token cannot be read, the list
// cannot tell, so all w holds counts as secret, unless it holds line breaks
// alone, and refresh returns false.
func (w *Writer) refresh() (readable bool) {
	var err error
	if w.masker, err = w.list.Refresh(); err != nil && len(bytes.Trim(w.buf, "\r\n")) > 0 {
		w.lead, w.podTokenErr = len(w.buf), err
	}
	return err == nil
}

// emit writes the first n bytes it holds, masked. A line that counts as secret
// whole keeps the break at its end.
func (w *Writer) emit(n int) error {
	text := string(w.buf[:n])
	_, err := io.WriteString(w.out, w.masker.mask(text, min(w.lead, len(strings.TrimRight(text, "\r\n")))))
	w.drop(n)
	return err
}

// emitSecret writes the first n bytes it holds, all secret, as [MASKED], and
// keeps the bytes up to end as known to be secret.
func (w *Writer) emitSecret(n, end int) error {
	_, err := io.WriteString(w.out, Replacement)
	w.drop(n)
	w.lead = max(w.lead, end-n)
	return err
}

// drop removes the first n bytes it holds.
func (w *Writer) drop(n int) {
	w.buf = append(w.buf[:0], w.buf[n:]...)
	w.lead = max(0, w.lead-n)
}

// ReadSecretValues returns the value of every key of every Secret mounted
// under root, one folder per role, as Kubernetes lays a Secret volume out:
// each key a file, or a link to one, and hidden entries ("..data" and the
// timestamped folder it links to) that hold the same values again, which it
// skips. A root it cannot read is an error.
func ReadSecretValues(root string) ([]string, error) {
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
