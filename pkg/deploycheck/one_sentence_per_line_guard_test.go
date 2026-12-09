package deploycheck

import (
	"fmt"
	"path"
	"regexp"
	"sort"
	"strings"
	"unicode"
	"unicode/utf8"
)

// oneSentenceRule starts the line by which a file declares that each of its
// lines holds one sentence. Only a line that starts with it declares the rule;
// the phrase in the middle of a line does not.
const oneSentenceRule = "One sentence per line"

// snippetRunes is how much of the second sentence a finding quotes.
const snippetRunes = 60

// brandName is the product's name, lowercase even when it opens a sentence.
const brandName = "continuo"

// lowercaseNames returns the names that open a sentence in lowercase: the
// brand and each component, a top-level folder that holds an AGENTS.md. They
// come longest first, so the pattern's alternation tries a longer name before
// a name that starts it ("dbt" before "db").
func lowercaseNames(files []string) []string {
	names := []string{brandName}
	for _, f := range files {
		if dir, base := path.Split(f); base == "AGENTS.md" && dir != "" && !strings.Contains(strings.TrimSuffix(dir, "/"), "/") {
			names = append(names, strings.TrimSuffix(dir, "/"))
		}
	}
	sort.Slice(names, func(i, j int) bool {
		if len(names[i]) != len(names[j]) {
			return len(names[i]) > len(names[j])
		}
		return names[i] < names[j]
	})
	return names
}

// sentenceEndPattern matches a `.`, `?` or `!`, with any closing marks after
// it (`)`, `"`, `'`, `”`, `’`, `*`, `_`), followed by spaces or tabs and the
// start of the next sentence: a capital letter, a backtick or one of names,
// with any opening marks before it (`*`, `_`, `(`, `"`, `'`, `“`, `‘`, `[`).
// The first submatch is that start, its opening marks included; the second
// is the name, which starts a sentence only as a whole word (see
// wholeWordEnd).
func sentenceEndPattern(names []string) *regexp.Regexp {
	quoted := make([]string, len(names))
	for i, n := range names {
		quoted[i] = regexp.QuoteMeta(n)
	}
	return regexp.MustCompile("[.?!][)\"'”’*_]*[ \t]+([*_(\"'“‘\\[]*(?:[A-Z`]|(" + strings.Join(quoted, "|") + ")))")
}

var (
	// abbreviationEnd is an abbreviation whose last dot ends the text before
	// it, which therefore ends no sentence.
	abbreviationEnd = regexp.MustCompile(`(?i)(?:^|[^\pL\pN])(?:e\.g|i\.e|etc|vs)\.$`)
	// listMarker is what opens a line before its first sentence: the
	// indentation and every list and quote marker after it, so "> 1. ",
	// ">1. " and "- 1. " open none.
	listMarker = regexp.MustCompile(`^\s*(?:>\s*|(?:[-*+]|[0-9]+[.)])\s+)*`)
	// quotePrefix is the indentation and quote markers that open a line.
	quotePrefix = regexp.MustCompile(`^\s*(?:>\s*)*`)
	// listItemStart is a line that starts a list item, in a quote too.
	listItemStart = regexp.MustCompile(`^\s*(?:>\s*)*(?:[-*+]|[0-9]+[.)])\s+`)
	// blankLine is a line with nothing but spaces and quote markers.
	blankLine = regexp.MustCompile(`^[\s>]*$`)
	// heading is an ATX heading line, in a quote too, a title rather than
	// prose, which the guard does not check.
	heading = regexp.MustCompile(`^ {0,3}(?:>\s*)*#{1,6}(?:\s|$)`)
	// tableRow is a row of a table: a line that starts with a pipe, after any
	// indentation and quote markers. A row cannot be split over lines, so the
	// guard does not check it.
	tableRow = regexp.MustCompile(`^\s*(?:>\s*)*\|`)
	// codeFence is a line that may open or close a fenced code block: a run
	// of three or more backticks or tildes, after any indentation, quote
	// markers and list marker, so a fence inside a list item or a quote
	// counts. The submatches are the run and the rest of the line.
	codeFence = regexp.MustCompile("^\\s*(?:>\\s*)*(?:(?:[-*+]|[0-9]+[.)])\\s+)?(`{3,}|~{3,})(.*)$")
)

// sentenceFinding is one line of a file that declares the rule and holds a
// second sentence. Next is the line from where that sentence starts.
type sentenceFinding struct {
	File string
	Line int
	Next string
}

func (f sentenceFinding) String() string {
	next := f.Next
	if r := []rune(next); len(r) > snippetRunes {
		next = string(r[:snippetRunes]) + "…"
	}
	return fmt.Sprintf("%s:%d: a second sentence starts at %q; this file declares %q, so give it a line of its own",
		f.File, f.Line, next, oneSentenceRule)
}

// checkOneSentencePerLine returns every place a line of a tracked file under
// root starts a second sentence, for each file that declares
// oneSentenceRule, in file and line order.
func checkOneSentencePerLine(root string) ([]sentenceFinding, error) {
	files, err := trackedFiles(root)
	if err != nil {
		return nil, err
	}
	sentenceEnd := sentenceEndPattern(lowercaseNames(files))
	var findings []sentenceFinding
	for _, f := range files {
		content, ok, err := readTrackedFile(root, f)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		lines := strings.Split(strings.ReplaceAll(string(content), "\r\n", "\n"), "\n")
		if declaresOneSentencePerLine(lines) {
			findings = append(findings, scanForSecondSentences(f, lines, sentenceEnd)...)
		}
	}
	return findings, nil
}

// declaresUnderTitle reports whether lines open with a title and the line under
// it starts with oneSentenceRule, as the files of the architecture pack do.
func declaresUnderTitle(lines []string) bool {
	return len(lines) > 1 && strings.HasPrefix(lines[0], "# ") && strings.HasPrefix(lines[1], oneSentenceRule)
}

func declaresOneSentencePerLine(lines []string) bool {
	for _, l := range lines {
		if strings.HasPrefix(l, oneSentenceRule) {
			return true
		}
	}
	return false
}

// scanForSecondSentences returns a finding for each sentence that starts
// after another on the same line of the prose (see proseLines).
func scanForSecondSentences(file string, lines []string, sentenceEnd *regexp.Regexp) []sentenceFinding {
	var findings []sentenceFinding
	for i, p := range proseLines(lines) {
		if !p.checked {
			continue
		}
		for _, start := range secondSentenceStarts(p.masked, sentenceEnd) {
			findings = append(findings, sentenceFinding{File: file, Line: i + 1, Next: lines[i][start:]})
		}
	}
	return findings
}

// proseLine is one line as the guard reads it: whether it is prose to check,
// and its text with the text of inline code masked (see maskInlineCode).
type proseLine struct {
	checked bool
	masked  string
}

// proseLines reads lines as the guard checks them. Fenced code blocks, fence
// lines, headings and table rows are not checked. A fenced block opened
// inside a quote ends when its quote does, even with no closing fence. Every
// other line is prose, grouped into paragraphs: a paragraph ends at a blank
// line, a fence, a heading, a table row, a line that starts a list item or a
// line that opens a deeper quote;
// a line with fewer quote markers continues the paragraph, as Markdown's lazy
// continuation of a quote does. Inline
// code is masked across the lines of one paragraph, so a code span may cross
// a line break, as in Markdown.
func proseLines(lines []string) []proseLine {
	out := make([]proseLine, len(lines))
	fence, fenceDepth := "", 0
	var paragraph []int
	flush := func() {
		if len(paragraph) == 0 {
			return
		}
		texts := make([]string, len(paragraph))
		for k, i := range paragraph {
			texts[k] = lines[i]
		}
		masked := strings.Split(maskInlineCode(strings.Join(texts, "\n")), "\n")
		for k, i := range paragraph {
			out[i] = proseLine{checked: true, masked: masked[k]}
		}
		paragraph = nil
	}
	for i, line := range lines {
		depth := quoteDepth(line)
		if fence != "" && depth < fenceDepth {
			fence = ""
		}
		if m := codeFence.FindStringSubmatch(line); m != nil {
			switch {
			case fence == "" && opensFence(m[1], m[2]):
				flush()
				fence, fenceDepth = m[1], depth
				continue
			case fence != "" && closesFence(fence, m[1], m[2]):
				fence = ""
				continue
			}
		}
		if fence != "" {
			continue
		}
		if heading.MatchString(line) || blankLine.MatchString(line) || tableRow.MatchString(line) {
			flush()
			continue
		}
		if len(paragraph) > 0 && (listItemStart.MatchString(line) || depth > quoteDepth(lines[paragraph[len(paragraph)-1]])) {
			flush()
		}
		paragraph = append(paragraph, i)
	}
	flush()
	return out
}

// quoteDepth is the number of quote markers that open line.
func quoteDepth(line string) int {
	return strings.Count(quotePrefix.FindString(line), ">")
}

// opensFence reports whether a fence line whose run is run and whose rest is
// rest opens a block. A backtick run followed by another backtick is inline
// code that starts the line, not a fence.
func opensFence(run, rest string) bool {
	return run[0] != '`' || !strings.Contains(rest, "`")
}

// closesFence reports whether a fence line whose run is run and whose rest is
// rest closes the block that open opened: a run of the same character, at
// least as long, with nothing but spaces after it.
func closesFence(open, run, rest string) bool {
	return run[0] == open[0] && len(run) >= len(open) && strings.TrimSpace(rest) == ""
}

// secondSentenceStarts returns the byte offset in prose, a line with its
// inline code masked, of each sentence that starts after another. A list or
// quote marker opens no sentence, and neither does an abbreviation.
func secondSentenceStarts(prose string, sentenceEnd *regexp.Regexp) []int {
	from := 0
	if m := listMarker.FindStringIndex(prose); m != nil {
		from = m[1]
	}
	var starts []int
	for _, m := range sentenceEnd.FindAllStringSubmatchIndex(prose[from:], -1) {
		end, start := from+m[0], from+m[2]
		if abbreviationEnd.MatchString(prose[from : end+1]) {
			continue
		}
		if m[4] >= 0 && !wholeWordEnd(prose, from+m[5]) {
			continue
		}
		starts = append(starts, start)
	}
	return starts
}

// wholeWordEnd reports whether a word that ends at offset i of s ends there:
// neither a letter, a digit, `_` nor `-` follows it. It reads the character
// without consuming it, so a sentence end right after a name still counts.
func wholeWordEnd(s string, i int) bool {
	if i >= len(s) {
		return true
	}
	r, _ := utf8.DecodeRuneInString(s[i:])
	return !unicode.IsLetter(r) && !unicode.IsDigit(r) && r != '_' && r != '-'
}

// maskInlineCode returns text with the text of each inline code span
// replaced by `x`, byte for byte and line breaks kept, so offsets and lines
// stay those of text. A span opens with a run of backticks and closes at the
// next run of the same length; a run that never closes is left as it is.
func maskInlineCode(text string) string {
	b := []byte(text)
	for i := 0; i < len(b); {
		if b[i] != '`' {
			i++
			continue
		}
		open := backtickRun(b, i)
		closeAt := -1
		for j := i + open; j < len(b); {
			if b[j] != '`' {
				j++
				continue
			}
			n := backtickRun(b, j)
			if n == open {
				closeAt = j
				break
			}
			j += n
		}
		if closeAt < 0 {
			i += open
			continue
		}
		for k := i + open; k < closeAt; k++ {
			if b[k] != '\n' {
				b[k] = 'x'
			}
		}
		i = closeAt + open
	}
	return string(b)
}

// backtickRun is the length of the run of backticks that starts at b[i].
func backtickRun(b []byte, i int) int {
	n := 0
	for i+n < len(b) && b[i+n] == '`' {
		n++
	}
	return n
}

// archPackDir is the folder of the architecture pack.
const archPackDir = "docs/arch/"

// archFilesWithoutTheRule returns each tracked Markdown file of the
// architecture pack, in its folders too, whose line under its title does not
// start with oneSentenceRule.
func archFilesWithoutTheRule(root string) ([]string, error) {
	files, err := trackedFiles(root)
	if err != nil {
		return nil, err
	}
	var missing []string
	for _, f := range files {
		if !strings.HasPrefix(f, archPackDir) || path.Ext(f) != ".md" {
			continue
		}
		content, ok, err := readTrackedFile(root, f)
		if err != nil {
			return nil, err
		}
		if ok && !declaresUnderTitle(strings.Split(strings.ReplaceAll(string(content), "\r\n", "\n"), "\n")) {
			missing = append(missing, f)
		}
	}
	return missing, nil
}
