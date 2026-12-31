package main

import (
	"regexp"
	"strings"
)

// jinjaTag is one {% ... %} tag of a Jinja text: its first word (snapshot,
// endsnapshot), the name after it, if any, and where it starts and ends.
type jinjaTag struct {
	word, name string
	start, end int
}

var (
	tagWords = regexp.MustCompile(`^[-+]?\s*([A-Za-z_]\w*)(?:\s+([A-Za-z_]\w*))?`)
	rawEnd   = regexp.MustCompile(`\{%[-+]?\s*endraw\s*[-+]?%\}`)
)

// jinjaTags are the tags of text, as dbt finds them: a tag inside a comment, a
// raw block or a string of an expression or of another tag is no tag.
func jinjaTags(text string) []jinjaTag {
	var tags []jinjaTag
	for pos := 0; ; {
		open := strings.IndexByte(text[pos:], '{')
		if open < 0 || pos+open+1 >= len(text) {
			return tags
		}
		start := pos + open
		switch text[start+1] {
		case '#':
			pos = after(text, start+2, "#}")
		case '{':
			pos = endOfCode(text, start+2, "}}")
		case '%':
			pos = endOfCode(text, start+2, "%}")
			words := tagWords.FindStringSubmatch(text[start+2 : pos])
			if words == nil {
				continue
			}
			tags = append(tags, jinjaTag{word: words[1], name: words[2], start: start, end: pos})
			if words[1] == "raw" {
				loc := rawEnd.FindStringIndex(text[pos:])
				if loc == nil {
					return tags
				}
				pos += loc[1]
			}
		default:
			pos = start + 1
		}
	}
}

// after is the position after the first end in text from pos on, or the end of
// text when there is none.
func after(text string, pos int, end string) int {
	i := strings.Index(text[pos:], end)
	if i < 0 {
		return len(text)
	}
	return pos + i + len(end)
}

// endOfCode is after for the code of an expression or a tag, where a string
// may hold end.
func endOfCode(text string, pos int, end string) int {
	for pos < len(text) {
		switch c := text[pos]; {
		case strings.HasPrefix(text[pos:], end):
			return pos + len(end)
		case c == '\'' || c == '"':
			for pos++; pos < len(text) && text[pos] != c; pos++ {
				if text[pos] == '\\' {
					pos++
				}
			}
			pos++
		default:
			pos++
		}
	}
	return len(text)
}

// snapshotBlock is where the text of the snapshot name starts and ends in the
// text of a dbt file: between its {% snapshot name %} tag and the next
// {% endsnapshot %}. ok is false when the file holds no such snapshot.
func snapshotBlock(text, name string) (from, to int, ok bool) {
	open := false
	for _, tag := range jinjaTags(text) {
		switch {
		case !open && tag.word == "snapshot" && tag.name == name:
			from, open = tag.end, true
		case open && tag.word == "endsnapshot":
			return from, tag.start, true
		}
	}
	return 0, 0, false
}
