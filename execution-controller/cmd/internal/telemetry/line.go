package telemetry

const (
	// textLimit is how many bytes of a string in a line are kept, and lineLimit
	// how many of a line.
	textLimit = 64 << 10
	lineLimit = 1 << 20
)

// jsonLine is a line of JSON as far as it was read. It keeps only the start of a
// long text, a string of JSON such as the SQL of a query, which dbt writes twice
// into its line. So it stays JSON and takes little of the pod's memory. A line
// that is still too long loses its end, and is no JSON then.
type jsonLine struct {
	kept []byte
	// inText says that the reading is inside a text, and length how many bytes of
	// the text were read.
	inText bool
	length int
	// escape is how many bytes are missing of an escape, such as \n or \u00e9.
	escape int
	// cut says that the character which is read now is not kept.
	cut bool
}

// add reads the next part of the line.
func (l *jsonLine) add(part []byte) {
	for _, c := range part {
		if l.escape > 0 {
			// An escape is kept or cut as a whole. After \u come four digits.
			l.escape--
			if c == 'u' {
				l.escape = 4
			}
		} else {
			switch c {
			case '"':
				l.inText, l.length = !l.inText, 0
			case '\\':
				l.escape = 1
			}
			l.cut = l.length >= textLimit
		}
		if l.inText {
			l.length++
		}
		if !l.cut && len(l.kept) < lineLimit {
			l.kept = append(l.kept, c)
		}
	}
}
