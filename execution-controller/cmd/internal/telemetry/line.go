package telemetry

const (
	// textLimit is how much of a text in a line is kept, and lineLimit how much of
	// a line.
	textLimit = 64 << 10
	lineLimit = 1 << 20
)

// line is a line of JSON as far as it was read. It keeps only the start of a long
// text, such as the SQL of a query, which dbt writes twice into its line. So it
// stays JSON and takes little of the pod's memory. A line that is still too long
// loses its end, and is no JSON then.
type line struct {
	kept []byte
	// inText says that the reading is inside a text, and length how much of the
	// text was read.
	inText bool
	length int
	// escape is how many bytes are missing of an escape, such as \n or \u00e9.
	escape int
	// cut says that the character which is read now is not kept.
	cut bool
}

// add reads the next part of the line.
func (l *line) add(part []byte) {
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
