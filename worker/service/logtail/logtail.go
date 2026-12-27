// Package logtail tells whether a container's log that is opened again goes on
// from what was read of it. Kubernetes serves only a log's newest file, so
// once it rotated the log, a new read starts later than the first one did, and
// its bytes are not at the positions they seem to be.
package logtail

import (
	"bytes"
	"errors"
	"io"
)

// Bytes is how many of the last bytes read a Tail keeps at most, and how many
// a rotated log's newest file must hold to show that it was read to its end.
const Bytes = 4 << 10

// Tail keeps the last bytes read of a log, which are written to it.
type Tail struct{ kept []byte }

// Write keeps the last bytes of what was written so far; it never fails.
func (t *Tail) Write(p []byte) (int, error) {
	t.kept = append(t.kept, p[max(0, len(p)-Bytes):]...)
	if over := len(t.kept) - Bytes; over > 0 {
		t.kept = append(t.kept[:0], t.kept[over:]...)
	}
	return len(p), nil
}

// Standing is how a log opened again stands to what was read of it.
type Standing int

const (
	// GoesOn: the log starts as what was read does, and what it holds past
	// that is its next bytes.
	GoesOn Standing = iota
	// EndsTheSame: the log is shorter than what was read, holds at least
	// Bytes, and its last Bytes are the last ones read. Kubernetes rotated it,
	// and what was read goes to its end. A shorter log could read the same by
	// chance, as an empty line does, so it is Another.
	EndsTheSame
	// Another: the log is not the one that was read, or no longer shows it.
	Another
)

// Stands reads log, just opened, past the first read bytes, whose last ones t
// keeps, and returns how the log stands to them. Only a log that GoesOn can be
// read on. A read can end before its log does and then stands as a rotated log
// does, so only a second one that says the same is to be believed. An error is
// a read that failed, to try again on a log opened anew.
func (t *Tail) Stands(log io.Reader, read int64) (Standing, error) {
	var got Tail
	_, err := io.CopyN(&got, log, read)
	switch {
	case err == nil && bytes.Equal(got.kept, t.kept):
		return GoesOn, nil
	case errors.Is(err, io.EOF) && len(got.kept) == Bytes && bytes.Equal(got.kept, t.kept):
		return EndsTheSame, nil
	case err == nil || errors.Is(err, io.EOF):
		return Another, nil
	}
	return Another, err
}
