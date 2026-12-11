package workergrpc

import (
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
)

// clipTo keeps a string that fits whole, and cuts a longer one at the last
// character that starts within the bytes it may keep, never inside one.
func TestClipToCutsAtACharacter(t *testing.T) {
	for _, c := range []struct {
		name, s string
		n       int
		want    string
	}{
		{"empty", "", 4, ""},
		{"fits", "abcd", 4, "abcd"},
		{"at a character", "abcdef", 4, "abcd..."},
		{"inside a character", "ab€cd", 3, "ab..."},
		{"after a character", "ab€cd", 5, "ab€..."},
		{"only continuation bytes", "\x82\x82\x82\x82", 2, "..."},
	} {
		t.Run(c.name, func(t *testing.T) {
			got := clipTo(c.s, c.n)
			assert.Equal(t, c.want, got)
		})
	}
}

// A refusal is at most refusalBytes, then "...", of valid UTF-8, whatever
// it quotes.
func TestARefusalFitsAndIsValidUTF8(t *testing.T) {
	got := refusal("names no file " + strings.Repeat("€", refusalBytes))
	assert.True(t, utf8.ValidString(got))
	assert.LessOrEqual(t, len(got), refusalBytes+len("..."))
	assert.True(t, utf8.ValidString(refusal("bad \xff byte")))
}
