package masking

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"regexp"
	"slices"
	"sync"
	"time"
)

// followEvery is how often Follow reads the pod token's file. Kubernetes leaves each
// token there for minutes at least.
const followEvery = time.Second

// List is what continuo's programs mask while a command runs: the values it
// is given, and every pod token it has read from the token's file. Kubernetes
// writes a new token into that file while the pod runs, and the command can
// read each one and print it. It is safe for concurrent use.
type List struct {
	// tokenFile is empty in a container with no pod token.
	tokenFile string
	patterns  []*regexp.Regexp

	mu     sync.Mutex
	values []string
	masker *Masker
}

// NewList returns the list of values and patterns, and of the pod token
// tokenFile holds now. Without that file there is no token to mask, now or
// later: only the main container of a task's Job has one, and Kubernetes
// writes it before any container starts. A file that is there but cannot be
// read is an error.
func NewList(values []string, patterns []*regexp.Regexp, tokenFile string) (*List, error) {
	l := &List{tokenFile: tokenFile, patterns: patterns, masker: New(nil, patterns)}
	l.Add(values...)
	switch _, err := l.Refresh(); {
	case errors.Is(err, fs.ErrNotExist):
		l.tokenFile = ""
	case err != nil:
		return nil, err
	}
	return l, nil
}

// Add makes l mask values too.
func (l *List) Add(values ...string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	known := len(l.values)
	for _, v := range values {
		if !slices.Contains(l.values, v) {
			l.values = append(l.values, v)
		}
	}
	if len(l.values) > known {
		l.masker = New(l.values, l.patterns)
	}
}

// Refresh reads the pod token's file and returns the masker of every value l
// holds by now. Whoever masks a text asks for it once the text has arrived:
// the token was in the file before the command could print it, so it is in the
// masker too. When the file cannot be read, the text can hold a token l does
// not know, and Refresh returns the error beside the masker.
func (l *List) Refresh() (*Masker, error) {
	var err error
	if l.tokenFile != "" {
		var token string
		if token, err = readToken(l.tokenFile); err == nil {
			l.Add(token)
		}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.masker, err
}

// readToken returns the pod token file holds now. Kubernetes replaces it by
// pointing a link at a new folder and removing the old one, so a read that had
// just followed the link to the old one finds no file. The second read follows
// it to the new one.
func readToken(file string) (string, error) {
	var token []byte
	var err error
	for range 2 {
		if token, err = os.ReadFile(file); err == nil { //nolint:gosec // G304: the file Kubernetes writes the token into
			return string(token), nil
		}
	}
	return "", fmt.Errorf("cannot read the pod token: %w", err)
}

// Follow refreshes l once a second, for ever. The command can read a token and
// use it only once Kubernetes has replaced it, so l learns each one while
// nobody asks for a masker too.
func (l *List) Follow() {
	if l.tokenFile == "" {
		return
	}
	for range time.Tick(followEvery) {
		// A read that fails is tried again a second later.
		_, _ = l.Refresh()
	}
}
