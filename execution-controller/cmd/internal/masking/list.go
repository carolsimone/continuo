package masking

import (
	"os"
	"regexp"
	"slices"
	"sync"
)

// Source gives the masker of what is secret at the moment it is asked. A
// Masker is its own source, since it never changes, and a List is the source
// of a list that grows.
type Source interface {
	Masker() *Masker
}

// Masker returns m.
func (m *Masker) Masker() *Masker { return m }

// List is what mask masks while its command runs: the values it is made with,
// and every value the file of the pod token has held since then. Kubernetes
// writes a new token into that file while the pod runs, and the command can
// read each one and print it. It is safe for concurrent use.
type List struct {
	tokenFile string
	patterns  []*regexp.Regexp

	mu     sync.Mutex
	values []string
	masker *Masker
}

// NewList returns the list of values and patterns, and of the pod token in
// tokenFile. Without that file there is no token to mask: only the main
// container of a task's Job has one.
func NewList(values []string, patterns []*regexp.Regexp, tokenFile string) *List {
	return &List{tokenFile: tokenFile, patterns: patterns, values: slices.Clone(values), masker: New(values, patterns)}
}

// Masker reads the pod token's file and returns the masker of every value l
// holds by now. Whoever masks a text asks for it once the text has arrived:
// the token was in the file before the command could print it, so it is in the
// masker too.
func (l *List) Masker() *Masker {
	l.mu.Lock()
	defer l.mu.Unlock()
	// A token this program cannot read is one its command cannot read either:
	// both run as the same user.
	raw, err := os.ReadFile(l.tokenFile)
	if token := string(raw); err == nil && !slices.Contains(l.values, token) {
		l.values = append(l.values, token)
		l.masker = New(l.values, l.patterns)
	}
	return l.masker
}
