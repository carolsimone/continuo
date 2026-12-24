package masking

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// writeToken puts token into file in one step, as Kubernetes does.
func writeToken(t *testing.T, file, token string) {
	t.Helper()
	require.NoError(t, os.WriteFile(file+".new", []byte(token), 0o600))
	require.NoError(t, os.Rename(file+".new", file))
}

// newTokenList is the list of values, of patterns and of the token file holds.
func newTokenList(t *testing.T, file string, values []string, patterns ...*regexp.Regexp) *List {
	t.Helper()
	list, err := NewList(values, patterns, file)
	require.NoError(t, err)
	return list
}

// masked is text masked with all list knows now.
func masked(t *testing.T, list *List, text string) string {
	t.Helper()
	m, err := list.Refresh()
	require.NoError(t, err)
	return m.Mask(text)
}

// waitForAll waits until every goroutine of group has ended.
func waitForAll(t *testing.T, group *sync.WaitGroup) {
	t.Helper()
	ended := make(chan struct{})
	go func() { group.Wait(); close(ended) }()
	select {
	case <-ended:
	case <-time.After(20 * time.Second):
		require.FailNow(t, "a goroutine of the test did not end")
	}
}

func TestAListMasksItsValuesAndEveryPodTokenTheFileHasHeld(t *testing.T) {
	file := filepath.Join(t.TempDir(), "token")
	writeToken(t, file, "first-pod-token")
	list := newTokenList(t, file, []string{password}, regexp.MustCompile(`tok-[0-9a-f]{6}`))
	text := password + ", tok-12ab3f, first-pod-token, second-pod-token"
	assert.Equal(t, "[MASKED], [MASKED], [MASKED], second-pod-token", masked(t, list, text))

	writeToken(t, file, "second-pod-token")
	assert.Equal(t, "[MASKED], [MASKED], [MASKED], [MASKED]", masked(t, list, text))
}

// The list holds the token the pod starts with from the moment it is made, so
// the token is masked also when Kubernetes replaces it before anything looks.
func TestAListHoldsThePodTokenItWasMadeWith(t *testing.T) {
	file := filepath.Join(t.TempDir(), "token")
	writeToken(t, file, "first-pod-token")
	list := newTokenList(t, file, nil)

	writeToken(t, file, "second-pod-token")

	assert.Equal(t, "held [MASKED], now [MASKED]", masked(t, list, "held first-pod-token, now second-pod-token"))
}

// Only the main container of a task's Job has a token's file. Any other one
// has none from its start, and nothing is missing there.
func TestAListOfAContainerWithoutAPodTokenMasksItsValues(t *testing.T) {
	list := newTokenList(t, filepath.Join(t.TempDir(), "token"), []string{password})

	assert.Equal(t, "it holds [MASKED]", masked(t, list, "it holds "+password))
}

// A token's file that is there but cannot be read can hold a token the list
// does not know, at the start and later.
func TestAListTellsThatItCannotReadThePodToken(t *testing.T) {
	folder := t.TempDir()
	_, err := NewList(nil, nil, folder)
	require.ErrorContains(t, err, "cannot read the pod token")

	file := filepath.Join(folder, "token")
	writeToken(t, file, "first-pod-token")
	list := newTokenList(t, file, nil)
	require.NoError(t, os.Remove(file))
	m, err := list.Refresh()
	require.ErrorContains(t, err, "cannot read the pod token")
	assert.Equal(t, "held [MASKED]", m.Mask("held first-pod-token"), "the tokens it knows stay secret")
}

// What arrives while the token cannot be read is written as [MASKED], line by
// line, a line that ends later too. The next text is masked as before.
func TestAWriterMasksWholeWhatArrivesWhileThePodTokenCannotBeRead(t *testing.T) {
	const limit = 32
	file := filepath.Join(t.TempDir(), "token")
	writeToken(t, file, "first-pod-token")
	var out bytes.Buffer
	w := NewWriter(&out, newTokenList(t, file, nil), limit)
	write := func(text string) string {
		out.Reset()
		_, err := w.Write([]byte(text))
		require.NoError(t, err)
		return out.String()
	}
	assert.Equal(t, "row 1\n", write("row 1\nrow "))
	require.NoError(t, w.PodTokenErr())

	require.NoError(t, os.Remove(file))
	assert.Equal(t, "[MASKED]\n\n[MASKED]\r\n", write("2 holds unknown-pod-token\n\nrow 3\r\n"))
	assert.Equal(t, "[MASKED]", write(strings.Repeat("x", 3*limit)), "a piece of a long line")
	require.ErrorContains(t, w.PodTokenErr(), "cannot read the pod token")

	writeToken(t, file, "third-pod-token")
	assert.Equal(t, "[MASKED] the rest\nrow 5 holds [MASKED]\n", write(" the rest\nrow 5 holds third-pod-token\n"))
	require.ErrorContains(t, w.PodTokenErr(), "cannot read the pod token", "the log still holds the lines it hid")

	assert.Empty(t, write("the end holds "))
	require.NoError(t, os.Remove(file))
	assert.Empty(t, write("nothing"))
	require.NoError(t, w.Flush())
	assert.Equal(t, "[MASKED]", out.String())
}

// Line breaks alone hold no token: the writer leaves them as they are and has
// nothing to explain.
func TestAWriterMasksNoEmptyLineWhileThePodTokenCannotBeRead(t *testing.T) {
	file := filepath.Join(t.TempDir(), "token")
	writeToken(t, file, "first-pod-token")
	var out bytes.Buffer
	w := NewWriter(&out, newTokenList(t, file, nil), LineLimit)

	require.NoError(t, os.Remove(file))
	_, err := w.Write([]byte("\n\r\n\r"))
	require.NoError(t, err)
	writeToken(t, file, "first-pod-token")
	_, err = w.Write([]byte("row 1\n"))
	require.NoError(t, err)

	assert.Equal(t, "\n\r\n\rrow 1\n", out.String())
	assert.NoError(t, w.PodTokenErr())
}

// A long line is written in pieces while the token cannot be read too. The
// token the command reads meanwhile can be longer than every value the list
// knows, and its end can arrive once the list knows it.
func TestAWriterLeaksNoPartOfALongerPodTokenItCouldNotRead(t *testing.T) {
	const limit = 1024
	token := "pod-token-" + strings.Repeat("0123456789", 30)
	for arrived := range len(token) {
		file := filepath.Join(t.TempDir(), "token")
		writeToken(t, file, "first-pod-token")
		var out bytes.Buffer
		w := NewWriter(&out, newTokenList(t, file, nil), limit)
		require.NoError(t, os.Remove(file))
		_, err := w.Write([]byte(strings.Repeat("x", 2*limit) + token[:arrived]))
		require.NoError(t, err)

		writeToken(t, file, token)
		_, err = w.Write([]byte(token[arrived:] + " the rest\n"))
		require.NoError(t, err)

		require.Equal(t, "[MASKED][MASKED] the rest\n", out.String(), "%d characters of the token arrived before", arrived)
	}
}

// A long line that a command prints in parts is written in pieces. A token
// that comes into the file while the line is printed is masked whole wherever
// it stands in the line, also one longer than the piece the writer holds.
func TestAWriterMasksAPodTokenThatIsNewInTheMiddleOfALine(t *testing.T) {
	const limit = 16
	token := "pod-token-" + strings.Repeat("0123456789", 5)
	for offset := range 2 * limit {
		file := filepath.Join(t.TempDir(), "token")
		writeToken(t, file, "first-pod-token")
		var out bytes.Buffer
		w := NewWriter(&out, newTokenList(t, file, nil), limit)
		_, err := w.Write([]byte(strings.Repeat("x", offset)))
		require.NoError(t, err)

		writeToken(t, file, token)
		for part := token + strings.Repeat("y", 3*limit) + "\n"; part != ""; {
			n := min(7, len(part))
			_, err := w.Write([]byte(part[:n]))
			require.NoError(t, err)
			part = part[n:]
		}

		require.Equal(t, strings.Repeat("x", offset)+"[MASKED]"+strings.Repeat("y", 3*limit)+"\n", out.String(), "the token at offset %d", offset)
	}
}

// Kubernetes writes a token into a new folder, points the link ..data at it and
// removes the folder before. A read that had just followed the link to that one
// finds no file, though the volume holds a token all the time.
func TestAListFindsThePodTokenWhileKubernetesReplacesItsFolder(t *testing.T) {
	volume := t.TempDir()
	file, data := filepath.Join(volume, "token"), filepath.Join(volume, "..data")
	// The link goes a long way to the token, so a read is still on its way when
	// the folder goes.
	require.NoError(t, os.Symlink("..data/"+strings.Repeat("./", 400)+"token", file))
	folder := func(n int) string { return filepath.Join(volume, fmt.Sprintf("..folder-%d", n)) }
	replace := func(n int) {
		require.NoError(t, os.Mkdir(folder(n), 0o750))
		require.NoError(t, os.WriteFile(filepath.Join(folder(n), "token"), []byte("the-pod-token"), 0o600))
		require.NoError(t, os.Symlink(filepath.Base(folder(n)), data+"_tmp"))
		require.NoError(t, os.Rename(data+"_tmp", data))
		require.NoError(t, os.RemoveAll(folder(n-1)))
	}
	replace(0)

	var rounds [4]atomic.Int64
	var missed atomic.Int64
	var ended atomic.Bool
	var readers sync.WaitGroup
	for i := range rounds {
		readers.Go(func() {
			for !ended.Load() {
				list, err := NewList(nil, nil, file)
				if err == nil {
					var m *Masker
					if m, err = list.Refresh(); err == nil && m.Mask("the-pod-token") != Replacement {
						err = errors.New("the list has no token")
					}
				}
				if err != nil {
					missed.Add(1)
				}
				rounds[i].Add(1)
				runtime.Gosched()
			}
		})
	}
	defer ended.Store(true)
	limit := time.Now().Add(20 * time.Second)
	for n := range 300 {
		replace(n + 1)
		// Kubernetes leaves a token there for minutes, so no reader meets two
		// replacements in one round.
		for i := range rounds {
			for before := rounds[i].Load(); rounds[i].Load() < before+2; runtime.Gosched() {
				require.True(t, time.Now().Before(limit), "reader %d did not go on", i)
			}
		}
	}
	ended.Store(true)
	waitForAll(t, &readers)
	assert.Zero(t, missed.Load(), "rounds in which a list did not find the token")
}

// A command prints on both streams at once while Kubernetes replaces the
// token: whatever a stream prints of the file, no token leaves unmasked.
func TestTwoWritersOfOneListLeakNoPodTokenWhileItChanges(t *testing.T) {
	file := filepath.Join(t.TempDir(), "token")
	writeToken(t, file, "pod-token-0000")
	list := newTokenList(t, file, nil)
	var outs [2]bytes.Buffer
	var streams sync.WaitGroup
	for i := range outs {
		w := NewWriter(&outs[i], list, LineLimit)
		streams.Go(func() {
			for range 300 {
				held, err := os.ReadFile(file) //nolint:gosec // G304: the test's own file
				if !assert.NoError(t, err) {
					return
				}
				_, err = fmt.Fprintf(w, "it holds %s\n", held)
				assert.NoError(t, err)
			}
		})
	}
	for n := range 100 {
		writeToken(t, file, fmt.Sprintf("pod-token-%04d", n))
		// mask looks at the file far more often than Kubernetes replaces it.
		_, err := list.Refresh()
		require.NoError(t, err)
	}
	waitForAll(t, &streams)
	for i := range outs {
		assert.Equal(t, strings.Repeat("it holds [MASKED]\n", 300), outs[i].String())
	}
}
