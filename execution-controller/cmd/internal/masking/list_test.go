package masking

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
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

func TestAListMasksItsValuesAndEveryTokenTheFileHasHeld(t *testing.T) {
	file := filepath.Join(t.TempDir(), "token")
	list := NewList([]string{password}, []*regexp.Regexp{regexp.MustCompile(`tok-[0-9a-f]{6}`)}, file)
	text := password + ", tok-12ab3f, first-pod-token, second-pod-token"
	assert.Equal(t, "[MASKED], [MASKED], first-pod-token, second-pod-token", list.Refresh().Mask(text), "no file yet")

	writeToken(t, file, "first-pod-token")
	assert.Equal(t, "[MASKED], [MASKED], [MASKED], second-pod-token", list.Refresh().Mask(text))

	writeToken(t, file, "second-pod-token")
	assert.Equal(t, "[MASKED], [MASKED], [MASKED], [MASKED]", list.Refresh().Mask(text))

	require.NoError(t, os.Remove(file))
	assert.Equal(t, "[MASKED], [MASKED], [MASKED], [MASKED]", list.Refresh().Mask(text), "a token stays secret when its file is gone")
}

// The list holds the token the pod starts with from the moment it is made, so
// the token is masked also when Kubernetes replaces it before anything looks.
func TestAListHoldsTheTokenItWasMadeWith(t *testing.T) {
	file := filepath.Join(t.TempDir(), "token")
	writeToken(t, file, "first-pod-token")
	list := NewList(nil, nil, file)

	writeToken(t, file, "second-pod-token")

	assert.Equal(t, "held [MASKED], now [MASKED]", list.Refresh().Mask("held first-pod-token, now second-pod-token"))
}

// A long line that a command prints in parts is written in pieces. A token
// that comes into the file while the line is printed is masked whole wherever
// it stands in the line, also one longer than the piece the writer holds.
func TestAWriterMasksATokenThatIsNewInTheMiddleOfALine(t *testing.T) {
	const limit = 16
	token := "pod-token-" + strings.Repeat("0123456789", 5)
	for offset := range 2 * limit {
		file := filepath.Join(t.TempDir(), "token")
		var out bytes.Buffer
		w := NewWriter(&out, NewList(nil, nil, file), limit)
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

// A command prints on both streams at once while Kubernetes replaces the
// token: whatever a stream prints of the file, no token leaves unmasked.
func TestTwoWritersOfOneListLeakNoTokenWhileItChanges(t *testing.T) {
	file := filepath.Join(t.TempDir(), "token")
	writeToken(t, file, "pod-token-0000")
	list := NewList(nil, nil, file)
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
		list.Refresh()
	}
	ended := make(chan struct{})
	go func() { streams.Wait(); close(ended) }()
	select {
	case <-ended:
	case <-time.After(20 * time.Second):
		require.FailNow(t, "the two writers did not end")
	}
	for i := range outs {
		assert.Equal(t, strings.Repeat("it holds [MASKED]\n", 300), outs[i].String())
	}
}
