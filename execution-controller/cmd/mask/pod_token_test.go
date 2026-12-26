package main

import (
	"encoding/base64"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// podToken is a made-up pod token, in the three parts of a real one.
func podToken(n string) string {
	part := func(text string) string { return base64.RawURLEncoding.EncodeToString([]byte(text)) }
	return part(`{"alg":"RS256"}`) + "." + part(`{"aud":["continuo-worker"]}`) + "." + part("signature "+n)
}

// The node's own code can read the pod token. A node that prints it writes
// [MASKED] into its log.
func TestThePodTokenTheCommandPrintsIsMaskedOnStdoutAndOnStderr(t *testing.T) {
	t.Parallel()
	p := newPod(t)
	p.writeToken(podToken("one"))

	r := p.start(`echo "out $(cat pod-token/token)"; echo "err $(cat pod-token/token)" >&2`)

	assert.Equal(t, 0, r.wait())
	assert.Equal(t, "out [MASKED]\n", r.stdout.String())
	assert.Equal(t, "err [MASKED]\n", r.stderr.String())
}

// Kubernetes writes a new token while the pod runs. The new one is masked from
// the first line that holds it, and the old one, which the command may still
// hold, stays masked.
func TestAPodTokenKubernetesRefreshedIsMaskedBesideTheOldOne(t *testing.T) {
	t.Parallel()
	p := newPod(t)
	p.writeToken(podToken("one"))
	r := p.start(`old=$(cat pod-token/token); echo "first $old"; touch printed; ` + untilFile("refreshed") + `
		new=$(cat pod-token/token); echo "now $new, before $old"; echo "now $new, before $old" >&2`)

	r.waitForFile("printed")
	p.writeToken(podToken("two"))
	p.touch("refreshed")

	assert.Equal(t, 0, r.wait())
	assert.Equal(t, "first [MASKED]\nnow [MASKED], before [MASKED]\n", r.stdout.String())
	assert.Equal(t, "now [MASKED], before [MASKED]\n", r.stderr.String())
}

// A command can read a token and print it only much later, once Kubernetes
// wrote the next one and nothing holds the one it read. mask looks at the file
// while the command prints nothing, so it knows that token too.
func TestAPodTokenReplacedBeforeTheCommandPrintedItIsMasked(t *testing.T) {
	t.Parallel()
	p := newPod(t)
	p.writeToken(podToken("one"))
	r := p.start("touch running; " + untilFile("refreshed") + `; held=$(cat pod-token/token); touch read; ` + untilFile("replaced") + `; echo "late $held"`)

	r.waitForFile("running")
	p.writeToken(podToken("two"))
	p.touch("refreshed")
	r.waitForFile("read")
	// Kubernetes leaves a token in the file for minutes at least.
	time.Sleep(3 * time.Second)
	p.writeToken(podToken("three"))
	p.touch("replaced")

	assert.Equal(t, 0, r.wait())
	assert.Equal(t, "late [MASKED]\n", r.stdout.String())
}

// While mask cannot read the token's file, the command can hold a token mask
// does not know. Nothing it prints then leaves the pod, and mask says why.
func TestWhatIsPrintedWhileThePodTokenCannotBeReadIsMaskedWhole(t *testing.T) {
	t.Parallel()
	for name, to := range map[string]string{"on stdout": "", "on stderr": " >&2"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			p := newPod(t)
			p.writeToken(podToken("one"))
			r := p.start("touch running; "+untilFile("gone")+`; printf "it holds $UNKNOWN\nand $UNKNOWN"`+to+"; exit 3", "UNKNOWN="+podToken("two"))

			r.waitForFile("running")
			require.NoError(t, os.Remove(filepath.Join(p.dir, podTokenForTest)))
			p.touch("gone")

			assert.Equal(t, 3, r.wait())
			printed := lines(r.stdout.String() + "\n" + r.stderr.String())
			if to != "" {
				assert.Empty(t, r.stdout.String())
				printed = lines(r.stderr.String())
			}
			require.Len(t, printed, 3, "%q", printed)
			assert.Equal(t, []string{"[MASKED]", "[MASKED]"}, printed[:2])
			assert.Contains(t, printed[2], "cannot read the pod token")
		})
	}
}

// A token that is there but cannot be read keeps the command from starting, as
// a Secret does.
func TestAPodTokenThatCannotBeReadKeepsTheCommandFromStarting(t *testing.T) {
	t.Parallel()
	p := newPod(t)
	// A folder where the file should be cannot be read as one.
	require.NoError(t, os.MkdirAll(filepath.Join(p.dir, podTokenForTest), 0o750))

	r := p.start("echo started")

	assert.Equal(t, 1, r.wait())
	assert.Empty(t, r.stdout.String())
	assert.Contains(t, r.stderr.String(), "mask starts no command")
	assert.Contains(t, r.stderr.String(), "cannot read the pod token")
}
