package main

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// podToken is a made-up pod token, in the three parts of a real one.
func podToken(n string) string {
	return "eyJhbGciOiJSUzI1NiJ9.eyJhdWQiOlsiY29udGludW8td29ya2VyIl19.c2lnbmF0dXJl-" + n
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
func TestATokenKubernetesRefreshedIsMaskedBesideTheOldOne(t *testing.T) {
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
func TestATokenReplacedBeforeTheCommandPrintedItIsMasked(t *testing.T) {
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
