package testcontainer

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
)

// errPortTaken is Docker's answer when another program listens on the host port
// it gave a container (Docker 28).
var errPortTaken = errors.New("start container: container start: Error response from daemon: failed to set up container networking: " +
	"driver failed programming external connectivity on endpoint cool_chebyshev (47e4789e4400): " +
	"failed to listen on TCP socket: address already in use")

// fakeContainer is a container that only remembers whether it was removed.
type fakeContainer struct {
	testcontainers.Container
	removed bool
}

func (c *fakeContainer) Terminate(context.Context, ...testcontainers.TerminateOption) error {
	c.removed = true
	return nil
}

// fakeDocker starts containers in memory: the start of each fails with the next
// of errs, and succeeds once they are used up. It reads the files of each
// request, as testcontainers does to copy them into the container.
// TestStart_StartsAgainWhenAProgramOfTheHostTookThePort checks the same against
// the real Docker: the removal, the next container and its files.
type fakeDocker struct {
	errs       []error
	containers []*fakeContainer
	copied     []string
}

func (d *fakeDocker) start(_ context.Context, req testcontainers.GenericContainerRequest) (testcontainers.Container, error) {
	c := &fakeContainer{}
	d.containers = append(d.containers, c)
	for _, f := range req.Files {
		content, err := io.ReadAll(f.Reader)
		if err != nil {
			return c, err
		}
		d.copied = append(d.copied, string(content))
	}
	if n := len(d.containers); n <= len(d.errs) {
		return c, d.errs[n-1]
	}
	return c, nil
}

// removed says of each container that was created whether it was removed.
func (d *fakeDocker) removed() []bool {
	var out []bool
	for _, c := range d.containers {
		out = append(out, c.removed)
	}
	return out
}

// A container whose port another program took is removed and started again,
// with the same files.
func TestStart_StartsAgainWhenAnotherProgramTookThePort(t *testing.T) {
	docker := &fakeDocker{errs: []error{errPortTaken, errPortTaken}}
	req := testcontainers.ContainerRequest{Files: []testcontainers.ContainerFile{{Reader: strings.NewReader("the key"), ContainerFilePath: "/key"}}}

	c, err := start(context.Background(), req, docker.start)

	require.NoError(t, err)
	assert.Equal(t, []bool{true, true, false}, docker.removed())
	assert.Same(t, docker.containers[2], c)
	assert.Equal(t, []string{"the key", "the key", "the key"}, docker.copied)
}

// A start that keeps failing ends with Docker's own error and the last
// container, which the caller removes.
func TestStart_EndsWithDockersErrorWhenEveryPortIsTaken(t *testing.T) {
	docker := &fakeDocker{}
	for range 50 {
		docker.errs = append(docker.errs, errPortTaken)
	}

	c, err := start(context.Background(), testcontainers.ContainerRequest{}, docker.start)

	require.ErrorIs(t, err, errPortTaken)
	assert.Equal(t, []bool{true, true, true, true, false}, docker.removed())
	assert.Same(t, docker.containers[4], c)
}

// Any other error is the answer of the first try, though it names an address in
// use, as a program inside the container can.
func TestStart_ReturnsAnyOtherErrorAtOnce(t *testing.T) {
	other := errors.New("start container: wait until ready: container exited with code 1: bind: address already in use")
	docker := &fakeDocker{errs: []error{other}}

	c, err := start(context.Background(), testcontainers.ContainerRequest{}, docker.start)

	require.ErrorIs(t, err, other)
	assert.Equal(t, []bool{false}, docker.removed())
	assert.Same(t, docker.containers[0], c)
}
