// Package testcontainer starts the containers integration tests run a
// dependency of their own in.
package testcontainer

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/testcontainers/testcontainers-go"
)

// maxTries is how many containers Start creates at most.
const maxTries = 5

// starter starts a container, as testcontainers.GenericContainer does.
type starter func(context.Context, testcontainers.GenericContainerRequest) (testcontainers.Container, error)

// Start creates the container of req, starts it and waits until it is ready.
//
// Docker chooses a free port of the host for each port the container
// publishes, and listens on it a moment later. A program that takes the port in
// between, such as another test that listens on any free port, keeps the
// container from starting. Start then removes the container and creates
// another one, for which Docker chooses another port, up to maxTries in all.
// Any other error is returned at once.
//
// Like testcontainers.GenericContainer, Start can return a container together
// with an error, so register its teardown before you check the error
// (TestTestcontainerStartsRegisterTheirTeardownFirst in pkg/streams).
func Start(ctx context.Context, req testcontainers.ContainerRequest) (testcontainers.Container, error) {
	return start(ctx, req, testcontainers.GenericContainer)
}

func start(ctx context.Context, req testcontainers.ContainerRequest, run starter) (testcontainers.Container, error) {
	contents := make([][]byte, len(req.Files))
	for i, f := range req.Files {
		if f.Reader == nil {
			continue
		}
		var err error
		if contents[i], err = io.ReadAll(f.Reader); err != nil {
			return nil, fmt.Errorf("read the content of %s: %w", f.ContainerFilePath, err)
		}
	}
	for try := 1; ; try++ {
		// Each container reads its files' readers to the end.
		req.Files = slices.Clone(req.Files)
		for i := range req.Files {
			if req.Files[i].Reader != nil {
				req.Files[i].Reader = bytes.NewReader(contents[i])
			}
		}
		c, err := run(ctx, testcontainers.GenericContainerRequest{ContainerRequest: req, Started: true})
		if !portTaken(err) || try == maxTries {
			return c, err
		}
		if removeErr := testcontainers.TerminateContainer(c, testcontainers.StopTimeout(0)); removeErr != nil {
			return c, errors.Join(err, removeErr)
		}
	}
}

// portTaken reports whether err is Docker's answer that another program
// listens on the host port it chose for a container. Docker names this error by
// its text alone.
func portTaken(err error) bool {
	return err != nil && strings.Contains(err.Error(), "driver failed programming external connectivity") &&
		strings.Contains(err.Error(), "address already in use")
}
