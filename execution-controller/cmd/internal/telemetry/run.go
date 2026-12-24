package telemetry

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

const (
	// pace is the time from the start of one send to the start of the next.
	pace = time.Second
	// requestWait is how long one request waits for its answer. The two
	// requests of a send fit into one pace.
	requestWait = pace / 2
	// connectWait is how long a connection may take to open. It goes on opening
	// when the request it is for is given up, so without a limit they would pile
	// up for minutes at a port that answers nothing.
	connectWait = time.Second
	// repeatPause is the pause before the last send is made again.
	repeatPause = 100 * time.Millisecond
	// lastWords is the part of EndWait in which the process says why the last
	// send was not taken, and ends.
	lastWords = 100 * time.Millisecond
)

// errNoAnswer is why a request failed that the worker did not answer in time.
var errNoAnswer = errors.New("no answer in time")

// Run is the telemetry process: args are mask's arguments after Command,
// tokenFile holds the pod token, and cgroupRoot the container's counters. It
// sends once a second until mask tells it on its standard input that the
// node's command ended, and then makes the last send, again and again until
// the worker took it or the time is up. It returns why the worker did not
// take the last send.
func Run(args []string, tokenFile, cgroupRoot string) error {
	// A signal to every process of the container, or a Ctrl-C, is for the
	// node's command. Only mask ends this process.
	signal.Ignore(syscall.SIGTERM, syscall.SIGINT, syscall.SIGHUP, syscall.SIGQUIT)
	if len(args) != 2 {
		return fmt.Errorf("%s takes the address of the telemetry port and the time mask started, not %q", Command, args)
	}
	started, err := time.Parse(time.RFC3339Nano, args[1])
	if err != nil {
		return err
	}
	s := newSender(args[0], started, tokenFile, cgroupRoot)

	running, end := context.WithCancel(context.Background())
	var exited time.Time
	var told error
	go func() {
		defer end()
		exited, told = readEnd(os.Stdin)
	}()
	for running.Err() == nil {
		next := time.NewTimer(pace)
		// The next send has the numbers of this one too, so nothing is lost
		// when the worker did not take it.
		_ = s.send(running, time.Time{})
		select {
		case <-next.C:
		case <-running.Done():
		}
	}
	if told != nil {
		return told
	}

	left, cancel := context.WithTimeoutCause(context.Background(), EndWait-lastWords, errNoAnswer)
	defer cancel()
	for {
		err := s.send(left, exited)
		if err == nil {
			return nil
		}
		select {
		case <-left.Done():
			return err
		case <-time.After(repeatPause):
		}
	}
}

// readEnd waits until mask writes the time the node's command ended to in.
// When mask is gone, in ends without a time.
func readEnd(in io.Reader) (time.Time, error) {
	text, err := io.ReadAll(in)
	if err != nil {
		return time.Time{}, err
	}
	if len(text) == 0 {
		return time.Time{}, errors.New("mask ended before the node's command")
	}
	return time.Parse(time.RFC3339Nano, strings.TrimSpace(string(text)))
}
