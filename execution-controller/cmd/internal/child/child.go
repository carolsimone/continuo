// Package child runs the one command a program of continuo's own images
// starts in a Job container, as the container's first process: it passes the
// signals the program receives on to the command, and reads the command's exit
// status the way the container runtime reports it.
package child

import (
	"errors"
	"os"
	"os/exec"
	"os/signal"
	"sync"
	"syscall"
)

// FailedExit is the status of a command whose ending cannot be read.
const FailedExit = 1

// Relay passes the signals the program receives on to the command once it
// runs. Until then a signal ends the program at once with 128 plus the
// signal's number: as the container's first process, the program would
// otherwise ignore it.
type Relay struct {
	mu      sync.Mutex
	command *os.Process
}

// RelaySignals starts relaying the program's signals of the given kinds.
func RelaySignals(kinds ...os.Signal) *Relay {
	r := &Relay{}
	signals := make(chan os.Signal, len(kinds))
	signal.Notify(signals, kinds...)
	go func() {
		for s := range signals {
			r.mu.Lock()
			command := r.command
			r.mu.Unlock()
			if command == nil {
				os.Exit(128 + int(s.(syscall.Signal)))
			}
			_ = command.Signal(s)
		}
	}()
	return r
}

// Run starts cmd, relays signals to it from then on, waits for it and
// returns its exit status (Status), or the error that kept it from starting.
func (r *Relay) Run(cmd *exec.Cmd) (int, error) {
	r.mu.Lock()
	err := cmd.Start()
	if err == nil {
		r.command = cmd.Process
	}
	r.mu.Unlock()
	if err != nil {
		return 0, err
	}
	return Status(cmd.Wait(), cmd.ProcessState), nil
}

// Status is the exit status of a finished command, from its wait error and
// its process state: its own exit code, 128 plus the signal's number when a
// signal ended it, and FailedExit when neither can be read. A wait that
// stopped copying the command's output (exec.ErrWaitDelay) still reports the
// command's own ending.
func Status(err error, state *os.ProcessState) int {
	var exit *exec.ExitError
	switch {
	case errors.As(err, &exit):
		state = exit.ProcessState
	case err != nil && !errors.Is(err, exec.ErrWaitDelay):
		return FailedExit
	}
	if state == nil {
		return FailedExit
	}
	if status, ok := state.Sys().(syscall.WaitStatus); ok && status.Signaled() {
		return 128 + int(status.Signal())
	}
	return state.ExitCode()
}
