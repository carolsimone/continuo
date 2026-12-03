package main

import (
	"errors"
	"os"
	"os/exec"
	"os/signal"
	"sync"
	"syscall"
)

// signalRelay passes the SIGTERM and SIGINT the program receives on to the
// command once it runs. Until then a signal ends the program at once with 128
// plus the signal's number: as the container's first process, the program
// would otherwise ignore it.
type signalRelay struct {
	mu      sync.Mutex
	command *os.Process
}

// relaySignals starts relaying the program's SIGTERM and SIGINT.
func relaySignals() *signalRelay {
	r := &signalRelay{}
	signals := make(chan os.Signal, 2)
	signal.Notify(signals, syscall.SIGTERM, syscall.SIGINT)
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

// run runs command in dir with env and returns its exit status: 128 plus the
// signal's number when a signal ended it, and notStartedExit when it cannot be
// started.
func (r *signalRelay) run(command []string, dir string, env []string) int {
	cmd := exec.Command(command[0], command[1:]...) //nolint:gosec // G204: the team's own command, as execution-controller gives it
	cmd.Dir = dir
	cmd.Env = env
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, os.Stdout, os.Stderr
	r.mu.Lock()
	err := cmd.Start()
	if err == nil {
		r.command = cmd.Process
	}
	r.mu.Unlock()
	if err != nil {
		logger.Error("cannot run the command", "command", command[0], "error", err)
		return notStartedExit
	}
	return exitStatus(cmd.Wait())
}

// exitStatus is the exit status a finished command's wait error shows.
func exitStatus(err error) int {
	if err == nil {
		return 0
	}
	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		return failedExit
	}
	if status, ok := exit.Sys().(syscall.WaitStatus); ok && status.Signaled() {
		return 128 + int(status.Signal())
	}
	return exit.ExitCode()
}
