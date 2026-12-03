package main

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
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
	path, err := commandPath(command[0], dir, env)
	if err != nil {
		logger.Error("cannot run the command", "command", command[0], "error", err)
		return notStartedExit
	}
	cmd := &exec.Cmd{Path: path, Args: command, Dir: dir, Env: env, Stdin: os.Stdin, Stdout: os.Stdout, Stderr: os.Stderr}
	r.mu.Lock()
	err = cmd.Start()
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

// defaultPath is the PATH a command is found in when env sets none.
const defaultPath = "/bin:/usr/bin"

// commandPath is the file the command name runs when started in dir with env:
// a name with a slash is that file, read from dir when relative; any other
// name is the first executable file of that name in a folder of env's PATH
// (defaultPath when env sets none), where a relative folder, an empty one
// included, is read from dir.
func commandPath(name, dir string, env []string) (string, error) {
	if strings.Contains(name, "/") {
		if filepath.IsAbs(name) {
			return name, nil
		}
		return filepath.Join(dir, name), nil
	}
	folders := defaultPath
	if value, ok := lastValue(env, "PATH"); ok {
		folders = value
	}
	for _, folder := range strings.Split(folders, string(os.PathListSeparator)) {
		candidate := filepath.Join(folder, name)
		if !filepath.IsAbs(candidate) {
			candidate = filepath.Join(dir, candidate)
		}
		if isExecutableFile(candidate) {
			return candidate, nil
		}
	}
	return "", fmt.Errorf("%w: %s is in no folder of PATH", exec.ErrNotFound, name)
}

// lastValue is the value env gives key, the last when it gives several.
func lastValue(env []string, key string) (string, bool) {
	for i := len(env) - 1; i >= 0; i-- {
		if value, ok := strings.CutPrefix(env[i], key+"="); ok {
			return value, true
		}
	}
	return "", false
}

// isExecutableFile reports whether p is a file, not a folder, the program may
// run.
func isExecutableFile(p string) bool {
	info, err := os.Stat(p)
	return err == nil && !info.IsDir() && syscall.Access(p, accessExecute) == nil
}

// accessExecute is access(2)'s X_OK: whether the caller may run a file.
const accessExecute = 0x1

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
