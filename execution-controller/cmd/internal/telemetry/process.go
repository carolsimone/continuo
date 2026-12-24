// Package telemetry is the telemetry process of mask: a second process of
// mask's own program, beside the node's command, that tells the worker when
// the node's runtime started and ended, and what CPU time and memory the
// container used. From the file the runtime writes, the log of dbt v1 or the
// spans of the Python runtime, it also tells when the node's code started and
// what queries it sent, without their SQL. It sends OpenTelemetry over HTTP to
// the worker's telemetry port, by the contract in pkg/nodetelemetry/spans.yaml.
// It is a process of its own, so whatever happens to it, the node's command runs
// on.
//
// mask starts it (Start), tells it when the node's command ended (Process.End)
// and waits for its last send (Process.Wait). Run is the process itself.
package telemetry

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"time"
)

// Command is the first argument with which mask is the telemetry process.
const Command = "node-telemetry"

// EndWait is how long mask runs on, at most, once the node's command ended.
// The telemetry process makes its last send in that time.
const EndWait = 2 * time.Second

// Process is the telemetry process as mask sees it. A nil Process is one mask
// was not asked for.
type Process struct {
	cmd *exec.Cmd
	// end is the process's standard input. It carries one text, the time the
	// node's command ended.
	end io.WriteCloser
	// notTaken is the process's standard output: a line for each time the worker
	// did not take the last send, which says why.
	notTaken bytes.Buffer
	// printed is the process's standard error, which says why it failed.
	printed head
	// ended gets how the process ended.
	ended chan ending
	// notStarted is why the process did not start.
	notStarted error
}

// ending is when a process ended, and the error it ended with, or nil.
type ending struct {
	at  time.Time
	err error
}

// Start starts the telemetry process, which sends to the telemetry port at
// url, for a container that mask was started in at started. The node's runtime
// writes its files into folder, and with an empty folder the process reads none.
// When it cannot start, the node's command runs all the same, and Wait says why.
func Start(url, folder string, started time.Time) *Process {
	p := &Process{ended: make(chan ending, 1)}
	if p.notStarted = p.start(url, folder, started); p.notStarted == nil {
		go func() {
			err := p.cmd.Wait()
			p.ended <- ending{at: time.Now(), err: err}
		}()
	}
	return p
}

func (p *Process) start(url, folder string, started time.Time) error {
	self, err := os.Executable()
	if err != nil {
		return err
	}
	p.cmd = exec.Command(self, Command, url, started.Format(time.RFC3339Nano), folder) //nolint:gosec // G204: this very program
	// The secrets and the settings in mask's environment are for the node.
	p.cmd.Env = []string{}
	p.cmd.Stdout, p.cmd.Stderr = &p.notTaken, &p.printed
	if p.end, err = p.cmd.StdinPipe(); err != nil {
		return err
	}
	return p.cmd.Start()
}

// End tells the process that the node's command ended at exited.
func (p *Process) End(exited time.Time) {
	if p == nil || p.notStarted != nil {
		return
	}
	// A process that ended early reads nothing any more. Wait tells how it ended.
	_, _ = io.WriteString(p.end, exited.Format(time.RFC3339Nano))
	_ = p.end.Close()
}

// Wait waits until the process has made its last send, and returns nil when
// the worker took it, or why it did not. At deadline it stops the process.
func (p *Process) Wait(deadline time.Time) error {
	if p == nil {
		return nil
	}
	if p.notStarted != nil {
		return fmt.Errorf("the telemetry process did not start: %w", p.notStarted)
	}
	kill := time.AfterFunc(time.Until(deadline), func() { _ = p.cmd.Process.Kill() })
	defer kill.Stop()
	ended := <-p.ended
	if ended.err == nil {
		return nil
	}
	if printed := strings.TrimSpace(p.printed.String()); printed != "" {
		return errors.New(printed)
	}
	// mask can wait for the command's output until the deadline before it asks
	// here, so only the time tells who ended the process.
	if !ended.at.After(deadline) {
		return fmt.Errorf("the telemetry process ended early: %w", ended.err)
	}
	lines := strings.Split(strings.TrimSpace(p.notTaken.String()), "\n")
	return errors.New(cmp.Or(lines[len(lines)-1], "the telemetry process did not end in time"))
}

// headLimit is how much a head keeps.
const headLimit = 1 << 10

// head keeps the first headLimit bytes written to it.
type head struct{ kept bytes.Buffer }

func (h *head) Write(p []byte) (int, error) {
	h.kept.Write(p[:min(len(p), headLimit-h.kept.Len())])
	return len(p), nil
}

func (h *head) String() string { return h.kept.String() }
