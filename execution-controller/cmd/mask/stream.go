package main

import (
	"io"
	"os"
	"time"

	"github.com/carolsimone/continuo/execution-controller/cmd/internal/masking"
)

// stream is one output of the command on its way out of the container: the
// command writes to a pipe, and mask writes what it reads there, masked, to
// its own output. The command gets the pipe itself, so mask sees the command
// end at once, also when a process the command started still holds its output.
type stream struct {
	// command is the end of the pipe the command writes to, and ours the end
	// mask reads.
	command, ours *os.File
	masked        *masking.Writer
	out           *lineWriter
	// copied gets the error that ended the copying, or nil at the output's end.
	copied chan error
}

// newStream returns the stream that writes to out, masked by list.
func newStream(out io.Writer, list *masking.List) (*stream, error) {
	ours, command, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	s := &stream{command: command, ours: ours, out: &lineWriter{out: out}, copied: make(chan error, 1)}
	s.masked = masking.NewWriter(s.out, list, masking.LineLimit)
	go func() {
		_, err := io.Copy(s.masked, ours)
		// When mask cannot write the output, the command's next write fails
		// too, rather than waiting for a reader for ever.
		_ = ours.Close()
		s.copied <- err
	}()
	return s, nil
}

// finish waits, once the command ended, until every process that holds the
// output has closed it, at most until deadline, and writes what is left.
func (s *stream) finish(deadline time.Time) error {
	_ = s.command.Close()
	_ = s.ours.SetReadDeadline(deadline)
	if err := <-s.copied; err != nil && !os.IsTimeout(err) {
		return err
	}
	return s.masked.Flush()
}

// lineWriter writes to out and knows whether the last line is whole there.
type lineWriter struct {
	out io.Writer
	cut bool
}

func (w *lineWriter) Write(p []byte) (int, error) {
	n, err := w.out.Write(p)
	if n > 0 {
		w.cut = p[n-1] != '\n'
	}
	return n, err
}

// endLine ends the last line when the command did not, so that what comes
// next is a line of its own.
func (w *lineWriter) endLine() {
	if w.cut {
		_, _ = w.Write([]byte("\n"))
	}
}
