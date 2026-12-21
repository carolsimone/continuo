// Package stage is the worker's two steps inside a Job's pod, run from the
// worker's own image: stage-in reads each input of the recipe from the
// worker's file port into its scratch folder before any container that reads
// it, and stage-out hands each output from its scratch folder to the
// worker after the recipe's last container. Each step reads the files it
// moves, with their links, from the environment (Env) and prints one line per
// file (attempt.StageLine), which the worker reads back from the step's log.
// Neither step holds a storage key: the worker alone talks to
// execution-controller.
package stage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/domain/attempt"
)

// Env is the environment variable that lists the files a step moves.
const Env = "CONTINUO_STAGE_FILES"

// File is one file a step moves: the recipe's id for it, the link the
// worker made for it, its place in the pod and whether the Job runs without
// it.
type File struct {
	ID       string `json:"file"`
	URL      string `json:"url"`
	Path     string `json:"path"`
	Optional bool   `json:"optional,omitempty"`
}

// Encode is the value of Env that lists files.
func Encode(files []File) string {
	// A File always marshals.
	raw, _ := json.Marshal(files)
	return string(raw)
}

// decode reads the files a step moves from Env.
func decode() ([]File, error) {
	var files []File
	if err := json.Unmarshal([]byte(os.Getenv(Env)), &files); err != nil {
		return nil, fmt.Errorf("%s does not list the files to move: %w", Env, err)
	}
	return files, nil
}

// Timing is how often a step asks the worker for one file, and how long it
// waits for a connection to the worker's file port to open.
type Timing struct {
	// Tries is how many times a step asks the worker for one file before it
	// gives up on it: an answer that asks it to try again and a transfer that
	// breaks halfway each use one, a blocked connection none.
	Tries int
	// Backoff is the wait after the first of the Tries, doubled after each.
	Backoff time.Duration
	// ConnectEvery is the wait after each blocked connection.
	ConnectEvery time.Duration
	// ConnectWait is how long a connection may take to open, its name lookup
	// included, doubled after each that got no answer, up to MaxConnectWait: a
	// network that silently drops what it blocks answers none, and a slow name
	// lookup needs the longer wait.
	ConnectWait, MaxConnectWait time.Duration
	// GiveUp is how long a step goes without a connection before it gives up
	// on the file.
	GiveUp time.Duration
}

// DefaultTiming is the timing of a Job's stage steps. A new pod's first
// connections can be blocked until the cluster's network knows the pod's
// address, often for less than a second, so a step tries again soon after a
// blocked connection; a worker that answers it is busy gets longer waits.
var DefaultTiming = Timing{
	Tries: 5, Backoff: time.Second,
	ConnectEvery: 100 * time.Millisecond, ConnectWait: 500 * time.Millisecond, MaxConnectWait: 5 * time.Second,
	GiveUp: 15 * time.Second,
}

// DialFunc opens a connection, as net.Dialer.DialContext does.
type DialFunc func(ctx context.Context, network, address string) (net.Conn, error)

// Client moves the files of a step between its pod and the worker's file
// port.
type Client struct {
	timing Timing
	http   *http.Client
}

// NewClient returns a Client that tries as timing says and opens its
// connections with dial, straight to the worker's file port inside the
// cluster, never through a proxy.
func NewClient(timing Timing, dial DialFunc) *Client {
	return &Client{timing: timing, http: &http.Client{Transport: &http.Transport{Proxy: nil, DialContext: timing.untilOpen(dial)}}}
}

// untilOpen is dial, tried again after each blocked connection, whether the
// network answered it with an error or not at all, or its name lookup failed.
// Once GiveUp has passed with no connection open it fails the file for good,
// saying why the last connection did not open.
func (t Timing) untilOpen(dial DialFunc) DialFunc {
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		// Whether a connection ran out of time is read from the clock: a dialer
		// can return at its deadline a moment before its context says so.
		began := time.Now()
		trying, cancel := context.WithTimeout(ctx, t.GiveUp)
		defer cancel()
		wait := t.ConnectWait
		var why error
		for {
			dialed := time.Now()
			one, end := context.WithTimeout(trying, wait)
			conn, err := dial(one, network, address)
			end()
			if err == nil {
				return conn, nil
			}
			if why == nil || time.Since(began) < t.GiveUp { // not a connection GiveUp cut short
				why = err
			}
			if time.Since(dialed) >= wait {
				wait = min(2*wait, t.MaxConnectWait)
			}
			select {
			case <-time.After(t.ConnectEvery):
			case <-trying.Done():
			}
			switch {
			case ctx.Err() != nil:
				return nil, ctx.Err()
			case trying.Err() != nil:
				return nil, finalf("no connection to the worker's file port opened in %s: %w", t.GiveUp, why)
			}
		}
	}
}

// In stages every input Env lists into its place and prints what became of
// each one on out: staged, absent, refused (the worker refused it because it
// does not match its stamp) or failed. A required input that was not staged
// fails the step, so no container after it runs without it; an optional one is
// left out.
func (c *Client) In(ctx context.Context, out io.Writer) error {
	files, err := decode()
	if err != nil {
		return err
	}
	var missing []string
	for _, f := range files {
		end := attempt.FileEnd{File: f.ID, State: pkgmodel.WorkerFileStateStaged}
		if err := c.withTries(ctx, func() error { return c.get(ctx, f) }); err != nil {
			end.State, end.Detail = pkgmodel.WorkerFileStateFailed, err.Error()
			switch {
			case errors.Is(err, errAbsent):
				end.State, end.Detail = pkgmodel.WorkerFileStateAbsent, ""
			case errors.As(err, new(stampRefusal)):
				end.State = pkgmodel.WorkerFileStateRefused
			}
			if !f.Optional {
				missing = append(missing, f.ID)
			}
		}
		_, _ = fmt.Fprintln(out, attempt.StageLine(end))
	}
	if len(missing) > 0 {
		return fmt.Errorf("the required inputs %v were not staged", missing)
	}
	return nil
}

// Out hands every output Env lists to the worker and prints, for each one it
// could not hand over, why: absent for one the containers did not write,
// missing for one the worker did not take. It fails only on an Env it cannot read: the
// worker says which outputs are missing.
func (c *Client) Out(ctx context.Context, out io.Writer) error {
	files, err := decode()
	if err != nil {
		return err
	}
	for _, f := range files {
		if err := c.withTries(ctx, func() error { return c.put(ctx, f) }); err != nil {
			state := pkgmodel.WorkerFileStateMissing
			if errors.Is(err, errNotWritten) {
				state = pkgmodel.WorkerFileStateAbsent
			}
			_, _ = fmt.Fprintln(out, attempt.StageLine(attempt.FileEnd{File: f.ID, Output: true, State: state, Detail: err.Error()}))
			continue
		}
		_, _ = fmt.Fprintf(out, "stage-out: handed %s to the worker\n", f.ID)
	}
	return nil
}

// errAbsent is get's error for an input no file is stored for, and
// errNotWritten put's for an output the containers did not write.
var (
	errAbsent     = errors.New("no file is stored for it")
	errNotWritten = errors.New("the containers did not write")
)

// stampRefusal is get's error for an input the worker refused because it
// does not match its stamp: trying again does not change it.
type stampRefusal struct{ msg string }

func (r stampRefusal) Error() string { return r.msg }

// final marks an error that trying again does not change.
type final struct{ err error }

func (f final) Error() string { return f.err.Error() }
func (f final) Unwrap() error { return f.err }

// finalf is a final error of format and args.
func finalf(format string, args ...any) error { return final{fmt.Errorf(format, args...)} }

// withTries runs try until it passes, fails for good or the Tries are spent.
func (c *Client) withTries(ctx context.Context, try func() error) error {
	wait := c.timing.Backoff
	var err error
	for n := 1; n <= c.timing.Tries; n++ {
		if err = try(); err == nil || errors.As(err, new(final)) || errors.Is(err, errAbsent) || errors.As(err, new(stampRefusal)) {
			return err
		}
		if n < c.timing.Tries {
			select {
			case <-time.After(wait):
				wait *= 2
			case <-ctx.Done():
				return err
			}
		}
	}
	return err
}

// get reads f from the worker into its place: written beside it, readable
// and writable by every user of the pod (dbt rewrites its parse cache in
// place, as the team image's own user), and renamed into place once whole.
func (c *Client) get(ctx context.Context, f File) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, f.URL, nil)
	if err != nil {
		return final{err}
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("reach the worker: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if err := answer(resp); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(f.Path), ".stage-*")
	if err != nil {
		return finalf("write %s: %v", f.Path, err)
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	_, err = io.Copy(tmp, resp.Body)
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return fmt.Errorf("read the file from the worker: %w", err)
	}
	if err := os.Chmod(tmp.Name(), 0o666); err != nil { //nolint:gosec // G302: the team container's own user rewrites the file.
		return finalf("write %s: %v", f.Path, err)
	}
	if err := os.Rename(tmp.Name(), f.Path); err != nil {
		return finalf("write %s: %v", f.Path, err)
	}
	return nil
}

// put hands f to the worker.
func (c *Client) put(ctx context.Context, f File) error {
	body, err := os.Open(f.Path)
	if errors.Is(err, os.ErrNotExist) {
		return final{fmt.Errorf("%w %s", errNotWritten, f.Path)}
	}
	if err != nil {
		return finalf("read %s: %v", f.Path, err)
	}
	defer func() { _ = body.Close() }()
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, f.URL, body)
	if err != nil {
		return final{err}
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("reach the worker: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	return answer(resp)
}

// answer reads the worker's answer: a success, an input no file is stored
// for (404), an input that does not match its stamp (422), a refusal trying
// again does not change (403, 413), or a failure to try again.
func answer(resp *http.Response) error {
	if resp.StatusCode/100 == 2 {
		return nil
	}
	msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<10))
	switch resp.StatusCode {
	case http.StatusNotFound:
		return errAbsent
	case http.StatusUnprocessableEntity:
		return stampRefusal{msg: strings.TrimSpace(string(msg))}
	case http.StatusForbidden, http.StatusRequestEntityTooLarge:
		return finalf("the worker refused it (%s): %s", resp.Status, msg)
	}
	return fmt.Errorf("the worker answered %s: %s", resp.Status, msg)
}
