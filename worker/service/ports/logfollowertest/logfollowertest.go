// Package logfollowertest holds Fake, which plays the container logs the
// worker follows (ports.LogFollower).
package logfollowertest

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"

	"github.com/carolsimone/continuo/worker/service/ports"
)

// Fake plays Kubernetes's container logs. Each log grows as a test
// writes to it; FollowLog returns a reader from the first byte of the log's
// newest file that blocks for more until the log is closed, as kubelet's
// follow does, and reads on through a rotation (Rotate), unless Kubernetes
// cuts the follow (CutFollows). RunContract holds it and the real adapter
// (k8sjobs, over an HTTP server that answers as the kubelet does, since the
// API-server harness has no kubelet to serve a log) to the same behaviour.
type Fake struct {
	mu      sync.Mutex
	changed *sync.Cond
	logs    map[string]*followedLog
	opened  map[string]int
}

// errNotFollowed is the error of a cut follow of a log that holds nothing.
var errNotFollowed = errors.New("the log cannot be followed")

type followedLog struct {
	// data is every byte the container printed, and start where the log's
	// newest file starts: a reader opened now starts there.
	data   []byte
	start  int
	closed bool
	// cutAt, when set, ends the next reader with io.EOF once it has read
	// that many bytes from where it started, while the container still runs.
	cutAt int
	gone  bool
	// breakAt, when set, breaks the next follow that is not cut once it has
	// read that many bytes from where it started.
	breakAt int
	// cuts is how many of the next follows Kubernetes cuts.
	cuts int
	// readBreaks is how many of the next reads without a follow break, each
	// once it has read readBreakAt bytes.
	readBreaks, readBreakAt int
	// readCuts is how many of the next reads without a follow end with io.EOF
	// before the log does, each once it has read readCutAt bytes.
	readCuts, readCutAt int
	// eofWithData makes a reader of the closed log return its last bytes
	// and io.EOF from one Read, as a Go reader may.
	eofWithData bool
}

// New returns a Fake that holds no log.
func New() *Fake {
	l := &Fake{logs: map[string]*followedLog{}, opened: map[string]int{}}
	l.changed = sync.NewCond(&l.mu)
	return l
}

func (l *Fake) log(pod, container string) *followedLog {
	key := pod + "/" + container
	if l.logs[key] == nil {
		l.logs[key] = &followedLog{}
	}
	return l.logs[key]
}

// Write appends s to what the pod's container printed.
func (l *Fake) Write(pod, container, s string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	lg := l.log(pod, container)
	lg.data = append(lg.data, s...)
	l.changed.Broadcast()
}

// Close ends the pod's container: a reader that read all of its log then
// ends with io.EOF.
func (l *Fake) Close(pod, container string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.log(pod, container).closed = true
	l.changed.Broadcast()
}

// Cut ends the next reader of the log with io.EOF once it has read at bytes,
// while the container still runs.
func (l *Fake) Cut(pod, container string, at int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.log(pod, container).cutAt = at
}

// BreakFollow breaks the next follow of the log that is not cut once it has
// read at bytes, as a connection that drops does.
func (l *Fake) BreakFollow(pod, container string, at int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.log(pod, container).breakAt = at
}

// BreakReads breaks the next n reads of the log without a follow, each once
// it has read at bytes, as a connection that drops does.
func (l *Fake) BreakReads(pod, container string, at, n int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	lg := l.log(pod, container)
	lg.readBreakAt, lg.readBreaks = at, n
}

// CutReads ends the next n reads of the log without a follow with io.EOF once
// each has read at bytes, though the log goes on.
func (l *Fake) CutReads(pod, container string, at, n int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	lg := l.log(pod, container)
	lg.readCutAt, lg.readCuts = at, n
}

// CutFollows makes the next n follows of the log end where its last whole
// line ends at that moment, with ports.ErrFollowCut, as when the kubelet
// cannot follow the log (its machine has no inotify instance left). A follow
// of a log that holds nothing then fails to open.
func (l *Fake) CutFollows(pod, container string, n int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.log(pod, container).cuts = n
}

// CutsLeft is how many of the log's next follows are still to be cut.
func (l *Fake) CutsLeft(pod, container string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.log(pod, container).cuts
}

// BreakLeft reports whether a follow is still to be broken (BreakFollow).
func (l *Fake) BreakLeft(pod, container string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.log(pod, container).breakAt > 0
}

// Opens counts the FollowLog and ReadPodLog calls of the pod's container.
func (l *Fake) Opens(pod, container string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.opened[pod+"/"+container]
}

// FollowLog implements ports.LogFollower.
func (l *Fake) FollowLog(ctx context.Context, pod, container string) (io.ReadCloser, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	lg := l.log(pod, container)
	cut := lg.cuts > 0 && !lg.gone
	if cut {
		lg.cuts--
	}
	if cut && lg.start == len(lg.data) {
		l.opened[pod+"/"+container]++
		return nil, errNotFollowed
	}
	r, err := l.open(ctx, pod, container)
	if err != nil {
		return nil, err
	}
	if lg.cutAt > 0 {
		r.end(lg.start+lg.cutAt, io.EOF)
	}
	lg.cutAt = 0
	switch {
	case lg.breakAt > 0 && !cut:
		r.end(lg.start+lg.breakAt, io.ErrUnexpectedEOF)
		lg.breakAt = 0
	case cut:
		r.end(lg.start+bytes.LastIndexByte(lg.data[lg.start:], '\n')+1, ports.ErrFollowCut)
	}
	return r, nil
}

// ReadPodLog implements ports.LogFollower.
func (l *Fake) ReadPodLog(ctx context.Context, pod, container string) (io.ReadCloser, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	r, err := l.open(ctx, pod, container)
	if err != nil {
		return nil, err
	}
	r.end(len(r.log.data), io.EOF)
	switch {
	case r.log.readBreaks > 0:
		r.log.readBreaks--
		r.end(r.log.start+r.log.readBreakAt, io.ErrUnexpectedEOF)
	case r.log.readCuts > 0:
		r.log.readCuts--
		r.end(r.log.start+r.log.readCutAt, io.EOF)
	}
	return r, nil
}

// open returns a reader of the log from where its newest file starts. The
// caller holds l.mu.
func (l *Fake) open(ctx context.Context, pod, container string) (*reader, error) {
	lg := l.log(pod, container)
	if lg.gone {
		return nil, ports.ErrLogGone
	}
	l.opened[pod+"/"+container]++
	r := &reader{logs: l, log: lg, pos: lg.start}
	stop := context.AfterFunc(ctx, func() {
		l.mu.Lock()
		r.done = true
		l.changed.Broadcast()
		l.mu.Unlock()
	})
	r.stop = stop
	return r, nil
}

type reader struct {
	logs *Fake
	log  *followedLog
	// pos is the next byte the reader reads, and endAt, when endErr is set,
	// the byte it ends at with endErr; both count from the log's first byte.
	pos    int
	endAt  int
	endErr error
	done   bool
	stop   func() bool
}

// end makes the reader end with err at the byte at.
func (r *reader) end(at int, err error) { r.endAt, r.endErr = at, err }

func (r *reader) Read(p []byte) (int, error) {
	r.logs.mu.Lock()
	defer r.logs.mu.Unlock()
	for {
		if r.done {
			return 0, context.Canceled
		}
		if r.endErr != nil && r.pos >= r.endAt {
			return 0, r.endErr
		}
		if r.pos < len(r.log.data) {
			end := len(r.log.data)
			if r.endErr != nil && end > r.endAt {
				end = r.endAt
			}
			n := copy(p, r.log.data[r.pos:end])
			r.pos += n
			if r.log.eofWithData && r.log.closed && r.pos == len(r.log.data) {
				return n, io.EOF
			}
			return n, nil
		}
		if r.log.closed {
			return 0, io.EOF
		}
		r.logs.changed.Wait()
	}
}

func (r *reader) Close() error {
	r.stop()
	r.logs.mu.Lock()
	r.done = true
	r.logs.changed.Broadcast()
	r.logs.mu.Unlock()
	return nil
}

// Gone makes the log of the pod's container gone, as when the pod was
// deleted: FollowLog fails with ports.ErrLogGone.
func (l *Fake) Gone(pod, container string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.log(pod, container).gone = true
}

// EOFWithData makes a reader of the closed log return its last bytes and
// io.EOF from one Read, as a Go reader may.
func (l *Fake) EOFWithData(pod, container string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.log(pod, container).eofWithData = true
}

// Bytes returns every byte the pod's container printed so far, the part a
// rotation moved away included.
func (l *Fake) Bytes(pod, container string) string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return string(l.log(pod, container).data)
}

// Rotate moves what the pod's container printed so far to an older file, as
// Kubernetes does once a container's log passes its rotation size: a reader
// that is open reads on through it, as kubelet's follow does, while a reader
// opened after it gets only the bytes printed since, as Kubernetes serves
// only a log's newest file.
func (l *Fake) Rotate(pod, container string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	lg := l.log(pod, container)
	lg.start = len(lg.data)
}
