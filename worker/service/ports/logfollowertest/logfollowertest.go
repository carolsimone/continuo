// Package logfollowertest holds Fake, which plays the container logs the
// worker follows (ports.LogFollower).
package logfollowertest

import (
	"context"
	"io"
	"sync"

	"github.com/carolsimone/continuo/worker/service/ports"
)

// Fake plays Kubernetes's container logs. Each log grows as a test
// writes to it; FollowLog returns a reader from the first byte of the log's
// newest file that blocks for more until the log is closed, as kubelet's
// follow does, and reads on through a rotation (Rotate). The real
// adapter (k8sjobs) cannot run in a test: the API-server harness has no
// kubelet to serve a log.
type Fake struct {
	mu      sync.Mutex
	changed *sync.Cond
	logs    map[string]*followedLog
	opened  map[string]int
}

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

// Opens counts the FollowLog calls of the pod's container.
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
	if lg.gone {
		return nil, ports.ErrLogGone
	}
	l.opened[pod+"/"+container]++
	r := &reader{logs: l, log: lg, pos: lg.start}
	if lg.cutAt > 0 {
		r.cutAt = lg.start + lg.cutAt
	}
	lg.cutAt = 0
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
	// pos is the next byte the reader reads, and cutAt, when set, the byte
	// it ends at with io.EOF; both count from the log's first byte.
	pos   int
	cutAt int
	done  bool
	stop  func() bool
}

func (r *reader) Read(p []byte) (int, error) {
	r.logs.mu.Lock()
	defer r.logs.mu.Unlock()
	for {
		if r.done {
			return 0, context.Canceled
		}
		if r.cutAt > 0 && r.pos >= r.cutAt {
			return 0, io.EOF
		}
		if r.pos < len(r.log.data) {
			end := len(r.log.data)
			if r.cutAt > 0 && end > r.cutAt {
				end = r.cutAt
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
