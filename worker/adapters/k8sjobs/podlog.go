package k8sjobs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"

	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"

	"github.com/carolsimone/continuo/worker/service/ports"
)

// ReadPodLog opens the log of the container of the pod as far as it goes now
// (ports.LogFollower): the kubelet reads a log it does not follow without an
// inotify instance.
func (j *Jobs) ReadPodLog(ctx context.Context, pod, container string) (io.ReadCloser, error) {
	return j.podLog(ctx, pod, &corev1.PodLogOptions{Container: container})
}

// FollowLog opens the log of the container of the pod and follows it as it
// grows (ports.LogFollower): the stream ends once the container exited, or
// earlier, with io.EOF too, when the API server loses its connection to the
// kubelet.
//
// A kubelet that cannot go on following a log (its machine has no inotify
// instance left, "failed to create fsnotify watcher: too many open files")
// writes its error into the answer, right behind the last byte of the log and
// with no line break before or in it, and ends the answer as it ends a whole
// one. So the stream holds back the start of a line until the line goes on,
// and when the answer ends on one, a read of the log's end tells whether the
// log holds those bytes. When it does not, they never come out, and the
// stream ends with ports.ErrFollowCut.
func (j *Jobs) FollowLog(ctx context.Context, pod, container string) (io.ReadCloser, error) {
	stream, err := j.podLog(ctx, pod, &corev1.PodLogOptions{Container: container, Follow: true})
	if err != nil {
		return nil, err
	}
	return &heldBackLog{stream: stream, buf: make([]byte, followBufferBytes),
		endsWith: func(end []byte) (bool, error) { return j.logEndsWith(ctx, pod, container, end) }}, nil
}

// logEndsWith reports whether the container's log ends with end, at most
// heldBackBytes of one line. It reads the log's last two entries: containerd
// writes a long line in entries of 16 KiB, so the last one alone may be
// shorter than end.
func (j *Jobs) logEndsWith(ctx context.Context, pod, container string, end []byte) (bool, error) {
	entries := int64(2)
	log, err := j.podLog(ctx, pod, &corev1.PodLogOptions{Container: container, TailLines: &entries})
	if err != nil {
		return false, err
	}
	defer func() { _ = log.Close() }()
	last, err := io.ReadAll(io.LimitReader(log, lastEntriesBytes))
	return bytes.HasSuffix(last, end), err
}

const (
	// heldBackBytes is how much of a line that has not ended a heldBackLog
	// holds back at most: more than any error text of the kubelet, which
	// names at most one path.
	heldBackBytes = 4 << 10
	// followBufferBytes is how much of its log a heldBackLog holds at most.
	followBufferBytes = 16 << 10
	// lastEntriesBytes bounds the read of a log's last two entries.
	lastEntriesBytes = 64 << 10
)

// heldBackLog hands over a followed log's stream, and holds back the end of
// what it read when that is the start of a line, at most heldBackBytes: the
// kubelet's error text can only be there.
type heldBackLog struct {
	stream io.ReadCloser
	// endsWith tells whether the log itself ends with the bytes given.
	endsWith func(end []byte) (bool, error)
	// buf[next:sure] is read and can be handed over; buf[sure:read] is held
	// back.
	buf              []byte
	next, sure, read int
	// err is why the stream ended, once it did.
	err error
}

func (f *heldBackLog) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	for f.next == f.sure {
		if f.err != nil {
			return 0, f.err
		}
		f.read = copy(f.buf, f.buf[f.sure:f.read])
		n, err := f.stream.Read(f.buf[f.read:])
		f.read += n
		f.next, f.sure = 0, max(bytes.LastIndexByte(f.buf[:f.read], '\n')+1, f.read-heldBackBytes)
		if err != nil {
			f.end(err)
		}
	}
	n := copy(p, f.buf[f.next:f.sure])
	f.next += n
	return n, nil
}

// end keeps why the stream ended. An answer that ended on bytes held back
// was a whole one only when the log ends with them.
func (f *heldBackLog) end(err error) {
	f.err = err
	if !errors.Is(err, io.EOF) || f.sure == f.read {
		return
	}
	same, err := f.endsWith(f.buf[f.sure:f.read])
	switch {
	case same:
		f.sure = f.read
	case err != nil:
		// %v keeps err out of the chain: a connection that broke is io.EOF,
		// which would read as the end of a whole log.
		f.err = fmt.Errorf("%w: read the log's end: %v", ports.ErrFollowCut, err)
	default:
		f.err = ports.ErrFollowCut
	}
}

func (f *heldBackLog) Close() error { return f.stream.Close() }

// podLog opens a log of the pod as opts ask. A pod or container that is gone
// is ports.ErrLogGone.
func (j *Jobs) podLog(ctx context.Context, pod string, opts *corev1.PodLogOptions) (io.ReadCloser, error) {
	stream, err := j.clientset.CoreV1().Pods(j.settings.Namespace).GetLogs(pod, opts).Stream(ctx)
	if k8serrors.IsNotFound(err) {
		return nil, fmt.Errorf("read the log of container %s of pod %s: %w: %v", opts.Container, pod, ports.ErrLogGone, err)
	}
	if err != nil {
		return nil, fmt.Errorf("read the log of container %s of pod %s: %w", opts.Container, pod, err)
	}
	return stream, nil
}
