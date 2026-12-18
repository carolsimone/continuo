// Package logbuckettest holds the contract of ports.LogBucket, which the
// worker's adapter keeps over pkg/objectstore (adapters/logbucket), and Fake,
// the customer's bucket in memory, which keeps it too.
package logbuckettest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"

	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// RunContract holds the bucket newBucket builds, empty, to the behaviour every
// ports.LogBucket shares: an upload lands whole once closed and is read back
// at its key, an aborted one leaves nothing, a missing key reads
// ErrLogNotFound, a location is the key's own and the key of no other
// bucket or prefix, and the check passes on a bucket that takes writes.
func RunContract(t *testing.T, newBucket func(t *testing.T) ports.LogBucket) {
	ctx := context.Background()
	t.Run("a closed upload lands whole and reads back at its key", func(t *testing.T) {
		b := newBucket(t)
		up, err := b.OpenUpload(ctx, "job-1/a-1/dbt-job.log")
		require.NoError(t, err)
		for _, part := range []string{"line 1\n", "line 2\n", "line 3"} {
			_, err := up.Write([]byte(part))
			require.NoError(t, err)
		}
		require.NoError(t, up.Close())
		assert.NoError(t, up.Abort(), "Abort after a Close that succeeded does nothing")
		assert.Equal(t, "line 1\nline 2\nline 3", read(t, b, "job-1/a-1/dbt-job.log"))
	})
	t.Run("an aborted upload leaves nothing", func(t *testing.T) {
		b := newBucket(t)
		up, err := b.OpenUpload(ctx, "job-1/a-1/dbt-job.log")
		require.NoError(t, err)
		_, err = up.Write([]byte("half"))
		require.NoError(t, err)
		require.NoError(t, up.Abort())
		_, err = b.Read(ctx, "job-1/a-1/dbt-job.log")
		assert.ErrorIs(t, err, ports.ErrLogNotFound)
	})
	t.Run("a missing key reads not found", func(t *testing.T) {
		_, err := newBucket(t).Read(ctx, "job-1/a-9/dbt-job.log")
		assert.ErrorIs(t, err, ports.ErrLogNotFound)
	})
	t.Run("a location is its key's and no other bucket's or prefix's", func(t *testing.T) {
		b := newBucket(t)
		loc := b.Location("job-1/a-1/dbt-job.log")
		assert.True(t, strings.HasPrefix(loc, "s3://"), "an s3:// address: %s", loc)
		key, ok := b.KeyOf(loc)
		assert.True(t, ok)
		assert.Equal(t, "job-1/a-1/dbt-job.log", key)
		bucket, path, _ := strings.Cut(strings.TrimPrefix(loc, "s3://"), "/")
		for _, other := range []string{"s3://another-" + bucket + "/" + path, "s3://" + bucket + "/elsewhere/job-1/a-1/dbt-job.log",
			"https://" + bucket + "/" + path, loc + "/../../../secrets", ""} {
			_, ok := b.KeyOf(other)
			assert.False(t, ok, "%q is no log of the worker's", other)
		}
	})
	t.Run("the check passes on a bucket that takes writes", func(t *testing.T) {
		assert.NoError(t, newBucket(t).Check(ctx))
	})
}

func read(t *testing.T, b ports.LogBucket, key string) string {
	t.Helper()
	r, err := b.Read(context.Background(), key)
	require.NoError(t, err)
	defer func() { _ = r.Close() }()
	data, err := io.ReadAll(r)
	require.NoError(t, err)
	return string(data)
}

// Fake is the customer's bucket in memory, under the bucket "acme-logs" and
// the prefix "continuo". Break makes it refuse every write, as a bucket whose
// permission was taken away does, until Mend, and Stall makes it land no
// upload, as a slow bucket does, until Unstall; the real bucket cannot be
// made to fail or to slow down on purpose, so only the fake shows it.
type Fake struct {
	mu      sync.Mutex
	objects map[string]string
	broken  error
	// stalled, while not nil, holds every Close until it is closed.
	stalled chan struct{}
	// uploads counts the uploads opened, and written the bytes written to
	// uploads that were not closed yet, by key.
	uploads int
	written map[string]int
}

var _ ports.LogBucket = (*Fake)(nil)

// NewFake returns an empty Fake.
func NewFake() *Fake { return &Fake{objects: map[string]string{}, written: map[string]int{}} }

const location = "s3://acme-logs/continuo/"

// Break makes every write, check and upload fail with err.
func (f *Fake) Break(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.broken = err
}

// Mend undoes Break.
func (f *Fake) Mend() { f.Break(nil) }

// Stall makes every Close wait until Unstall.
func (f *Fake) Stall() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.stalled == nil {
		f.stalled = make(chan struct{})
	}
}

// Unstall lets every Close that Stall holds go on.
func (f *Fake) Unstall() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.stalled != nil {
		close(f.stalled)
		f.stalled = nil
	}
}

// Object returns the object at key, and whether there is one.
func (f *Fake) Object(key string) (string, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	o, ok := f.objects[key]
	return o, ok
}

// Writing returns how many bytes an open upload of key took so far.
func (f *Fake) Writing(key string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.written[key]
}

// Location implements ports.LogBucket.
func (f *Fake) Location(key string) string { return location + key }

// KeyOf implements ports.LogBucket.
func (f *Fake) KeyOf(loc string) (string, bool) {
	key, ok := strings.CutPrefix(loc, location)
	if !ok || key == "" || strings.Contains("/"+key+"/", "/../") {
		return "", false
	}
	return key, true
}

// OpenUpload implements ports.LogBucket.
func (f *Fake) OpenUpload(_ context.Context, key string) (ports.LogUpload, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.broken != nil {
		return nil, f.broken
	}
	f.uploads++
	f.written[key] = 0
	return &fakeUpload{f: f, key: key}, nil
}

// Read implements ports.LogBucket.
func (f *Fake) Read(_ context.Context, key string) (io.ReadCloser, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	o, ok := f.objects[key]
	if !ok {
		return nil, fmt.Errorf("read %s: %w", key, ports.ErrLogNotFound)
	}
	return io.NopCloser(strings.NewReader(o)), nil
}

// Check implements ports.LogBucket.
func (f *Fake) Check(context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.broken != nil {
		return fmt.Errorf("cannot write to %s: %w", strings.TrimSuffix(location, "/"), f.broken)
	}
	return nil
}

type fakeUpload struct {
	f      *Fake
	key    string
	buf    bytes.Buffer
	closed bool
}

func (u *fakeUpload) Write(p []byte) (int, error) {
	u.f.mu.Lock()
	defer u.f.mu.Unlock()
	if u.closed {
		return 0, errors.New("the upload is closed")
	}
	if u.f.broken != nil {
		return 0, u.f.broken
	}
	u.f.written[u.key] += len(p)
	return u.buf.Write(p)
}

func (u *fakeUpload) Close() error {
	u.f.mu.Lock()
	stalled := u.f.stalled
	u.f.mu.Unlock()
	if stalled != nil {
		<-stalled
	}
	u.f.mu.Lock()
	defer u.f.mu.Unlock()
	if u.closed {
		return nil
	}
	if u.f.broken != nil {
		return u.f.broken
	}
	u.closed = true
	u.f.objects[u.key] = u.buf.String()
	delete(u.f.written, u.key)
	return nil
}

func (u *fakeUpload) Abort() error {
	u.f.mu.Lock()
	defer u.f.mu.Unlock()
	if !u.closed {
		delete(u.f.written, u.key)
	}
	u.closed = true
	return nil
}
