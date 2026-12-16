// Package logbucket is the customer's bucket, which holds the full log of
// every container the worker's attempts run (ports.LogBucket), over the
// object-storage roles of pkg/objectstore. Every log lies under the worker's
// prefix: <prefix>/<key>.
package logbucket

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path"
	"strings"
	"time"

	"github.com/carolsimone/continuo/pkg/objectstore"
	"github.com/carolsimone/continuo/worker/service/ports"
)

// Objects is what the bucket uses of the object store: streamed writes and
// reads of the logs, and the small object of the check, written and deleted.
type Objects interface {
	objectstore.StreamWriter
	objectstore.StreamReader
	objectstore.Writer
	objectstore.Deleter
}

// Bucket implements ports.LogBucket.
type Bucket struct {
	objects Objects
	bucket  string
	prefix  string
	now     func() time.Time
}

var _ ports.LogBucket = (*Bucket)(nil)

// New returns the bucket bucket, whose logs lie under prefix (no slash at
// either end), written and read through objects.
func New(objects Objects, bucket, prefix string) *Bucket {
	return &Bucket{objects: objects, bucket: bucket, prefix: strings.Trim(prefix, "/"), now: time.Now}
}

// ref is the object of key.
func (b *Bucket) ref(key string) objectstore.Ref {
	return objectstore.Ref{Bucket: b.bucket, Key: b.prefix + "/" + key}
}

// Location implements ports.LogBucket.
func (b *Bucket) Location(key string) string { return b.ref(key).String() }

// KeyOf implements ports.LogBucket.
func (b *Bucket) KeyOf(location string) (string, bool) {
	ref, err := objectstore.ParseRef(location)
	if err != nil || ref.Bucket != b.bucket {
		return "", false
	}
	key, ok := strings.CutPrefix(ref.Key, b.prefix+"/")
	if !ok || key == "" || path.Clean(key) != key || key == ".." || strings.HasPrefix(key, "../") {
		return "", false
	}
	return key, true
}

// OpenUpload implements ports.LogBucket: the object store sends the log up
// in parts as it grows (pkg/objectstore's multipart writer: 8 MiB parts).
func (b *Bucket) OpenUpload(ctx context.Context, key string) (ports.LogUpload, error) {
	w, err := b.objects.OpenWriter(ctx, b.ref(key), "text/plain; charset=utf-8")
	if err != nil {
		return nil, fmt.Errorf("open the upload of %s: %w", b.Location(key), err)
	}
	return w, nil
}

// Read implements ports.LogBucket.
func (b *Bucket) Read(ctx context.Context, key string) (io.ReadCloser, error) {
	r, err := b.objects.GetStream(ctx, b.ref(key))
	if errors.Is(err, objectstore.ErrNotFound) {
		return nil, fmt.Errorf("read %s: %w", b.Location(key), ports.ErrLogNotFound)
	}
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", b.Location(key), err)
	}
	return r, nil
}

// checkKey is the key of the check's small object.
const checkKey = ".continuo-check"

// Check implements ports.LogBucket: it writes the small object
// <prefix>/.continuo-check and deletes it.
func (b *Bucket) Check(ctx context.Context) error {
	ref := b.ref(checkKey)
	body := []byte("continuo's worker checks it may write here, " + b.now().UTC().Format(time.RFC3339) + "\n")
	if err := b.objects.Put(ctx, ref, body, "text/plain; charset=utf-8"); err != nil {
		return fmt.Errorf("cannot write to s3://%s/%s/: %w", b.bucket, b.prefix, err)
	}
	if err := b.objects.Delete(ctx, ref); err != nil {
		return fmt.Errorf("cannot delete from s3://%s/%s/: %w", b.bucket, b.prefix, err)
	}
	return nil
}
