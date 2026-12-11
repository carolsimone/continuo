package fakes

import (
	"context"
	"fmt"
	"sync"

	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/pkg/objectstore"
)

var _ ports.LogUploader = (*FakeLogUploader)(nil)

// FakeLogUploader is an in-memory ports.LogUploader for tests of packages that
// may not import the object store, such as those under service/. It keeps each
// log by its key and refuses a key that names no object (objectstore.Ref's
// Validate), as s3.LogUploader's store does; Stored returns what it holds.
// portstest.RunLogUploaderContract holds it to s3.LogUploader. The zero value
// holds no log.
type FakeLogUploader struct {
	mu   sync.Mutex
	logs map[string]string
}

// UploadLog stores content at key, replacing a log already there.
func (f *FakeLogUploader) UploadLog(_ context.Context, key, content string) error {
	if err := (objectstore.Ref{Key: key}).Validate(); err != nil {
		return fmt.Errorf("upload log %q: %w", key, err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.logs == nil {
		f.logs = map[string]string{}
	}
	f.logs[key] = content
	return nil
}

// Stored returns the log stored at key, and whether one is.
func (f *FakeLogUploader) Stored(key string) (string, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	content, ok := f.logs[key]
	return content, ok
}
