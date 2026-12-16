package fakes

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/pkg/objectstore"
)

var _ ports.FailedLogObjects = (*FakeFailedLogObjects)(nil)

// FakeFailedLogObjects is an in-memory ports.FailedLogObjects for tests of
// packages that may not import the object store, such as those under
// service/. It reads an address as s3.FailedLogObjects does
// (objectstore.ParseRef) and holds each object by the Ref it names.
// portstest.RunFailedLogObjectsContract holds it to s3.FailedLogObjects.
type FakeFailedLogObjects struct {
	mu      sync.Mutex
	objects map[objectstore.Ref]bool
	fails   map[objectstore.Ref]error
}

// NewFakeFailedLogObjects returns objects holding none.
func NewFakeFailedLogObjects() *FakeFailedLogObjects {
	return &FakeFailedLogObjects{objects: map[objectstore.Ref]bool{}, fails: map[objectstore.Ref]error{}}
}

func ref(t *testing.T, address string) objectstore.Ref {
	t.Helper()
	r, err := objectstore.ParseRef(address)
	if err != nil {
		t.Fatalf("fake failed-log objects: %v", err)
	}
	return r
}

// Put stores an object at address.
func (f *FakeFailedLogObjects) Put(t *testing.T, address string) {
	r := ref(t, address)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.objects[r] = true
}

// Stored reports whether an object is stored at address.
func (f *FakeFailedLogObjects) Stored(t *testing.T, address string) bool {
	r := ref(t, address)
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.objects[r]
}

// FailDelete makes every later Delete of address return err, deleting
// nothing, as a store that cannot be reached does.
func (f *FakeFailedLogObjects) FailDelete(t *testing.T, address string, err error) {
	r := ref(t, address)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fails[r] = err
}

// Validate reports whether address names an object, deleting nothing.
func (f *FakeFailedLogObjects) Validate(address string) error {
	if _, err := objectstore.ParseRef(address); err != nil {
		return fmt.Errorf("%w: %w", ports.ErrInvalidObjectAddress, err)
	}
	return nil
}

// Delete deletes the object at address; a missing one is no error.
func (f *FakeFailedLogObjects) Delete(_ context.Context, address string) error {
	r, err := objectstore.ParseRef(address)
	if err != nil {
		return fmt.Errorf("%w: %w", ports.ErrInvalidObjectAddress, err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.fails[r]; err != nil {
		return fmt.Errorf("delete %s: %w", address, err)
	}
	delete(f.objects, r)
	return nil
}
