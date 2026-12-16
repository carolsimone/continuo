package s3

import (
	"context"
	"errors"
	"fmt"

	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/pkg/objectstore"
)

// FailedLogObjects implements ports.FailedLogObjects over the
// objectstore.Deleter role: it deletes failed-log copies and result blocks.
type FailedLogObjects struct {
	objects objectstore.Deleter
}

var _ ports.FailedLogObjects = (*FailedLogObjects)(nil)

// NewFailedLogObjects returns the failed-log copies kept in objects.
func NewFailedLogObjects(objects objectstore.Deleter) *FailedLogObjects {
	return &FailedLogObjects{objects: objects}
}

// Validate reports whether address names an object Delete would delete, a
// bare key in the default bucket or an s3:// URI, and touches no object.
func (f *FailedLogObjects) Validate(address string) error {
	if _, err := objectstore.ParseRef(address); err != nil {
		return fmt.Errorf("%w: %w", ports.ErrInvalidObjectAddress, err)
	}
	return nil
}

// Delete deletes the object address names: a bare key in the default bucket
// or an s3:// URI. A missing object is not an error; an address that names
// no object wraps ports.ErrInvalidObjectAddress.
func (f *FailedLogObjects) Delete(ctx context.Context, address string) error {
	ref, err := objectstore.ParseRef(address)
	if err != nil {
		return fmt.Errorf("%w: %w", ports.ErrInvalidObjectAddress, err)
	}
	if err := f.objects.Delete(ctx, ref); err != nil {
		if errors.Is(err, objectstore.ErrInvalidRef) {
			return fmt.Errorf("%w: %w", ports.ErrInvalidObjectAddress, err)
		}
		return fmt.Errorf("delete %s: %w", address, err)
	}
	return nil
}
