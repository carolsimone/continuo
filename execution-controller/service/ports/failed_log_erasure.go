package ports

import (
	"context"
	"errors"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/google/uuid"
)

// FailedLogErasureStore is what failed-log erasure reads and writes in the database:
// a tenant's deployments, the ones a deletion request names, and whether a
// worker of the tenant is connected. Every read is scoped to one tenant, so
// a failed-log erasure never reaches another tenant's rows.
type FailedLogErasureStore interface {
	// ConnectedWorkers names the workers of tenantID whose lease an instance
	// holds and that is still valid by the database's clock, in worker order.
	ConnectedWorkers(ctx context.Context, tenantID string) ([]string, error)
	// OpenOfTenant returns up to limit deployments of tenantID that have not
	// ended (model.Status.Ended), of any mode, in id order.
	OpenOfTenant(ctx context.Context, tenantID string, limit int) ([]*model.Deployment, error)
	// PageOfTenant returns up to limit deployments of tenantID, of any mode,
	// whose id comes after after (uuid.Nil for the first page), in id order.
	PageOfTenant(ctx context.Context, tenantID string, after uuid.UUID, limit int) ([]*model.Deployment, error)
	// AttemptOfTenant returns the production deployment of attempt number
	// attempt of task taskID stored under tenantID; found is false when there
	// is none.
	AttemptOfTenant(ctx context.Context, tenantID string, taskID uuid.UUID, attempt int) (d *model.Deployment, found bool, err error)
	// LegsOfReleaseNode returns every release check leg deployment
	// (model.LegModes) of tenantID whose release is releaseID and whose node
	// is nodeID, the node id a failure precedent names, in id order.
	LegsOfReleaseNode(ctx context.Context, tenantID, releaseID, nodeID string) ([]*model.Deployment, error)
	// SaveErased writes d's failure text as d holds it after
	// Deployment.EraseFailureText (its facts, error message, log and result
	// addresses and last report) and nothing else, and only while the row
	// has ended, so it never overwrites what an attempt still running wrote.
	SaveErased(ctx context.Context, d *model.Deployment) error
}

// ErrInvalidObjectAddress is the error FailedLogObjects.Delete wraps for an
// address that names no object.
var ErrInvalidObjectAddress = errors.New("the address names no object")

// FailedLogObjects deletes failed-log copies and result blocks from object
// storage.
type FailedLogObjects interface {
	// Delete deletes the object at address, a bare key in the default bucket
	// or an s3:// URI. An object that is not there is not an error, so a
	// delete can be sent again. An address that names no object wraps
	// ErrInvalidObjectAddress; any other error is a store that failed.
	Delete(ctx context.Context, address string) error
	// Validate reports, without reading or deleting anything, whether address
	// names an object Delete would delete: nil, or an error wrapping
	// ErrInvalidObjectAddress for an address that names no object.
	Validate(address string) error
}
