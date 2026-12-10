package ports

import (
	"context"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/pkg/seedreload"
)

// DropTimeout bounds one drop of the objects an operator acknowledged, from
// the request to the answer; an adapter that runs the drop as a Job ends it
// sooner, so its log can still be read.
const DropTimeout = 40 * time.Second

// DropRequest asks for a drop of the objects that read a seed's table.
type DropRequest struct {
	// JobName is the Job of the attempt the drop belongs to; the drop's own
	// Job name derives from it.
	JobName string
	// DependentsDrop names the seed's relation and the objects to drop.
	model.DependentsDrop
}

// DependentsDropper drops, in the warehouse, each requested object that still
// reads the seed's table, and skips any other.
type DependentsDropper interface {
	// DropDependents runs the drop and returns what it did to each object. It
	// returns an error when the drop could not run to the end or tried no
	// object (the warehouse was not reached, its listing failed).
	DropDependents(ctx context.Context, req DropRequest) ([]seedreload.Drop, error)
}
