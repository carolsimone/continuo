package ports

import (
	"context"

	"github.com/carolsimone/continuo/pkg/seedreload"
)

// DropRequest asks for a drop of the objects that read a seed's table.
type DropRequest struct {
	// JobName is the Job of the attempt the drop belongs to; the drop's own
	// Job name derives from it.
	JobName string
	// Schema and Table are the seed's relation.
	Schema, Table string
	// Objects holds the "<schema>.<name>" of each object to drop, lowercased.
	Objects []string
}

// DependentsDropper drops, in the warehouse, each requested object that still
// reads the seed's table, and skips any other.
type DependentsDropper interface {
	// DropDependents runs the drop and returns what it did to each object. It
	// returns an error when the drop could not run to the end or tried no
	// object (the warehouse was not reached, its listing failed).
	DropDependents(ctx context.Context, req DropRequest) ([]seedreload.Drop, error)
}
