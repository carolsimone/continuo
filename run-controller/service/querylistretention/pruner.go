// Package querylistretention deletes the query lists of attempts run-controller
// no longer keeps.
package querylistretention

import (
	"context"
	"fmt"
	"time"

	"github.com/carolsimone/continuo/run-controller/service/uow"
)

// Pruner deletes old query lists.
type Pruner struct {
	newUoW func() uow.UnitOfWork
}

// NewPruner builds the pruner.
func NewPruner(newUoW func() uow.UnitOfWork) *Pruner { return &Pruner{newUoW: newUoW} }

// Prune deletes up to limit of the query lists, of every tenant, that were
// stored more than retention ago, the oldest first, and returns how many it
// deleted. The age counts on run-controller's clock, which stamped each list. It
// is the prune function of a pkg/retention target: limit counts lists, each
// deleted with all its queries.
func (p *Pruner) Prune(ctx context.Context, retention time.Duration, limit int) (int64, error) {
	u := p.newUoW()
	n, err := u.QueryLists().DeleteStoredBefore(ctx, u.Clock().Now().Add(-retention), limit)
	if err != nil {
		return 0, fmt.Errorf("prune the query lists: %w", err)
	}
	return n, nil
}
