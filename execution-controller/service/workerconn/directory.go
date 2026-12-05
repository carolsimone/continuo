package workerconn

import (
	"context"
	"fmt"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/repository"
	domain "github.com/carolsimone/continuo/execution-controller/domain/workerconn"
)

// Directory reads every worker's connection from the database, for the
// workers' metrics and the worker page. Every execution-controller instance
// reads the same rows, so a worker no instance holds a connection of shows as
// disconnected on all of them.
type Directory struct {
	reader repository.WorkerStatusReader
}

// NewDirectory returns the Directory that reads through reader.
func NewDirectory(reader repository.WorkerStatusReader) *Directory {
	return &Directory{reader: reader}
}

// Statuses returns every worker's connection, ordered by tenant and worker,
// and the database's time it was read at.
func (d *Directory) Statuses(ctx context.Context) ([]domain.Status, time.Time, error) {
	statuses, at, err := d.reader.Statuses(ctx)
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("read the workers' connections: %w", err)
	}
	return statuses, at, nil
}
