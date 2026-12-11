//go:build integration

package postgres_test

import (
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
)

// handToWorker moves d, reserved, to starting on the worker "worker" and
// records that the worker accepted its Run at now, as a launch and the
// worker's Progress do.
func handToWorker(d *model.Deployment, now time.Time) error {
	if err := d.AssignToWorker("worker", now.Add(time.Minute)); err != nil {
		return err
	}
	d.MarkAccepted(now)
	return nil
}
