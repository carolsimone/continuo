package ports

import (
	"context"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
)

// SeedCheckFiles holds the seed check files a release check's compile copies:
// each seed's CSV text, delimiter and declared column types, which the seed's
// check reads. They hold a seed's rows, so they live only while the check
// runs.
type SeedCheckFiles interface {
	// DeleteRelease deletes every seed check file of the release check, in
	// its tenant's folder; a release with none deletes nothing. A failure is
	// returned, so the teardown that asked is tried again.
	DeleteRelease(ctx context.Context, check model.ReleaseCheckKey) error
}
