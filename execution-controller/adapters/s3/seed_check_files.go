package s3

import (
	"context"
	"fmt"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/pkg/compileleg"
	"github.com/carolsimone/continuo/pkg/objectstore"
)

// SeedCheckFiles deletes a release's seed check files, every object under the
// release's prefix (compileleg.SeedChecksPrefix), in the bucket the object
// store reaches.
type SeedCheckFiles struct {
	objects objectstore.PrefixDeleter
}

var _ ports.SeedCheckFiles = (*SeedCheckFiles)(nil)

// NewSeedCheckFiles returns the seed check files kept in objects.
func NewSeedCheckFiles(objects objectstore.PrefixDeleter) *SeedCheckFiles {
	return &SeedCheckFiles{objects: objects}
}

// DeleteRelease deletes every object under
// tenants/<tenant>/seed-checks/<release>/.
func (s *SeedCheckFiles) DeleteRelease(ctx context.Context, check model.ReleaseCheckKey) error {
	prefix := compileleg.SeedChecksPrefix(check.TenantID, check.ReleaseID)
	if err := s.objects.DeletePrefix(ctx, prefix); err != nil {
		return fmt.Errorf("delete the seed check files under %s: %w", prefix, err)
	}
	return nil
}
