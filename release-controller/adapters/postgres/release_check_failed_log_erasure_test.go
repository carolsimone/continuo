//go:build integration

package postgres_test

import (
	"testing"

	"github.com/carolsimone/continuo/release-controller/adapters/postgres"
	"github.com/carolsimone/continuo/release-controller/domain/repository"
	"github.com/carolsimone/continuo/release-controller/domain/repository/repositorytest"
)

// The Postgres adapter's failed-log erasure methods meet the same contract as the fake
// the handler tests use.
func TestReleaseCheckRepository_FailedLogErasureContract(t *testing.T) {
	repositorytest.RunReleaseCheckFailedLogErasureContract(t, func(t *testing.T) repository.ReleaseCheckRepository {
		db := openTestDB(t)
		t.Cleanup(func() { _ = db.Close() })
		return postgres.NewReleaseCheckRepository(db, nil)
	})
}
