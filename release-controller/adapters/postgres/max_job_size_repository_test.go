//go:build integration

package postgres_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/release-controller/adapters/postgres"
	"github.com/carolsimone/continuo/release-controller/domain/repository"
	"github.com/carolsimone/continuo/release-controller/domain/repository/repositorytest"
)

// The Postgres adapter meets the same contract as the fake the handler tests
// use.
func TestMaxJobSizeRepository_Contract(t *testing.T) {
	repositorytest.RunMaxJobSizeContract(t, func(t *testing.T) repository.MaxJobSizeRepository {
		db := openTestDB(t)
		t.Cleanup(func() { _ = db.Close() })
		_, err := db.Exec("TRUNCATE worker_max_job_sizes")
		require.NoError(t, err, "worker_max_job_sizes is missing: run make test-deps-up to apply the release migrations")
		return postgres.NewMaxJobSizeRepository(db)
	})
}
