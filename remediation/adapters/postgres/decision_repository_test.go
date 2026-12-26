//go:build integration

package postgres

import (
	"context"
	"strings"
	"testing"
	"time"

	pkgconfig "github.com/carolsimone/continuo/pkg/config"
	pkgdb "github.com/carolsimone/continuo/pkg/db"
	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/testdeps"
	"github.com/carolsimone/continuo/remediation/domain/failure"
	"github.com/carolsimone/continuo/remediation/domain/repository"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// testDBTimeout bounds opening the test database, and removing a test's rows.
const testDBTimeout = 10 * time.Second

// newTestDB opens remediation's test database, the one of docker-compose.yml
// that the POSTGRES_* settings name, on the schema the Flyway migrations built:
// make test-go starts it and sets them. With no database the test is skipped,
// or fails when REQUIRE_TEST_DEPS is set (pkg/testdeps).
func newTestDB(t *testing.T) *sqlx.DB {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testDBTimeout)
	defer cancel()
	v := &pkgconfig.Validator{}
	cfg := pkgconfig.LoadPostgres(v)
	if missing := v.Missing(); len(missing) > 0 {
		testdeps.Unavailable(t, "%s not set; run `make test-go COMPONENT=remediation`", strings.Join(missing, ", "))
	}
	db, err := pkgdb.Open(ctx, cfg, pkgconfig.PoolConfig{MaxOpenConns: 2, MaxIdleConns: 2})
	if err != nil {
		testdeps.Unavailable(t, "remediation's test database: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	var migrated bool
	require.NoError(t, db.GetContext(ctx, &migrated, `SELECT to_regclass('classification_decision') IS NOT NULL`))
	require.True(t, migrated, "classification_decision is missing; `make test-deps-up` applies the Flyway migrations")
	return db
}

// newRelease returns the id of a release no other test writes, and removes the
// decisions recorded for it when the test ends.
func newRelease(t *testing.T, db *sqlx.DB) string {
	t.Helper()
	releaseID := "release-" + uuid.NewString()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), testDBTimeout)
		defer cancel()
		_, err := db.ExecContext(ctx, `DELETE FROM classification_decision WHERE release_id = $1`, releaseID)
		assert.NoError(t, err, "delete the test's decisions")
	})
	return releaseID
}

func TestDecisionRepositoryUpsertIdempotent(t *testing.T) {
	db := newTestDB(t)
	releaseID := newRelease(t, db)
	tx, err := db.Beginx()
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	repo := NewDecisionRepository(tx) // bound to the tx, matching the UnitOfWork
	d := repository.ClassificationDecision{
		Source: pkg_model.RemediationSourceValidation, ReleaseID: releaseID, Round: 1, NodeID: "s.n",
		Category: failure.CategoryLogic, ErrorSignature: "sig",
		Decision: failure.DecisionEmit, Reason: "logic:x", CreatedAt: time.Now().UTC(),
	}
	first, err := repo.Upsert(context.Background(), d)
	require.NoError(t, err)
	require.True(t, first, "first upsert inserts")
	second, err := repo.Upsert(context.Background(), d)
	require.NoError(t, err)
	require.False(t, second, "second upsert is a no-op (idempotent)")
	require.NoError(t, tx.Commit())
}

// TestDecisionRepositoryUpsertScopedByRound verifies that
// round is part of the natural key: reclassifying the same
// (source, release, node) at a later round — a human's "try again" on the
// rejected release — inserts a fresh row rather than colliding with the
// earlier round's decision.
func TestDecisionRepositoryUpsertScopedByRound(t *testing.T) {
	db := newTestDB(t)
	releaseID := newRelease(t, db)
	tx, err := db.Beginx()
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	repo := NewDecisionRepository(tx)

	base := repository.ClassificationDecision{
		Source: pkg_model.RemediationSourceValidation, ReleaseID: releaseID, NodeID: "s.n",
		Category: failure.CategoryLogic, ErrorSignature: "sig",
		Decision: failure.DecisionEmit, Reason: "logic:x", CreatedAt: time.Now().UTC(),
	}

	roundOne := base
	roundOne.Round = 1
	inserted, err := repo.Upsert(context.Background(), roundOne)
	require.NoError(t, err)
	require.True(t, inserted, "round 1 inserts")

	roundOneAgain := roundOne
	inserted, err = repo.Upsert(context.Background(), roundOneAgain)
	require.NoError(t, err)
	require.False(t, inserted, "redelivering round 1 is a no-op")

	roundTwo := base
	roundTwo.Round = 2
	inserted, err = repo.Upsert(context.Background(), roundTwo)
	require.NoError(t, err)
	require.True(t, inserted, "round 2 is a fresh insert, not a conflict with round 1")

	require.NoError(t, tx.Commit())
}
