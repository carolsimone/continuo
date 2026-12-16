//go:build integration

package deployer_test

import (
	"encoding/json"
	"log/slog"
	"os"
	"testing"

	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/serialization"
	ectest "github.com/carolsimone/continuo/execution-controller/test"
	"github.com/jmoiron/sqlx"
	_ "github.com/lib/pq"
	"github.com/stretchr/testify/require"
)

// setupPostgres connects to the externally migrated, empty execution-controller test database.
func setupPostgres(t testing.TB) (*sqlx.DB, func()) {
	return ectest.SetupPostgres(t)
}

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
}

// deployablePayload is the job_params of a deployable dbt model attempt,
// whose task_id and run_id each insert replaces per row.
func deployablePayload(t testing.TB) []byte {
	t.Helper()
	payload, err := json.Marshal(serialization.DeployTaskFromDomain(command.DeployTask{
		ScheduleName: "daily", ProjectName: "dbt", SchemaName: "public", TableName: "orders",
		JobName: "dbt-public-orders", NodeType: "dbt-model", ImageTag: "sha-abc", Attempt: 0,
	}))
	require.NoError(t, err)
	return payload
}

// schemaJobsDueNow makes every pending schema Job try due by the database's
// clock, which the claim compares with: a try is written due at
// execution-controller's clock, which may run a few milliseconds ahead of the
// test database's, and these tests claim it at once.
func schemaJobsDueNow(t *testing.T, db *sqlx.DB) {
	t.Helper()
	_, err := db.Exec(`UPDATE deployments SET next_attempt_at = NOW() - interval '1 second'
		WHERE mode IN ('schema_create', 'schema_drop') AND status = 'pending'`)
	require.NoError(t, err)
}
