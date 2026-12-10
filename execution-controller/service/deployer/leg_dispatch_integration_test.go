//go:build integration

package deployer_test

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/commandcfg"
	"github.com/carolsimone/continuo/execution-controller/adapters/k8s"
	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/deployer"
	"github.com/carolsimone/continuo/execution-controller/service/validation"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/kubernetes/fake"
)

// legRelease is the release of the legs these tests hand to the worker.
const legRelease = "rel-legs-1"

// legCases are the three legs, each with the event type of its leg result.
var legCases = []struct {
	mode      model.Mode
	completed string
}{
	{model.ModeValidation, validation.EventTypeValidationCompleted},
	{model.ModeSeedBuild, validation.EventTypeSeedBuildCompleted},
	{model.ModeCompile, validation.EventTypeCompileCompleted},
}

// legRecipeBuilder is execution-controller's own recipe builder, which writes
// a recipe without reaching a cluster, configured as an install runs it.
func legRecipeBuilder(t *testing.T) *k8s.Deployer {
	t.Helper()
	t.Setenv("VALIDATION_IMAGE", "ghcr.io/carolsimone/continuo-python-runtime-postgres:v0.18.0")
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "continuo-warehouse")
	t.Setenv("JOB_SERVICE_ACCOUNT", "continuo-job")
	t.Setenv("S3_BUCKET", "continuo")
	quiet := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	client := k8s.NewK8sClientFor(fake.NewSimpleClientset(), quiet, commandcfg.Defaults(), 30*time.Minute)
	return k8s.NewDeployer(client, "default", 15*time.Minute, 30*time.Minute)
}

// legDispatcher hands legs to the worker with the real recipe builder and
// worker intent repository.
func legDispatcher(t *testing.T, db *sqlx.DB) *deployer.Dispatcher {
	t.Helper()
	return newTestDispatcherWith(db, &fakeDeployer{}, 50, deployer.DispatcherConfig{Worker: &deployer.WorkerPath{
		Recipes: legRecipeBuilder(t), NewIntents: intentFactory, Notifier: &recordingNotifier{}, StartTimeout: 15 * time.Minute,
	}}, admissionFactory)
}

// seedLeg stores tenant acme's node of the leg of mode, due now: a node
// whose recipe can be written, or, with broken, one whose command cannot be
// read as a node's.
func seedLeg(t *testing.T, db *sqlx.DB, mode model.Mode, broken bool) uuid.UUID {
	t.Helper()
	cmd := command.ValidationDeployTask{TenantID: legTenant, ReleaseID: legRelease, NodeID: "model.shop.orders", ProjectName: "shop",
		SchemaName: "public", TableName: "orders", NodeType: "dbt-model", ImageTag: "sha-orders",
		JobName: string(mode) + "-" + uuid.NewString()[:8], CandidateSchema: "_candidate_rel_legs_1",
		CandidateArtifactURI: "s3://continuo/shop/rel-legs-1/compiled/model.shop.orders.sql"}
	var d *model.Deployment
	switch mode {
	case model.ModeValidation:
		if broken {
			cmd = command.ValidationDeployTask{TenantID: legTenant, ReleaseID: legRelease, NodeID: cmd.NodeID}
		}
		d = model.NewValidationDeployment(cmd, nil, time.Now(), false)
	case model.ModeSeedBuild:
		cmd.NodeID, cmd.TableName, cmd.NodeType = "seed.shop.fx", "fx", "dbt-seed"
		if broken {
			cmd = command.ValidationDeployTask{TenantID: legTenant, ReleaseID: legRelease, NodeID: cmd.NodeID}
		}
		d = model.NewSeedBuildDeployment(cmd, nil, time.Now())
	default:
		cmd.NodeID, cmd.SchemaName, cmd.TableName, cmd.NodeType = "shop", "", "", ""
		cmd.ManifestS3URI = "s3://continuo/shop/rel-legs-1/manifest.json"
		if broken {
			cmd = command.ValidationDeployTask{TenantID: legTenant, ReleaseID: legRelease, NodeID: cmd.NodeID}
		}
		d = model.NewCompileDeployment(cmd, nil, time.Now())
	}
	require.Equal(t, !broken, d.IsDeployable())
	require.NoError(t, postgres.NewDeploymentsRepository(db, testLogger()).Add(context.Background(), d))
	_, err := db.Exec(`UPDATE deployments SET next_attempt_at = now() - interval '1 minute' WHERE id = $1`, d.ID())
	require.NoError(t, err)
	return d.ID()
}

type legRow struct {
	Status       string  `db:"status"`
	WorkerID     *string `db:"worker_id"`
	Outcome      *string `db:"outcome"`
	RetryCount   int     `db:"retry_count"`
	ErrorMessage *string `db:"error_message"`
}

func readLeg(t *testing.T, db *sqlx.DB, id uuid.UUID) legRow {
	t.Helper()
	var row legRow
	require.NoError(t, db.Get(&row, `SELECT status, worker_id, outcome, retry_count, error_message FROM deployments WHERE id = $1`, id))
	return row
}

// Each leg's node is handed to the tenant's worker: its recipe, from the real
// recipe builder, goes into a Run intent with where each of its files is
// kept, the row moves to starting on that worker, and nothing is published:
// the worker's exit record settles the node.
func TestLaunch_HandsEachLegsNodeToTheTenantsWorker(t *testing.T) {
	for _, c := range legCases {
		t.Run(string(c.mode), func(t *testing.T) {
			db, cleanup := setupPostgres(t)
			defer cleanup()
			registerWorkerOf(t, db, legTenant)
			id := seedLeg(t, db, c.mode, false)

			require.NoError(t, legDispatcher(t, db).ProcessBatch(context.Background()))

			row := readLeg(t, db, id)
			assert.Equal(t, "starting", row.Status)
			require.NotNil(t, row.WorkerID)
			assert.Equal(t, "worker", *row.WorkerID)
			var intent struct {
				Kind   string `db:"kind"`
				Recipe []byte `db:"recipe"`
				Files  []byte `db:"files"`
			}
			require.NoError(t, db.Get(&intent, `SELECT kind, recipe, files FROM worker_intents WHERE deployment_id = $1`, id))
			assert.Equal(t, "run", intent.Kind)
			r, err := recipe.Decode(intent.Recipe)
			require.NoError(t, err)
			assert.Equal(t, string(c.mode), r.Job.Labels["mode"])
			assert.Equal(t, legRelease, r.Job.Labels["release-id"])
			assert.NotContains(t, string(intent.Recipe), "s3://", "the recipe never says where a file is stored")
			var files map[string]map[string]any
			require.NoError(t, json.Unmarshal(intent.Files, &files))
			switch c.mode {
			case model.ModeValidation:
				assert.Equal(t, "s3://continuo/shop/rel-legs-1/compiled/model.shop.orders.sql", files[model.CandidateInput]["location"])
			case model.ModeSeedBuild:
				assert.Equal(t, "s3://continuo/shop/rel-legs-1/partial_parse.candidate.msgpack", files[model.ParseCacheInput]["location"])
			default:
				assert.Equal(t, map[string]any{"location": "s3://continuo/shop/rel-legs-1/compiled/", "output": true, "folder": true},
					files[model.CompiledCodeOutput], "the compiled code archive is kept member by member in the folder")
			}
			assert.Zero(t, outboxCountByType(t, db, c.completed), "nothing is published until the worker answers")
		})
	}
}

// A request whose Job cannot run (an install with no validation image or
// warehouse Secret), and a node whose command cannot be read, fail the node
// at once, before any Run intent, and settle its leg: the leg's result is
// written, as it is the release's last node.
func TestLaunch_ALegsNodeThatCanNeverRunFailsAndSettlesItsLeg(t *testing.T) {
	for _, c := range legCases {
		for _, broken := range []bool{false, true} {
			name := string(c.mode) + "/refused"
			if broken {
				name = string(c.mode) + "/unreadable"
			}
			t.Run(name, func(t *testing.T) {
				db, cleanup := setupPostgres(t)
				defer cleanup()
				registerWorkerOf(t, db, legTenant)
				id := seedLeg(t, db, c.mode, broken)
				d := legDispatcher(t, db)
				t.Setenv("VALIDATION_IMAGE", "")
				t.Setenv("VALIDATION_WAREHOUSE_SECRET", "")

				require.NoError(t, d.ProcessBatch(context.Background()))

				row := readLeg(t, db, id)
				assert.Equal(t, "failed", row.Status)
				require.NotNil(t, row.Outcome)
				assert.Equal(t, "failed", *row.Outcome)
				var runs int
				require.NoError(t, db.Get(&runs, `SELECT count(*) FROM worker_intents WHERE deployment_id = $1`, id))
				assert.Zero(t, runs)
				assert.Equal(t, 1, outboxCountByType(t, db, c.completed), "the leg's result is written")
			})
		}
	}
}

// A tenant with no registered worker leaves the node pending, holding no Job
// capacity, to be tried again with a growing wait.
func TestLaunch_ALegsNodeOfATenantWithNoWorkerIsTriedAgain(t *testing.T) {
	for _, c := range legCases {
		t.Run(string(c.mode), func(t *testing.T) {
			db, cleanup := setupPostgres(t)
			defer cleanup()
			id := seedLeg(t, db, c.mode, false)

			require.NoError(t, legDispatcher(t, db).ProcessBatch(context.Background()))

			row := readLeg(t, db, id)
			assert.Equal(t, "pending", row.Status)
			assert.Equal(t, 1, row.RetryCount)
			require.NotNil(t, row.ErrorMessage)
			assert.Contains(t, *row.ErrorMessage, "no worker of tenant acme is registered")
			assert.Zero(t, outboxCountByType(t, db, c.completed))
		})
	}
}

// A tenant with no registered worker on a node's last try fails the node
// and settles its leg: the leg's result is written, so a release check never
// waits on a tenant that has no worker.
func TestLaunch_ALegsNodeOfATenantWithNoWorkerFailsOnItsLastTry(t *testing.T) {
	for _, c := range legCases {
		t.Run(string(c.mode), func(t *testing.T) {
			db, cleanup := setupPostgres(t)
			defer cleanup()
			id := seedLeg(t, db, c.mode, false)
			_, err := db.Exec(`UPDATE deployments SET retry_count = max_retries - 1 WHERE id = $1`, id)
			require.NoError(t, err)

			require.NoError(t, legDispatcher(t, db).ProcessBatch(context.Background()))

			row := readLeg(t, db, id)
			assert.Equal(t, "failed", row.Status)
			require.NotNil(t, row.Outcome)
			assert.Equal(t, "failed", *row.Outcome)
			require.NotNil(t, row.ErrorMessage)
			assert.Contains(t, *row.ErrorMessage, "no worker of tenant acme is registered")
			assert.Equal(t, 1, outboxCountByType(t, db, c.completed), "the leg's result is written")
		})
	}
}
