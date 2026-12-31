//go:build integration

package deployer_test

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/commandcfg"
	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	"github.com/carolsimone/continuo/execution-controller/adapters/recipes"
	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/deployer"
	"github.com/carolsimone/continuo/execution-controller/service/validation"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// legRelease is the release of the legs these tests hand to the worker.
const legRelease = "rel-legs-1"

// legCases are the legs, each with the event type of its leg result.
var legCases = []struct {
	mode      model.Mode
	completed string
}{
	{model.ModeValidation, validation.EventTypeValidationCompleted},
	{model.ModeSeedBuild, validation.EventTypeSeedBuildCompleted},
	{model.ModeCompile, validation.EventTypeCompileCompleted},
	{model.ModeTableCheck, validation.EventTypeTableCheckCompleted},
}

// legRecipeBuilder is execution-controller's own recipe builder, which writes
// a recipe without reaching a cluster, configured as an install runs it.
func legRecipeBuilder(t *testing.T) *recipes.Builder {
	t.Helper()
	t.Setenv("VALIDATION_IMAGE", "ghcr.io/carolsimone/continuo-python-runtime-postgres:v0.25.0")
	t.Setenv("S3_BUCKET", "continuo")
	return recipes.New(commandcfg.Defaults(), recipes.Timeouts{Machine: time.Hour, Start: 15 * time.Minute, Leg: 30 * time.Minute}, "postgres")
}

// legDispatcher hands legs to the worker with the real recipe builder and
// worker intent repository.
func legDispatcher(t *testing.T, db *sqlx.DB) *deployer.Dispatcher {
	t.Helper()
	return newTestDispatcherWith(db, 50, deployer.DispatcherConfig{Worker: &deployer.WorkerPath{
		Recipes: legRecipeBuilder(t), NewIntents: intentFactory, Notifier: &recordingNotifier{}, StartTimeout: 15 * time.Minute,
	}}, admissionFactory)
}

// seedLeg stores tenant acme's node of the leg of mode, due now: a node
// whose recipe can be written, changed by edits, or, with broken, one whose
// command cannot be read as a node's.
func seedLeg(t *testing.T, db *sqlx.DB, mode model.Mode, broken bool, edits ...func(*command.ValidationDeployTask)) uuid.UUID {
	t.Helper()
	cmd := command.ValidationDeployTask{TenantID: legTenant, ReleaseID: legRelease, NodeID: "model.shop.orders", ProjectName: "shop", ReleaseProject: "shop",
		SchemaName: "public", TableName: "orders", NodeType: "dbt-model", ImageTag: "sha-orders",
		JobName: string(mode) + "-" + uuid.NewString()[:8], CandidateSchema: "_candidate_rel_legs_1",
		CandidateArtifactURI: "s3://continuo/tenants/acme/projects/shop/rel-legs-1/compiled/model.shop.orders.sql"}
	for _, edit := range edits {
		edit(&cmd)
	}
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
	case model.ModeTableCheck:
		cmd.NodeID, cmd.SchemaName, cmd.TableName, cmd.NodeType, cmd.CandidateSchema, cmd.CandidateArtifactURI = "shop", "", "", "", "", ""
		cmd.Tables = []string{"public.orders"}
		if broken {
			cmd = command.ValidationDeployTask{TenantID: legTenant, ReleaseID: legRelease, NodeID: cmd.NodeID}
		}
		d = model.NewTableCheckDeployment(cmd, nil, time.Now())
	default:
		cmd.NodeID, cmd.SchemaName, cmd.TableName, cmd.NodeType = "shop", "", "", ""
		cmd.ManifestS3URI = "s3://continuo/tenants/acme/projects/shop/rel-legs-1/manifest.json"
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
			if c.mode == model.ModeTableCheck {
				assert.Empty(t, intent.Files, "a table check reads and writes no file")
				assert.Zero(t, outboxCountByType(t, db, c.completed), "nothing is published until the worker answers")
				return
			}
			var files map[string]map[string]any
			require.NoError(t, json.Unmarshal(intent.Files, &files))
			switch c.mode {
			case model.ModeValidation:
				assert.Equal(t, "s3://continuo/tenants/acme/projects/shop/rel-legs-1/compiled/model.shop.orders.sql", files[model.CandidateInput]["location"])
			case model.ModeSeedBuild:
				assert.Equal(t, "s3://continuo/tenants/acme/projects/shop/rel-legs-1/partial_parse.candidate.msgpack", files[model.ParseCacheInput]["location"])
			default:
				assert.Equal(t, map[string]any{"location": "s3://continuo/tenants/acme/projects/shop/rel-legs-1/compiled/", "output": true, "folder": true},
					files[model.CompiledCodeOutput], "the compiled code archive is kept member by member in the folder")
			}
			assert.Zero(t, outboxCountByType(t, db, c.completed), "nothing is published until the worker answers")
		})
	}
}

// The Job of a changed model depends on the worker protocol of the connection it
// is handed to: the team's own dbt builds the table on a worker that runs the
// empty SQL step, and the validation runtime alone builds it on one of the
// version before.
func TestLaunch_GivesAValidationTheJobItsWorkerKnows(t *testing.T) {
	for protocol, want := range map[uint32][]string{
		workerprotocol.EmptyRunVersion:     {"mask-setup", recipe.EmptySQLContainer, "dbt-empty-run", "dbt-job"},
		workerprotocol.EmptyRunVersion - 1: {"mask-setup", "dbt-job"},
	} {
		t.Run(fmt.Sprintf("protocol %d", protocol), func(t *testing.T) {
			db, cleanup := setupPostgres(t)
			defer cleanup()
			_, err := postgres.NewWorkerConnectionRepository(db).Take(context.Background(), workerconn.Taking{
				Identity: workerconn.Identity{TenantID: legTenant, WorkerID: "worker"}, Instance: "ec-1", Protocol: protocol}, time.Minute)
			require.NoError(t, err)
			id := seedLeg(t, db, model.ModeValidation, false, func(cmd *command.ValidationDeployTask) {
				cmd.ValidationOp, cmd.DbtName = string(pkgmodel.ValidationOpBuildFromSQL), "orders"
				cmd.ManifestUniqueID, cmd.OriginalFilePath = "model.shop.orders", "models/orders.sql"
			})

			require.NoError(t, legDispatcher(t, db).ProcessBatch(context.Background()))

			var raw []byte
			require.NoError(t, db.Get(&raw, `SELECT recipe FROM worker_intents WHERE deployment_id = $1`, id))
			r, err := recipe.Decode(raw)
			require.NoError(t, err)
			var got []string
			for _, c := range r.Containers {
				got = append(got, c.Name)
			}
			assert.Equal(t, want, got)
		})
	}
}

// A validation node's row keeps the project the node belongs to and whether
// the fix changed it, and the recipe written from the stored row names that
// project and its login: a node of another project below a fix's change runs
// with that project's own login, a node the fix changed with the releasing
// project's verify login.
func TestLaunch_AValidationNodeRunsWithItsProjectsLogin(t *testing.T) {
	for name, c := range map[string]struct {
		edit    func(*command.ValidationDeployTask)
		project string
		role    pkgmodel.SecretRole
	}{
		"a node of another project below the fix's change": {func(cmd *command.ValidationDeployTask) {
			cmd.ProjectName, cmd.Fix = "finance", true
		}, "finance", pkgmodel.SecretRoleWarehouse},
		"a node the fix changed": {func(cmd *command.ValidationDeployTask) {
			cmd.Fix, cmd.ChangedByFix = true, true
		}, "shop", pkgmodel.SecretRoleWarehouseVerify},
	} {
		t.Run(name, func(t *testing.T) {
			db, cleanup := setupPostgres(t)
			defer cleanup()
			registerWorkerOf(t, db, legTenant)
			id := seedLeg(t, db, model.ModeValidation, false, c.edit)

			require.NoError(t, legDispatcher(t, db).ProcessBatch(context.Background()))

			var stored []byte
			require.NoError(t, db.Get(&stored, `SELECT recipe FROM worker_intents WHERE deployment_id = $1`, id))
			r, err := recipe.Decode(stored)
			require.NoError(t, err)
			assert.Equal(t, c.project, r.Job.Project)
			assert.Equal(t, []recipe.Role{{Name: c.role}}, r.Main().Roles)
		})
	}
}

// A request whose Job cannot run (an install with no validation image, a leg
// that names no project for its Job), and a node whose command cannot be read,
// fail the node at once, before any Run intent, and settle its leg: the leg's
// result is written, as it is the release's last node.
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
				id := seedLeg(t, db, c.mode, broken, func(cmd *command.ValidationDeployTask) { cmd.ProjectName, cmd.ReleaseProject = "", "" })
				d := legDispatcher(t, db)
				t.Setenv("VALIDATION_IMAGE", "")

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
