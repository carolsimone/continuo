package e2e

import (
	"bytes"
	"context"
	"embed"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io/fs"
	"maps"
	"net/http"
	"os/exec"
	"path"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	schemaCheckDbtProject    = "schema-check-dbt"
	schemaCheckPythonProject = "schema-check-python"
	// schemaCheckSchedule is the schedule of every node of both projects but the
	// dbt project's views. Those are on the schedule schema-check-views, which the
	// test never runs: the runs that build the Python table they read again also
	// build them.
	schemaCheckSchedule = "schema-check"
	// schemaCheckFixtures is the folder of the test's files, in
	// schemaCheckRepo and on disk. Its README.md describes them.
	schemaCheckFixtures = "fixtures/schema-check"
	// schemaCheckBaseContext is the folder the image both projects build on is
	// built from.
	schemaCheckBaseContext = "/app/tests/empty-table-identity"

	// schemaCheckPauseSeconds is how long the run of the old code stays in
	// progress. A release of the Python project goes live in about a third of
	// that.
	schemaCheckPauseSeconds = 60

	// A release of the dbt project ends after about a minute, and the whole
	// schedule runs in half a minute, longer by the pause for the run of the old
	// code.
	schemaCheckReleaseWait  = 5 * time.Minute
	schemaCheckScheduleWait = 5 * time.Minute
)

// schemaCheckProject is one of the two projects the test releases. kind is the
// kind its release declares, "" for a dbt project, which declares none, and
// repositoryID and repository are what the token of its CI says.
type schemaCheckProject struct {
	name, kind, repositoryID, repository string
}

// schemaCheckProjects holds the two projects by the folder of their files.
var schemaCheckProjects = map[string]schemaCheckProject{
	"dbt":    {schemaCheckDbtProject, "", e2eDbtRepositoryID, "carolsimone/continuo-demo"},
	"python": {schemaCheckPythonProject, "python", e2ePyRepositoryID, "carolsimone/continuo-py-demo"},
}

//go:embed fixtures/schema-check/Dockerfile fixtures/schema-check/warehouse.py
//go:embed fixtures/schema-check/dbt fixtures/schema-check/python fixtures/schema-check/releases
var schemaCheckRepo embed.FS

// schemaCheckOutcome is how a release ends: rejected, or live. says holds the
// texts its message holds: why it is rejected, or what it warns of. A live
// release with no text has no warning.
type schemaCheckOutcome struct {
	rejected bool
	says     []string
}

func goesLive() schemaCheckOutcome { return schemaCheckOutcome{} }

func goesLiveWithWarning(says ...string) schemaCheckOutcome { return schemaCheckOutcome{says: says} }

func isRejected(says ...string) schemaCheckOutcome {
	return schemaCheckOutcome{rejected: true, says: says}
}

// schemaCheckCase is one release. Its files are the live ones with those of
// releases/<name> on top.
type schemaCheckCase struct {
	name string
	// waitsFor is the issue whose step makes the case pass, which has not been
	// built yet: the case is skipped and names it. 0 runs the case.
	waitsFor int
	// only names the one engine the case is about, "" for every engine.
	only string
	// outcome is how the release ends, and outcomeOn how it ends on an engine
	// where that differs.
	outcome   schemaCheckOutcome
	outcomeOn map[string]schemaCheckOutcome
	// before runs before the release is sent, whenLive once it is live, and
	// afterRun once the whole schedule has run on it, which happens after each
	// release that goes live without a warning.
	before, whenLive, afterRun func(t *testing.T, ctx context.Context, s *schemaCheckStack)
}

// schemaCheckCases holds every release, in the order they are sent.
func schemaCheckCases() []schemaCheckCase {
	return []schemaCheckCase{
		{
			name:    "enforced-contract",
			outcome: goesLive(),
			afterRun: func(t *testing.T, ctx context.Context, s *schemaCheckStack) {
				s.requireRows(t, ctx, `SELECT code, customers FROM e2e_schema.sc_customer_codes`,
					[]string{"ab", "1"}, []string{"cd", "1"}, []string{"ef", "1"})
			},
		},
		{
			name:    "snapshot",
			outcome: goesLive(),
			before: func(t *testing.T, ctx context.Context, s *schemaCheckStack) {
				s.load(t, ctx, `INSERT INTO e2e_raw.schema_check_orders VALUES (4, 'FR', 'gh', 2.00)`)
			},
			afterRun: func(t *testing.T, ctx context.Context, s *schemaCheckStack) {
				s.requireRows(t, ctx, `SELECT id, country FROM e2e_schema.sc_current_orders`,
					[]string{"1", "DE"}, []string{"2", "DE"}, []string{"3", "TEST"}, []string{"4", "FR"})
			},
		},
		{
			name:    "hooks",
			outcome: goesLive(),
			whenLive: func(t *testing.T, ctx context.Context, s *schemaCheckStack) {
				s.requireRows(t, ctx, `SELECT hook FROM e2e_raw.schema_check_hook_calls`)
			},
			afterRun: func(t *testing.T, ctx context.Context, s *schemaCheckStack) {
				s.requireRows(t, ctx, `SELECT hook FROM e2e_raw.schema_check_hook_calls`,
					[]string{"on-run-start"}, []string{"pre-hook"}, []string{"post-hook"}, []string{"on-run-end"})
			},
		},
		{
			name:    "contract-too-small",
			outcome: isRejected("sc_customers", "amount", "(14,2)", "(12,2)"),
		},
		{
			// Only Postgres keeps the size of a text in a table.
			name:    "text-without-size",
			only:    "postgres",
			outcome: goesLiveWithWarning("sc_customers", "code", "(10)"),
		},
		{
			name:      "sum-in-a-small-number",
			outcome:   goesLiveWithWarning("sc_by_country", "total", "(7,2)", "decimal(38,2)"),
			outcomeOn: map[string]schemaCheckOutcome{"duckdb": isRejected("sc_by_country", "total", "(7,2)", "decimal(38,2)")},
		},
		{
			name:    "sum-in-the-largest-number",
			outcome: goesLive(),
			afterRun: func(t *testing.T, ctx context.Context, s *schemaCheckStack) {
				s.requireRows(t, ctx, `SELECT total FROM e2e_schema.sc_by_country WHERE country = 'DE'`, []string{"120000.00"})
			},
		},
		{
			name:    "node-below-too-small",
			outcome: isRejected("sc_price_list", "unit_price", "(12,2)"),
		},
		{
			name:     "filter",
			waitsFor: 1438,
			outcome:  goesLive(),
			afterRun: func(t *testing.T, ctx context.Context, s *schemaCheckStack) {
				s.requireRows(t, ctx, `SELECT id FROM e2e_schema.sc_sales WHERE country = 'TEST'`)
				s.requireRows(t, ctx, `SELECT id FROM e2e_schema.sc_sales_log WHERE country = 'TEST'`, []string{"3"})
			},
		},
		{
			name:     "new-column-in-an-incremental-table",
			waitsFor: 1438,
			outcome:  goesLiveWithWarning("sc_events", "amount", "backfill"),
		},
		{
			name:    "views-on-a-python-table",
			outcome: goesLive(),
			afterRun: func(t *testing.T, ctx context.Context, s *schemaCheckStack) {
				s.requireRows(t, ctx, `SELECT id, rate FROM e2e_schema.sc_rate_values`, []string{"1", "1.25"})
				s.load(t, ctx, `INSERT INTO e2e_raw.schema_check_rates VALUES (3, 3.75, 'CHF')`)
				s.runSchedule(t, ctx)
				for _, view := range []string{"sc_rate_list", "sc_rate_values"} {
					s.requireRows(t, ctx, `SELECT id, rate FROM e2e_schema.`+view, []string{"1", "1.25"}, []string{"3", "3.75"})
				}
			},
		},
		{
			name:    "python-replace",
			outcome: goesLive(),
			before: func(t *testing.T, ctx context.Context, s *schemaCheckStack) {
				s.load(t, ctx, `INSERT INTO e2e_raw.schema_check_rates VALUES (2, 1234567.89, 'USD')`)
			},
			afterRun: func(t *testing.T, ctx context.Context, s *schemaCheckStack) {
				for _, relation := range []string{"sc_rates", "sc_rate_list"} {
					s.requireRows(t, ctx, `SELECT id, rate, currency FROM e2e_schema.`+relation,
						[]string{"1", "1.25", "EUR"}, []string{"2", "1234567.89", "USD"}, []string{"3", "3.75", "CHF"})
				}
				s.requireRows(t, ctx, `SELECT id, rate FROM e2e_schema.sc_rate_values`,
					[]string{"1", "1.25"}, []string{"2", "1234567.89"}, []string{"3", "3.75"})
				s.requireRows(t, ctx, schemaCheckColumnsOf(s.engine, "sc_rates"), map[string][][]string{
					"postgres": {{"id", "integer"}, {"rate", "numeric(12,2)"}, {"currency", "character varying(3)"}},
					"trino":    {{"id", "integer"}, {"rate", "decimal(12,2)"}, {"currency", "varchar"}},
					"duckdb":   {{"id", "INTEGER"}, {"rate", "DECIMAL(12,2)"}, {"currency", "VARCHAR"}},
				}[s.engine]...)
			},
		},
		{
			name:     "longer-text-during-a-run",
			waitsFor: 1439,
			outcome:  goesLive(),
			before: func(t *testing.T, ctx context.Context, s *schemaCheckStack) {
				s.oldRows = s.count(t, ctx, `SELECT count(*) FROM e2e_schema.sc_payments WHERE id = 1`)
				s.load(t, ctx, fmt.Sprintf(`UPDATE e2e_raw.schema_check_pause SET seconds = %d`, schemaCheckPauseSeconds))
				s.oldRun = s.startSchedule(t)
			},
			whenLive: func(t *testing.T, ctx context.Context, s *schemaCheckStack) {
				require.Equal(t, "running", runTaskStatus(ctx, s.clients, s.oldRun, "sc_payments"),
					"the run of the old code is still in progress when the release goes live")
				s.waitForGreenRun(t, ctx, s.oldRun)
				s.load(t, ctx, `UPDATE e2e_raw.schema_check_pause SET seconds = 0`,
					`INSERT INTO e2e_raw.schema_check_payments VALUES (2, 'LONGVALUE')`)
			},
			afterRun: func(t *testing.T, ctx context.Context, s *schemaCheckStack) {
				s.requireRows(t, ctx, `SELECT code FROM e2e_schema.sc_payments WHERE id = 2`, []string{"LONGVALUE"})
				require.Equal(t, s.oldRows+2, s.count(t, ctx, `SELECT count(*) FROM e2e_schema.sc_payments WHERE id = 1`),
					"the table keeps its rows, and the old run and the next one added one each")
			},
		},
		{
			name:     "view-made-by-hand",
			waitsFor: 1439,
			outcome:  goesLive(),
			before: func(t *testing.T, ctx context.Context, s *schemaCheckStack) {
				// The project's login owns the view, so it may drop it.
				s.sql(t, ctx, warehouseLoginOf(schemaCheckPythonProject),
					`CREATE VIEW e2e_schema.sc_fees_by_hand AS SELECT id, fee FROM e2e_schema.sc_fees`)
				s.load(t, ctx, `INSERT INTO e2e_raw.schema_check_fees VALUES (2, 1234567.89)`)
			},
			afterRun: func(t *testing.T, ctx context.Context, s *schemaCheckStack) {
				s.requireRows(t, ctx, `SELECT fee FROM e2e_schema.sc_fees WHERE id = 2`, []string{"1234567.89"})
				if s.engine != "postgres" {
					s.requireRows(t, ctx, `SELECT fee FROM e2e_schema.sc_fees_by_hand WHERE id = 2`, []string{"1234567.89"})
					return
				}
				s.requireRows(t, ctx, `SELECT table_name FROM information_schema.views WHERE table_name = 'sc_fees_by_hand'`)
				require.Contains(t, s.logsOfRelease(t, ctx), "sc_fees_by_hand", "the log names the deleted view")
			},
		},
	}
}

// schemaCheckColumnsOf is the query that reads the columns of a table of
// e2e_schema, in no order, each with its type and size as engine writes them.
func schemaCheckColumnsOf(engine, table string) string {
	if engine == "postgres" {
		return fmt.Sprintf(`SELECT attname, format_type(atttypid, atttypmod) FROM pg_attribute
			WHERE attrelid = 'e2e_schema.%s'::regclass AND attnum > 0 AND NOT attisdropped`, table)
	}
	return fmt.Sprintf(`SELECT column_name, data_type FROM information_schema.columns
		WHERE table_schema = 'e2e_schema' AND table_name = '%s'`, table)
}

// TestE2E_SchemaCheck_EndsEveryReleaseAsWrittenByHand sends one release after
// another through continuo, the way a team's CI does, and checks how each ends
// against a result written by hand. It runs on the warehouse engine of the
// stack: Postgres, Trino over Iceberg, or DuckDB over DuckLake.
//
// A dbt project and a Python project start live, both through a release check,
// and their whole schedule runs green. Each run of it also builds the views below
// the Python project's table, which are on another schedule and which another
// login owns. Each case then releases one of the two
// projects with a few files changed. After each release that goes live without
// a warning the whole schedule runs again, and every node is green. A rejected
// release leaves the live files as they were. Each release builds on the ones
// before it, so the first case that fails ends the test.
func TestE2E_SchemaCheck_EndsEveryReleaseAsWrittenByHand(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Minute)
	defer cancel()

	clients := setupClients(t, ctx)
	verifyComponentsHealthy(t)
	verifyK8sAvailable(t, ctx)
	requireReleaseControllerHealthy(t, clients)

	s := newSchemaCheckStack(t, ctx, clients)
	defer s.restore(t)

	for _, part := range []string{"dbt", "python"} {
		ended := s.release(t, ctx, "first", part, s.live)
		require.Equal(t, "promoted", ended.status, "the first release of the %s project: %s", part, ended.message)
		require.Empty(t, ended.warnings, "the first release of the %s project has no warning", part)
	}
	s.runSchedule(t, ctx)

	for _, c := range schemaCheckCases() {
		passed := t.Run(c.name, func(t *testing.T) {
			if c.only != "" && c.only != s.engine {
				t.Skipf("the case is about %s, and the stack runs on %s", c.only, s.engine)
			}
			if c.waitsFor != 0 {
				t.Skipf("waits for https://github.com/carolsimone/continuo/issues/%d", c.waitsFor)
			}
			s.runCase(t, ctx, c)
		})
		if !passed {
			t.Fatalf("the cases after %s did not run: each release builds on the ones before it", c.name)
		}
	}
}

// runCase releases c and checks how the release ends.
func (s *schemaCheckStack) runCase(t *testing.T, ctx context.Context, c schemaCheckCase) {
	t.Helper()
	want := c.outcome
	if on, ok := c.outcomeOn[s.engine]; ok {
		want = on
	}
	files, part := s.filesOf(t, c.name)
	if c.before != nil {
		c.before(t, ctx, s)
	}
	ended := s.release(t, ctx, c.name, part, files)
	if want.rejected {
		require.Equal(t, "rejected", ended.status, "how the release ends; its warnings: %s", ended.warnings)
		for _, text := range want.says {
			assert.Contains(t, ended.message, text, "why the release is rejected")
		}
		return
	}
	require.Equal(t, "promoted", ended.status, "how the release ends: %s", ended.message)
	for _, text := range want.says {
		assert.Contains(t, ended.warnings, text, "what the release warns of")
	}
	if len(want.says) == 0 {
		require.Empty(t, ended.warnings, "the release has no warning")
	} else {
		require.JSONEq(t, ended.warnings, cliWarningsOf(t, ctx, s.releaseID), "the CLI prints the warnings the public API answers")
	}
	if c.whenLive != nil {
		c.whenLive(t, ctx, s)
	}
	if len(want.says) == 0 {
		s.runSchedule(t, ctx)
	}
	if c.afterRun != nil {
		c.afterRun(t, ctx, s)
	}
}

// schemaCheckStack is the stack the test runs on, and what it has live there.
type schemaCheckStack struct {
	clients *testClients
	engine  string
	// base is the image both projects build on, whose dbt environment also
	// runs the test's SQL, and env what opens the warehouse there, each
	// KEY=value.
	base string
	env  []string
	// live holds the files of the two live projects, under dbt/ and python/,
	// releaseID names the last release that went live, and releaseBefore the
	// one before it, whose run can still be in progress.
	live                     fstest.MapFS
	releaseID, releaseBefore string
	// oldRun is a run started before a release, and oldRows how many rows a
	// table had before it.
	oldRun  uuid.UUID
	oldRows int
}

// newSchemaCheckStack builds the image both projects build on, empties the
// live release and the production pointers, and loads the tables no project
// builds, which the projects read.
func newSchemaCheckStack(t *testing.T, ctx context.Context, clients *testClients) *schemaCheckStack {
	t.Helper()
	engine := warehouseEngine()
	s := &schemaCheckStack{clients: clients, engine: engine, base: "continuo-e2e-schema-check-base:" + engine, live: fstest.MapFS{}}
	s.overlay(t, s.live, "dbt", "dbt")
	s.overlay(t, s.live, "python", "python")

	dockerBuild(t, ctx, nil, "--build-arg", "ENGINE="+engine, "-t", s.base, schemaCheckBaseContext)
	s.env = schemaCheckWarehouseEnv(t, ctx, engine)

	cleanupTestData(t, ctx, clients, schemaCheckSchedule)
	resetReleaseControllerQueue(t, ctx, clients)
	_, err := clients.releaseDB.ExecContext(ctx, "DELETE FROM production_pointers")
	require.NoError(t, err, "clear production_pointers")
	seedLiveRelease(t, ctx, clients, nil)

	s.dropTables(t, ctx)
	s.load(t, ctx,
		`CREATE TABLE e2e_raw.schema_check_orders (id integer, country varchar(10), code varchar(10), amount decimal(12,2))`,
		`INSERT INTO e2e_raw.schema_check_orders VALUES (1, 'DE', 'ab', 60000.00), (2, 'DE', 'cd', 60000.00), (3, 'TEST', 'ef', 1.00)`,
		`CREATE TABLE e2e_raw.schema_check_prices (id integer, unit_price decimal(12,2))`,
		`INSERT INTO e2e_raw.schema_check_prices VALUES (1, 9.99)`,
		`CREATE TABLE e2e_raw.schema_check_hook_calls (hook varchar(20))`,
		`CREATE TABLE e2e_raw.schema_check_payments (id integer, code varchar(10))`,
		`INSERT INTO e2e_raw.schema_check_payments VALUES (1, 'AB')`,
		`CREATE TABLE e2e_raw.schema_check_pause (seconds integer)`,
		`INSERT INTO e2e_raw.schema_check_pause VALUES (0)`,
		`CREATE TABLE e2e_raw.schema_check_rates (id integer, rate decimal(12,2), currency varchar(3))`,
		`INSERT INTO e2e_raw.schema_check_rates VALUES (1, 1.25, 'EUR')`,
		`CREATE TABLE e2e_raw.schema_check_fees (id integer, fee decimal(12,2))`,
		`INSERT INTO e2e_raw.schema_check_fees VALUES (1, 2.50)`,
	)
	if engine == "postgres" {
		s.load(t, ctx, `GRANT INSERT ON e2e_raw.schema_check_hook_calls TO `+warehouseLoginOf(schemaCheckDbtProject))
	}
	return s
}

// restore removes what the test left. On Postgres, where the stack runs the
// whole suite, it also announces the default topology again for the next test.
func (s *schemaCheckStack) restore(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	for _, releaseID := range []string{s.releaseBefore, s.releaseID} {
		if releaseID != "" {
			waitForReleaseRunsToEnd(t, ctx, s.clients, releaseID, 2*time.Minute)
		}
	}
	if _, err := s.clients.releaseDB.ExecContext(ctx, `DELETE FROM production_pointers WHERE project_name IN ($1, $2)`,
		schemaCheckDbtProject, schemaCheckPythonProject); err != nil {
		t.Errorf("cleanup: delete the production pointers of the two projects: %v", err)
	}
	s.dropTables(t, ctx)
	if s.engine == "postgres" {
		restoreDefaultTopologyAfter(t, s.clients, s.releaseID)
	}
}

// overlay copies the files of folder, in the test's fixtures, into files under
// the folder part.
func (s *schemaCheckStack) overlay(t *testing.T, files fstest.MapFS, folder, part string) {
	t.Helper()
	root := path.Join(schemaCheckFixtures, folder)
	require.NoError(t, fs.WalkDir(schemaCheckRepo, root, func(p string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		body, err := schemaCheckRepo.ReadFile(p)
		files[path.Join(part, strings.TrimPrefix(p, root+"/"))] = &fstest.MapFile{Data: body}
		return err
	}), "read %s", root)
}

// filesOf returns the live files with those of the case on top, and the one
// project the case changes: dbt or python.
func (s *schemaCheckStack) filesOf(t *testing.T, name string) (fstest.MapFS, string) {
	t.Helper()
	folder := path.Join("releases", name)
	parts, err := schemaCheckRepo.ReadDir(path.Join(schemaCheckFixtures, folder))
	require.NoError(t, err, "the files of the case %s", name)
	require.Len(t, parts, 1, "the case %s changes one project", name)
	part := parts[0].Name()
	files := maps.Clone(s.live)
	s.overlay(t, files, path.Join(folder, part), part)
	return files, part
}

// schemaCheckRelations lists the tables and the views the nodes of files build,
// each sorted. The ephemeral models, in dbt/models/inlined/, build neither.
func schemaCheckRelations(files fstest.MapFS) (tables, views []string) {
	for name := range files {
		folder, file := path.Split(name)
		switch folder {
		case "dbt/models/tables/", "dbt/snapshots/":
			if table, isSQL := strings.CutSuffix(file, ".sql"); isSQL {
				tables = append(tables, table)
			}
		case "dbt/models/views/":
			if view, isSQL := strings.CutSuffix(file, ".sql"); isSQL {
				views = append(views, view)
			}
		case "python/contracts/":
			tables = append(tables, strings.TrimSuffix(file, ".odcs.yaml"))
		}
	}
	slices.Sort(tables)
	slices.Sort(views)
	return tables, views
}

// schemaCheckRelease is how one release ended. message says why it was
// rejected, and warnings what it warns of, "" when it warns of nothing.
type schemaCheckRelease struct {
	status, message, warnings string
}

// release builds the image of part, dbt or python, from files, sends the
// release as the CI of its team does, and waits until it ends.
func (s *schemaCheckStack) release(t *testing.T, ctx context.Context, name, part string, files fstest.MapFS) schemaCheckRelease {
	t.Helper()
	started := time.Now()
	project := schemaCheckProjects[part]
	tag := name + "-" + uuid.NewString()[:8]
	releaseID := "e2e-sc-" + tag
	image := "localhost:5001/" + project.name + ":" + tag

	dockerBuild(t, ctx, schemaCheckContext(t, files), "--build-arg", "BASE="+s.base, "--target", part, "-t", image, "-")
	digest := pushToLocalRegistry(t, ctx, project.name, tag)

	body := map[string]any{"project": project.name, "release_id": releaseID, "image_tag": tag, "image_digest": digest}
	if project.kind == "python" {
		body["kind"], body["image_tag"] = project.kind, image
		putODCSBundle(t, ctx, s.clients, project.name, releaseID, packBundleWithRuntime(t, ctx, image, project.name, files, part))
	}
	token := mintCIToken(t, project.repositoryID, project.repository, releaseID)
	status, answer := submitPublicRelease(t, s.clients, token, body)
	require.Equal(t, http.StatusAccepted, status, "send the release %s: %v", releaseID, answer)

	var ended schemaCheckRelease
	pollUntilDescribed(t, ctx, schemaCheckReleaseWait, 2*time.Second, func() (bool, error) {
		detail := getReleaseJSON(t, s.clients, releaseID)
		ended.status, _ = detail["status"].(string)
		ended.message = rejectionOf(detail)
		return ended.status == "promoted" || ended.status == "rejected", nil
	}, func() string { return fmt.Sprintf("the release %s has not ended: it is %s", releaseID, ended.status) })
	ended.warnings = warningsOf(t, getPublicRelease(t, s.clients, token, releaseID))
	t.Logf("release %s of %s ended %s after %s; message: %q; warnings: %q",
		releaseID, project.name, ended.status, time.Since(started).Round(time.Second), ended.message, ended.warnings)
	if ended.status == "promoted" {
		s.live, s.releaseID, s.releaseBefore = files, releaseID, s.releaseID
	}
	return ended
}

// rejectionOf is what a rejected release says: its reason, its detail, and the
// message of each node that did not pass.
func rejectionOf(detail map[string]any) string {
	reason, _ := detail["reject_reason"].(string)
	text, _ := detail["reject_detail"].(string)
	lines := []string{reason, text}
	results, _ := detail["per_node_results"].([]any)
	for _, raw := range results {
		result, _ := raw.(map[string]any)
		if result["status"] != "ok" {
			lines = append(lines, fmt.Sprintf("%v: %v", result["node_id"], result["detail"]))
		}
	}
	return strings.TrimSpace(strings.Join(lines, "\n"))
}

// warningsOf is the list warnings of what the public API answers about a
// release, as JSON, and "" when the list is empty.
func warningsOf(t *testing.T, release map[string]any) string {
	t.Helper()
	warnings, ok := release["warnings"].([]any)
	require.True(t, ok, "the answer has the list warnings: %v", release)
	if len(warnings) == 0 {
		return ""
	}
	raw, err := json.Marshal(warnings)
	require.NoError(t, err)
	return string(raw)
}

// cliWarningsOf is the list warnings that `continuo release warnings` prints
// of a release, as JSON.
func cliWarningsOf(t *testing.T, ctx context.Context, releaseID string) string {
	t.Helper()
	env := []string{
		"CONTINUO_RELEASE_CONTROLLER_ADDR=" + getEnv("RELEASE_CONTROLLER_HOST", "release-controller") + ":50056",
		"CONTINUO_ACTOR=e2e-cli",
	}
	var printed struct {
		Warnings json.RawMessage `json:"warnings"`
	}
	runCLI(t, ctx, buildCLI(t, ctx), env, &printed, "release", "warnings", releaseID)
	return string(printed.Warnings)
}

// startSchedule starts a run of the whole schedule.
func (s *schemaCheckStack) startSchedule(t *testing.T) uuid.UUID {
	t.Helper()
	runID, err := uuid.Parse(startManualRunHTTP(t, s.clients.uiBase, schemaCheckSchedule))
	require.NoError(t, err)
	return runID
}

// waitForGreenRun waits until every task of the run succeeded and the run has
// ended, since continuo starts no second run of a schedule while one is active.
// It requires that the run has one task for each node of the live projects: the
// tables are on its schedule, and every view is below a Python table the run
// builds new, so the run builds the view again.
func (s *schemaCheckStack) waitForGreenRun(t *testing.T, ctx context.Context, runID uuid.UUID) {
	t.Helper()
	tables, views := schemaCheckRelations(s.live)
	nodes := slices.Concat(tables, views)
	waitForTasksToSucceed(t, ctx, s.clients, runID, nodes, schemaCheckScheduleWait)
	var ran []string
	require.NoError(t, s.clients.runControllerDB.SelectContext(ctx, &ran, `SELECT table_name FROM tasks WHERE run_id = $1`, runID))
	require.ElementsMatch(t, nodes, ran, "the nodes run %s ran", runID)
	var status string
	pollUntilDescribed(t, ctx, time.Minute, 500*time.Millisecond, func() (bool, error) {
		err := s.clients.runControllerDB.GetContext(ctx, &status, `SELECT status FROM runs WHERE run_id = $1`, runID)
		return status == "succeeded", err
	}, func() string {
		return fmt.Sprintf("run %s, whose tasks all succeeded, has not ended: it is %s", runID, status)
	})
}

// runSchedule runs the whole schedule on the live release and requires that
// every node is green.
func (s *schemaCheckStack) runSchedule(t *testing.T, ctx context.Context) {
	t.Helper()
	waitForRunControllerToApply(t, ctx, s.clients, s.releaseID, schemaCheckSchedule, 2*time.Minute)
	started := time.Now()
	s.waitForGreenRun(t, ctx, s.startSchedule(t))
	t.Logf("the whole schedule ran green in %s", time.Since(started).Round(time.Second))
}

// logsOfRelease is the text of the first attempt's log of every task run since
// the last release went live.
func (s *schemaCheckStack) logsOfRelease(t *testing.T, ctx context.Context) string {
	t.Helper()
	var tasks []uuid.UUID
	require.NoError(t, s.clients.runControllerDB.SelectContext(ctx, &tasks,
		`SELECT task_id FROM tasks JOIN runs USING (run_id) WHERE runs.release_id = $1`, s.releaseID))
	var text strings.Builder
	for _, task := range tasks {
		status, body := getAttemptLog(t, ctx, s.clients, task)
		require.Equal(t, http.StatusOK, status, "the log of task %s: %s", task, body)
		text.WriteString(body + "\n")
	}
	return text.String()
}

// load runs statements in the warehouse as the owner of the tables no project
// builds, as an ingestion tool would.
func (s *schemaCheckStack) load(t *testing.T, ctx context.Context, statements ...string) {
	t.Helper()
	s.sql(t, ctx, "continuo_warehouse", statements...)
}

// requireRows requires that query gives exactly rows, in any order.
func (s *schemaCheckStack) requireRows(t *testing.T, ctx context.Context, query string, rows ...[]string) {
	t.Helper()
	require.ElementsMatch(t, rows, s.sql(t, ctx, "", query)[0], "%s", query)
}

// count returns the one number query gives.
func (s *schemaCheckStack) count(t *testing.T, ctx context.Context, query string) int {
	t.Helper()
	n, err := strconv.Atoi(s.sql(t, ctx, "", query)[0][0][0])
	require.NoError(t, err, "%s", query)
	return n
}

// sql runs statements in the warehouse, one after another, and returns the
// rows of each, every value as text. On Postgres they run as role, and as the
// superuser when role is "". The other two warehouses keep no logins apart.
func (s *schemaCheckStack) sql(t *testing.T, ctx context.Context, role string, statements ...string) [][][]string {
	t.Helper()
	asRole := s.engine == "postgres" && role != ""
	if asRole {
		statements = append([]string{"SET ROLE " + role}, statements...)
	}
	script, err := schemaCheckRepo.ReadFile(path.Join(schemaCheckFixtures, "warehouse.py"))
	require.NoError(t, err)
	input, err := json.Marshal(statements)
	require.NoError(t, err)
	args := []string{"run", "--rm", "-i"}
	for _, setting := range s.env {
		args = append(args, "-e", setting)
	}
	args = append(args, s.base, "/opt/team/bin/python", "-c", string(script))
	cmd := exec.CommandContext(ctx, "docker", args...) //nolint:gosec // the test's own arguments
	cmd.Stdin = bytes.NewReader(input)
	out, err := cmd.Output()
	require.NoError(t, err, "run %v in the warehouse: %s", statements, exitStderr(err))
	var rows [][][]string
	require.NoError(t, json.Unmarshal(out, &rows), "the rows of %v: %s", statements, out)
	require.Len(t, rows, len(statements), "one list of rows for each of %v", statements)
	if asRole {
		rows = rows[1:]
	}
	return rows
}

// dropTables drops every table and view the test, or an earlier run of it, may
// have made. A view goes before the table it reads. On Postgres, which keeps a
// view while another one reads it, it takes the views above it along.
func (s *schemaCheckStack) dropTables(t *testing.T, ctx context.Context) {
	t.Helper()
	all := maps.Clone(s.live)
	for _, c := range schemaCheckCases() {
		files, _ := s.filesOf(t, c.name)
		maps.Copy(all, files)
	}
	tables, views := schemaCheckRelations(all)
	cascade := ""
	if s.engine == "postgres" {
		cascade = " CASCADE"
	}
	var statements []string
	for _, view := range append(views, "sc_fees_by_hand") {
		statements = append(statements, `DROP VIEW IF EXISTS e2e_schema.`+view+cascade)
	}
	for _, table := range tables {
		statements = append(statements, `DROP TABLE IF EXISTS e2e_schema.`+table)
	}
	for _, table := range []string{"orders", "prices", "hook_calls", "payments", "pause", "rates", "fees"} {
		statements = append(statements, `DROP TABLE IF EXISTS e2e_raw.schema_check_`+table)
	}
	s.sql(t, ctx, "", statements...)
}

// schemaCheckWarehouseEnv is what opens the warehouse, each KEY=value: the
// keys of the dbt project's warehouse Secret. On Postgres it signs in as the
// superuser the suite uses, which may act as any login.
func schemaCheckWarehouseEnv(t *testing.T, ctx context.Context, engine string) []string {
	t.Helper()
	raw, err := kubectlOut(ctx, "get", "secret", "continuo-warehouse-"+schemaCheckDbtProject, "-o", "jsonpath={.data}")
	require.NoError(t, err, raw)
	var data map[string]string
	require.NoError(t, json.Unmarshal([]byte(raw), &data), "the keys of the warehouse Secret")
	env := []string{}
	for key, encoded := range data {
		value, err := base64.StdEncoding.DecodeString(encoded)
		require.NoError(t, err, key)
		env = append(env, key+"="+string(value))
	}
	if engine == "postgres" {
		env = append(env, "POSTGRES_USER="+getEnv("E2E_WAREHOUSE_USER", "continuo_svc"),
			"POSTGRES_PASSWORD="+getEnv("E2E_WAREHOUSE_PASSWORD", getEnv("E2E_POSTGRES_PASSWORD", "continuo")))
	}
	return env
}

// schemaCheckContext is the build context of a release's image: files and the
// Dockerfile of the fixtures, as a tar archive.
func schemaCheckContext(t *testing.T, files fstest.MapFS) *bytes.Buffer {
	t.Helper()
	dockerfile, err := schemaCheckRepo.ReadFile(path.Join(schemaCheckFixtures, "Dockerfile"))
	require.NoError(t, err)
	tree := maps.Clone(files)
	tree["Dockerfile"] = &fstest.MapFile{Data: dockerfile}
	return tarOf(t, tree)
}

// dockerBuild builds an image with args, reading the build context from
// archive when args name "-" as the context.
func dockerBuild(t *testing.T, ctx context.Context, archive *bytes.Buffer, args ...string) {
	t.Helper()
	cmd := exec.CommandContext(ctx, "docker", append([]string{"build"}, args...)...) //nolint:gosec // the test's own arguments
	// The container of the suite has docker without its buildx plugin.
	cmd.Env = append(cmd.Environ(), "DOCKER_BUILDKIT=0")
	if archive != nil {
		cmd.Stdin = archive
	}
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "docker build %v: %s", args, out)
}

// pushToLocalRegistry pushes localhost:5001/<repository>:<tag> to the local
// registry, has the kind node pull it, so a Job does not spend its start
// timeout on the pull, and returns the digest the registry holds it under. The
// image was built here, for one platform, so Docker records the digest it
// pushed, and the node pulls by that digest.
func pushToLocalRegistry(t *testing.T, ctx context.Context, repository, tag string) string {
	t.Helper()
	image := "localhost:5001/" + repository + ":" + tag
	out, err := dockerOut(ctx, "push", image)
	require.NoError(t, err, "docker push %s: %s", image, out)
	digest, err := dockerOut(ctx, "image", "inspect", "--format", "{{index .RepoDigests 0}}", image)
	require.NoError(t, err, "the digest of %s: %s", image, digest)
	_, digest, found := strings.Cut(digest, "@")
	require.True(t, found, "%s has a digest once it is pushed", image)
	out, err = dockerOut(ctx, "exec", "continuo-control-plane", "crictl", "pull", "localhost:5001/"+repository+"@"+digest)
	require.NoError(t, err, "pull %s on the kind node: %s", image, out)
	return digest
}
