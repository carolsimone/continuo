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

	// A release of the dbt project ends after about a minute, and the whole
	// schedule runs in half a minute.
	schemaCheckReleaseWait  = 5 * time.Minute
	schemaCheckScheduleWait = 5 * time.Minute
)

// schemaCheckProject is one of the projects a test releases. kind is the kind its
// release declares, "" for a dbt project, which declares none, and repositoryID and
// repository are what the token of its CI says.
type schemaCheckProject struct {
	name, kind, repositoryID, repository string
}

// fixtureSchedule is a schedule a test runs, and the folders of the projects whose
// nodes are on it.
type fixtureSchedule struct {
	name  string
	parts []string
}

// schemaCheckFixture is what a test releases on a schemaCheckStack.
type schemaCheckFixture struct {
	// files holds the test's files under folder, which is also their place on disk:
	// one folder for each project, and releases/<name>/<project> for the files of
	// a release. A dbt project's tables are in models/tables, snapshots and seeds,
	// its views in models/views.
	files  embed.FS
	folder string
	// projects holds the projects by the folder of their files.
	projects map[string]schemaCheckProject
	// schedules holds the schedules the test runs, in this order.
	schedules []fixtureSchedule
	// rawTables names the tables of e2e_raw the projects read and none of them
	// builds, and load makes and fills them.
	rawTables, load []string
}

//go:embed fixtures/schema-check/Dockerfile fixtures/schema-check/warehouse.py
//go:embed fixtures/schema-check/dbt fixtures/schema-check/python fixtures/schema-check/releases
var schemaCheckRepo embed.FS

// schemaCheckProjects is the fixture of the schema check test.
var schemaCheckProjects = schemaCheckFixture{
	files:  schemaCheckRepo,
	folder: schemaCheckFixtures,
	projects: map[string]schemaCheckProject{
		"dbt":    {schemaCheckDbtProject, "", e2eDbtRepositoryID, "carolsimone/continuo-demo"},
		"python": {schemaCheckPythonProject, "python", e2ePyRepositoryID, "carolsimone/continuo-py-demo"},
	},
	schedules: []fixtureSchedule{{schemaCheckSchedule, []string{"dbt", "python"}}},
	rawTables: []string{"schema_check_orders", "schema_check_hook_calls", "schema_check_rates"},
	load: []string{
		`CREATE TABLE e2e_raw.schema_check_orders (id integer, country varchar(10), code varchar(10), amount decimal(12,2))`,
		`INSERT INTO e2e_raw.schema_check_orders VALUES (1, 'DE', 'ab', 60000.00), (2, 'DE', 'cd', 60000.00), (3, 'TEST', 'ef', 1.00)`,
		`CREATE TABLE e2e_raw.schema_check_hook_calls (hook varchar(20))`,
		`CREATE TABLE e2e_raw.schema_check_rates (id integer, rate decimal(12,2), currency varchar(3))`,
		`INSERT INTO e2e_raw.schema_check_rates VALUES (1, 1.25, 'EUR')`,
	},
}

// schemaCheckCase is one release. Its files are the live ones with those of
// releases/<name> on top.
type schemaCheckCase struct {
	name string
	// rejectedFor holds texts of the message the release is rejected with. A
	// release with none goes live.
	rejectedFor []string
	// before runs before the release is sent, whenLive once it is live, and
	// afterRun once the whole schedule has run on it, which happens after each
	// release that goes live.
	before, whenLive, afterRun func(t *testing.T, ctx context.Context, s *schemaCheckStack)
}

// schemaCheckCases holds every release, in the order they are sent.
func schemaCheckCases() []schemaCheckCase {
	return []schemaCheckCase{
		{
			name: "enforced-contract",
			afterRun: func(t *testing.T, ctx context.Context, s *schemaCheckStack) {
				s.requireRows(t, ctx, `SELECT code, customers FROM e2e_schema.sc_customer_codes`,
					[]string{"ab", "1"}, []string{"cd", "1"}, []string{"ef", "1"})
			},
		},
		{
			// The project's own dbt refuses SQL that gives a column another type than
			// the model's enforced contract, as it does in production.
			name:        "another-type-than-the-contract",
			rejectedFor: []string{"sc_customers", "data type mismatch"},
		},
		{
			name: "snapshot",
			before: func(t *testing.T, ctx context.Context, s *schemaCheckStack) {
				s.load(t, ctx, `INSERT INTO e2e_raw.schema_check_orders VALUES (4, 'FR', 'gh', 2.00)`)
			},
			afterRun: func(t *testing.T, ctx context.Context, s *schemaCheckStack) {
				s.requireRows(t, ctx, `SELECT id, country FROM e2e_schema.sc_current_orders`,
					[]string{"1", "DE"}, []string{"2", "DE"}, []string{"3", "TEST"}, []string{"4", "FR"})
			},
		},
		{
			name: "hooks",
			whenLive: func(t *testing.T, ctx context.Context, s *schemaCheckStack) {
				s.requireRows(t, ctx, `SELECT hook FROM e2e_raw.schema_check_hook_calls`)
			},
			afterRun: func(t *testing.T, ctx context.Context, s *schemaCheckStack) {
				s.requireRows(t, ctx, `SELECT hook FROM e2e_raw.schema_check_hook_calls`,
					[]string{"on-run-start"}, []string{"pre-hook"}, []string{"post-hook"}, []string{"on-run-end"})
			},
		},
		{
			name: "views-on-a-python-table",
			afterRun: func(t *testing.T, ctx context.Context, s *schemaCheckStack) {
				s.requireRows(t, ctx, `SELECT id, rate FROM e2e_schema.sc_rate_values`, []string{"1", "1.25"})
				s.load(t, ctx, `INSERT INTO e2e_raw.schema_check_rates VALUES (3, 3.75, 'CHF')`)
				s.runSchedules(t, ctx)
				for _, view := range []string{"sc_rate_list", "sc_rate_values"} {
					s.requireRows(t, ctx, `SELECT id, rate FROM e2e_schema.`+view, []string{"1", "1.25"}, []string{"3", "3.75"})
				}
			},
		},
		{
			name: "python-replace",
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
// login owns. Each case then releases one of the two projects with a few files
// changed. After each release that goes live the whole schedule runs again, and
// every node is green. A rejected release leaves the live files as they were. Each
// release builds on the ones before it, so the first case that fails ends the test.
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

	s := newSchemaCheckStack(t, ctx, clients, schemaCheckProjects)
	defer s.restore(t)
	if s.engine == "postgres" {
		s.load(t, ctx, `GRANT INSERT ON e2e_raw.schema_check_hook_calls TO `+warehouseLoginOf(schemaCheckDbtProject))
	}

	for _, part := range []string{"dbt", "python"} {
		ended := s.release(t, ctx, "first", part, s.live)
		require.Equal(t, "promoted", ended.status, "the first release of the %s project: %s", part, ended.message)
	}
	s.runSchedules(t, ctx)

	for _, c := range schemaCheckCases() {
		passed := t.Run(c.name, func(t *testing.T) { s.runCase(t, ctx, c) })
		if !passed {
			t.Fatalf("the cases after %s did not run: each release builds on the ones before it", c.name)
		}
	}
}

// runCase releases c and checks how the release ends.
func (s *schemaCheckStack) runCase(t *testing.T, ctx context.Context, c schemaCheckCase) {
	t.Helper()
	files, parts := s.filesOf(t, c.name)
	require.Len(t, parts, 1, "the case %s changes one project", c.name)
	if c.before != nil {
		c.before(t, ctx, s)
	}
	ended := s.release(t, ctx, c.name, parts[0], files)
	if len(c.rejectedFor) > 0 {
		require.Equal(t, "rejected", ended.status, "how the release ends")
		for _, text := range c.rejectedFor {
			assert.Contains(t, ended.message, text, "why the release is rejected")
		}
		return
	}
	require.Equal(t, "promoted", ended.status, "how the release ends: %s", ended.message)
	if c.whenLive != nil {
		c.whenLive(t, ctx, s)
	}
	s.runSchedules(t, ctx)
	if c.afterRun != nil {
		c.afterRun(t, ctx, s)
	}
}

// schemaCheckStack is the stack a test releases its fixture on, and what it has
// live there.
type schemaCheckStack struct {
	clients *testClients
	fixture schemaCheckFixture
	engine  string
	// base is the image every project builds on, whose dbt environment also
	// runs the test's SQL, and env what opens the warehouse there, each
	// KEY=value.
	base string
	env  []string
	// live holds the files of the live projects, each under its folder, and
	// releaseID names the last release that went live.
	live      fstest.MapFS
	releaseID string
}

// newSchemaCheckStack builds the image every project builds on, empties the
// live release and the production pointers, and loads the tables no project
// builds, which the projects read.
func newSchemaCheckStack(t *testing.T, ctx context.Context, clients *testClients, fixture schemaCheckFixture) *schemaCheckStack {
	t.Helper()
	engine := warehouseEngine()
	s := &schemaCheckStack{clients: clients, fixture: fixture, engine: engine,
		base: "continuo-e2e-schema-check-base:" + engine, live: fstest.MapFS{}}
	for part := range fixture.projects {
		s.overlay(t, s.live, part, part)
	}

	dockerBuild(t, ctx, nil, "--build-arg", "ENGINE="+engine, "-t", s.base, schemaCheckBaseContext)
	s.env = schemaCheckWarehouseEnv(t, ctx, engine)

	for _, schedule := range fixture.schedules {
		cleanupTestData(t, ctx, clients, schedule.name)
	}
	resetReleaseControllerQueue(t, ctx, clients)
	_, err := clients.releaseDB.ExecContext(ctx, "DELETE FROM production_pointers")
	require.NoError(t, err, "clear production_pointers")
	seedLiveRelease(t, ctx, clients, nil)

	s.dropTables(t, ctx)
	s.load(t, ctx, fixture.load...)
	return s
}

// restore removes what the test left. On Postgres, where the stack runs the
// whole suite, it also announces the default topology again for the next test.
func (s *schemaCheckStack) restore(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	if s.releaseID != "" {
		waitForReleaseRunsToEnd(t, ctx, s.clients, s.releaseID, 2*time.Minute)
	}
	for _, project := range s.fixture.projects {
		if _, err := s.clients.releaseDB.ExecContext(ctx, `DELETE FROM production_pointers WHERE project_name = $1`, project.name); err != nil {
			t.Errorf("cleanup: delete the production pointer of %s: %v", project.name, err)
		}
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
	root := path.Join(s.fixture.folder, folder)
	require.NoError(t, fs.WalkDir(s.fixture.files, root, func(p string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		body, err := s.fixture.files.ReadFile(p)
		files[path.Join(part, strings.TrimPrefix(p, root+"/"))] = &fstest.MapFile{Data: body}
		return err
	}), "read %s", root)
}

// addDbtProfiles gives the dbt projects in the folders parts the dbt profile and the
// schema macro of the schema check's dbt project, since all reach the same warehouse.
func (s *schemaCheckStack) addDbtProfiles(t *testing.T, parts ...string) {
	t.Helper()
	for _, name := range []string{"profiles.yml", "macros/generate_schema_name.sql"} {
		body, err := schemaCheckRepo.ReadFile(path.Join(schemaCheckFixtures, "dbt", name))
		require.NoError(t, err)
		for _, part := range parts {
			s.live[path.Join(part, name)] = &fstest.MapFile{Data: body}
		}
	}
}

// filesOf returns the live files with those of releases/<name> on top, and the
// folders of the projects they change.
func (s *schemaCheckStack) filesOf(t *testing.T, name string) (fstest.MapFS, []string) {
	t.Helper()
	folder := path.Join("releases", name)
	entries, err := s.fixture.files.ReadDir(path.Join(s.fixture.folder, folder))
	require.NoError(t, err, "the files of the release %s", name)
	files := maps.Clone(s.live)
	var parts []string
	for _, entry := range entries {
		parts = append(parts, entry.Name())
		s.overlay(t, files, path.Join(folder, entry.Name()), entry.Name())
	}
	return files, parts
}

// schemaCheckRelations lists the tables and the views the nodes of files build,
// each sorted and named once. The ephemeral models, in models/inlined/, build
// neither.
func schemaCheckRelations(t *testing.T, files fs.FS) (tables, views []string) {
	t.Helper()
	require.NoError(t, fs.WalkDir(files, ".", func(name string, _ fs.DirEntry, err error) error {
		folder, file := path.Split(name)
		model, isSQL := strings.CutSuffix(file, ".sql")
		seed, isCSV := strings.CutSuffix(file, ".csv")
		contract, isContract := strings.CutSuffix(file, ".odcs.yaml")
		switch {
		case isSQL && (strings.HasSuffix(folder, "/models/tables/") || strings.HasSuffix(folder, "/snapshots/")):
			tables = append(tables, model)
		case isSQL && strings.HasSuffix(folder, "/models/views/"):
			views = append(views, model)
		case isCSV && strings.HasSuffix(folder, "/seeds/"):
			tables = append(tables, seed)
		case isContract:
			tables = append(tables, contract)
		}
		return err
	}), "list the nodes of the files")
	slices.Sort(tables)
	slices.Sort(views)
	return slices.Compact(tables), slices.Compact(views)
}

// schemaCheckRelease is how one release ended. message says why it was
// rejected.
type schemaCheckRelease struct {
	status, message string
}

// release builds the image of the project in the folder part from files, sends the
// release as the CI of its team does, and waits until it ends.
func (s *schemaCheckStack) release(t *testing.T, ctx context.Context, name, part string, files fstest.MapFS) schemaCheckRelease {
	t.Helper()
	started := time.Now()
	project := s.fixture.projects[part]
	tag := name + "-" + uuid.NewString()[:8]
	releaseID := "e2e-sc-" + tag
	image := "localhost:5001/" + project.name + ":" + tag

	target := "dbt"
	if project.kind != "" {
		target = project.kind
	}
	dockerBuild(t, ctx, schemaCheckContext(t, files), "--build-arg", "BASE="+s.base, "--build-arg", "PROJECT="+part,
		"--target", target, "-t", image, "-")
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
	t.Logf("release %s of %s ended %s after %s; message: %q",
		releaseID, project.name, ended.status, time.Since(started).Round(time.Second), ended.message)
	if ended.status == "promoted" {
		s.live, s.releaseID = files, releaseID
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

// startSchedule starts a run of a whole schedule.
func (s *schemaCheckStack) startSchedule(t *testing.T, schedule string) uuid.UUID {
	t.Helper()
	runID, err := uuid.Parse(startManualRunHTTP(t, s.clients.uiBase, schedule))
	require.NoError(t, err)
	return runID
}

// waitForGreenRun waits until every task of the run succeeded and the run has
// ended, since continuo starts no second run of a schedule while one is active.
// It requires that the run has one task for each live node of the schedule's projects:
// a node is on the schedule, or it is a view below a Python table the run builds new,
// so the run builds the view again.
func (s *schemaCheckStack) waitForGreenRun(t *testing.T, ctx context.Context, schedule fixtureSchedule, runID uuid.UUID) {
	t.Helper()
	files := maps.Clone(s.live)
	maps.DeleteFunc(files, func(name string, _ *fstest.MapFile) bool {
		part, _, _ := strings.Cut(name, "/")
		return !slices.Contains(schedule.parts, part)
	})
	tables, views := schemaCheckRelations(t, files)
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

// runSchedules runs every schedule of the fixture, one after the other, on the live
// release and requires that every node is green.
func (s *schemaCheckStack) runSchedules(t *testing.T, ctx context.Context) {
	t.Helper()
	for _, schedule := range s.fixture.schedules {
		waitForRunControllerToApply(t, ctx, s.clients, s.releaseID, schedule.name, 2*time.Minute)
		started := time.Now()
		s.waitForGreenRun(t, ctx, schedule, s.startSchedule(t, schedule.name))
		t.Logf("the whole schedule %s ran green in %s", schedule.name, time.Since(started).Round(time.Second))
	}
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
	tables, views := schemaCheckRelations(t, s.fixture.files)
	liveTables, liveViews := schemaCheckRelations(t, s.live)
	cascade := ""
	if s.engine == "postgres" {
		cascade = " CASCADE"
	}
	var statements []string
	for _, view := range slices.Concat(views, liveViews) {
		statements = append(statements, `DROP VIEW IF EXISTS e2e_schema.`+view+cascade)
	}
	for _, table := range slices.Concat(tables, liveTables) {
		statements = append(statements, `DROP TABLE IF EXISTS e2e_schema.`+table)
	}
	for _, table := range s.fixture.rawTables {
		statements = append(statements, `DROP TABLE IF EXISTS e2e_raw.`+table)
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
