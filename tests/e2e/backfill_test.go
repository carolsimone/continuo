package e2e

import (
	"bytes"
	"context"
	"embed"
	"encoding/csv"
	"fmt"
	"io/fs"
	"maps"
	"path"
	"regexp"
	"slices"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/carolsimone/continuo/pkg/warehouse"
)

// backfillFixtures is the folder of the test's files, in backfillRepo and on disk.
// Its README.md describes them.
const backfillFixtures = "fixtures/backfill"

//go:embed fixtures/backfill
var backfillRepo embed.FS

// backfillProjects is the fixture of the backfill test, but for what it loads, which
// source/first.sql holds.
var backfillProjects = schemaCheckFixture{
	files:  backfillRepo,
	folder: backfillFixtures,
	projects: map[string]schemaCheckProject{
		"shop":    {"backfill-shop", "", e2eDbtRepositoryID, "carolsimone/continuo-demo"},
		"finance": {"backfill-finance", "", e2eDbtRepositoryID, "carolsimone/continuo-demo"},
		"python":  {"backfill-python", "python", e2ePyRepositoryID, "carolsimone/continuo-py-demo"},
	},
	schedules: []fixtureSchedule{
		{"backfill-shop", []string{"shop"}},
		{"backfill-finance", []string{"finance", "python"}},
	},
}

// backfillWaits says what each issue builds that a case waits for.
var backfillWaits = map[string]string{
	"#1443": "the backfill of a dbt model that a person starts",
	"#1444": "the buttons that stop a backfill or let it go on",
	"#1442": "a release that starts the backfills it needs",
	"#1445": "the backfill of a Python node",
	"#1446": "the backfill of a Python node that a person starts, and its full refresh",
	"#1513": "the backfill of a snapshot",
	"#1447": "the pull requests of the LLM that name how to load a history",
}

// backfillExample is cases.yaml, whose header says what each field holds.
type backfillExample struct {
	Loads map[string]string `yaml:"loads"`
	Cases []backfillCase    `yaml:"cases"`
}

// backfillCase is one case of cases.yaml.
type backfillCase struct {
	Case     string         `yaml:"case"`
	WaitsFor string         `yaml:"waitsFor"`
	Steps    []backfillStep `yaml:"steps"`
}

// backfillStep is one step of a case: what happens, and what must be true after it.
type backfillStep struct {
	Release   string            `yaml:"release"`
	Backfill  []string          `yaml:"backfill"`
	Press     string            `yaml:"press"`
	Table     string            `yaml:"table"`
	Way       map[string]string `yaml:"way"`
	Load      []string          `yaml:"load"`
	Meanwhile []backfillMoment  `yaml:"meanwhile"`

	Ends       string                                  `yaml:"ends"`
	Says       []string                                `yaml:"says"`
	Rows       []string                                `yaml:"rows"`
	Types      map[string]map[string]map[string]string `yaml:"types"`
	Attempts   map[int]int                             `yaml:"attempts"`
	NeverEmpty []string                                `yaml:"neverEmpty"`
	OldImage   []string                                `yaml:"oldImage"`
	Red        []string                                `yaml:"red"`
	Gone       map[string][]string                     `yaml:"gone"`
	Stale      map[string][]string                     `yaml:"stale"`
}

// backfillMoment is a step that happens while a backfill runs.
type backfillMoment struct {
	At           string `yaml:"at"`
	Fault        string `yaml:"fault"`
	backfillStep `yaml:",inline"`
}

// backfillTable is what a file of rows/ says a table holds: the columns its first line
// names, as a query selects them, and every row, each value as text and a NULL as an
// empty one.
type backfillTable struct {
	columns []string
	rows    [][]string
}

// TestE2E_Backfill_EveryCaseEndsWithTheRowsWrittenByHand holds the cases of a backfill,
// which fills a new version of a table beside production and swaps it in, against rows
// written by hand in fixtures/backfill. It runs on the warehouse engine of the stack:
// Postgres, Trino over Iceberg, or DuckDB over DuckLake.
//
// Production comes first: two dbt projects and a Python project go live through a
// release check, both schedules run twice with changes of the source in between, and
// every table has the rows of rows/start, where each case starts. A case of cases.yaml
// that waits for an issue is skipped and names it. The cases that run need nothing that
// brings the start back: the first two leave every row as it was, and the third is the
// last.
func TestE2E_Backfill_EveryCaseEndsWithTheRowsWrittenByHand(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Minute)
	defer cancel()
	example := readBackfillExample(t)

	clients := setupClients(t, ctx)
	verifyComponentsHealthy(t)
	verifyK8sAvailable(t, ctx)
	requireReleaseControllerHealthy(t, clients)

	fixture := backfillProjects
	fixture.load = backfillSource(t, "first")
	for _, statement := range fixture.load {
		if table := createdTable.FindStringSubmatch(statement); table != nil {
			fixture.rawTables = append(fixture.rawTables, table[1])
		}
	}
	s := newSchemaCheckStack(t, ctx, clients, fixture)
	defer s.restore(t)
	s.addDbtProfiles(t, "shop", "finance")

	isRight := t.Run("production-has-the-rows-written-by-hand", func(t *testing.T) {
		// Upstream first: finance reads the shop's tables.
		for _, part := range []string{"shop", "python", "finance"} {
			ended := s.release(t, ctx, part, part, s.live)
			require.Equal(t, "promoted", ended.status, "the release of the %s project: %s", part, ended.message)
		}
		s.runBackfillSchedules(t, ctx)
		s.load(t, ctx, backfillSource(t, "second")...)
		s.runBackfillSchedules(t, ctx)
		s.requireBackfillRows(t, ctx, backfillRows(t, "start"))
	})
	if !isRight {
		t.Fatal("no case ran: every case starts from production")
	}

	for _, c := range example.Cases {
		t.Run(c.Case, func(t *testing.T) {
			if c.WaitsFor != "" {
				t.Skipf("this case waits for %s, which builds %s", c.WaitsFor, backfillWaits[c.WaitsFor])
			}
			expected := backfillRows(t, "start")
			for _, step := range c.Steps {
				s.playBackfillStep(t, ctx, example, step)
				if step.Rows != nil {
					expected = backfillRows(t, append([]string{"start"}, step.Rows...)...)
				}
				s.requireBackfillRows(t, ctx, expected)
				s.requireBackfillTypes(t, ctx, step.Types)
			}
		})
	}
}

// playBackfillStep releases what step releases, requires that the release ends as it
// says, loads what it loads, and runs both schedules, unless the release is rejected.
func (s *schemaCheckStack) playBackfillStep(t *testing.T, ctx context.Context, example backfillExample, step backfillStep) {
	t.Helper()
	files, parts := s.filesOf(t, step.Release)
	ended := s.release(t, ctx, step.Release, parts[0], files)
	if step.Ends == "rejected" {
		require.Equal(t, "rejected", ended.status, "how the release %s ends", step.Release)
		for _, text := range step.Says {
			assert.Contains(t, ended.message, text, "why the release %s is rejected", step.Release)
		}
		return
	}
	require.Equal(t, "promoted", ended.status, "how the release %s ends: %s", step.Release, ended.message)
	for _, name := range step.Load {
		s.load(t, ctx, statementsOf(example.Loads[name])...)
	}
	s.runBackfillSchedules(t, ctx)
}

// runBackfillSchedules runs both schedules, the shop's first, requires that every node
// is green, and then does what the ingestion tool does after each run.
func (s *schemaCheckStack) runBackfillSchedules(t *testing.T, ctx context.Context) {
	t.Helper()
	s.runSchedules(t, ctx)
	s.load(t, ctx, backfillSource(t, "after-each-run")...)
}

// requireBackfillRows requires that each table of expected holds exactly its rows.
func (s *schemaCheckStack) requireBackfillRows(t *testing.T, ctx context.Context, expected map[string]backfillTable) {
	t.Helper()
	tables := slices.Sorted(maps.Keys(expected))
	queries := make([]string, len(tables))
	for i, table := range tables {
		queries[i] = fmt.Sprintf("SELECT %s FROM e2e_schema.%s", strings.Join(expected[table].columns, ", "), table)
	}
	for i, found := range s.sql(t, ctx, "", queries...) {
		for _, difference := range rowDifferences(expected[tables[i]].columns, expected[tables[i]].rows, found) {
			t.Errorf("%s: %s", tables[i], difference)
		}
	}
	require.False(t, t.Failed(), "the rows are not the ones written by hand")
}

// requireBackfillTypes requires the type of each column of types on the stack's engine.
func (s *schemaCheckStack) requireBackfillTypes(t *testing.T, ctx context.Context, types map[string]map[string]map[string]string) {
	t.Helper()
	for table, columns := range types {
		found := map[string]string{}
		for _, column := range s.sql(t, ctx, "", schemaCheckColumnsOf(s.engine, table))[0] {
			found[column[0]] = column[1]
		}
		for column, on := range columns {
			require.Equal(t, on[s.engine], found[column], "the type of %s.%s", table, column)
		}
	}
}

var (
	createdTable = regexp.MustCompile(`CREATE TABLE e2e_raw\.(\w+)`)
	createdView  = regexp.MustCompile(`CREATE VIEW e2e_schema\.(\w+)`)
)

// statementsOf splits a text of SQL statements at each semicolon. No value and no
// comment of the example holds one.
func statementsOf(text string) []string {
	var statements []string
	for statement := range strings.SplitSeq(text, ";") {
		if statement = strings.TrimSpace(statement); statement != "" {
			statements = append(statements, statement)
		}
	}
	return statements
}

// backfillSource is what the ingestion tool runs at one moment, from source/<name>.sql.
func backfillSource(t *testing.T, name string) []string {
	t.Helper()
	body, err := backfillRepo.ReadFile(path.Join(backfillFixtures, "source", name+".sql"))
	require.NoError(t, err)
	return statementsOf(string(body))
}

// backfillRows reads the tables of the folders of rows/. The table of a later folder
// wins.
func backfillRows(t *testing.T, folders ...string) map[string]backfillTable {
	t.Helper()
	tables := map[string]backfillTable{}
	for _, folder := range folders {
		root := path.Join(backfillFixtures, "rows", folder)
		files, err := backfillRepo.ReadDir(root)
		require.NoError(t, err, "the rows %s", folder)
		for _, file := range files {
			body, err := backfillRepo.ReadFile(path.Join(root, file.Name()))
			require.NoError(t, err)
			lines, err := csv.NewReader(bytes.NewReader(body)).ReadAll()
			require.NoError(t, err, "the rows %s/%s", folder, file.Name())
			require.NotEmpty(t, lines, "%s/%s names its columns", folder, file.Name())
			tables[strings.TrimSuffix(file.Name(), ".csv")] = backfillTable{columns: lines[0], rows: lines[1:]}
		}
	}
	return tables
}

// readBackfillExample reads cases.yaml.
func readBackfillExample(t *testing.T) backfillExample {
	t.Helper()
	body, err := backfillRepo.ReadFile(path.Join(backfillFixtures, "cases.yaml"))
	require.NoError(t, err)
	decoder := yaml.NewDecoder(bytes.NewReader(body))
	decoder.KnownFields(true)
	var example backfillExample
	require.NoError(t, decoder.Decode(&example), "cases.yaml")
	return example
}

// TestBackfillExample_ItsPartsFitEachOther keeps the data of a skipped case from going
// stale: everything a case names exists, and every release, every folder of rows and
// every load belongs to a case.
func TestBackfillExample_ItsPartsFitEachOther(t *testing.T) {
	example := readBackfillExample(t)
	projects := &schemaCheckStack{fixture: backfillProjects, live: fstest.MapFS{}}
	for part := range projects.fixture.projects {
		projects.overlay(t, projects.live, part, part)
	}
	tables, views := schemaCheckRelations(t, projects.live)
	require.ElementsMatch(t, slices.Concat(tables, views), slices.Collect(maps.Keys(backfillRows(t, "start"))), "the tables of rows/start")

	used := map[string]map[string]bool{"releases": {}, "rows": {"start": true}, "loads": {}}
	var names []string
	for _, c := range example.Cases {
		names = append(names, c.Case)
		t.Run(c.Case, func(t *testing.T) {
			if c.WaitsFor != "" {
				require.Contains(t, backfillWaits, c.WaitsFor, "the issue the case waits for")
			}
			require.NotEmpty(t, c.Steps)
			files := &schemaCheckStack{fixture: backfillProjects, live: projects.live}
			var others []string
			for _, step := range c.Steps {
				if c.WaitsFor == "" {
					require.Contains(t, []string{"live", "rejected"}, step.Ends, "a case that runs today releases in each step")
				}
				others = append(others, checkBackfillStep(t, example, files, step, others, used)...)
			}
		})
	}
	require.Len(t, slices.Compact(slices.Sorted(slices.Values(names))), len(names), "each case has a name of its own")
	for _, kind := range []string{"releases", "rows"} {
		entries, err := fs.ReadDir(backfillRepo, path.Join(backfillFixtures, kind))
		require.NoError(t, err)
		for _, entry := range entries {
			assert.Contains(t, used[kind], entry.Name(), "a case uses %s/%s", kind, entry.Name())
		}
	}
	for name := range example.Loads {
		assert.Contains(t, used["loads"], name, "a case uses the load")
	}
}

// checkBackfillStep requires that what step names exists, on top of the files that are
// live before it, and marks in used what it uses. others holds the tables and views of
// the case that no node builds: a view a person made, and a table that a swap left. It
// returns the ones step adds.
func checkBackfillStep(t *testing.T, example backfillExample, files *schemaCheckStack, step backfillStep, others []string, used map[string]map[string]bool) []string {
	t.Helper()
	if step.Release != "" {
		var parts []string
		files.live, parts = files.filesOf(t, step.Release)
		require.Len(t, parts, 1, "the release %s is of one project", step.Release)
		// A release check names its schema _candidate_e2e_sc_<release>_ and eight
		// more letters, and Postgres cuts a name after 63.
		require.LessOrEqual(t, len(step.Release), 36, "the name of the release %s", step.Release)
		used["releases"][step.Release] = true
	}
	var added []string
	for _, name := range step.Load {
		require.Contains(t, example.Loads, name)
		used["loads"][name] = true
		if view := createdView.FindStringSubmatch(example.Loads[name]); view != nil {
			added = append(added, view[1])
		}
	}
	for _, moment := range step.Meanwhile {
		require.Contains(t, []string{"in a slice", "between the slices", "after the slices", "in the swap", "all the time"}, moment.At)
		added = append(added, checkBackfillStep(t, example, files, moment.backfillStep, append(others, added...), used)...)
	}
	tables, views := schemaCheckRelations(t, files.live)
	nodes := slices.Concat(tables, views)
	for _, table := range tables {
		others = append(others, table+"__old")
	}
	all := slices.Concat(nodes, others, added)

	require.Contains(t, []string{"", "Cancel backfill", "Go live anyway", "Full refresh", "Delete old table"}, step.Press)
	require.Equal(t, step.Press == "", step.Table == "", "the table of the button %q", step.Press)
	require.Contains(t, []string{"", "live", "rejected", "swapped", "waiting", "failed", "cancelled"}, step.Ends)
	named := slices.Concat(step.Backfill, step.NeverEmpty, step.OldImage, step.Red, slices.Collect(maps.Keys(step.Way)), slices.Collect(maps.Keys(step.Types)))
	if step.Table != "" {
		named = append(named, step.Table)
	}
	require.Subset(t, nodes, named, "the nodes of the step")
	for _, columns := range step.Types {
		for column, on := range columns {
			require.ElementsMatch(t, warehouse.Engines(), slices.Collect(maps.Keys(on)), "the engines of the type of %s", column)
		}
	}
	for _, on := range []map[string][]string{step.Gone, step.Stale} {
		for engine, relations := range on {
			require.Contains(t, warehouse.Engines(), engine)
			require.Subset(t, all, relations, "the tables and views of the step")
		}
	}
	for _, folder := range step.Rows {
		used["rows"][folder] = true
	}
	require.Subset(t, all, slices.Collect(maps.Keys(backfillRows(t, step.Rows...))), "the tables of rows/%v", step.Rows)
	return added
}
