package e2e

import (
	"bytes"
	"context"
	"embed"
	"maps"
	"path"
	"slices"
	"testing"
	"testing/fstest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/carolsimone/continuo/pkg/warehouse"
)

// fixContractFixtures is the folder of the test's files, in fixContractRepo and on
// disk. Its README.md describes them.
const fixContractFixtures = "fixtures/fix-contract"

//go:embed fixtures/fix-contract
var fixContractRepo embed.FS

// fixContractProjects is the fixture of the fix contract test. Its two orders fit the
// types before and after the release upstream-column-changes, so the projects run
// green on them with either.
var fixContractProjects = schemaCheckFixture{
	files:  fixContractRepo,
	folder: fixContractFixtures,
	projects: map[string]schemaCheckProject{
		"core":    {"fix-contract-core", "", e2eDbtRepositoryID, "carolsimone/continuo-demo"},
		"finance": {"fix-contract-finance", "", e2eDbtRepositoryID, "carolsimone/continuo-demo"},
		"python":  {"fix-contract-python", "python", e2ePyRepositoryID, "carolsimone/continuo-py-demo"},
	},
	schedule:  "fix-contract",
	rawTables: []string{"fix_contract_orders", "fix_contract_regions", "fix_contract_stock"},
	load: []string{
		`CREATE TABLE e2e_raw.fix_contract_orders (id integer, country varchar, bigger_number decimal(18,4), longer_text varchar,
			more_decimals decimal(18,4), integer_to_bigint bigint, number_to_text varchar, date_to_timestamp timestamp(6), smaller_number decimal(18,4))`,
		`INSERT INTO e2e_raw.fix_contract_orders VALUES
			(1, 'DE', 7, 'ab', 1.25, 1, '10', timestamp '2026-05-01 10:00:00', 5),
			(2, 'DE', 123, 'cde', 9999.99, 2, '20', timestamp '2026-05-02 10:00:00', 50)`,
	},
}

// fixContractNewOrders adds the two orders that fit only the types after the release
// upstream-column-changes, such as a number of ten digits. They arrive once that
// release is live: the SQL files before it refuse them.
const fixContractNewOrders = `INSERT INTO e2e_raw.fix_contract_orders VALUES
	(3, 'FR', 9999999999, 'a text that only the new size has room for', 1.2345, 3000000000, 'A-30', timestamp '2026-05-03 10:00:00', 99999),
	(4, 'FR', 7, 'ef', 999999.9999, 4, 'B-40', timestamp '2026-05-04 10:00:00', 4)`

// fixContractSteps says what each issue builds that a case waits for.
var fixContractSteps = map[string]string{
	"#1510": "the contract check",
	"#1511": "the pull requests with the right types",
	"#1506": "one release of several projects",
}

// fixContractStates is the state of one column on each engine.
type fixContractStates map[string]string

// UnmarshalYAML reads one state, which holds on every engine, or a map with the
// state on each.
func (s *fixContractStates) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind != yaml.ScalarNode {
		return node.Decode((*map[string]string)(s))
	}
	*s = fixContractStates{}
	for _, engine := range warehouse.Engines() {
		(*s)[engine] = node.Value
	}
	return nil
}

// fixContractTypes holds the type of each column of each node on each engine, in
// the words of the engine.
type fixContractTypes map[string]map[string]map[string]string

// fixContractCase is one case of cases.yaml, whose header says what each field
// holds.
type fixContractCase struct {
	Case       string                                  `yaml:"case"`
	WaitsFor   string                                  `yaml:"waitsFor"`
	Production string                                  `yaml:"production"`
	Releases   []string                                `yaml:"releases"`
	Before     []string                                `yaml:"before"`
	After      []string                                `yaml:"after"`
	PressedOn  string                                  `yaml:"pressedOn"`
	Columns    map[string]map[string]fixContractStates `yaml:"columns"`
	Waiting    map[string]struct {
		Reason string   `yaml:"reason"`
		Nodes  []string `yaml:"nodes"`
	} `yaml:"waiting"`
	CannotBeBuilt map[string]map[string]string `yaml:"cannotBeBuilt"`
	NoAnswer      []string                     `yaml:"noAnswer"`
	Types         fixContractTypes             `yaml:"types"`
	PullRequests  []string                     `yaml:"pullRequests"`
}

// TestE2E_FixContract_EveryCaseEndsAsWrittenByHand holds the cases of "Fix
// contract", which finds the types each SQL file gives and writes them into the
// contracts, against results written by hand in fixtures/fix-contract. It runs on
// the warehouse engine of the stack: Postgres, Trino over Iceberg, or DuckDB over
// DuckLake.
//
// The first case releases two dbt projects and a Python project, runs them with
// rows, and requires that every table production has built new has the types of
// types.yaml, which every other case relies on. A case of cases.yaml that waits for
// an issue is skipped and names it.
func TestE2E_FixContract_EveryCaseEndsAsWrittenByHand(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Minute)
	defer cancel()
	types, cases := readFixContractExpectations(t)

	clients := setupClients(t, ctx)
	verifyComponentsHealthy(t)
	verifyK8sAvailable(t, ctx)
	requireReleaseControllerHealthy(t, clients)

	s := newSchemaCheckStack(t, ctx, clients, fixContractProjects)
	defer s.restore(t)
	s.addFixContractProfiles(t)

	t.Run("production-built-new-has-the-types-written-by-hand", func(t *testing.T) {
		for _, name := range []string{"upstream-column-changes", "script-type-in-the-contract"} {
			s.live, _ = s.filesOf(t, name)
		}
		// Upstream first: the Python project reads core, and finance reads both.
		for _, part := range []string{"core", "python", "finance"} {
			ended := s.release(t, ctx, part, part, s.live)
			require.Equal(t, "promoted", ended.status, "the release of the %s project: %s", part, ended.message)
		}
		s.load(t, ctx, fixContractNewOrders)
		s.runSchedule(t, ctx)

		nodes := slices.Sorted(maps.Keys(types))
		queries := make([]string, len(nodes))
		for i, node := range nodes {
			queries[i] = schemaCheckColumnsOf(s.engine, node)
		}
		for i, found := range s.sql(t, ctx, "", queries...) {
			var written [][]string
			for column, on := range types[nodes[i]] {
				written = append(written, []string{column, on[s.engine]})
			}
			assert.ElementsMatch(t, written, found, "the columns of %s: types.yaml, then production", nodes[i])
		}
		s.requireRows(t, ctx, `SELECT bigger_number, longer_text FROM e2e_schema.fc_level_3 WHERE id = 3`,
			[]string{"9999999999", "a text that only the new size has room for"})
		s.requireRows(t, ctx, `SELECT multiplied FROM e2e_schema.fc_reads_script WHERE id = 3`, []string{"12344999998.7655"})
	})

	for _, c := range cases {
		t.Run(c.Case, func(t *testing.T) {
			t.Skipf("this case waits for %s, which builds %s", c.WaitsFor, fixContractSteps[c.WaitsFor])
		})
	}
}

// addFixContractProfiles adds the dbt profile and the schema macro of the schema
// check's dbt project to both dbt projects, which reach the same warehouse.
func (s *schemaCheckStack) addFixContractProfiles(t *testing.T) {
	t.Helper()
	for _, name := range []string{"profiles.yml", "macros/generate_schema_name.sql"} {
		body, err := schemaCheckRepo.ReadFile(path.Join(schemaCheckFixtures, "dbt", name))
		require.NoError(t, err)
		for _, part := range []string{"core", "finance"} {
			s.live[path.Join(part, name)] = &fstest.MapFile{Data: body}
		}
	}
}

// readFixContractExpectations reads types.yaml and cases.yaml, and requires that
// they fit the projects and each other, so the data of a skipped case cannot go
// stale: every node a case names is a node of the projects or of one of the
// case's releases, and every type and every message is there for every engine.
func readFixContractExpectations(t *testing.T) (fixContractTypes, []fixContractCase) {
	t.Helper()
	read := func(name string, into any) {
		body, err := fixContractRepo.ReadFile(path.Join(fixContractFixtures, name))
		require.NoError(t, err)
		decoder := yaml.NewDecoder(bytes.NewReader(body))
		decoder.KnownFields(true)
		require.NoError(t, decoder.Decode(into), name)
	}
	var types fixContractTypes
	var cases []fixContractCase
	read("types.yaml", &types)
	read("cases.yaml", &cases)

	projects := &schemaCheckStack{fixture: fixContractProjects, live: fstest.MapFS{}}
	for part := range projects.fixture.projects {
		projects.overlay(t, projects.live, part, part)
	}
	tables, views := schemaCheckRelations(t, projects.live)
	require.ElementsMatch(t, slices.Concat(tables, views), slices.Collect(maps.Keys(types)), "the nodes of types.yaml")
	requireATypeOnEveryEngine(t, types, "types.yaml")
	folders := slices.Collect(maps.Keys(projects.fixture.projects))
	for _, c := range cases {
		require.Contains(t, fixContractSteps, c.WaitsFor, "the case %s waits for an issue", c.Case)
		require.Contains(t, []string{"behind", "new"}, c.Production, "production of the case %s", c.Case)
		files := &schemaCheckStack{fixture: fixContractProjects, live: projects.live}
		for _, name := range c.Releases {
			files.live, _ = files.filesOf(t, name)
		}
		tables, views := schemaCheckRelations(t, files.live)
		nodes := slices.Concat(tables, views)
		named := slices.Concat(c.NoAnswer, slices.Collect(maps.Keys(c.Columns)), slices.Collect(maps.Keys(c.CannotBeBuilt)),
			slices.Collect(maps.Keys(c.Types)))
		for node, waits := range c.Waiting {
			named = append(append(named, node), waits.Nodes...)
		}
		require.Subset(t, nodes, named, "the nodes of the case %s", c.Case)
		require.Subset(t, folders, c.PullRequests, "the projects of the case %s", c.Case)
		require.Contains(t, slices.Concat([]string{projects.fixture.schedule}, folders, nodes), c.PressedOn,
			"what the button is pressed on in the case %s", c.Case)
		requireATypeOnEveryEngine(t, c.Types, "the case "+c.Case)
		for node, message := range c.CannotBeBuilt {
			requireEveryEngine(t, message, "the message of "+node+" in the case "+c.Case)
		}
		right := maps.Clone(types)
		maps.Copy(right, c.Types)
		for node, columns := range c.Columns {
			for column, states := range columns {
				for _, engine := range warehouse.Engines() {
					require.Contains(t, []string{"right", "to fix", "please check", "waiting"}, states[engine],
						"the state of %s.%s on %s in the case %s", node, column, engine, c.Case)
					require.Contains(t, right[node], column, "the columns of %s, which the case %s names", node, c.Case)
				}
			}
		}
	}
	return types, cases
}

// requireATypeOnEveryEngine requires that every node of types has columns, each with
// a type on every engine. where names the place of the types.
func requireATypeOnEveryEngine(t *testing.T, types fixContractTypes, where string) {
	t.Helper()
	for node, columns := range types {
		require.NotEmpty(t, columns, "the columns of %s in %s", node, where)
		for column, on := range columns {
			requireEveryEngine(t, on, "the type of "+node+"."+column+" in "+where)
		}
	}
}

// requireEveryEngine requires that on holds a text for every engine and for no
// other. what names the texts.
func requireEveryEngine(t *testing.T, on map[string]string, what string) {
	t.Helper()
	require.ElementsMatch(t, warehouse.Engines(), slices.Collect(maps.Keys(on)), "the engines of %s", what)
	require.NotContains(t, slices.Collect(maps.Values(on)), "", "%s", what)
}
