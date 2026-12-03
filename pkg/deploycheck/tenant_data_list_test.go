package deploycheck

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/carolsimone/continuo/pkg/streams"
)

// tenantDataListPath is the list of every field continuo stores about a
// tenant: what each field is, where it is kept, how long, who can read it and
// how it is deleted.
const tenantDataListPath = "docs/tenant-data.md"

// The sections of the list that the checks below hold to a source of truth:
// the migrations under db/migration, catalog's graph schema, and the streams
// and the Redis keys of pkg/streams/contract.yaml.
const (
	postgresSection      = "Postgres"
	neo4jSection         = "Neo4j"
	relationshipsSection = "Relationships"
	redisStreamsSection  = "Redis streams"
	redisKeysSection     = "Redis keys"
)

// graphSchemaPath is the package that declares every node label and
// relationship type of catalog's graph.
const graphSchemaPath = "catalog/service/graphbackup/graphschema"

// listCells is how many cells every row of the list has: the field, what it
// is, how long it is kept, who can read it and how it is deleted.
const listCells = 5

// Every database's migrations leave tables and columns that the list's
// Postgres section names: one heading per database, one per table, and each
// column in the first cell of exactly one row. So a migration that adds a
// table or a column fails here until the list says what the new field holds,
// how long it is kept, who can read it and how it is deleted.
func TestTenantDataListNamesEveryColumnOfEveryTable(t *testing.T) {
	list := readTenantDataList(t)
	for _, problem := range postgresProblems(list, databaseSchemas(t)) {
		t.Error(problem)
	}
}

// Every node label catalog's graph schema declares has its level-3 heading
// in the list's Neo4j section, its code span the label after a colon (":Node"),
// and every relationship type has exactly one row in its Relationships table,
// so a new label or relationship type fails here until the list says what it
// holds.
func TestTenantDataListNamesEveryGraphLabelAndRelationship(t *testing.T) {
	list := readTenantDataList(t)
	labels, relTypes := graphNames(t)
	require.NotEmpty(t, labels, "%s declares no label: the check is not reading it", graphSchemaPath)
	require.NotEmpty(t, relTypes, "%s declares no relationship type: the check is not reading it", graphSchemaPath)
	for _, problem := range graphProblems(list, labels, relTypes) {
		t.Error(problem)
	}
}

// Every stream the streams contract declares has exactly one row in the
// list's Redis streams section.
func TestTenantDataListNamesEveryStream(t *testing.T) {
	list := readTenantDataList(t)
	require.NotEmpty(t, streams.All, "the streams contract declares no stream: the check is not reading it")
	rows := list.rows[sectionPath{h2: redisStreamsSection}]
	for _, problem := range coverageProblems(rows, streams.All, "the stream", "names no stream the contract declares", sameName) {
		t.Errorf("%s, %s section: %s", tenantDataListPath, redisStreamsSection, problem)
	}
}

// Every plain Redis key prefix the streams contract grants a component has
// exactly one row in the list's Redis keys section, its first cell naming the
// full key under the contract's key prefix.
func TestTenantDataListNamesEveryRedisKey(t *testing.T) {
	list := readTenantDataList(t)
	prefixes := redisKeyPrefixes(t)
	require.NotEmpty(t, prefixes, "the streams contract grants no plain key: the check is not reading it")
	rows := list.rows[sectionPath{h2: redisKeysSection}]
	for _, problem := range coverageProblems(rows, prefixes, "the key prefix", "names no key prefix the contract declares", strings.HasPrefix) {
		t.Errorf("%s, %s section: %s", tenantDataListPath, redisKeysSection, problem)
	}
}

// Every row of the list, in every section, has a cell for the field, what it
// is, how long it is kept, who can read it and how it is deleted, none empty.
func TestTenantDataListRowsAnswerEveryQuestion(t *testing.T) {
	list := readTenantDataList(t)
	for _, problem := range rowProblems(list) {
		t.Errorf("%s: %s", tenantDataListPath, problem)
	}
}

// A column a later migration adds to a table fails the check against the
// list as committed.
func TestTenantDataListCheckFailsWhenAMigrationAddsAColumn(t *testing.T) {
	list := readTenantDataList(t)
	databases := databaseSchemas(t)
	require.Empty(t, postgresProblems(list, databases), "the list as committed")

	dir := filepath.Join(repoRoot(t), "db", "migration", "run_controller")
	migrations := append(readMigrations(t, dir), migration{version: 1 << 30, name: "V1073741824__note.sql", sql: `ALTER TABLE runs ADD COLUMN operator_note text`})
	s, problems := schemaOf(migrations)
	require.Empty(t, problems)
	databases["continuo_run_controller"] = s

	assert.Equal(t, []string{
		"docs/tenant-data.md, continuo_run_controller, `runs`: no row names the column `operator_note`: add one that says what it holds, how long it is kept, who can read it and how it is deleted",
	}, postgresProblems(list, databases))
}

// The Postgres check names each way the list can fall out of step with the
// migrations.
func TestPostgresCheckNamesEveryMismatch(t *testing.T) {
	databases := map[string]schema{
		"continuo_a": {"runs": {"run_id", "status", "note"}, "tasks": {"task_id"}},
		"continuo_b": {"threads": {"id"}},
	}
	list := parseTenantDataList(strings.Join([]string{
		"# What continuo stores about a tenant",
		"## Postgres",
		"### `continuo_a` (a)",
		"#### `runs`",
		"| Field | What it is | How long | Who reads it | How it is deleted |",
		"|---|---|---|---|---|",
		"| `run_id`, `status` | ids | for good | a | no delete path |",
		"| `status`, `gone` | status | for good | a | no delete path |",
		"#### `old_table`",
		"| Field | What it is | How long | Who reads it | How it is deleted |",
		"|---|---|---|---|---|",
		"| `x` | x | for good | a | no delete path |",
		"### `continuo_old` (old)",
		"## Redis streams",
	}, "\n"))

	assert.Equal(t, []string{
		"docs/tenant-data.md, continuo_a, `old_table`: the migrations leave no table `old_table` in continuo_a: remove its heading",
		"docs/tenant-data.md, continuo_a, `runs`, line 8: `gone` is not a column of `runs`",
		"docs/tenant-data.md, continuo_a, `runs`: no row names the column `note`: add one that says what it holds, how long it is kept, who can read it and how it is deleted",
		"docs/tenant-data.md, continuo_a, `runs`: the column `status` is named by more than one row (lines 7, 8): name it in one",
		"docs/tenant-data.md, continuo_a: no heading `#### `tasks``: add the table, with a row per field",
		"docs/tenant-data.md: no heading `### `continuo_b``: add the database continuo_b, with a heading per table",
		"docs/tenant-data.md: the migrations make no database `continuo_old`: remove its heading",
	}, postgresProblems(list, databases))
}

// A row that leaves a question unanswered, or answers more than the list
// asks, is a problem; the header and separator of a table are not rows, and
// neither is a line of a fenced code block, ``` or ~~~, which only a run of
// its own character at least as long closes.
func TestRowProblemsNameARowWithAMissingOrEmptyCell(t *testing.T) {
	list := parseTenantDataList(strings.Join([]string{
		"## Object storage",
		"| Field | What it is | How long | Who reads it | How it is deleted |",
		"|---|---|---|---|---|",
		"| `a/` | logs | 7 days | ui | a sweeper |",
		"| `b/` | logs | | ui | a sweeper |",
		"| `c/` | logs | 7 days | ui |",
		"| `d/` | logs with a `\\|` pipe | 7 days | ui | a sweeper | extra |",
		"```",
		"| not | a | row |",
		"```",
		"~~~",
		"| nor | this | one |",
		"```",
		"| still | fenced |",
		"~~~",
		"````",
		"```",
		"| inside a longer fence | x |",
		"```",
		"````",
	}, "\n"))

	assert.Equal(t, []string{
		"line 5: a row needs 5 cells, each holding text (the field, what it is, how long it is kept, who can read it, how it is deleted); this one has an empty cell",
		"line 6: a row needs 5 cells, each holding text (the field, what it is, how long it is kept, who can read it, how it is deleted); this one has 4",
		"line 7: a row needs 5 cells, each holding text (the field, what it is, how long it is kept, who can read it, how it is deleted); this one has 6",
	}, rowProblems(list))
}

// A delimiter row of single hyphens ends a table's header as one of three
// does, a row of hyphens later in the table is a row and removes nothing, and
// a line indented four spaces opens no fence, so the rows after it are still
// read.
func TestParseTenantDataListReadsShortDelimitersAndIndentedFences(t *testing.T) {
	list := parseTenantDataList(strings.Join([]string{
		"## Object storage",
		"| Field | What it is | How long | Who reads it | How it is deleted |",
		"|-|:-:|-|-|-:|",
		"| `a/` | logs | 7 days | ui | a sweeper |",
		"|---|---|---|---|---|",
		"    ```",
		"| `b/` | logs | 7 days | ui | a sweeper |",
	}, "\n"))

	assert.Equal(t, []listRow{
		{line: 4, cells: []string{"`a/`", "logs", "7 days", "ui", "a sweeper"}},
		{line: 5, cells: []string{"---", "---", "---", "---", "---"}},
		{line: 7, cells: []string{"`b/`", "logs", "7 days", "ui", "a sweeper"}},
	}, list.rows[sectionPath{h2: "Object storage"}])
}

// A heading's key is its first code span, else its text, and a pipe escaped
// with a backslash does not split a cell, while an unescaped pipe inside a
// code span does, as GitHub renders it.
func TestParseTenantDataListReadsHeadingsAndCells(t *testing.T) {
	list := parseTenantDataList(strings.Join([]string{
		"## Redis keys",
		"| Key | What it is | How long | Who reads it | How it is deleted |",
		"|:---|---|---|---|---:|",
		"| `continuo:a:<id>` | `x \\| y` and a \\| b | 1 h | ui | its TTL |",
		"## Object storage",
		"| `a/` | `x | y` | 1 h | ui | its TTL |",
		"## Postgres",
		"### `continuo_a` (component a)",
		"#### `runs`",
		"| Field | What it is | How long | Who reads it | How it is deleted |",
		"|---|---|---|---|---|",
		"| `run_id` | id | for good | a | none |",
	}, "\n"))

	assert.Equal(t, []listRow{{line: 4, cells: []string{"`continuo:a:<id>`", "`x \\| y` and a \\| b", "1 h", "ui", "its TTL"}}}, list.rows[sectionPath{h2: redisKeysSection}])
	assert.Equal(t, []listRow{{line: 6, cells: []string{"`a/`", "`x", "y`", "1 h", "ui", "its TTL"}}}, list.rows[sectionPath{h2: "Object storage"}])
	assert.Equal(t, []listRow{{line: 12, cells: []string{"`run_id`", "id", "for good", "a", "none"}}}, list.rows[sectionPath{h2: postgresSection, h3: "continuo_a", h4: "runs"}])
	assert.Contains(t, list.headings, sectionPath{h2: postgresSection, h3: "continuo_a"})
}

// The stream and key checks hold each name to exactly one row, and each code
// span of a first cell to a name.
func TestCoverageProblemsNameAMissingADoubleAndAnUnknownName(t *testing.T) {
	rows := []listRow{
		{line: 3, cells: []string{"`continuo:a:<id>`"}},
		{line: 4, cells: []string{"`continuo:a:<other>`"}},
		{line: 5, cells: []string{"`continuo:zzz:<id>`"}},
	}
	assert.Equal(t, []string{
		"line 5: `continuo:zzz:<id>` names no key prefix the contract declares",
		"no row names the key prefix `continuo:b:`: add one that says what it holds, how long it is kept, who can read it and how it is deleted",
		"the key prefix `continuo:a:` is named by more than one row (lines 3, 4): name it in one",
	}, coverageProblems(rows, []string{"continuo:a:", "continuo:b:"}, "the key prefix", "names no key prefix the contract declares", strings.HasPrefix))
}

// A row that names a name twice names it in one row.
func TestCoverageProblemsCountARowOnceForAName(t *testing.T) {
	rows := []listRow{{line: 3, cells: []string{"`status`, `status`"}}}
	assert.Empty(t, coverageProblems(rows, []string{"status"}, "the column", "is not a column of `runs`", sameName))
}

// A key under a prefix that extends another prefix names the longer prefix
// alone.
func TestCoverageProblemsMatchTheLongestPrefix(t *testing.T) {
	rows := []listRow{
		{line: 3, cells: []string{"`continuo:a:<id>`"}},
		{line: 4, cells: []string{"`continuo:a:b:<id>`"}},
	}
	assert.Empty(t, coverageProblems(rows, []string{"continuo:a:", "continuo:a:b:"}, "the key prefix", "names no key prefix the contract declares", strings.HasPrefix))
}

// The graph check names a label with no heading, a heading of a label the
// schema lacks, and a relationship type with no row or with two.
func TestGraphCheckNamesEveryMismatch(t *testing.T) {
	list := parseTenantDataList(strings.Join([]string{
		"## Neo4j",
		"### `:Node`",
		"| Field | What it is | How long | Who reads it | How it is deleted |",
		"|---|---|---|---|---|",
		"| `tenant_id` | the tenant | for good | catalog | no delete path |",
		"### `:Gone`",
		"### Relationships",
		"| Field | What it is | How long | Who reads it | How it is deleted |",
		"|---|---|---|---|---|",
		"| `:CURRENT` | a pointer | until replaced | catalog | catalog |",
		"| `:CURRENT` | again | until replaced | catalog | catalog |",
		"| `:OLD` | gone | for good | catalog | none |",
	}, "\n"))

	assert.Equal(t, []string{
		"docs/tenant-data.md, Neo4j, Relationships: line 12: `:OLD` names no relationship type the graph schema declares",
		"docs/tenant-data.md, Neo4j, Relationships: no row names the relationship type `:DEPENDS_ON`: add one that says what it holds, how long it is kept, who can read it and how it is deleted",
		"docs/tenant-data.md, Neo4j, Relationships: the relationship type `:CURRENT` is named by more than one row (lines 10, 11): name it in one",
		"docs/tenant-data.md, Neo4j: no heading `### `:Meta``: add the label, with a row per property",
		"docs/tenant-data.md, Neo4j: the graph schema declares no label `:Gone`: remove its heading",
	}, graphProblems(list, []string{"Node", "Meta"}, []string{"CURRENT", "DEPENDS_ON"}))
}

// A label whose heading has no row says nothing about its properties, so the
// check names it.
func TestGraphCheckNamesALabelWithNoRows(t *testing.T) {
	list := parseTenantDataList(strings.Join([]string{
		"## Neo4j",
		"### `:Node`",
		"| Field | What it is | How long | Who reads it | How it is deleted |",
		"|---|---|---|---|---|",
		"| `tenant_id` | the tenant | for good | catalog | no delete path |",
		"### `:Meta`",
		"### Relationships",
		"| Field | What it is | How long | Who reads it | How it is deleted |",
		"|---|---|---|---|---|",
		"| `:CURRENT` | a pointer | until replaced | catalog | catalog |",
	}, "\n"))

	assert.Equal(t, []string{
		"docs/tenant-data.md, Neo4j, `:Meta`: the heading has no row: add a row per property",
	}, graphProblems(list, []string{"Node", "Meta"}, []string{"CURRENT"}))
}

// graphProblems compares the list's Neo4j section with catalog's graph
// schema: a heading with rows for every label, none for a label the schema lacks,
// and every relationship type in exactly one row of the Relationships table.
func graphProblems(l tenantDataList, labels, relTypes []string) []string {
	var out []string
	known := map[string]bool{}
	for _, label := range labels {
		known[":"+label] = true
		path := sectionPath{h2: neo4jSection, h3: ":" + label}
		switch _, ok := l.headings[path]; {
		case !ok:
			out = append(out, fmt.Sprintf("%s, %s: no heading `### `:%s``: add the label, with a row per property", tenantDataListPath, neo4jSection, label))
		case len(l.rows[path]) == 0:
			out = append(out, fmt.Sprintf("%s, %s, `:%s`: the heading has no row: add a row per property", tenantDataListPath, neo4jSection, label))
		}
	}
	for path := range l.headings {
		if path.h2 == neo4jSection && strings.HasPrefix(path.h3, ":") && path.h4 == "" && !known[path.h3] {
			out = append(out, fmt.Sprintf("%s, %s: the graph schema declares no label `%s`: remove its heading", tenantDataListPath, neo4jSection, path.h3))
		}
	}
	types := make([]string, len(relTypes))
	for i, rel := range relTypes {
		types[i] = ":" + rel
	}
	rows := l.rows[sectionPath{h2: neo4jSection, h3: relationshipsSection}]
	for _, problem := range coverageProblems(rows, types, "the relationship type", "names no relationship type the graph schema declares", sameName) {
		out = append(out, fmt.Sprintf("%s, %s, %s: %s", tenantDataListPath, neo4jSection, relationshipsSection, problem))
	}
	sort.Strings(out)
	return out
}

// graphNames returns the node labels and the relationship types catalog's
// graph schema declares: the value of each constant of type Label and of type
// RelType in every non-test file of graphSchemaPath, read from its syntax
// tree, since pkg cannot import catalog.
func graphNames(t *testing.T) (labels, relTypes []string) {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(repoRoot(t), graphSchemaPath, "*.go"))
	require.NoError(t, err)
	fset := token.NewFileSet()
	for _, path := range files {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, path, nil, 0)
		require.NoError(t, err)
		l, r := graphNamesOf(t, f)
		labels = append(labels, l...)
		relTypes = append(relTypes, r...)
	}
	return labels, relTypes
}

// graphNamesOf returns the values of the Label and RelType constants of one
// file of graphSchemaPath.
func graphNamesOf(t *testing.T, f *ast.File) (labels, relTypes []string) {
	t.Helper()
	for _, decl := range f.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok || gen.Tok != token.CONST {
			continue
		}
		for _, spec := range gen.Specs {
			value, ok := spec.(*ast.ValueSpec)
			if !ok {
				continue
			}
			for _, v := range value.Values {
				// A constant is a Label or a RelType by its declared type
				// (Node Label = "Node") or by a conversion (Node = Label("Node")).
				typeName := ""
				if typ, ok := value.Type.(*ast.Ident); ok {
					typeName = typ.Name
				} else if call, ok := v.(*ast.CallExpr); ok && len(call.Args) == 1 {
					if fn, ok := call.Fun.(*ast.Ident); ok {
						typeName = fn.Name
						v = call.Args[0]
					}
				}
				if typeName != "Label" && typeName != "RelType" {
					continue
				}
				lit, ok := v.(*ast.BasicLit)
				require.True(t, ok && lit.Kind == token.STRING, "%s: a %s constant whose value is not a string literal: teach graphNames this form", graphSchemaPath, typeName)
				name, err := strconv.Unquote(lit.Value)
				require.NoError(t, err)
				if typeName == "Label" {
					labels = append(labels, name)
				} else {
					relTypes = append(relTypes, name)
				}
			}
		}
	}
	return labels, relTypes
}

// sectionPath is the place of a part of the list: the key of the level-2,
// level-3 and level-4 headings above it, each empty below the deepest one.
type sectionPath struct{ h2, h3, h4 string }

// listRow is one row of a table of the list, with the line it sits on.
type listRow struct {
	line  int
	cells []string
}

// tenantDataList is the list read as headings and rows: the line of each
// heading by its path, and the rows of the tables under each path.
type tenantDataList struct {
	headings map[sectionPath]int
	rows     map[sectionPath][]listRow
}

func readTenantDataList(t *testing.T) tenantDataList {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(repoRoot(t), tenantDataListPath)) //nolint:gosec // G304: a fixed path in the repository
	require.NoError(t, err, "read the list of what continuo stores about a tenant")
	return parseTenantDataList(string(b))
}

// separatorCell is a cell of a table's delimiter row, as GitHub reads it: one
// or more hyphens, with an optional colon at either end.
var separatorCell = regexp.MustCompile(`^:?-+:?$`)

// parseTenantDataList reads the list's headings and table rows. A table's
// header (the row its separator follows) is not a row, and nothing inside a
// fenced code block counts.
func parseTenantDataList(text string) tenantDataList {
	l := tenantDataList{headings: map[sectionPath]int{}, rows: map[sectionPath][]listRow{}}
	var cur sectionPath
	// fence is the opening run (three or more ` or ~) of the fenced code block
	// a line is in, empty outside one. A line closes the block when it is a run
	// of the same character at least as long, and nothing else.
	fence := ""
	// tableLines is how many table lines, header and delimiter row included,
	// come right before the line being read.
	tableLines := 0
	for i, line := range strings.Split(text, "\n") {
		n := i + 1
		trimmed := strings.TrimSpace(line)
		if fence != "" {
			if strings.HasPrefix(trimmed, fence) && strings.Trim(trimmed, fence[:1]) == "" {
				fence = ""
			}
			tableLines = 0
			continue
		}
		// A fence is indented by at most three spaces; a line indented more is
		// text of an indented block, not a fence.
		indent := len(line) - len(strings.TrimLeft(line, " "))
		if indent <= 3 && (strings.HasPrefix(trimmed, "```") || strings.HasPrefix(trimmed, "~~~")) {
			fence = trimmed[:len(trimmed)-len(strings.TrimLeft(trimmed, trimmed[:1]))]
			tableLines = 0
			continue
		}
		switch {
		case strings.HasPrefix(line, "## "):
			cur = sectionPath{h2: headingKey(line[3:])}
			l.headings[cur] = n
		case strings.HasPrefix(line, "### "):
			cur = sectionPath{h2: cur.h2, h3: headingKey(line[4:])}
			l.headings[cur] = n
		case strings.HasPrefix(line, "#### "):
			cur = sectionPath{h2: cur.h2, h3: cur.h3, h4: headingKey(line[5:])}
			l.headings[cur] = n
		case strings.HasPrefix(trimmed, "|"):
			cells := splitRow(trimmed)
			// Only the second line of a table is its delimiter row, which makes
			// the line before it the header; a later row of hyphens is a row.
			if tableLines == 1 && isSeparator(cells) {
				if rows := l.rows[cur]; len(rows) > 0 && rows[len(rows)-1].line == n-1 {
					l.rows[cur] = rows[:len(rows)-1]
				}
				tableLines++
				continue
			}
			l.rows[cur] = append(l.rows[cur], listRow{line: n, cells: cells})
		}
		if strings.HasPrefix(trimmed, "|") {
			tableLines++
		} else {
			tableLines = 0
		}
	}
	return l
}

// headingKey is a heading's first code span, else its whole text.
func headingKey(heading string) string {
	if spans := codeSpans(heading); len(spans) > 0 {
		return spans[0]
	}
	return strings.TrimSpace(heading)
}

var codeSpanRe = regexp.MustCompile("`([^`]+)`")

// codeSpans returns the text of each code span of s.
func codeSpans(s string) []string {
	var out []string
	for _, m := range codeSpanRe.FindAllStringSubmatch(s, -1) {
		out = append(out, m[1])
	}
	return out
}

// splitRow splits a table row into its trimmed cells, as GitHub renders it: a
// pipe escaped with a backslash belongs to its cell, and any other pipe, one
// inside a code span included, ends the cell.
func splitRow(row string) []string {
	row = strings.TrimPrefix(row, "|")
	if strings.HasSuffix(row, "|") && !strings.HasSuffix(row, `\|`) {
		row = strings.TrimSuffix(row, "|")
	}
	var cells []string
	var cur strings.Builder
	for i := 0; i < len(row); i++ {
		switch c := row[i]; {
		case c == '\\' && i+1 < len(row) && row[i+1] == '|':
			cur.WriteString(`\|`)
			i++
		case c == '|':
			cells = append(cells, strings.TrimSpace(cur.String()))
			cur.Reset()
		default:
			cur.WriteByte(c)
		}
	}
	return append(cells, strings.TrimSpace(cur.String()))
}

func isSeparator(cells []string) bool {
	for _, c := range cells {
		if !separatorCell.MatchString(c) {
			return false
		}
	}
	return len(cells) > 0
}

// rowProblems names each row that does not have listCells cells, each
// holding text.
func rowProblems(l tenantDataList) []string {
	var out []string
	for _, rows := range l.rows {
		for _, r := range rows {
			const need = "a row needs 5 cells, each holding text (the field, what it is, how long it is kept, who can read it, how it is deleted)"
			switch {
			case len(r.cells) != listCells:
				out = append(out, fmt.Sprintf("line %d: %s; this one has %d", r.line, need, len(r.cells)))
			case slices.Contains(r.cells, ""):
				out = append(out, fmt.Sprintf("line %d: %s; this one has an empty cell", r.line, need))
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return lineOf(out[i]) < lineOf(out[j]) })
	return out
}

func lineOf(problem string) int {
	var n int
	_, _ = fmt.Sscanf(problem, "line %d:", &n)
	return n
}

// postgresProblems compares the list's Postgres section with the tables and
// columns each database's migrations leave: a heading for every database and
// every table, none for one that does not exist, and every column in the
// first cell of exactly one row of its table.
func postgresProblems(l tenantDataList, databases map[string]schema) []string {
	var out []string
	for path := range l.headings {
		if path.h2 != postgresSection || path.h3 == "" {
			continue
		}
		s, ok := databases[path.h3]
		switch {
		case !ok && path.h4 == "":
			out = append(out, fmt.Sprintf("%s: the migrations make no database `%s`: remove its heading", tenantDataListPath, path.h3))
		case ok && path.h4 != "":
			if _, ok := s[path.h4]; !ok {
				out = append(out, fmt.Sprintf("%s, %s, `%s`: the migrations leave no table `%s` in %s: remove its heading", tenantDataListPath, path.h3, path.h4, path.h4, path.h3))
			}
		}
	}
	for db, s := range databases {
		if _, ok := l.headings[sectionPath{h2: postgresSection, h3: db}]; !ok {
			out = append(out, fmt.Sprintf("%s: no heading `### `%s``: add the database %s, with a heading per table", tenantDataListPath, db, db))
			continue
		}
		for table, columns := range s {
			path := sectionPath{h2: postgresSection, h3: db, h4: table}
			if _, ok := l.headings[path]; !ok {
				out = append(out, fmt.Sprintf("%s, %s: no heading `#### `%s``: add the table, with a row per field", tenantDataListPath, db, table))
				continue
			}
			unknown := "is not a column of `" + table + "`"
			for _, problem := range coverageProblems(l.rows[path], columns, "the column", unknown, sameName) {
				out = append(out, fmt.Sprintf("%s, %s, `%s`%s", tenantDataListPath, db, table, joinProblem(problem)))
			}
		}
	}
	sort.Strings(out)
	return out
}

// joinProblem appends a problem to its place: a problem about one line reads
// "<place>, line N: …", any other "<place>: …".
func joinProblem(problem string) string {
	if strings.HasPrefix(problem, "line ") {
		return ", " + problem
	}
	return ": " + problem
}

// coverageProblems holds the rows of one table of the list to names: each
// name is named by exactly one row's first cell, and each code span of a
// first cell names one of them. noun is what a message calls a name ("the
// column"), unknown what it says of a span that names none ("is not a column
// of `runs`"), and nameOf reports whether a span matches a name; a span names
// the longest name it matches.
func coverageProblems(rows []listRow, names []string, noun, unknown string, nameOf func(span, name string) bool) []string {
	var out []string
	lines := map[string][]int{}
	for _, r := range rows {
		if len(r.cells) == 0 {
			continue
		}
		for _, span := range codeSpans(r.cells[0]) {
			// A span names the longest name it matches, so a key under a
			// prefix that extends another prefix counts for that one alone.
			best := ""
			for _, name := range names {
				if nameOf(span, name) && len(name) > len(best) {
					best = name
				}
			}
			if best == "" {
				out = append(out, fmt.Sprintf("line %d: `%s` %s", r.line, span, unknown))
				continue
			}
			// A row that names a name twice still names it in one row.
			if n := lines[best]; len(n) == 0 || n[len(n)-1] != r.line {
				lines[best] = append(lines[best], r.line)
			}
		}
	}
	for _, name := range names {
		switch n := lines[name]; {
		case len(n) == 0:
			out = append(out, fmt.Sprintf("no row names %s `%s`: add one that says what it holds, how long it is kept, who can read it and how it is deleted", noun, name))
		case len(n) > 1:
			out = append(out, fmt.Sprintf("%s `%s` is named by more than one row (lines %s): name it in one", noun, name, joinInts(n)))
		}
	}
	sort.Strings(out)
	return out
}

func joinInts(ns []int) string {
	parts := make([]string, len(ns))
	for i, n := range ns {
		parts[i] = fmt.Sprint(n)
	}
	return strings.Join(parts, ", ")
}

func sameName(span, name string) bool { return span == name }

// redisKeyPrefixes returns every plain key prefix the streams contract grants
// a component, under the contract's key prefix.
func redisKeyPrefixes(t *testing.T) []string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(repoRoot(t), "pkg", "streams", "contract.yaml")) //nolint:gosec // G304: the repository's own contract
	require.NoError(t, err)
	var contract struct {
		RedisAccess []struct {
			Keys []string `yaml:"keys"`
		} `yaml:"redis_access"`
	}
	require.NoError(t, yaml.Unmarshal(raw, &contract))
	var out []string
	for _, access := range contract.RedisAccess {
		for _, key := range access.Keys {
			out = append(out, streams.KeyPrefix+key)
		}
	}
	return out
}

// databaseSchemas returns the schema each database's migrations leave, by
// the database's name (continuo_<directory>).
func databaseSchemas(t *testing.T) map[string]schema {
	t.Helper()
	out := map[string]schema{}
	for _, dir := range migrationDirs(t) {
		s, problems := schemaOf(readMigrations(t, dir))
		require.Empty(t, problems, "read the tables of %s", dir)
		out["continuo_"+filepath.Base(dir)] = s
	}
	require.NotEmpty(t, out, "no migration directory under db/migration")
	return out
}
