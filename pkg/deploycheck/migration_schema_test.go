package deploycheck

import (
	"fmt"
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
)

// This file reads the migrations under db/migration: each database's
// versioned files in Flyway's order, split into statements, and the tables
// and columns those statements leave (schemaOf). The outbox check and the
// check of the list of what continuo stores about a tenant both read them.

// Flyway applies V2 before V10, though a lexical sort puts V10 first.
func TestReadMigrationsOrdersByVersionNumber(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"V10__b.sql", "V2__a.sql", "V1__z.sql"} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte("SELECT 1;"), 0o600))
	}
	var got []string
	for _, m := range readMigrations(t, dir) {
		got = append(got, m.name)
	}
	assert.Equal(t, []string{"V1__z.sql", "V2__a.sql", "V10__b.sql"}, got)
}

// The schema model follows tables and columns through every statement that
// adds, drops or renames one, and skips constraints and table options.
func TestSchemaOfFollowsAddsDropsAndRenames(t *testing.T) {
	s, problems := schemaOf([]migration{
		{1, "V1__init.sql", `
			CREATE TABLE runs (
			    run_id uuid NOT NULL,
			    "Status" varchar(20) NOT NULL,
			    seconds numeric(10,3),
			    note text DEFAULT 'a; b (c' NOT NULL,
			    CONSTRAINT runs_pkey PRIMARY KEY (run_id),
			    CONSTRAINT runs_status_check CHECK ((status IN ('a', 'b')))
			);
			COMMENT ON TABLE runs IS 'one run; its tasks';
			CREATE TABLE IF NOT EXISTS threads (id UUID PRIMARY KEY, user_id TEXT NOT NULL, UNIQUE (user_id), FOREIGN KEY (id) REFERENCES runs (run_id));
			CREATE TABLE gone (id int);
			CREATE INDEX idx_runs ON runs (run_id);`},
		{2, "V2__change.sql", `
			ALTER TABLE runs ADD COLUMN tenant_id text, ADD extra numeric(10, 3) DEFAULT 0, ADD CONSTRAINT runs_tenant CHECK (tenant_id <> '');
			ALTER TABLE runs DROP COLUMN IF EXISTS seconds, DROP CONSTRAINT runs_status_check;
			ALTER TABLE ONLY runs RENAME COLUMN note TO remark;
			ALTER TABLE runs ALTER COLUMN remark SET DEFAULT '';
			ALTER TABLE threads RENAME TO chat_threads;
			DROP TABLE IF EXISTS gone CASCADE;`},
		{3, "V3__again.sql", `
			CREATE TABLE IF NOT EXISTS runs (run_id uuid);
			ALTER TABLE runs ADD COLUMN IF NOT EXISTS tenant_id text;
			ALTER TABLE IF EXISTS missing ADD COLUMN x text;`},
	})

	require.Empty(t, problems)
	assert.Equal(t, schema{
		"runs":         {"run_id", "Status", "remark", "tenant_id", "extra"},
		"chat_threads": {"id", "user_id"},
	}, s)
}

// A table statement the model cannot read is a problem, so a column it would
// miss fails the check instead of passing unseen: LIKE and INHERITS give a
// table columns its body does not name.
func TestSchemaOfRefusesATableStatementItCannotRead(t *testing.T) {
	_, problems := schemaOf([]migration{
		{1, "V1__init.sql", `
			CREATE TABLE copy AS SELECT 1 AS one;
			ALTER TABLE missing ADD COLUMN x text;
			CREATE TABLE base (id int);
			CREATE TABLE liked (LIKE base INCLUDING ALL, extra text);
			CREATE TABLE child (extra text) INHERITS (base);`},
	})

	assert.Equal(t, []string{
		"V1__init.sql: cannot read the columns of `CREATE TABLE copy AS SELECT 1 AS one`: teach schemaOf this form",
		"V1__init.sql: `ALTER TABLE missing ADD COLUMN x text` changes a table no earlier statement creates",
		"V1__init.sql: cannot read the columns of `CREATE TABLE liked (LIKE base INCLUDING ALL, extra text)`: teach schemaOf this form",
		"V1__init.sql: cannot read the columns of `CREATE TABLE child (extra text) INHERITS (base)`: teach schemaOf this form",
	}, problems)
}

// A statement of a kind the model does not know is a problem, so a view or a
// piece of a statement split in the wrong place fails the check instead of
// passing unseen.
func TestSchemaOfRefusesAStatementKindItDoesNotKnow(t *testing.T) {
	_, problems := schemaOf([]migration{
		{1, "V1__init.sql", `
			CREATE TABLE runs (run_id uuid);
			CREATE UNIQUE INDEX idx_runs ON runs (run_id);
			COMMENT ON TABLE runs IS 'one run';
			INSERT INTO runs (run_id) VALUES (gen_random_uuid());
			CREATE MATERIALIZED VIEW last_runs AS SELECT run_id FROM runs;
			for an unreadable dead letter, its raw fields`},
	})

	assert.Equal(t, []string{
		"V1__init.sql: cannot tell whether `CREATE MATERIALIZED VIEW last_runs AS SELECT run_id FROM runs` changes a table's columns: teach schemaOf this kind of statement",
		"V1__init.sql: cannot tell whether `for an unreadable dead letter, its raw fields` changes a table's columns: teach schemaOf this kind of statement",
	}, problems)
}

// A semicolon inside a string literal, such as a column comment, does not end
// a statement, and a "--" inside one does not start a comment, while a line
// comment, apostrophe and semicolon included, is removed.
func TestStatementsKeepASemicolonInsideAString(t *testing.T) {
	assert.Equal(t, []string{
		"COMMENT ON COLUMN runs.note IS 'kept; for good'",
		"ALTER TABLE runs ADD COLUMN x text DEFAULT 'it''s; fine'",
		"ALTER TABLE runs ADD COLUMN y text DEFAULT '--not a comment'",
		"ALTER TABLE runs ADD COLUMN z text",
	}, statements(`COMMENT ON COLUMN runs.note IS 'kept; for good';
		ALTER TABLE runs ADD COLUMN x text DEFAULT 'it''s; fine';
		ALTER TABLE runs ADD COLUMN y text DEFAULT '--not a comment';
		-- the run's last column; it holds z
		ALTER TABLE runs ADD COLUMN z text;`))
}

// A block comment is removed, so an apostrophe inside one starts no string
// literal and the statements after it are still split.
func TestStatementsRemoveABlockComment(t *testing.T) {
	assert.Equal(t, []string{
		"ALTER TABLE runs ADD COLUMN x text",
		"ALTER TABLE runs ADD COLUMN y text DEFAULT '/* kept */'",
	}, statements(`/* the run's note;
		   it holds x */ ALTER TABLE runs ADD COLUMN x text;
		ALTER TABLE runs ADD COLUMN y text DEFAULT '/* kept */';`))
}

// A table statement inside a dollar-quoted body (a DO block or a function)
// is a problem, since the model does not run the body: a column it adds would
// otherwise pass unseen.
func TestSchemaOfRefusesATableStatementInsideABody(t *testing.T) {
	_, problems := schemaOf([]migration{
		{1, "V1__init.sql", `
			CREATE TABLE runs (run_id uuid);
			CREATE FUNCTION notify() RETURNS trigger AS $$ BEGIN PERFORM pg_notify('runs', ''); RETURN NULL; END $$ LANGUAGE plpgsql;
			DO $$ BEGIN ALTER TABLE runs ADD COLUMN x text; END $$;
			DO $do$ BEGIN ALTER TABLE runs ADD COLUMN y text; END $do$;`},
	})

	assert.Equal(t, []string{
		"V1__init.sql: cannot read the table statement inside `DO $$ BEGIN ALTER TABLE runs ADD COLUMN x text; END $$`: write it as a statement of its own, or teach schemaOf this form",
		"V1__init.sql: cannot read the table statement inside `DO $do$ BEGIN ALTER TABLE runs ADD COLUMN y text; END $do$`: write it as a statement of its own, or teach schemaOf this form",
	}, problems)
}

// A table statement inside a body written as a string literal, and a SELECT
// INTO, which creates a table, are problems too: the model reads neither.
func TestSchemaOfRefusesAStringBodyAndASelectInto(t *testing.T) {
	_, problems := schemaOf([]migration{
		{1, "V1__init.sql", `
			CREATE TABLE runs (run_id uuid);
			DO 'BEGIN ALTER TABLE runs ADD COLUMN x text; END';
			SELECT run_id INTO run_copy FROM runs;
			SELECT 1;`},
	})

	assert.Equal(t, []string{
		"V1__init.sql: cannot read the table statement inside `DO 'BEGIN ALTER TABLE runs ADD COLUMN x text; END'`: write it as a statement of its own, or teach schemaOf this form",
		"V1__init.sql: cannot read the columns of the table `SELECT run_id INTO run_copy FROM runs` creates: write it as CREATE TABLE, or teach schemaOf this form",
	}, problems)
}

// A quoted identifier is read whole: an apostrophe, a semicolon, a comma or a
// space inside it starts no string, ends no statement and splits no column,
// and a nested block comment is removed whole.
func TestSchemaOfReadsQuotedIdentifiersAndNestedComments(t *testing.T) {
	s, problems := schemaOf([]migration{
		{1, "V1__init.sql", `
			/* outer /* inner; it's */ still a comment; */
			CREATE TABLE runs (run_id uuid, "o'clock; at" text, "a, b" text, note text DEFAULT E'it\'s, (x');
			ALTER TABLE runs ADD COLUMN "my ""col""" text;
			CREATE TABLE gone (id int);
			CREATE TABLE gone_too (id int);
			DROP TABLE PUBLIC.gone, "public"."gone_too";`},
	})

	require.Empty(t, problems)
	assert.Equal(t, schema{"runs": {"run_id", "o'clock; at", "a, b", "note", `my "col"`}}, s)
}

// A run of spaces inside a quoted identifier or a string literal is kept, so
// the column is read under the name Postgres stores.
func TestSchemaOfKeepsTheSpacesOfAQuotedIdentifier(t *testing.T) {
	s, problems := schemaOf([]migration{
		{1, "V1__init.sql", `
			CREATE TABLE   runs (run_id uuid, "two  spaces" text, note text DEFAULT 'a   b');`},
	})

	require.Empty(t, problems)
	assert.Equal(t, schema{"runs": {"run_id", "two  spaces", "note"}}, s)
	assert.Equal(t, []string{`CREATE TABLE runs (run_id uuid, "two  spaces" text, note text DEFAULT 'a   b')`},
		statements(`CREATE TABLE   runs (run_id uuid, "two  spaces" text, note text DEFAULT 'a   b');`))
}

// A table statement or an INTO written in the text of a comment, a notify or
// an inserted value runs nothing, so it is no problem, while a TABLESPACE
// statement is not a table statement.
func TestSchemaOfReadsTableWordsInsideALiteralAsText(t *testing.T) {
	_, problems := schemaOf([]migration{
		{1, "V1__init.sql", `
			CREATE TABLE runs (run_id uuid, note text);
			COMMENT ON COLUMN runs.note IS 'set once; ALTER TABLE never changes it';
			SELECT pg_notify('runs', 'moved into place');
			INSERT INTO runs (run_id, note) VALUES (gen_random_uuid(), 'DROP TABLE');
			CREATE TABLESPACE fast LOCATION '/fast';`},
	})

	assert.Equal(t, []string{
		"V1__init.sql: cannot tell whether `CREATE TABLESPACE fast LOCATION '/fast'` changes a table's columns: teach schemaOf this kind of statement",
	}, problems)
}

// A quoted schema name keeps its case, so "Public" is not the public schema
// and a table created in it fails the check, while unquoted PUBLIC is.
func TestSchemaOfReadsOnlyThePublicSchema(t *testing.T) {
	s, problems := schemaOf([]migration{
		{1, "V1__init.sql", `
			CREATE TABLE PUBLIC.runs (run_id uuid);
			CREATE TABLE "Public".tasks (task_id uuid);`},
	})

	assert.Equal(t, schema{"runs": {"run_id"}}, s)
	assert.Equal(t, []string{
		"V1__init.sql: cannot read the columns of `CREATE TABLE \"Public\".tasks (task_id uuid)`: teach schemaOf this form",
	}, problems)
}

// A table moved to another schema leaves the schema the check follows, which
// the model does not track, so it is a problem.
func TestSchemaOfRefusesATableMovedToAnotherSchema(t *testing.T) {
	_, problems := schemaOf([]migration{
		{1, "V1__init.sql", `
			CREATE TABLE runs (run_id uuid);
			ALTER TABLE runs SET SCHEMA archive;`},
	})

	assert.Equal(t, []string{
		"V1__init.sql: `ALTER TABLE runs SET SCHEMA archive` moves a table out of the schema the check follows: teach schemaOf this form",
	}, problems)
}

// A tagged dollar-quoted body keeps its semicolons, and an escape string's
// backslash-escaped apostrophe does not end the string.
func TestStatementsReadTaggedBodiesAndEscapeStrings(t *testing.T) {
	assert.Equal(t, []string{
		"CREATE FUNCTION f() RETURNS void AS $fn$ BEGIN PERFORM 1; END $fn$ LANGUAGE plpgsql",
		`ALTER TABLE runs ADD COLUMN x text DEFAULT E'it\'s; fine'`,
		"ALTER TABLE runs ADD COLUMN y text",
	}, statements(`CREATE FUNCTION f() RETURNS void AS $fn$ BEGIN PERFORM 1; END $fn$ LANGUAGE plpgsql;
		ALTER TABLE runs ADD COLUMN x text DEFAULT E'it\'s; fine';
		ALTER TABLE runs ADD COLUMN y text;`))
}

// A comma or a parenthesis inside a dollar-quoted default splits no column
// and closes no table body.
func TestSchemaOfReadsADollarQuotedDefault(t *testing.T) {
	s, problems := schemaOf([]migration{
		{1, "V1__init.sql", `
			CREATE TABLE runs (run_id uuid, note text DEFAULT $$a, (b$$, label text DEFAULT $t$c), d$t$);
			ALTER TABLE runs ADD COLUMN x text DEFAULT $$e, f$$, ADD COLUMN y text;`},
	})

	require.Empty(t, problems)
	assert.Equal(t, schema{"runs": {"run_id", "note", "label", "x", "y"}}, s)
}

// A comma inside an array, such as an array default, does not end a column
// definition.
func TestSchemaOfReadsAnArrayDefault(t *testing.T) {
	s, problems := schemaOf([]migration{
		{1, "V1__init.sql", `
			CREATE TABLE example (tags text[] DEFAULT ARRAY['a', 'b'], grid int[][] DEFAULT '{{1,2}}', note text);
			ALTER TABLE example ADD COLUMN labels text[] DEFAULT ARRAY['c', 'd'], ADD COLUMN extra text;`},
	})

	require.Empty(t, problems)
	assert.Equal(t, schema{"example": {"tags", "grid", "note", "labels", "extra"}}, s)
}

// A quoted column named like a constraint keyword ("check") is a column.
func TestSchemaOfReadsAQuotedColumnNamedLikeAConstraint(t *testing.T) {
	s, problems := schemaOf([]migration{
		{1, "V1__init.sql", `
			CREATE TABLE runs (run_id uuid, "check" text, CHECK (run_id IS NOT NULL));
			ALTER TABLE runs ADD COLUMN "unique" text, ADD UNIQUE (run_id);`},
	})

	require.Empty(t, problems)
	assert.Equal(t, schema{"runs": {"run_id", "check", "unique"}}, s)
}

// migrationDirs lists the per-database directories under db/migration.
func migrationDirs(t *testing.T) []string {
	t.Helper()
	entries, err := filepath.Glob(filepath.Join(repoRoot(t), "db", "migration", "*"))
	require.NoError(t, err)
	var dirs []string
	for _, e := range entries {
		info, err := os.Stat(e)
		require.NoError(t, err)
		if info.IsDir() {
			dirs = append(dirs, e)
		}
	}
	return dirs
}

// migration is one versioned SQL file of a database.
type migration struct {
	version int
	name    string
	sql     string
}

// readMigrations returns the versioned migrations of dir in the order Flyway
// applies them.
func readMigrations(t *testing.T, dir string) []migration {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, "V*.sql"))
	require.NoError(t, err)
	versioned := regexp.MustCompile(`^V(\d+)__`)
	var out []migration
	for _, f := range files {
		m := versioned.FindStringSubmatch(filepath.Base(f))
		require.NotNil(t, m, "%s is not named V<version>__<description>.sql", f)
		version, err := strconv.Atoi(m[1])
		require.NoError(t, err)
		b, err := os.ReadFile(f) //nolint:gosec // G304: f comes from globbing dir under db/migration, not external input
		require.NoError(t, err)
		out = append(out, migration{version, filepath.Base(f), string(b)})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].version < out[j].version })
	return out
}

// dollarQuoteRe matches a dollar-quote delimiter: $$ or a tagged $tag$.
var dollarQuoteRe = regexp.MustCompile(`^\$(?:[A-Za-z_][A-Za-z0-9_]*)?\$`)

// statements splits sql into its statements, each with its whitespace
// collapsed outside its literals (collapseSpace) and no trailing semicolon. Line and block comments (nested ones
// included) are removed, so an apostrophe inside one starts no string literal,
// and neither a semicolon nor a "--" inside a string literal (an escape
// string's backslash escapes included), a quoted identifier or a dollar-quoted
// body ($$ or $tag$) ends a statement or starts a comment.
func statements(sql string) []string {
	var out []string
	var cur strings.Builder
	flush := func() {
		if s := collapseSpace(cur.String()); s != "" {
			out = append(out, s)
		}
		cur.Reset()
	}
	body := "" // the delimiter of the dollar-quoted body i is in, empty outside one
	for i := 0; i < len(sql); i++ {
		switch c := sql[i]; {
		case body != "":
			if strings.HasPrefix(sql[i:], body) {
				cur.WriteString(body)
				i += len(body) - 1
				body = ""
			} else {
				cur.WriteByte(c)
			}
		case c == '\'' || c == '"':
			end := quotedEnd(sql, i)
			cur.WriteString(sql[i : end+1])
			i = end
		case c == '$' && (i == 0 || !isIdentifierByte(sql[i-1])) && dollarQuoteRe.MatchString(sql[i:]):
			body = dollarQuoteRe.FindString(sql[i:])
			cur.WriteString(body)
			i += len(body) - 1
		case strings.HasPrefix(sql[i:], "--"):
			for i < len(sql) && sql[i] != '\n' {
				i++
			}
			cur.WriteByte('\n')
		case strings.HasPrefix(sql[i:], "/*"):
			i = blockCommentEnd(sql, i)
			cur.WriteByte(' ')
		case c == ';':
			flush()
		default:
			cur.WriteByte(c)
		}
	}
	flush()
	return out
}

// collapseSpace trims s and turns each run of whitespace into one space,
// except inside a string literal, a quoted identifier or a dollar-quoted
// string, whose text is kept as written.
func collapseSpace(s string) string {
	var b strings.Builder
	space := false
	for i := 0; i < len(s); i++ {
		if strings.IndexByte(" \t\n\r\f\v", s[i]) >= 0 {
			space = true
			continue
		}
		if space && b.Len() > 0 {
			b.WriteByte(' ')
		}
		space = false
		if end := literalEnd(s, i); end >= 0 {
			b.WriteString(s[i : end+1])
			i = end
			continue
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

// isIdentifierByte reports whether b can be part of an unquoted SQL
// identifier, so a quote or a dollar sign after it belongs to that identifier.
func isIdentifierByte(b byte) bool {
	return b == '_' || b == '$' || b >= '0' && b <= '9' || b >= 'A' && b <= 'Z' || b >= 'a' && b <= 'z'
}

// quotedEnd returns the index of the quote that closes the string literal
// ('…') or quoted identifier ("…") that s[i] opens, the last index of s when
// nothing closes it, and -1 when s[i] opens neither. A doubled quote stays
// inside, and so does a backslash-escaped one in an escape string (E'…').
func quotedEnd(s string, i int) int {
	q := s[i]
	if q != '\'' && q != '"' {
		return -1
	}
	escape := q == '\'' && i > 0 && (s[i-1] == 'E' || s[i-1] == 'e') && (i < 2 || !isIdentifierByte(s[i-2]))
	for j := i + 1; j < len(s); j++ {
		switch {
		case escape && s[j] == '\\':
			j++
		case s[j] == q && j+1 < len(s) && s[j+1] == q:
			j++
		case s[j] == q:
			return j
		}
	}
	return len(s) - 1
}

// blockCommentEnd returns the index of the last byte of the block comment
// that starts at s[i], counting nested comments as Postgres does, or the last
// index of s when nothing closes it.
func blockCommentEnd(s string, i int) int {
	depth := 0
	for ; i < len(s); i++ {
		switch {
		case strings.HasPrefix(s[i:], "/*"):
			depth++
			i++
		case strings.HasPrefix(s[i:], "*/"):
			depth--
			i++
			if depth == 0 {
				return i
			}
		}
	}
	return len(s) - 1
}

// schema is the tables a database's migrations leave, each with its columns
// in the order the migrations add them.
type schema map[string][]string

// sqlName is an identifier: a quoted one, which may hold any character (a
// quote doubled), or an unquoted one.
const sqlName = `(?:"(?:[^"]|"")+"|[A-Za-z_][A-Za-z0-9_$]*)`

// publicSchema is the optional public schema before a table's name, quoted or
// not; a table of another schema fails the check's patterns. An unquoted name
// matches in any case, while a quoted one matches only as "public", since
// Postgres keeps the case of a quoted name ("Public" is another schema).
const publicSchema = `(?:(?:public|(?-i:"public"))\.)?`

var (
	createAnyTableRe = regexp.MustCompile(`(?i)^CREATE (?:UNLOGGED )?TABLE (?:IF NOT EXISTS )?` + publicSchema + `(` + sqlName + `) ?\(`)
	dropAnyTableRe   = regexp.MustCompile(`(?i)^DROP TABLE (?:IF EXISTS )?(.+?)(?: CASCADE| RESTRICT)?$`)
	dropTableNameRe  = regexp.MustCompile(`(?i)^` + publicSchema + `(` + sqlName + `)$`)
	alterAnyTableRe  = regexp.MustCompile(`(?i)^ALTER TABLE (?:IF EXISTS )?(?:ONLY )?` + publicSchema + `(` + sqlName + `) (.+)$`)
	renameTableToRe  = regexp.MustCompile(`(?i)^RENAME TO (` + sqlName + `)$`)
	setSchemaRe      = regexp.MustCompile(`(?i)^SET SCHEMA `)
	renameColumnRe   = regexp.MustCompile(`(?i)^RENAME (?:COLUMN )?(` + sqlName + `) TO (` + sqlName + `)$`)
	addClauseRe      = regexp.MustCompile(`(?i)^ADD (?:COLUMN )?(?:IF NOT EXISTS )?(` + sqlName + `)`)
	dropClauseRe     = regexp.MustCompile(`(?i)^DROP (?:COLUMN )?(?:IF EXISTS )?(` + sqlName + `)`)
	selectIntoRe     = regexp.MustCompile(`(?i)^SELECT\b.*\bINTO\b`)
	createTableStmt  = regexp.MustCompile(`(?i)^CREATE (?:UNLOGGED )?TABLE\b`)
	alterTableStmt   = regexp.MustCompile(`(?i)^ALTER TABLE\b`)
	dropTableStmt    = regexp.MustCompile(`(?i)^DROP TABLE\b`)
)

// bodyStatementRe matches the statements whose string or dollar-quoted body
// Postgres runs as code: in any other statement a literal is only text, so a
// table statement or an INTO written inside one is not looked for.
var bodyStatementRe = regexp.MustCompile(`(?i)^(?:DO|CREATE (?:OR REPLACE )?(?:FUNCTION|PROCEDURE))\b`)

// blankLiterals returns stmt with each string literal, quoted identifier and
// dollar-quoted string replaced by an empty string literal, so a pattern
// matched against it sees only the statement's own words.
func blankLiterals(stmt string) string {
	var b strings.Builder
	for i := 0; i < len(stmt); i++ {
		if end := literalEnd(stmt, i); end >= 0 {
			b.WriteString("''")
			i = end
			continue
		}
		b.WriteByte(stmt[i])
	}
	return b.String()
}

// notColumns are the words that start a table constraint, in a CREATE TABLE
// body and after ADD or DROP in an ALTER TABLE.
var notColumns = map[string]bool{
	"constraint": true, "primary": true, "unique": true, "check": true,
	"foreign": true, "exclude": true,
}

// startsConstraint reports whether word, as written, starts a table
// constraint rather than names a column: a quoted name ("check") is always a
// column.
func startsConstraint(word string) bool {
	return !strings.HasPrefix(word, `"`) && notColumns[strings.ToLower(word)]
}

// inheritsRe finds an INHERITS clause after a CREATE TABLE body, which gives
// the table columns its body does not name.
var inheritsRe = regexp.MustCompile(`(?i)^\s*INHERITS\b`)

// tableStatementRe finds a table statement anywhere in a statement, such as
// one inside the body of a DO block or a function, dollar-quoted or a string
// literal.
var tableStatementRe = regexp.MustCompile(`(?i)\b(?:CREATE (?:UNLOGGED )?TABLE|ALTER TABLE|DROP TABLE)\b`)

// columnFreeStatementRe matches the kinds of statement, other than a table
// statement, that change no table's columns. Every other statement is a
// problem, so a statement split in the wrong place, or a kind the model does
// not know, fails the check instead of passing unseen.
var columnFreeStatementRe = regexp.MustCompile(`(?i)^(?:CREATE (?:UNIQUE )?INDEX|DROP INDEX|ALTER INDEX|CREATE (?:OR REPLACE )?(?:FUNCTION|TRIGGER)|DROP (?:FUNCTION|TRIGGER)|ALTER (?:FUNCTION|TRIGGER)|COMMENT ON|INSERT INTO|UPDATE|DELETE FROM|GRANT|REVOKE|CREATE EXTENSION|SELECT|DO)\b`)

// schemaOf applies the table statements of migrations, in the order given,
// to an empty schema. It returns a problem for a table statement it cannot
// read and for a statement of a kind it does not know, so a column it would
// miss fails the check.
func schemaOf(migrations []migration) (schema, []string) {
	s := schema{}
	var problems []string
	for _, m := range migrations {
		for _, stmt := range statements(m.sql) {
			if err := s.apply(stmt); err != "" {
				problems = append(problems, m.name+": "+err)
			}
		}
	}
	return s, problems
}

func (s schema) apply(stmt string) string {
	upper := strings.ToUpper(stmt)
	code := stmt
	if !bodyStatementRe.MatchString(stmt) {
		code = blankLiterals(stmt)
	}
	switch {
	case !createTableStmt.MatchString(stmt) && !alterTableStmt.MatchString(stmt) && !dropTableStmt.MatchString(stmt) &&
		tableStatementRe.MatchString(code):
		return fmt.Sprintf("cannot read the table statement inside `%s`: write it as a statement of its own, or teach schemaOf this form", stmt)
	case selectIntoRe.MatchString(code):
		return fmt.Sprintf("cannot read the columns of the table `%s` creates: write it as CREATE TABLE, or teach schemaOf this form", abbreviated(stmt))
	case createTableStmt.MatchString(stmt):
		m := createAnyTableRe.FindStringSubmatch(stmt)
		if m == nil {
			return fmt.Sprintf("cannot read the columns of `%s`: teach schemaOf this form", stmt)
		}
		body, ok := parenthesised(stmt[len(m[0])-1:])
		if !ok || inheritsRe.MatchString(stmt[len(m[0])+len(body)+1:]) {
			return fmt.Sprintf("cannot read the columns of `%s`: teach schemaOf this form", stmt)
		}
		table := unquote(m[1])
		if _, exists := s[table]; exists && strings.Contains(strings.ToUpper(m[0]), "IF NOT EXISTS") {
			return ""
		}
		var columns []string
		for _, element := range splitTopLevel(body) {
			word := firstWord(element)
			if !strings.HasPrefix(word, `"`) && strings.EqualFold(word, "like") {
				return fmt.Sprintf("cannot read the columns of `%s`: teach schemaOf this form", stmt)
			}
			if word != "" && !startsConstraint(word) {
				columns = append(columns, unquote(word))
			}
		}
		s[table] = columns
	case dropTableStmt.MatchString(stmt):
		m := dropAnyTableRe.FindStringSubmatch(stmt)
		if m == nil {
			return fmt.Sprintf("cannot read `%s`: teach schemaOf this form", stmt)
		}
		for _, name := range splitTopLevel(m[1]) {
			n := dropTableNameRe.FindStringSubmatch(name)
			if n == nil {
				return fmt.Sprintf("cannot read `%s`: teach schemaOf this form", stmt)
			}
			delete(s, unquote(n[1]))
		}
	case alterTableStmt.MatchString(stmt):
		m := alterAnyTableRe.FindStringSubmatch(stmt)
		if m == nil {
			return fmt.Sprintf("cannot read `%s`: teach schemaOf this form", stmt)
		}
		table := unquote(m[1])
		if _, ok := s[table]; !ok {
			if strings.HasPrefix(upper, "ALTER TABLE IF EXISTS ") {
				return ""
			}
			return fmt.Sprintf("`%s` changes a table no earlier statement creates", stmt)
		}
		if r := renameTableToRe.FindStringSubmatch(m[2]); r != nil {
			s[unquote(r[1])] = s[table]
			delete(s, table)
			return ""
		}
		if setSchemaRe.MatchString(m[2]) {
			return fmt.Sprintf("`%s` moves a table out of the schema the check follows: teach schemaOf this form", stmt)
		}
		if r := renameColumnRe.FindStringSubmatch(m[2]); r != nil && !startsConstraint(r[1]) {
			s.renameColumn(table, unquote(r[1]), unquote(r[2]))
			return ""
		}
		for _, clause := range splitTopLevel(m[2]) {
			switch {
			case strings.HasPrefix(strings.ToUpper(clause), "ADD "):
				if c := addClauseRe.FindStringSubmatch(clause); c != nil && !startsConstraint(c[1]) && !slices.Contains(s[table], unquote(c[1])) {
					s[table] = append(s[table], unquote(c[1]))
				}
			case strings.HasPrefix(strings.ToUpper(clause), "DROP "):
				if c := dropClauseRe.FindStringSubmatch(clause); c != nil && !startsConstraint(c[1]) {
					s.dropColumn(table, unquote(c[1]))
				}
			}
		}
	case !columnFreeStatementRe.MatchString(stmt):
		return fmt.Sprintf("cannot tell whether `%s` changes a table's columns: teach schemaOf this kind of statement", abbreviated(stmt))
	}
	return ""
}

// abbreviated returns stmt cut to its first 80 characters, for a message.
func abbreviated(stmt string) string {
	runes := []rune(stmt)
	if len(runes) <= 80 {
		return stmt
	}
	return string(runes[:80]) + "…"
}

func (s schema) renameColumn(table, from, to string) {
	for i, c := range s[table] {
		if c == from {
			s[table][i] = to
		}
	}
}

func (s schema) dropColumn(table, column string) {
	kept := s[table][:0]
	for _, c := range s[table] {
		if c != column {
			kept = append(kept, c)
		}
	}
	s[table] = kept
}

// literalEnd returns the index of the last byte of the string literal, quoted
// identifier or dollar-quoted string ($$…$$ or $tag$…$tag$) that s[i] opens,
// the last index of s when nothing closes it, and -1 when s[i] opens none.
func literalEnd(s string, i int) int {
	if end := quotedEnd(s, i); end >= 0 {
		return end
	}
	if s[i] != '$' || i > 0 && isIdentifierByte(s[i-1]) {
		return -1
	}
	tag := dollarQuoteRe.FindString(s[i:])
	if tag == "" {
		return -1
	}
	if j := strings.Index(s[i+len(tag):], tag); j >= 0 {
		return i + len(tag) + j + len(tag) - 1
	}
	return len(s) - 1
}

// parenthesised returns what is inside the parentheses s starts with, up to
// the one that closes them, skipping parentheses inside string literals,
// quoted identifiers and dollar-quoted strings.
func parenthesised(s string) (string, bool) {
	depth := 0
	for i := 0; i < len(s); i++ {
		if end := literalEnd(s, i); end >= 0 {
			i = end
			continue
		}
		switch s[i] {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				return s[1:i], true
			}
		}
	}
	return "", false
}

// splitTopLevel splits s at each comma that is neither inside parentheses or
// square brackets nor inside a string literal, a quoted identifier or a
// dollar-quoted string, trimming each part.
func splitTopLevel(s string) []string {
	var parts []string
	depth := 0
	start := 0
	for i := 0; i < len(s); i++ {
		if end := literalEnd(s, i); end >= 0 {
			i = end
			continue
		}
		switch {
		case s[i] == '(' || s[i] == '[':
			depth++
		case s[i] == ')' || s[i] == ']':
			depth--
		case s[i] == ',' && depth == 0:
			parts = append(parts, strings.TrimSpace(s[start:i]))
			start = i + 1
		}
	}
	return append(parts, strings.TrimSpace(s[start:]))
}

// firstWord returns the first word of a column or constraint definition, as
// written: a quoted identifier whole, quotes and any space in it included.
func firstWord(definition string) string {
	if strings.HasPrefix(definition, `"`) {
		return definition[:quotedEnd(definition, 0)+1]
	}
	fields := strings.Fields(definition)
	if len(fields) == 0 {
		return ""
	}
	return fields[0]
}

// unquote returns the name Postgres stores for an identifier: a quoted one
// as written, without its quotes and with a doubled quote read as one, and an
// unquoted one in lower case.
func unquote(name string) string {
	if len(name) >= 2 && strings.HasPrefix(name, `"`) && strings.HasSuffix(name, `"`) {
		return strings.ReplaceAll(name[1:len(name)-1], `""`, `"`)
	}
	return strings.ToLower(name)
}
