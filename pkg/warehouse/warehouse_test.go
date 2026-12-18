package warehouse

import (
	"errors"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"
)

// DuckDB's views bind late, like Trino's: checked on DuckDB 1.4.2, a DROP
// TABLE ... CASCADE leaves the views that read the table, and a view reads the
// table created again when its columns are the same.
func TestFamilyOf(t *testing.T) {
	for engine, want := range map[string]Family{"": SchemaBound, "postgres": SchemaBound, "trino": LateBinding, "duckdb": LateBinding} {
		got, err := FamilyOf(engine)
		if err != nil {
			t.Fatalf("FamilyOf(%q): %v", engine, err)
		}
		if got != want {
			t.Errorf("FamilyOf(%q) = %q, want %q", engine, got, want)
		}
	}
	_, err := FamilyOf("snowflake")
	if !errors.Is(err, ErrUnsupportedEngine) {
		t.Fatalf("FamilyOf(snowflake) error = %v, want ErrUnsupportedEngine", err)
	}
	if want := `unsupported engine "snowflake": expected one of duckdb, postgres, trino`; !strings.Contains(err.Error(), want) {
		t.Errorf("error %q does not contain %q", err, want)
	}
}

// Each engine's value is what its dbt adapter's seed load does, checked
// against the adapter's reset_csv_table:
//   - postgres: dbt-postgres 1.10.0 keeps dbt's default__reset_csv_table, which
//     truncates the table and drops it only on a full refresh, so dbt's own
//     load keeps the table.
//   - trino: dbt-trino 1.12.0's trino__reset_csv_table drops the table and
//     creates it again on every load, so continuo's seed load macro takes its
//     place.
//   - duckdb: dbt-duckdb 1.11.1 overrides only the row copy
//     (duckdb__load_csv_rows) and keeps dbt's default__reset_csv_table, so dbt's
//     own load keeps the table.
//
// An engine added to the table without a row here fails, so its value is
// checked against its dbt adapter rather than left at false.
func TestSeedLoadMacro(t *testing.T) {
	want := map[string]bool{"postgres": false, "trino": true, "duckdb": false}
	for _, engine := range Engines() {
		if _, ok := want[engine]; !ok {
			t.Errorf("engine %s has no row: say whether its dbt adapter's seed load keeps the table", engine)
		}
	}
	want[""] = false
	for engine, want := range want {
		got, err := SeedLoadMacro(engine)
		if err != nil {
			t.Fatalf("SeedLoadMacro(%q): %v", engine, err)
		}
		if got != want {
			t.Errorf("SeedLoadMacro(%q) = %v, want %v", engine, got, want)
		}
	}
	_, err := SeedLoadMacro("snowflake")
	if !errors.Is(err, ErrUnsupportedEngine) {
		t.Fatalf("SeedLoadMacro(snowflake) error = %v, want ErrUnsupportedEngine", err)
	}
	if want := `unsupported engine "snowflake": expected one of duckdb, postgres, trino`; !strings.Contains(err.Error(), want) {
		t.Errorf("error %q does not contain %q", err, want)
	}
}

func TestLeavesDependents(t *testing.T) {
	if !LateBinding.LeavesDependents() {
		t.Error("a late_binding engine leaves the objects that read a table in place")
	}
	if SchemaBound.LeavesDependents() {
		t.Error("a schema_bound engine's cascade drops the objects that read a table")
	}
}

// The chart refuses an install whose validation.engine is not in its list, so
// an engine the chart accepts but this map lacks would stop run-controller at boot.
func TestFamiliesMatchTheChartsEngines(t *testing.T) {
	tpl, err := os.ReadFile(filepath.Join(repoRoot(t), "deploy/continuo/charts/continuo-lib/templates/_common.tpl"))
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`\$supported := list ((?:"[a-z]+" ?)+)`).FindSubmatch(tpl)
	if m == nil {
		t.Fatal("the chart's engine list not found in charts/continuo-lib/templates/_common.tpl")
	}
	var chart []string
	for _, e := range regexp.MustCompile(`"([a-z]+)"`).FindAllSubmatch(m[1], -1) {
		chart = append(chart, string(e[1]))
	}
	sort.Strings(chart)
	if !slices.Equal(chart, Engines()) {
		t.Errorf("chart engines %v, warehouse.Engines() %v", chart, Engines())
	}
}

// The sqlglot dialect each engine's SQL is read and packaged with.
func TestDialect(t *testing.T) {
	for engine, want := range map[string]string{"": "postgres", "postgres": "postgres", "trino": "trino", "duckdb": "duckdb"} {
		got, err := Dialect(engine)
		if err != nil {
			t.Fatalf("Dialect(%q): %v", engine, err)
		}
		if got != want {
			t.Errorf("Dialect(%q) = %q, want %q", engine, got, want)
		}
	}
	if _, err := Dialect("snowflake"); !errors.Is(err, ErrUnsupportedEngine) {
		t.Fatalf("Dialect(snowflake) error = %v, want ErrUnsupportedEngine", err)
	}
}

// topology-controller parses each release's SQL with the dialect its
// _ENGINE_DIALECTS names, and agent-remediation packages a fix under
// Dialect's, so a fix is never packed under rules the release was not parsed
// with; topology-controller also refuses to start on an engine that map lacks.
// Its own tests run in its image, where neither the chart nor this package is,
// so the two maps are pinned here: the same engines, each to the same dialect.
func TestTopologyControllerMapsEveryEngineToItsDialect(t *testing.T) {
	path := filepath.Join(repoRoot(t), "topology-controller", "config", "config.py")
	src, err := os.ReadFile(path) //nolint:gosec // G304: path is built from the repo root and fixed segments
	if err != nil {
		t.Fatal(err)
	}
	block := regexp.MustCompile(`(?s)_ENGINE_DIALECTS = \{(.*?)\n\}`).FindSubmatch(src)
	if block == nil {
		t.Fatalf("%s declares no _ENGINE_DIALECTS mapping", path)
	}
	theirs := map[string]string{}
	for _, m := range regexp.MustCompile(`"([a-z]+)":\s*"([a-z]+)"`).FindAllSubmatch(block[1], -1) {
		theirs[string(m[1])] = string(m[2])
	}
	ours := map[string]string{}
	for _, engine := range Engines() {
		d, err := Dialect(engine)
		if err != nil {
			t.Fatal(err)
		}
		ours[engine] = d
	}
	if !maps.Equal(theirs, ours) {
		t.Errorf("topology-controller _ENGINE_DIALECTS is %v, warehouse.Dialect gives %v", theirs, ours)
	}
}

func TestDisplayName(t *testing.T) {
	cases := map[string]string{"postgres": "Postgres", "trino": "Trino", "duckdb": "DuckDB", "snowflake": "snowflake"}
	for engine, want := range cases {
		if got := DisplayName(engine); got != want {
			t.Errorf("DisplayName(%q) = %q, want %q", engine, got, want)
		}
	}
}

// repoRoot walks up from the test working directory until it finds go.work.
func repoRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.work")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatalf("go.work not found above %s", dir)
		}
		dir = parent
	}
}
