// Package warehouse states what continuo knows of each supported warehouse
// engine: its drop family, its name for people, how its seed load keeps a
// seed's table and the sqlglot dialect its SQL is read with.
//
// The family says what creating a table again does to the objects that read
// it. A schema_bound engine (postgres) binds a view to its base table, so
// dropping that table with CASCADE, as dbt's full refresh of a seed does,
// drops every view and other object that depends on it. A late_binding engine
// (trino, duckdb) resolves a view's table names at query time, so the views
// stay in place and read the new table, and may turn stale when its columns
// change.
package warehouse

import (
	"errors"
	"fmt"
	"slices"
	"strings"
)

// Family is the drop behaviour of a warehouse engine.
type Family string

const (
	// SchemaBound is an engine whose views hold a dependency on their base
	// tables, so dropping a table with CASCADE drops its dependants with it.
	SchemaBound Family = "schema_bound"
	// LateBinding is an engine whose views resolve their tables when queried,
	// so a table can be dropped while views still name it.
	LateBinding Family = "late_binding"
)

// ErrUnsupportedEngine reports a WAREHOUSE_ENGINE value with no family.
var ErrUnsupportedEngine = errors.New("warehouse: unsupported engine")

// engine is what continuo knows of one supported engine.
type engine struct {
	family      Family
	displayName string
	// seedLoadMacro is true when every load of a seed runs continuo's seed
	// load macro, which replaces the seed's table in one commit and never
	// drops it, because the engine's dbt adapter drops the table and creates
	// it again on every load. It is false when dbt's own load keeps the table
	// (it truncates it and inserts the rows) and drops it only on a full
	// refresh.
	seedLoadMacro bool
	// dialect is the sqlglot dialect the engine's SQL is read and packaged
	// with, the one topology-controller's _ENGINE_DIALECTS names for it.
	dialect string
}

// engines maps each supported engine name to what continuo knows of it. An
// empty engine name is resolved to postgres, the engine an install that never
// chose one runs.
var engines = map[string]engine{
	"postgres": {family: SchemaBound, displayName: "Postgres", seedLoadMacro: false, dialect: "postgres"},
	"trino":    {family: LateBinding, displayName: "Trino", seedLoadMacro: true, dialect: "trino"},
	"duckdb":   {family: LateBinding, displayName: "DuckDB", seedLoadMacro: false, dialect: "duckdb"},
}

// lookup returns what continuo knows of name. An empty name means postgres.
// A name with no entry wraps ErrUnsupportedEngine.
func lookup(name string) (engine, error) {
	if name == "" {
		name = "postgres"
	}
	e, ok := engines[name]
	if !ok {
		return engine{}, fmt.Errorf("%w %q: expected one of %s", ErrUnsupportedEngine, name, strings.Join(Engines(), ", "))
	}
	return e, nil
}

// IsValid reports whether f is one of the defined families.
func (f Family) IsValid() bool {
	return f == SchemaBound || f == LateBinding
}

// LeavesDependents reports whether creating a table again leaves in place the
// objects that read it. It is true on a late_binding engine, whose views
// survive and read the new table, so continuo drops the objects an operator
// acknowledged itself once a seed's load has succeeded; on a schema_bound
// engine the load's cascade drops them.
func (f Family) LeavesDependents() bool {
	return f == LateBinding
}

// FamilyOf returns the family of engine. An empty engine means postgres. An
// engine with no family wraps ErrUnsupportedEngine.
func FamilyOf(engine string) (Family, error) {
	e, err := lookup(engine)
	if err != nil {
		return "", err
	}
	return e.family, nil
}

// SeedLoadMacro reports whether every load of a seed on engine runs
// continuo's seed load macro, which replaces the seed's table in one commit
// and never drops it (trino). Where it is false, dbt's own load keeps the
// table and a full refresh drops it and creates it again (postgres, duckdb).
// An empty engine means postgres. An unsupported engine wraps
// ErrUnsupportedEngine.
func SeedLoadMacro(engine string) (bool, error) {
	e, err := lookup(engine)
	if err != nil {
		return false, err
	}
	return e.seedLoadMacro, nil
}

// Dialect returns the sqlglot dialect engine's SQL is read and packaged with.
// An empty engine means postgres. An unsupported engine wraps
// ErrUnsupportedEngine.
func Dialect(engine string) (string, error) {
	e, err := lookup(engine)
	if err != nil {
		return "", err
	}
	return e.dialect, nil
}

// Engines returns the supported engine names, sorted.
func Engines() []string {
	names := make([]string, 0, len(engines))
	for name := range engines {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

// DisplayName returns the human name of engine, or the engine as given when it
// has none.
func DisplayName(engine string) string {
	if e, ok := engines[engine]; ok {
		return e.displayName
	}
	return engine
}
