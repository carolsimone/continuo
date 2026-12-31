package main

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/validationresult"
)

// emptySQL is the SQL the tests run a node with: a select that returns no row,
// as the step before continuo-dbt writes it.
const emptySQL = "select * from (\nselect 1 as id\n) as continuo_no_rows where 1 = 0"

var runModel = []string{"dbt", "run", "--select", "fct_payments"}

// emptyRun runs continuo-dbt with --empty-run for the node uniqueID, whose
// file in its package is file, on emptySQL, in the candidate schema.
func (b box) emptyRun(t *testing.T, uniqueID, file string, options ...string) (int, string, string) {
	t.Helper()
	return b.run(t, append(b.emptyRunOptions(t, uniqueID, file), options...), runModel, "DBT_TARGET_SCHEMA=_candidate_abc")
}

// emptyRunWith is emptyRun with env added to dbt's environment.
func (b box) emptyRunWith(t *testing.T, uniqueID, file string, env ...string) (int, string, string) {
	t.Helper()
	return b.run(t, b.emptyRunOptions(t, uniqueID, file), runModel, append(env, "DBT_TARGET_SCHEMA=_candidate_abc")...)
}

// emptyRunOptions are the options of an empty run of uniqueID, whose dbt reports
// that it built the node.
func (b box) emptyRunOptions(t *testing.T, uniqueID, file string) []string {
	t.Helper()
	writeFiles(t, b.out, map[string]string{"results": `{"results": [{"unique_id": "` + uniqueID + `", "status": "success"}]}`})
	sql := filepath.Join(b.root, "empty.sql")
	require.NoError(t, os.WriteFile(sql, []byte(emptySQL), 0o600))
	return []string{"--empty-run=" + sql, "--node=" + uniqueID, "--node-file=" + file}
}

// inCopy is the file name of the copy of the project.
func (b box) inCopy(t *testing.T, name string) string {
	t.Helper()
	return readFile(t, filepath.Join(b.copyOf(), filepath.FromSlash(name)))
}

// refusedEmptyRun requires that continuo-dbt refused the empty run before dbt
// ran, and returns the message that says why.
func (b box) refusedEmptyRun(t *testing.T, code int, msg, out string) string {
	t.Helper()
	require.Equal(t, refusedExit, code, out)
	reason := string(pkgmodel.FailureReasonEmptyRunRefused) + ": "
	require.True(t, strings.HasPrefix(msg, reason), msg)
	_, err := os.Stat(filepath.Join(b.out, "args"))
	require.True(t, os.IsNotExist(err), "dbt never ran")
	return strings.TrimPrefix(msg, reason)
}

func TestParseArgs_ReadsTheEmptyRun(t *testing.T) {
	o, err := parseArgs([]string{"--workdir=/work", "--empty-run=/empty-run/node.sql", "--node=model.finance.a",
		"--node-file=models/a.sql", "--project-dir=dbt", "--", "dbt", "run"})

	require.NoError(t, err)
	assert.Equal(t, "/empty-run/node.sql", o.emptyRun)
	assert.Equal(t, "model.finance.a", o.node)
	assert.Equal(t, "models/a.sql", o.nodeFile)
	assert.Equal(t, "dbt", o.projectDir)
}

func TestParseArgs_RefusesAnEmptyRunItCannotTake(t *testing.T) {
	whole := []string{"--workdir=/work", "--empty-run=/e.sql", "--node=model.finance.a", "--node-file=models/a.sql"}
	for name, options := range map[string][]string{
		"no workdir":              whole[1:],
		"no node":                 {"--workdir=/work", "--empty-run=/e.sql", "--node-file=models/a.sql"},
		"no node file":            {"--workdir=/work", "--empty-run=/e.sql", "--node=model.finance.a"},
		"a node with no SQL":      {"--workdir=/work", "--node=model.finance.a", "--node-file=models/a.sql"},
		"a node file with no SQL": {"--workdir=/work", "--node-file=models/a.sql"},
		"with a full refresh":     append([]string{"--full-refresh=analytics.a"}, whole...),
		"with a seed load":        append([]string{"--seed-load=trino"}, whole...),
		"with an empty seed":      append([]string{"--empty-seed=postgres"}, whole...),
	} {
		_, err := parseArgs(append(options, "--", "dbt", "run"))
		var usage usageError
		require.ErrorAs(t, err, &usage, name)
	}
}

// dbt reads the model's own text while it parses the project, so its settings
// and what it reads stay, and runs the SQL continuo gives it.
func TestRun_AnEmptyRunKeepsTheModelsTextForParsingAndRunsTheGivenSQL(t *testing.T) {
	b := newBox(t)
	const text = "{{ config(materialized=team_kind()) }}\nselect '%}' as id from {{ ref('stg_payments') }}"
	writeFiles(t, b.project, map[string]string{
		"models/marts/fct_payments.sql": text,
		"models/marts/other.sql":        "select 2 as id",
	})

	code, msg, out := b.emptyRun(t, "model.finance.fct_payments", "models/marts/fct_payments.sql")

	require.Equal(t, 0, code, out+msg)
	assert.Equal(t, "run --select fct_payments,package:finance,file:fct_payments.sql", strings.TrimSpace(readFile(t, filepath.Join(b.out, "args"))))
	model := b.inCopy(t, "models/marts/fct_payments.sql")
	assert.True(t, strings.HasPrefix(model, "{% if not execute %}"+text+"\n"), model)
	assert.True(t, strings.HasSuffix(model,
		`{{ "select * from (\nselect 1 as id\n) as continuo_no_rows where 1 = 0" }}`), model)
	assert.Contains(t, model, `{% else %}{% if not (this.schema | lower == "_candidate_abc" and`+
		` (this.database or target.database) | lower == target.database | lower) %}{{ exceptions.raise_compiler_error(`,
		"dbt stops before it writes to a schema other than the candidate schema")
	assert.Equal(t, "select 2 as id", b.inCopy(t, "models/marts/other.sql"))
	assert.Equal(t, text, readFile(t, filepath.Join(b.project, "models/marts/fct_payments.sql")),
		"the image's own project is left untouched")
}

// dbt runs a microbatch model that has no table yet once per batch from its
// begin date to now, so the check has it begin in the present hour.
func TestRun_AnEmptyRunHasAMicrobatchModelBeginNow(t *testing.T) {
	b := newBox(t)
	writeFiles(t, b.project, map[string]string{"models/fct_payments.sql": "select 1 as id"})
	before := time.Now().UTC().Truncate(time.Hour)

	code, msg, out := b.emptyRun(t, "model.finance.fct_payments", "models/fct_payments.sql")

	require.Equal(t, 0, code, out+msg)
	begin := regexp.MustCompile(`\n\{\{ config\(begin="([^"]+)"\) \}\}\{% else %\}`).FindStringSubmatch(b.inCopy(t, "models/fct_payments.sql"))
	require.NotNil(t, begin)
	at, err := time.Parse("2006-01-02T15:04:05", begin[1])
	require.NoError(t, err)
	assert.WithinRange(t, at, before, before.Add(time.Hour))
}

func TestRun_AnEmptyRunTurnsHooksAndGrantsOff(t *testing.T) {
	b := newBox(t)
	const hookless = "name: hookless # stays as it is\nmodels: {+materialized: view}\n"
	writeFiles(t, b.project, map[string]string{
		"dbt_project.yml": "name: finance\nprofile: default\non-run-start: [\"create table hook_trace (id int)\"]\n" +
			"models:\n  +materialized: table\non-run-end:\n  - \"{{ audit() }}\"\n",
		"models/fct_payments.sql":               "select 1 as id",
		"dbt_packages/audit/dbt_project.yml":    "name: audit\non-run-end: \"insert into hook_trace values (1)\"\n",
		"dbt_packages/hookless/dbt_project.yml": hookless,
		"dbt_packages/no_package/README.md":     "no dbt project",
	})

	code, msg, out := b.emptyRun(t, "model.finance.fct_payments", "models/fct_payments.sql")

	require.Equal(t, 0, code, out+msg)
	assert.Equal(t, "name: finance\nprofile: default\nmodels:\n    +materialized: table\n", b.inCopy(t, "dbt_project.yml"))
	assert.Equal(t, "name: audit\n", b.inCopy(t, "dbt_packages/audit/dbt_project.yml"))
	assert.Equal(t, hookless, b.inCopy(t, "dbt_packages/hookless/dbt_project.yml"), "a file with no hook is not written again")
	macros := b.inCopy(t, "macros/continuo_empty_run.sql")
	assert.Contains(t, macros, `{% macro run_hooks(hooks, inside_transaction=True) %}{% if model.unique_id != "model.finance.fct_payments" %}`+
		`{{ exceptions.raise_compiler_error(`, "a node the check did not ask for is stopped before it is built")
	assert.Contains(t, macros, "{% macro apply_grants(relation, grant_config, should_revoke=True) %}{% endmacro %}")
}

// dbt asks one macro for the database of each node: the project's, or its own,
// which asks a version of it. The one continuo adds puts the node in the
// profile's database and asks the macro it takes the place of for every other
// node. dbt parses the whole project again when a generate_database_name joins
// it, so a project with none gets the default version alone.
func TestRun_AnEmptyRunPutsItsNodeInTheProfilesDatabase(t *testing.T) {
	const (
		own     = "{%- macro generate_database_name(name=none, node=none) -%}{{ 'lake' }}{%- endmacro -%}\n{# generate_database_name #}"
		renamed = "{%- macro continuo_own_generate_database_name(name=none, node=none) -%}{{ 'lake' }}{%- endmacro -%}\n{# generate_database_name #}"
		version = "{% macro trino__generate_database_name(name, node) %}lake{% endmacro %}"
		noMacro = "{% raw %}{% macro generate_database_name(name, node) %}{% endraw %}"
	)
	added := func(name, others string) string {
		return `{% macro ` + name + `(custom_database_name=none, node=none) %}{% if node and node.unique_id == "model.audit.a" %}` +
			`{{ return(target.database) }}{% endif %}{{ return(` + others + `(custom_database_name, node)) }}{% endmacro %}`
	}
	var (
		dbts   = added("default__generate_database_name", "dbt.default__generate_database_name")
		theirs = added("generate_database_name", "continuo_own_generate_database_name")
		asks   = added("generate_database_name", `adapter.dispatch("generate_database_name", "dbt")`)
	)
	for name, tc := range map[string]struct {
		inProject, inPackage       string
		addedToProject, addedToPkg string
	}{
		"with dbt's own macro":                {"", "", dbts, ""},
		"with one in a raw block":             {noMacro, "", dbts, ""},
		"with a version for the adapter":      {version, "", asks, ""},
		"with one of the project":             {own, "", theirs, ""},
		"with one of the package":             {"", own, dbts, theirs},
		"with one of the project and package": {own, own, theirs, theirs},
	} {
		t.Run(name, func(t *testing.T) {
			b := newBox(t)
			// The package's first macro path holds no file, so nothing has made it.
			const ofProject, ofPackage = "macros/names.sql", "dbt_packages/audit/names/names.sql"
			writeFiles(t, b.project, map[string]string{
				"dbt_packages/audit/dbt_project.yml": "name: audit\nmacro-paths: [macros, names]\n",
				"dbt_packages/audit/models/a.sql":    "select 1 as id",
				ofProject:                            tc.inProject,
				ofPackage:                            tc.inPackage,
			})

			code, msg, out := b.emptyRun(t, "model.audit.a", "models/a.sql")

			require.Equal(t, 0, code, out+msg)
			inProject := b.inCopy(t, "macros/continuo_empty_run.sql")
			assert.Contains(t, inProject, tc.addedToProject)
			assert.Equal(t, 1, strings.Count(inProject, "generate_database_name(custom_database_name=none"))
			added := filepath.Join(b.copyOf(), "dbt_packages/audit/macros/continuo_empty_run.sql")
			if tc.addedToPkg == "" {
				assert.NoFileExists(t, added)
			} else {
				assert.Equal(t, tc.addedToPkg+"\n", readFile(t, added))
			}
			for file, text := range map[string]string{ofProject: tc.inProject, ofPackage: tc.inPackage} {
				assert.Equal(t, strings.Replace(text, own, renamed, 1), b.inCopy(t, file))
				assert.Equal(t, text, readFile(t, filepath.Join(b.project, file)), "the image's own file is left untouched")
			}
		})
	}
}

// dbt creates the schema of each node it selects before it renders one, so the
// macro it creates one with creates the candidate schema alone. A project that
// has a create_schema of its own keeps it: dbt loads no project with two.
func TestRun_AnEmptyRunCreatesNoOtherSchema(t *testing.T) {
	const macro = `{% macro create_schema(relation) %}{% if not relation.schema or (relation.schema | lower == "_candidate_abc" and`
	for own, added := range map[string]bool{"": true, "{% macro create_schema(relation) %}create schema x{% endmacro %}": false} {
		b := newBox(t)
		writeFiles(t, b.project, map[string]string{"models/fct_payments.sql": "select 1 as id", "macros/own.sql": own})

		code, msg, out := b.emptyRun(t, "model.finance.fct_payments", "models/fct_payments.sql")

		require.Equal(t, 0, code, out+msg)
		macros := b.inCopy(t, "macros/continuo_empty_run.sql")
		assert.Contains(t, macros, "{% macro run_hooks(")
		assert.Equal(t, added, strings.Contains(macros, macro), macros)
	}
}

// A command may change to the image's own folder before it runs dbt:
// DBT_PROJECT_DIR names the copy to it.
func TestRun_AnEmptyRunNamesTheCopyToDbt(t *testing.T) {
	b := newBox(t)
	writeFiles(t, b.project, map[string]string{"dbt/dbt_project.yml": "name: finance\n", "dbt/models/fct_payments.sql": "select 1 as id"})

	code, msg, out := b.run(t, append(b.emptyRunOptions(t, "model.finance.fct_payments", "models/fct_payments.sql"), "--project-dir=dbt"),
		runModel, "FAKE_SCRIPT=env", "DBT_TARGET_SCHEMA=_candidate_abc", "DBT_TARGET_PATH="+filepath.Join(b.copyOf(), "dbt", "target"))

	require.Equal(t, 0, code, out+msg)
	assert.Contains(t, strings.Split(out, "\n"), "DBT_PROJECT_DIR="+filepath.Join(b.copyOf(), "dbt"))
}

// A hook a merge key brings in is a hook dbt runs, so an empty list, which
// wins over the merged value, takes its place.
func TestRun_AnEmptyRunTurnsOffAHookAMergeKeyGives(t *testing.T) {
	b := newBox(t)
	writeFiles(t, b.project, map[string]string{
		"dbt_project.yml":         "x-shared: &shared\n  on-run-start: [\"create table t (id int)\"]\n<<: *shared\nname: finance\n",
		"models/fct_payments.sql": "select 1 as id",
	})

	code, msg, out := b.emptyRun(t, "model.finance.fct_payments", "models/fct_payments.sql")

	require.Equal(t, 0, code, out+msg)
	assert.True(t, strings.HasSuffix(b.inCopy(t, "dbt_project.yml"), "\non-run-start: []\n"), b.inCopy(t, "dbt_project.yml"))
}

// `dbt deps` installs a local package as an absolute symlink to its folder in
// the image, which the program never writes: the package becomes a folder of
// the copy.
func TestRun_AnEmptyRunTurnsOffTheHooksOfAPackageBehindASymlink(t *testing.T) {
	b := newBox(t)
	const hooks = "name: audit\non-run-end: \"insert into hook_trace values (1)\"\n"
	shared := filepath.Join(b.root, "image", "shared", "audit")
	writeFiles(t, shared, map[string]string{"dbt_project.yml": hooks, "macros/audit.sql": "{% macro audit() %}{% endmacro %}"})
	writeFiles(t, b.project, map[string]string{"models/fct_payments.sql": "select 1 as id"})
	require.NoError(t, os.MkdirAll(filepath.Join(b.project, "dbt_packages"), 0o750))
	require.NoError(t, os.Symlink(shared, filepath.Join(b.project, "dbt_packages", "audit")))

	code, msg, out := b.emptyRun(t, "model.finance.fct_payments", "models/fct_payments.sql")

	require.Equal(t, 0, code, out+msg)
	assert.Equal(t, "name: audit\n", b.inCopy(t, "dbt_packages/audit/dbt_project.yml"))
	assert.Equal(t, "{% macro audit() %}{% endmacro %}", b.inCopy(t, "dbt_packages/audit/macros/audit.sql"))
	assert.Equal(t, hooks, readFile(t, filepath.Join(shared, "dbt_project.yml")), "the image's own package is left untouched")
}

func TestRun_AnEmptyRunIsRefusedWhenItCannotTurnHooksOff(t *testing.T) {
	outside := t.TempDir()
	writeFiles(t, outside, map[string]string{"audit/dbt_project.yml": "name: audit\non-run-end: \"{{ audit() }}\"\n"})
	for name, tc := range map[string]struct {
		files map[string]string
		says  string
	}{
		"the project's own run_hooks": {
			map[string]string{"macros/audit/hooks.sql": "{% macro run_hooks(hooks, inside_transaction=True) %}{% endmacro %}"},
			"the project defines a macro named run_hooks (macros/audit/hooks.sql)"},
		"the project's own apply_grants": {
			map[string]string{"macros/grants.sql": "{%- macro apply_grants(relation, grant_config, should_revoke) -%}{%- endmacro -%}"},
			"the project defines a macro named apply_grants (macros/grants.sql)"},
		"macro paths written as Jinja": {
			map[string]string{"dbt_project.yml": "name: finance\nmacro-paths: [\"{{ env_var('MACROS') }}\"]\n"},
			"macro-paths names {{ env_var('MACROS') }}"},
		"a package folder written as Jinja": {
			map[string]string{"dbt_project.yml": "name: finance\npackages-install-path: \"{{ env_var('PACKAGES') }}\"\n"},
			"packages-install-path is {{ env_var('PACKAGES') }}"},
		"a hook of a package outside the image's working directory": {
			map[string]string{"dbt_project.yml": "name: finance\npackages-install-path: " + outside + "\n"},
			filepath.Join(outside, "audit", "dbt_project.yml") + " declares on-run-end"},
	} {
		t.Run(name, func(t *testing.T) {
			b := newBox(t)
			writeFiles(t, b.project, map[string]string{"models/fct_payments.sql": "select 1 as id"})
			writeFiles(t, b.project, tc.files)

			code, msg, out := b.emptyRun(t, "model.finance.fct_payments", "models/fct_payments.sql")

			assert.Contains(t, b.refusedEmptyRun(t, code, msg, out), tc.says)
		})
	}
}

const twoSnapshots = `{# {% snapshot payments_snap %}{% endsnapshot %} #}
{% snapshot other_snap %}select {{ "{% snapshot payments_snap %}" }} as a{% endsnapshot %}
{% raw %}{% snapshot payments_snap %}{% endraw %}
{%- snapshot payments_snap -%}
  {{ config(target_schema='snapshots', unique_key="id") }}
  select * from {{ ref('fct_payments') }}
{%- endsnapshot -%}
`

// The snapshot's own block changes and no other does. Its last setting puts
// its table in the candidate schema, whichever schema the project names.
func TestRun_AnEmptyRunOfASnapshotChangesItsOwnBlock(t *testing.T) {
	b := newBox(t)
	writeFiles(t, b.project, map[string]string{"snapshots/snaps.sql": twoSnapshots})

	code, msg, out := b.emptyRun(t, "snapshot.finance.payments_snap", "snapshots/snaps.sql")

	require.Equal(t, 0, code, out+msg)
	got := b.inCopy(t, "snapshots/snaps.sql")
	head, block, found := strings.Cut(got, "{%- snapshot payments_snap -%}")
	require.True(t, found, got)
	assert.Equal(t, twoSnapshots[:len(head)], head)
	assert.True(t, strings.HasPrefix(block, "{% if not execute %}\n  {{ config(target_schema='snapshots', unique_key=\"id\") }}\n"+
		"  select * from {{ ref('fct_payments') }}\n\n{{ config(target_schema=\"_candidate_abc\", target_database=target.database) }}{% else %}"), block)
	assert.True(t, strings.HasSuffix(block, `where 1 = 0" }}{%- endsnapshot -%}`+"\n"), block)
}

// A snapshot declared in YAML has no text to change: it becomes a snapshot
// block in a file of its own beside the YAML, which keeps its settings.
func TestRun_AnEmptyRunWritesAYAMLSnapshotAsABlock(t *testing.T) {
	b := newBox(t)
	writeFiles(t, b.project, map[string]string{
		"dbt_project.yml": "name: finance\nsnapshot-paths: [snaps]\n",
		"snaps/crm/snaps.yml": "snapshots:\n  - name: other_snap\n    relation: ref('a')\n  - name: payments_snap\n" +
			"    relation: source('crm', 'payments') # the CRM's table\n    config:\n      strategy: check\n      unique_key: id\n",
	})

	code, msg, out := b.emptyRun(t, "snapshot.finance.payments_snap", "snaps/crm/snaps.yml")

	require.Equal(t, 0, code, out+msg)
	assert.Equal(t, "snapshots:\n    - name: other_snap\n      relation: ref('a')\n    - name: payments_snap\n"+
		"      config:\n        strategy: check\n        unique_key: id\n", b.inCopy(t, "snaps/crm/snaps.yml"))
	block := b.inCopy(t, "snaps/crm/payments_snap.sql")
	assert.True(t, strings.HasPrefix(block, "{% snapshot payments_snap %}{% if not execute %}select * from {{ source('crm', 'payments') }}\n"+
		"{{ config(target_schema=\"_candidate_abc\", target_database=target.database) }}{% else %}"), block)
	assert.True(t, strings.HasSuffix(block, `where 1 = 0" }}{% endsnapshot %}`+"\n"), block)
}

// dbt reads a YAML file of any of its paths, and a snapshot block only in a
// snapshot path.
func TestRun_AnEmptyRunWritesAYAMLSnapshotOfAnotherPathInTheFirstSnapshotPath(t *testing.T) {
	b := newBox(t)
	writeFiles(t, b.project, map[string]string{
		"models/schema.yml": "snapshots:\n  - name: payments_snap\n    relation: ref('a')\n",
	})

	code, msg, out := b.emptyRun(t, "snapshot.finance.payments_snap", "models/schema.yml")

	require.Equal(t, 0, code, out+msg)
	assert.Contains(t, b.inCopy(t, "snapshots/payments_snap.sql"), "{% snapshot payments_snap %}")
}

// The file of a node of an installed package is read in the package's folder.
func TestRun_AnEmptyRunOfAPackagesModelChangesThePackagesFile(t *testing.T) {
	b := newBox(t)
	writeFiles(t, b.project, map[string]string{
		"dbt_packages/fivetran_x/dbt_project.yml":  "name: shared_models\n",
		"dbt_packages/fivetran_x/models/a.sql":     "select 1 as id",
		"dbt_packages/other/dbt_project.yml":       "name: other\n",
		"dbt_packages/other/macros/own_grants.sql": "{% macro apply_grants(r, c, s) %}{% endmacro %}",
		"models/a.sql": "select 2 as id",
	})

	code, msg, out := b.emptyRun(t, "model.shared_models.a", "models/a.sql")

	require.Equal(t, 0, code, out+msg)
	assert.Contains(t, b.inCopy(t, "dbt_packages/fivetran_x/models/a.sql"), "{% if not execute %}select 1 as id\n")
	assert.Equal(t, "select 2 as id", b.inCopy(t, "models/a.sql"))
}

func TestRun_AnEmptyRunIsRefusedForANodeItCannotRun(t *testing.T) {
	for name, tc := range map[string]struct{ node, file, says string }{
		"no such file":                           {"model.finance.gone", "models/gone.sql", "holds no file models/gone.sql"},
		"a file outside the project":             {"model.finance.a", "../a.sql", "../a.sql"},
		"no such package":                        {"model.gone.a", "models/a.sql", "no installed package named gone"},
		"a Python model":                         {"model.finance.a", "models/a.py", "is a dbt model written in Python"},
		"a node that is no model or snapshot":    {"test.finance.a", "models/a.sql", "test.finance.a is no model or snapshot"},
		"a snapshot its file does not hold":      {"snapshot.finance.gone", "snapshots/snaps.sql", "holds no snapshot named gone"},
		"a YAML snapshot its file does not hold": {"snapshot.finance.gone", "snapshots/snaps.yml", "holds no snapshot named gone"},
		"a package's own run_hooks": {"model.audit.a", "models/a.sql",
			"the package audit defines a macro named run_hooks (dbt_packages/audit/macros/hooks.sql)"},
	} {
		t.Run(name, func(t *testing.T) {
			b := newBox(t)
			writeFiles(t, b.project, map[string]string{
				"models/a.sql": "select 1", "models/a.py": "def model(dbt, session): ...",
				"snapshots/snaps.sql": twoSnapshots, "snapshots/snaps.yml": "snapshots:\n  - name: x\n    relation: ref('a')\n",
				"dbt_packages/audit/dbt_project.yml":  "name: audit\n",
				"dbt_packages/audit/models/a.sql":     "select 1",
				"dbt_packages/audit/macros/hooks.sql": "{% macro run_hooks(hooks) %}{% endmacro %}",
			})

			code, msg, out := b.emptyRun(t, tc.node, tc.file)

			assert.Contains(t, b.refusedEmptyRun(t, code, msg, out), tc.says)
		})
	}
}

// `--select customers` also selects every model of a folder, or of a package,
// named customers. One of those that the node reads would run before it and
// stop, and dbt would skip the node, so the selection names the node's file too.
func TestRun_AnEmptyRunSelectsOnlyTheFileOfItsNode(t *testing.T) {
	for name, tc := range map[string]struct {
		node, file    string
		command, want []string
	}{
		"--select": {"model.finance.customers", "models/customers/customers.sql",
			[]string{"dbt", "run", "--select", "customers", "--vars", "customers"},
			[]string{"run", "--select", "customers,package:finance,file:customers.sql", "--vars", "customers"}},
		"--select=": {"model.finance.customers", "models/customers/customers.sql",
			[]string{"dbt", "run", "--select=customers"}, []string{"run", "--select=customers,package:finance,file:customers.sql"}},
		"-s": {"model.finance.dim.v2", "models/dim/dim_v2.sql",
			[]string{"dbt", "run", "-s", "dim.v2"}, []string{"run", "-s", "dim.v2,package:finance,file:dim_v2.sql"}},
		"a snapshot declared in YAML": {"snapshot.finance.customers", "snapshots/customers/snapshots.yml",
			[]string{"dbt", "snapshot", "--select", "customers"}, []string{"snapshot", "--select", "customers,package:finance,file:customers.sql"}},
		"the node and what it reads": {"model.finance.customers", "models/customers/customers.sql",
			[]string{"dbt", "run", "--select", "+customers"}, []string{"run", "--select", "+customers,customers,package:finance,file:customers.sql"}},
		"several selections in one": {"model.finance.customers", "models/customers/customers.sql",
			[]string{"dbt", "run", "--select=customers tag:daily"},
			[]string{"run", "--select=customers,package:finance,file:customers.sql tag:daily,customers,package:finance,file:customers.sql"}},
		"several selections after one option": {"model.finance.customers", "models/customers/customers.sql",
			[]string{"dbt", "run", "-s", "customers", "path:models/customers", "--threads", "customers"},
			[]string{"run", "-s", "customers,package:finance,file:customers.sql", "path:models/customers,customers,package:finance,file:customers.sql", "--threads", "customers"}},
		"an exclusion": {"model.finance.customers", "models/customers/customers.sql",
			[]string{"dbt", "run", "--exclude", "tag:slow", "--select", "customers"},
			[]string{"run", "--exclude", "tag:slow", "--select", "customers,package:finance,file:customers.sql"}},
		"a team's own command": {"model.finance.customers", "models/customers/customers.sql",
			[]string{"dbt", "run-model", "customers"}, []string{"run-model", "customers"}},
		"options of the program that starts dbt": {"model.finance.customers", "models/customers/customers.sql",
			[]string{"env", "-s", "KILL", "-m", "dbt.cli.main", "run", "--select", "+customers", "-m", "x"},
			[]string{"-s", "KILL", "-m", "dbt.cli.main", "run", "--select", "+customers,customers,package:finance,file:customers.sql",
				"-m", "x,customers,package:finance,file:customers.sql"}},
		"another program's selection of the node": {"model.finance.customers", "models/customers/customers.sql",
			[]string{"env", "--select", "customers", "prod", "-s=customers", "--select=+customers"},
			[]string{"--select", "customers,package:finance,file:customers.sql", "prod", "-s=customers,package:finance,file:customers.sql", "--select=+customers"}},
		"a file name a selection cannot hold": {"model.finance.customers", "models/customers, new/customers, new.sql",
			[]string{"dbt", "run", "--select", "customers"}, []string{"run", "--select", "customers"}},
	} {
		t.Run(name, func(t *testing.T) {
			b := newBox(t)
			require.NoError(t, os.WriteFile(filepath.Join(b.bin, "env"), []byte(fakeDbt), 0o700)) //nolint:gosec // G306: the fake program must be runnable
			writeFiles(t, b.project, map[string]string{tc.file: "select 1 as id"})
			if strings.HasSuffix(tc.file, ".yml") {
				writeFiles(t, b.project, map[string]string{tc.file: "snapshots:\n  - name: customers\n    relation: ref('stg_customers')\n"})
			}

			code, msg, out := b.run(t, b.emptyRunOptions(t, tc.node, tc.file), tc.command, "DBT_TARGET_SCHEMA=_candidate_abc")

			require.Equal(t, 0, code, out+msg)
			assert.Equal(t, strings.Join(tc.want, " "), strings.TrimSpace(readFile(t, filepath.Join(b.out, "args"))))
		})
	}
}

// dbtReports is the environment of a dbt that reports results in its run
// results and exits with status.
func (b box) dbtReports(status, results string) []string {
	return []string{"FAKE_EXIT=" + status, "DBT_TARGET_PATH=" + filepath.Join(b.copyOf(), "target"),
		"FAKE_SCRIPT=" + `mkdir -p "$DBT_TARGET_PATH" && echo '{"results": [` + results + `]}' > "$DBT_TARGET_PATH/run_results.json"`}
}

// The node's own result decides an empty run: dbt may also run nodes the
// check did not ask for, since `--select customers` selects every model of a
// folder named customers too, and continuo's macro stops those.
func TestRun_AnEmptyRunEndsAsTheNodeDid(t *testing.T) {
	const built = `{"unique_id": "model.finance.fct_payments", "status": "success"}`
	const failed = `{"unique_id": "model.finance.fct_payments", "status": "error"}`
	const other = `{"unique_id": "model.finance.other", "status": "error"}`
	for name, tc := range map[string]struct {
		status, results string
		want            int
	}{
		"the node was built":                   {"0", built, 0},
		"the node was built, another stopped":  {"1", other + ", " + built, 0},
		"the node failed":                      {"1", failed, 1},
		"the node failed, and another stopped": {"1", failed + ", " + other, 1},
		"dbt failed before it reached a node":  {"2", "", 2},
		"a script hides that the node failed":  {"0", failed, 1},
		"a script hides that dbt skipped it":   {"0", `{"unique_id": "model.finance.fct_payments", "status": "skipped"}`, 1},
	} {
		t.Run(name, func(t *testing.T) {
			b := newBox(t)
			writeFiles(t, b.project, map[string]string{"models/fct_payments.sql": "select 1 as id"})

			code, msg, out := b.emptyRunWith(t, "model.finance.fct_payments", "models/fct_payments.sql", b.dbtReports(tc.status, tc.results)...)

			assert.Equal(t, tc.want, code, out+msg)
			assert.Empty(t, msg)
		})
	}
}

// A failed empty run prints, as a result block, the message dbt gives of the
// node, or why continuo-dbt refused the project: dbt's log names the node's
// error only among its other lines. A dbt that failed before it reached the
// node leaves its log to say why.
func TestRun_AFailedEmptyRunPrintsWhyAsAResultBlock(t *testing.T) {
	const node = "model.finance.fct_payments"
	for name, tc := range map[string]struct {
		status, results string
		code            int
		want            *validationresult.Result
	}{
		"the node was built": {"0", `{"unique_id": "` + node + `", "status": "success", "message": "SELECT 0"}`, 0, nil},
		"the node failed": {"1", `{"unique_id": "` + node + `", "status": "error", "message": "Database Error\\n  no column <x>"}`, 1,
			&validationresult.Result{SchemaVersion: 1, Status: "error", Message: "Database Error\n  no column <x>", Failures: 1, UniqueID: node}},
		"a script hides that the node failed": {"0", `{"unique_id": "` + node + `", "status": "error", "message": "no column <x>"}`, 1,
			&validationresult.Result{SchemaVersion: 1, Status: "error", Message: "no column <x>", Failures: 1, UniqueID: node}},
		"dbt ran no node": {"0", "", refusedExit,
			&validationresult.Result{SchemaVersion: 1, Status: "error", Message: "dbt ran without an error and did not build " + node +
				": the project's command does not select it (dbt run --select fct_payments,package:finance,file:fct_payments.sql)", Failures: 1, UniqueID: node,
				Reason: "empty_run_refused"}},
		"dbt failed before it reached a node": {"2", "", 2, nil},
	} {
		t.Run(name, func(t *testing.T) {
			b := newBox(t)
			writeFiles(t, b.project, map[string]string{"models/fct_payments.sql": "select 1 as id"})

			code, _, out := b.emptyRunWith(t, node, "models/fct_payments.sql", b.dbtReports(tc.status, tc.results)...)

			require.Equal(t, tc.code, code, out)
			_, block := validationresult.Split(out)
			if tc.want == nil {
				assert.Empty(t, block)
				return
			}
			got, err := validationresult.Parse([]byte(block))
			require.NoError(t, err, out)
			assert.Equal(t, tc.want, got)
		})
	}
}

// dbt exits with 0 when its command selects no node, which would let a
// snapshot pass on the copy of production's table.
func TestRun_AnEmptyRunInWhichDbtRanNoNodeIsRefused(t *testing.T) {
	b := newBox(t)
	writeFiles(t, b.project, map[string]string{"models/fct_payments.sql": "select 1 as id",
		"target/run_results.json": `{"results": [{"unique_id": "model.finance.fct_payments", "status": "success"}]}`})

	code, msg, out := b.emptyRunWith(t, "model.finance.fct_payments", "models/fct_payments.sql", b.dbtReports("0", "")...)

	require.Equal(t, refusedExit, code, out)
	assert.Equal(t, "empty_run_refused: dbt ran without an error and did not build model.finance.fct_payments: the project's"+
		" command does not select it (dbt run --select fct_payments,package:finance,file:fct_payments.sql)", msg)
}

// A dbt that exits with 0 and leaves no results it can read does not say whether
// it built the node, so a snapshot could pass on the copy of production's table.
func TestRun_AnEmptyRunWithNoResultsToReadIsRefusedUnlessDbtFailed(t *testing.T) {
	for name, tc := range map[string]struct {
		script, status string
		code           int
		says           string
	}{
		"dbt wrote none":              {"rm target/run_results.json", "0", refusedExit, "dbt wrote no run_results.json"},
		"dbt wrote what is no JSON":   {"echo dbt > target/run_results.json", "0", refusedExit, "invalid character"},
		"dbt failed and wrote none":   {"rm target/run_results.json", "2", 2, ""},
		"dbt failed, and wrote a mix": {"echo dbt > target/run_results.json", "2", 2, ""},
	} {
		t.Run(name, func(t *testing.T) {
			b := newBox(t)
			writeFiles(t, b.project, map[string]string{"snapshots/payments_snap.sql": "{% snapshot payments_snap %}select 1 as id{% endsnapshot %}"})

			code, msg, out := b.emptyRunWith(t, "snapshot.finance.payments_snap", "snapshots/payments_snap.sql",
				"FAKE_SCRIPT="+tc.script, "FAKE_EXIT="+tc.status)

			require.Equal(t, tc.code, code, out+msg)
			if tc.says == "" {
				assert.Empty(t, msg)
				return
			}
			assert.Contains(t, msg, "empty_run_refused: dbt ran without an error, and continuo cannot tell whether it built snapshot.finance.payments_snap: ")
			assert.Contains(t, msg, tc.says)
			assert.Contains(t, msg, "--no-write-json")
		})
	}
}

// The SQL dbt says it ran for the node tells whether it ran the copy: a script
// can name the image's own project, whose hooks run and whose rows load.
func TestRun_AnEmptyRunOfAnotherProjectThanTheCopyIsRefused(t *testing.T) {
	for name, tc := range map[string]struct {
		compiled string
		code     int
	}{
		"the copy":                          {strings.ReplaceAll(emptySQL, "\n", `\\n`), 0},
		"the copy, with a line break after": {strings.ReplaceAll(emptySQL, "\n", `\\n`) + `\\n`, 0},
		"another project":                   {"select 1 as id", refusedExit},
	} {
		t.Run(name, func(t *testing.T) {
			b := newBox(t)
			writeFiles(t, b.project, map[string]string{"models/fct_payments.sql": "select 1 as id"})

			code, msg, out := b.emptyRunWith(t, "model.finance.fct_payments", "models/fct_payments.sql",
				b.dbtReports("0", `{"unique_id": "model.finance.fct_payments", "status": "success", "compiled_code": "`+tc.compiled+`"}`)...)

			require.Equal(t, tc.code, code, out)
			if tc.code != 0 {
				assert.Contains(t, msg, "empty_run_refused: the project's command ran dbt on another project than the copy")
			}
		})
	}
}

// With no candidate schema named, dbt would build the node in production.
func TestRun_AnEmptyRunWithNoCandidateSchemaNeverStartsDbt(t *testing.T) {
	b := newBox(t)
	writeFiles(t, b.project, map[string]string{"models/a.sql": "select 1"})
	sql := filepath.Join(b.root, "empty.sql")
	require.NoError(t, os.WriteFile(sql, []byte(emptySQL), 0o600))

	code, _, out := b.run(t, []string{"--empty-run=" + sql, "--node=model.finance.a", "--node-file=models/a.sql"}, runModel,
		"DBT_TARGET_SCHEMA=")

	assert.Equal(t, failedExit, code)
	assert.Contains(t, out, "DBT_TARGET_SCHEMA")
	_, err := os.Stat(filepath.Join(b.out, "args"))
	assert.True(t, os.IsNotExist(err), "dbt never ran")
}

// The SQL is one Jinja string: nothing in it can end the string, start a
// Jinja tag or be read as a character of the source file.
func TestJinjaString_WritesEveryCharacterJinjaCouldReadAsAnotherOne(t *testing.T) {
	assert.Equal(t, `"select 1"`, jinjaString("select 1"))
	assert.Equal(t, `"a\nb\t'c'"`, jinjaString("a\nb\t'c'"))
	assert.Equal(t, `"\x7b\x7b \x22x\x22 \x25\x7d \x5cn \x23"`, jinjaString(`{{ "x" %} \n #`))
	assert.Equal(t, `"\u00e9\u20ac\U0001f600\x00"`, jinjaString("é€😀\x00"))
}
