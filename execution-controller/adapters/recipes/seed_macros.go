package recipes

import (
	"path"
	"slices"
	"strings"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/pkg/warehouse"
)

// seedLoadEngine is the engine continuo-dbt's --seed-load names: its seed load
// macro is a seed materialization for the trino adapter, and only an install
// whose warehouse engine is trino marks its seed tasks for it
// (execution-controller's config).
const seedLoadEngine = "trino"

// seedMacros is what continuo-dbt adds to a copy of a seed's project before it
// runs the seed's command: the full refresh macro for fullRefreshRelation (the
// seed's <schema>.<table>, for a load that overrides the seed's
// +full_refresh: false), the seed load macro (seedLoad, every load of a seed
// on Trino), the empty seed load of emptySeedEngine (a release check's seed
// build), and a fix's overlay, laid over the copy first (overlay).
type seedMacros struct {
	fullRefreshRelation string
	seedLoad            bool
	emptySeedEngine     string
	overlay             bool
}

// readsRunResults reports whether continuo-dbt reads dbt's run results after
// the seed's command: the full refresh macro's CREATE and the seed load
// macro's mark, which the empty seed load on an engine whose loads run the
// seed load macro (Trino) carries too. The empty seed load of any other
// engine is a load_csv_rows macro whose run results nothing reads. An engine
// pkg/warehouse does not support counts as reading them, so its command is
// held to the stricter rules.
func (m seedMacros) readsRunResults() bool {
	if m.fullRefreshRelation != "" || m.seedLoad {
		return true
	}
	if m.emptySeedEngine == "" {
		return false
	}
	byMacro, err := warehouse.SeedLoadMacro(m.emptySeedEngine)
	return err != nil || byMacro
}

// withSeedMacros makes p's main container, the team container of a seed's
// load or of a release check's seed build, run continuo-dbt, which the setup
// step copies from continuo's image (withMask), as its one plain
// command around the team's own seed command (see seedMacrosCommand), in its
// workdir scratch folder: with the full refresh macro dbt creates the seed's
// table again (on Postgres it drops it), with the seed load macro the load
// replaces the table in one commit, never dropping it, and with the empty
// seed load dbt creates the seed's table with its types and no row.
// continuo-dbt writes a refusal to the container's termination message, at
// Kubernetes' default path (/dev/termination-log), where the worker's exit
// record reads it. projectDir is the relative --project-dir command names,
// empty when it names none; partialParsePath is the project's resolved
// partial_parse.msgpack path, whose directory is the project's target
// directory, where dbt writes run_results.json.
func withSeedMacros(p *pod, command []string, projectDir string, macros seedMacros, partialParsePath string) {
	inProjectCopy(p, &p.main, seedMacrosCommand(overlayWorkDir, command, projectDir, macros), partialParsePath)
}

// inProjectCopy makes c, a container of p that runs the project's own dbt, run
// argv, a continuo-dbt command whose --workdir is overlayWorkDir, in a workdir
// scratch folder of its own, with dbt's target folder in continuo-dbt's copy
// of the project (targetPath).
func inProjectCopy(p *pod, c *recipe.Container, argv []string, partialParsePath string) {
	c.Command = argv
	setEnv(c, "DBT_TARGET_PATH", targetPath(overlayWorkDir, partialParsePath))
	p.scratch = append(p.scratch, workdirScratch(c.Name))
	c.Mounts = append(c.Mounts, workdirMount(c.Name))
}

// seedMacrosCommand is the team container's command of a seed's load or seed
// build that continuo-dbt adds macros to, with work as the workdir. Each
// option is written --option=value, so a value that starts with "-" stays a
// value. continuo-dbt copies the project directory (the image's working
// directory) to the same absolute path under work, lays a fix's overlay over
// the copy and removes the paths its delete list names (macros.overlay, as
// overlayOptions does), adds the macros to the project dbt loads (projectDir,
// the relative --project-dir command names, or the copy itself) and runs
// command in the copy. With the empty seed load it runs command with
// CONTINUO_SEED_LOAD_ROWS=none. It then checks dbt's run results when
// macros.readsRunResults: the seed load macro's mark on every seed it loaded,
// and CREATE for the seed of a full refresh.
func seedMacrosCommand(work string, command []string, projectDir string, macros seedMacros) []string {
	argv := []string{continuoDbtPath, "--workdir=" + work}
	if macros.overlay {
		argv = append(argv, "--overlay="+overlayDir, "--delete-list="+overlayDeleteList)
	}
	if macros.fullRefreshRelation != "" {
		argv = append(argv, "--full-refresh="+strings.ToLower(macros.fullRefreshRelation))
	}
	if macros.seedLoad {
		argv = append(argv, "--seed-load="+seedLoadEngine)
	}
	if macros.emptySeedEngine != "" {
		argv = append(argv, "--empty-seed="+macros.emptySeedEngine)
	}
	if projectDir != "" {
		argv = append(argv, "--project-dir="+projectDir)
	}
	return append(append(argv, "--"), command...)
}

// overlayOptions are continuo-dbt's options that lay a fix's overlay over the
// project, with work as the workdir: continuo-dbt copies the project directory
// to the same absolute path under work, lays the files the overlay
// initContainer laid out in overlayDir over the copy, removes from the copy
// each path overlayDeleteList names (when the overlay initContainer wrote it),
// and runs the command in the copy.
func overlayOptions(work string) []string {
	return []string{"--workdir=" + work, "--overlay=" + overlayDir, "--delete-list=" + overlayDeleteList}
}

// continuoDbtCommand is command run through continuo-dbt with options, each
// written --option=value.
func continuoDbtCommand(options, command []string) []string {
	return slices.Concat([]string{continuoDbtPath}, options, []string{"--"}, command)
}

// targetPath is dbt's target directory in the copy under work of the project
// whose resolved partial_parse.msgpack path is partialParsePath: the copy
// holds the staged parse cache there, and dbt writes its run results there
// whatever the image sets, since a seed command that names its own
// --target-path stops execution-controller at start-up (commandcfg), and
// copiedProjectDir refuses one wherever continuo-dbt reads the run
// results.
func targetPath(work, partialParsePath string) string {
	return work + path.Dir(partialParsePath)
}
