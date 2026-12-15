package recipes

import (
	"path"
	"strings"
)

// seedLoadEngine is the engine continuo-dbt's --seed-load names: its seed load
// macro is a seed materialization for the trino adapter, and only an install
// whose warehouse engine is trino marks its seed tasks for it
// (execution-controller's config).
const seedLoadEngine = "trino"

// seedMacros are the macros continuo-dbt adds to a copy of a seed's project for
// one task: the full refresh macro for fullRefreshRelation (the seed's
// <schema>.<table>, for a load that overrides the seed's +full_refresh: false)
// and the seed load macro (seedLoad, every load of a seed on Trino).
type seedMacros struct {
	fullRefreshRelation string
	seedLoad            bool
}

// withSeedMacros makes p's main container, the team container of a seed's
// load, run continuo-dbt, which the setup step copies from continuo's image
// (withContinuoDbt), as its one plain command around the team's own seed
// command (see seedMacrosCommand), in its workdir scratch folder: with the
// full refresh macro dbt creates the seed's table again (on Postgres it drops
// it), and with the seed load macro the load replaces the table in one
// commit, never dropping it. continuo-dbt writes a refusal to the container's
// termination message, at Kubernetes' default path (/dev/termination-log),
// where the worker's exit record reads it. projectDir is the relative
// --project-dir command names, empty when it names none; partialParsePath is
// the project's resolved partial_parse.msgpack path, whose directory is the
// project's target directory, where dbt writes run_results.json.
func withSeedMacros(p *pod, command []string, projectDir string, macros seedMacros, partialParsePath string) {
	c := &p.main
	c.Command = seedMacrosCommand(overlayWorkDir, command, projectDir, macros)
	setEnv(c, "DBT_TARGET_PATH", targetPath(overlayWorkDir, partialParsePath))
	p.scratch = append(p.scratch, workdirScratch(c.Name))
	c.Mounts = append(c.Mounts, workdirMount(c.Name))
	withContinuoDbt(p, c.Name)
}

// seedMacrosCommand is the team container's command of a seed's load that
// continuo-dbt adds macros to, with work as the workdir. Each option is
// written --option=value, so a value that starts with "-" stays a value.
// continuo-dbt copies the project directory (the image's working directory) to
// the same absolute path under work, adds the macros to the project dbt loads
// (projectDir, the relative --project-dir command names, or the copy itself),
// runs command in the copy and checks dbt's run results: the seed load macro's
// mark on every seed it loaded, and CREATE for the seed of a full refresh.
func seedMacrosCommand(work string, command []string, projectDir string, macros seedMacros) []string {
	argv := []string{continuoDbtPath, "--workdir=" + work}
	if macros.fullRefreshRelation != "" {
		argv = append(argv, "--full-refresh="+strings.ToLower(macros.fullRefreshRelation))
	}
	if macros.seedLoad {
		argv = append(argv, "--seed-load="+seedLoadEngine)
	}
	if projectDir != "" {
		argv = append(argv, "--project-dir="+projectDir)
	}
	return append(append(argv, "--"), command...)
}

// emptySeedCommand is the team container's command of a release check's seed
// build, with work as the workdir: continuo-dbt copies the project directory
// to the same absolute path under work, lays a fix's overlay over the copy
// when overlay is true (as overlayCommand does), adds the empty seed load of
// engine to the project dbt loads (projectDir, the relative --project-dir
// command names, or the copy itself) and runs command there with
// CONTINUO_SEED_LOAD_ROWS=none, so the seed's candidate table is created with
// its types and no row.
func emptySeedCommand(work string, command []string, projectDir, engine string, overlay bool) []string {
	argv := []string{continuoDbtPath, "--workdir=" + work}
	if overlay {
		argv = append(argv, "--overlay="+overlayDir, "--delete-list="+overlayDeleteList)
	}
	argv = append(argv, "--empty-seed="+engine)
	if projectDir != "" {
		argv = append(argv, "--project-dir="+projectDir)
	}
	return append(append(argv, "--"), command...)
}

// overlayCommand is the team container's command of a compile that lays a
// fix's overlay over the project, with work as the workdir:
// continuo-dbt copies the project directory to the same absolute path under
// work, lays the files the overlay initContainer laid out in overlayDir over
// the copy, removes from the copy each path overlayDeleteList names (when the
// overlay initContainer wrote it), and runs command in the copy.
func overlayCommand(work string, command []string) []string {
	argv := []string{continuoDbtPath, "--workdir=" + work, "--overlay=" + overlayDir, "--delete-list=" + overlayDeleteList, "--"}
	return append(argv, command...)
}

// targetPath is dbt's target directory in the copy under work of the project
// whose resolved partial_parse.msgpack path is partialParsePath: the copy holds
// the staged parse cache there, and dbt writes its run results there whatever
// the image sets, since a seed command that names its own --target-path or
// --no-write-json is refused before any recipe is written
// (seedCommandProjectDir).
func targetPath(work, partialParsePath string) string {
	return work + path.Dir(partialParsePath)
}
