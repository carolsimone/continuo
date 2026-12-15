// Command continuo-dbt runs one dbt command of a team's dbt image, in the
// image's own project or in a copy of it. It is a static program in continuo's
// own image, never in the team's: a setup init container of that image runs
// `continuo-dbt install /continuo-bin/continuo-dbt`, which copies the program
// into the pod's shared continuo-bin folder, and the team container runs it
// from there as its one plain command, never through a shell:
//
//	continuo-dbt [--workdir=DIR [--overlay=DIR [--delete-list=FILE]]
//	             [--full-refresh=RELATION] [--seed-load=trino] [--empty-seed=ENGINE]
//	             [--project-dir=DIR]] [--manifest=FILE --compiled-code=FILE]
//	             -- COMMAND [ARG...]
//
// execution-controller writes each option as --option=value, so a value that
// starts with "-" stays a value; --option value is read too, and an option
// given twice keeps its last value. Without --workdir, COMMAND runs in the
// directory the program starts in, the image's own project, and nothing is
// copied; the steps that write into the project (--overlay, --full-refresh,
// --seed-load) need --workdir. It takes these steps, each only when the one
// before it succeeded:
//
//	copy          --workdir copies the project directory, the directory it
//	              starts in, to the same absolute path under the workdir, so
//	              the user the container runs as owns every file of the copy,
//	              whoever owns the image's files.
//	overlay       --overlay lays the files of DIR (a fix's overlay) over the
//	              copy: a file the copy holds keeps its mode, a directory the
//	              overlay holds gives the copy's its mode, and a file where the
//	              copy holds a directory stops the program; --delete-list
//	              removes from the copy each project-relative path FILE lists,
//	              one per line, when FILE exists. A listed path the copy does
//	              not hold is skipped.
//	full refresh  --full-refresh adds continuo's full refresh macro to the
//	              project dbt loads (--project-dir, relative to the copy, or the
//	              copy itself) for the seed whose <schema>.<table> RELATION
//	              names: it stops when the project already defines a macro named
//	              should_full_refresh, writes the macro into the project's first
//	              macro path, and removes the run results a previous dbt command
//	              left. COMMAND gets the relation in
//	              CONTINUO_FULL_REFRESH_RELATION, which the macro reads, and
//	              DBT_WRITE_JSON=true.
//	seed load     --seed-load adds continuo's seed load macro, a seed
//	              materialization for Trino that replaces the seed's table in
//	              one commit and never drops it, the same way.
//	empty seed    --empty-seed, which only a release check's seed build gets,
//	              makes the seed command load no row: on Trino it adds the seed
//	              load macro, on Postgres and DuckDB the engine's
//	              load_csv_rows macro, which inserts none (it stops when the
//	              project already defines that macro), and COMMAND gets
//	              CONTINUO_SEED_LOAD_ROWS=none, which both read. Every other
//	              run removes CONTINUO_SEED_LOAD_ROWS from COMMAND's
//	              environment.
//	command       runs COMMAND in the copy, with PWD naming the copy, or,
//	              without --workdir, where the program starts, passing SIGTERM
//	              and SIGINT on to it. A COMMAND named without a folder is found
//	              in PATH as the directory it runs in sees it: a relative folder
//	              of PATH is read from there.
//	check         --full-refresh then reads dbt's run_results.json (in
//	              DBT_TARGET_PATH, else the project's target directory) and
//	              requires the seed's result to report CREATE: dbt dropped and
//	              created the table rather than inserting into it; the seed
//	              load macro requires its mark on every seed dbt loaded.
//	archive       --compiled-code removes an archive an earlier run left at FILE
//	              before any other step, so a failed run leaves none (a FILE
//	              that is no regular file is refused), and once COMMAND
//	              succeeded writes the compiled code of every node of the
//	              manifest --manifest names (the one dbt wrote) into one tar
//	              archive, FILE: one member per node with compiled code, named
//	              <unique_id>.sql, or <unique_id>.py for a Python model, holding
//	              the text dbt writes to the node's file under its target path's
//	              compiled/ folder; a node without compiled code, such as a seed,
//	              has no member. The members are sorted by name and carry no
//	              time, owner or mode of the pod, so the same manifest gives the
//	              same bytes, and the archive is readable by every user. It is
//	              written beside FILE and moved there once whole. A relative FILE
//	              is read from the directory the program starts in.
//
// Exit status: 0 when every step succeeded; COMMAND's own status when it failed
// (128 plus the signal's number when a signal ended it, 127 when it cannot be
// started); 3 when a macros step or a check refused, or when the archive cannot
// be written (an earlier one at FILE cannot be removed, the manifest cannot be
// read, names a node whose unique_id cannot name a file, or the archive cannot
// be written: compiled_code_unwritten), with
// "<failure_reason>: <message>" written to the container's termination message
// (CONTINUO_DBT_TERMINATION_LOG, default /dev/termination-log); 2 when it does
// not understand its arguments, with that said on the termination message; 1
// when another step failed. The reasons are values of continuo's
// failure_reason vocabulary, which execution-controller reads back.
//
// `continuo-dbt install PATH` copies the program to PATH, readable and runnable
// by every user, and exits 0, or 2 when it is not given exactly one path, or 1
// when the copy fails.
package main

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
)

const (
	failedExit     = 1
	usageExit      = 2
	refusedExit    = 3
	notStartedExit = 127
)

// The failure_reason values the full refresh step and its check name on the
// termination message.
const (
	macroConflict = pkgmodel.FailureReasonSeedFullRefreshMacroConflict
	keptTable     = pkgmodel.FailureReasonSeedFullRefreshKeptTable
)

// refusal is a step that refused, for reason.
type refusal struct {
	reason  pkgmodel.FailureReason
	message string
}

func (r refusal) Error() string { return string(r.reason) + ": " + r.message }

// usageError is arguments the program does not understand.
type usageError struct{ detail string }

func (u usageError) Error() string {
	return "continuo-dbt does not understand its arguments (" + u.detail + ")"
}

var logger = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{
	ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
		if a.Key == slog.TimeKey {
			return slog.Attr{}
		}
		return a
	},
})).With("program", "continuo-dbt")

func main() {
	os.Exit(run(os.Args[1:]))
}

// run is the program on argv, without the program's own name, and returns its
// exit status.
func run(argv []string) int {
	if len(argv) > 0 && argv[0] == "install" {
		return install(argv[1:])
	}
	relay := relaySignals()
	opts, err := parseArgs(argv)
	if err != nil {
		writeTerminationMessage(err.Error())
		logger.Error("continuo-dbt stopped", "error", err)
		return usageExit
	}
	status, err := runSteps(opts, relay)
	err = asSeedLoadRefusal(err, opts.seedLoad != "" || opts.fullRefresh != "" || opts.emptySeed != "")
	var refused refusal
	switch {
	case errors.As(err, &refused):
		writeTerminationMessage(refused.Error())
		logger.Error("continuo-dbt stopped", "error", refused)
		return refusedExit
	case err != nil:
		logger.Error("continuo-dbt stopped", "error", err)
		return failedExit
	}
	return status
}

// runSteps takes the program's steps for opts, running the command through
// relay, and returns the command's exit status, or the error of the step that
// stopped it.
func runSteps(opts options, relay *signalRelay) (int, error) {
	if opts.compiledCode != "" {
		if err := removeEarlierArchive(opts.compiledCode); err != nil {
			return 0, err
		}
	}
	if opts.workdirSet && !filepath.IsAbs(opts.workdir) {
		return 0, fmt.Errorf("the workdir %s is not an absolute path", opts.workdir)
	}
	cwd, err := os.Getwd()
	if err != nil {
		return 0, fmt.Errorf("cannot read the working directory: %w", err)
	}
	projectCopy, env := cwd, withoutEnv(os.Environ(), seedLoadRowsVar)
	if opts.workdirSet {
		if projectCopy, err = copiedProject(cwd, opts); err != nil {
			return 0, err
		}
		// PWD names the copy, as a shell's cd would set it, for a command that
		// finds its project through PWD.
		env = withEnv(env, "PWD", projectCopy)
	}
	project, relation := projectCopy, strings.ToLower(opts.fullRefresh)
	// An empty seed load on Trino is the seed load macro's no-rows mode; on
	// any other engine it is the empty seed load's load_csv_rows macro.
	emptySeed := opts.emptySeed != ""
	emptyByMacro, _ := emptySeedByMacro(opts.emptySeed)
	seedLoad := opts.seedLoad != "" || (emptySeed && emptyByMacro)
	loadCsvRowsEngine := ""
	if emptySeed && !emptyByMacro {
		loadCsvRowsEngine = opts.emptySeed
	}
	if relation != "" || seedLoad || loadCsvRowsEngine != "" {
		// dbt loads the project --project-dir names, else the one the image's
		// DBT_PROJECT_DIR names, which then points at its place in the copy.
		declared := ""
		if opts.projectDir == "" {
			declared = os.Getenv("DBT_PROJECT_DIR")
		}
		if project, err = projectDBTLoads(cwd, projectCopy, opts.projectDir, declared); err != nil {
			return 0, err
		}
		if declared != "" {
			env = withEnv(env, "DBT_PROJECT_DIR", project)
		}
		if err := addMacros(project, projectCopy, macroSet{fullRefresh: relation != "", seedLoad: seedLoad, loadCsvRowsEngine: loadCsvRowsEngine}); err != nil {
			return 0, err
		}
		env = withEnv(env, "DBT_WRITE_JSON", "true")
	}
	if emptySeed {
		env = withEnv(env, seedLoadRowsVar, "none")
	}
	if relation != "" {
		env = withEnv(env, "CONTINUO_FULL_REFRESH_RELATION", relation)
	}
	if status := relay.run(opts.command, projectCopy, env); status != 0 {
		if seedLoad {
			if err := explainFailedSeedLoad(project); err != nil {
				return 0, err
			}
		}
		return status, nil
	}
	if seedLoad {
		if err := checkSeedLoadMacroUsed(project); err != nil {
			return 0, err
		}
	}
	if relation != "" {
		if err := checkTableCreated(project, relation); err != nil {
			return 0, err
		}
	}
	if opts.compiledCode != "" {
		if err := writeCompiledCode(opts.manifest, opts.compiledCode); err != nil {
			return 0, err
		}
	}
	return 0, nil
}

// copiedProject copies the project directory cwd under opts' workdir, lays
// its overlay over the copy and removes the paths its delete list names, and
// returns the copy.
func copiedProject(cwd string, opts options) (string, error) {
	if err := checkWorkdir(cwd, opts.workdir); err != nil {
		return "", err
	}
	projectCopy, err := copyProject(cwd, opts.workdir)
	if err != nil {
		return "", err
	}
	if opts.overlay == "" {
		return projectCopy, nil
	}
	if err := layOverlay(opts.overlay, projectCopy); err != nil {
		return "", err
	}
	if opts.deleteList != "" {
		if err := removeListedPaths(opts.deleteList, projectCopy); err != nil {
			return "", err
		}
	}
	return projectCopy, nil
}

// writeTerminationMessage writes message to the container's termination
// message, which execution-controller reads back.
func writeTerminationMessage(message string) {
	path := os.Getenv("CONTINUO_DBT_TERMINATION_LOG")
	if path == "" {
		path = "/dev/termination-log"
	}
	if err := os.WriteFile(path, []byte(message), 0o644); err != nil { //nolint:gosec // G306: Kubernetes reads the termination message as another user
		logger.Error("cannot write the termination message", "error", err)
	}
}

// install copies the running program to the one path args names, readable and
// runnable by every user.
func install(args []string) int {
	if len(args) != 1 {
		logger.Error("continuo-dbt install takes one path", "args", args)
		return usageExit
	}
	if err := installTo(args[0]); err != nil {
		logger.Error("cannot install continuo-dbt", "path", args[0], "error", err)
		return failedExit
	}
	return 0
}

func installTo(dest string) error {
	self, err := os.Executable()
	if err != nil {
		return err
	}
	src, err := os.Open(self) //nolint:gosec // G304: the running program itself
	if err != nil {
		return err
	}
	defer func() { _ = src.Close() }()
	tmp := dest + ".partial"
	out, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o755) //nolint:gosec // G302,G304: the program must be runnable by the team container's user
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, src); err != nil {
		_ = out.Close()
		return err
	}
	if err := out.Close(); err != nil {
		return err
	}
	// The umask may have taken bits away: the team container runs as another user.
	if err := os.Chmod(tmp, 0o755); err != nil { //nolint:gosec // G302: the program must be runnable by the team container's user
		return err
	}
	return os.Rename(tmp, dest) //nolint:gosec // G703: dest is the path execution-controller's setup container names
}
