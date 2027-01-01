// Command continuo-dbt runs one dbt command of a team's dbt image, in the
// image's own project or in a copy of it. It is a static program in continuo's
// own image, never in the team's: the mask-setup init container of that image
// runs `/mask install /continuo-bin`, which copies mask (cmd/mask) and the
// program into the pod's shared continuo-bin folder, and the team container
// runs it from there, under mask, as its one plain command, never through a
// shell:
//
//	continuo-dbt [--workdir=DIR [--overlay=DIR [--delete-list=FILE]]
//	             [--full-refresh=RELATION] [--seed-load=trino] [--empty-seed=ENGINE]
//	             [--empty-run=FILE --node=UNIQUE_ID --node-file=FILE]
//	             [--project-dir=DIR]] [--manifest=FILE --compiled-code=FILE]
//	             -- COMMAND [ARG...]
//
// execution-controller writes each option as --option=value, so a value that
// starts with "-" stays a value; --option value is read too, and an option
// given twice keeps its last value. Without --workdir, COMMAND runs in the
// directory the program starts in, the image's own project, and nothing is
// copied; the steps that write into the project (--overlay, --full-refresh,
// --seed-load, --empty-seed, --empty-run) need --workdir. It takes these steps, each only when the one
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
//	empty run     --empty-run, which only a release check's build of a dbt
//	              model or snapshot gets, has dbt run the node with the SQL of
//	              FILE, a select that returns no row, in the candidate schema
//	              DBT_TARGET_SCHEMA names. --node is the node's dbt unique_id
//	              and --node-file its file in the folder of its package. The
//	              node's own text stays for dbt's parsing alone, so its
//	              settings and what it reads stay, and nothing in it runs a
//	              query (empty_run.go). A snapshot declared in YAML becomes a
//	              snapshot block of its own. No hook and no grant runs:
//	              on-run-start and on-run-end leave the dbt_project.yml of the
//	              project and of each installed package, and a run_hooks and an
//	              apply_grants macro that do nothing join the project. It stops
//	              when the project, or the node's package, defines either macro
//	              itself. dbt stops before it builds the node when the project
//	              puts it in another schema, and before it builds any other
//	              node COMMAND selects whose materialization calls run_hooks,
//	              as dbt's own do. A generate_database_name macro puts the node
//	              in the database of the project's profile. Each part of a
//	              selection COMMAND gives dbt must also match the node's name,
//	              package and file, since dbt renders the text of every node it
//	              selects, and selects by a name each node of a folder of that
//	              name too. A selection inside a script stays as it is.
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
//	              --empty-run ends as the node's own result says: it succeeds
//	              when dbt built the node, whatever became of another one, and
//	              refuses when dbt succeeded and ran no node named UNIQUE_ID or
//	              left no results to read, or ran other SQL than FILE's for it.
//	              When it refuses, or dbt says why the node failed, it prints
//	              that message as a result block (pkg/validationresult), which
//	              execution-controller reports as the node's failure. When dbt
//	              refused an enforced dbt contract for the size of a number,
//	              which only dbt-duckdb does, a sentence for each such column
//	              stands in front of dbt's message and says what to change.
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
// Every message it writes to the termination message is masked first, as mask
// masks a line of output, since the termination message leaves the pod without
// passing through mask. Each value of the Secrets under /continuo/secrets (none
// when the folder is absent), read when the program starts and again when it
// writes, each pod token its file has held since the program started (none when
// the file is absent then), the encoded forms of both (cmd/internal/masking),
// and each match of CONTINUO_MASK_PATTERNS become [MASKED]. When it cannot read
// one of them, as it starts or as it writes, the whole message after the reason
// is written as [MASKED].
package main

import (
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/carolsimone/continuo/execution-controller/cmd/internal/child"
	"github.com/carolsimone/continuo/execution-controller/cmd/internal/masking"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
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

// secretsRoot is where the worker mounts each role's Secret
// (recipe.SecretsRoot), which the program reads to mask its termination
// message.
var secretsRoot = recipe.SecretsRoot

// podTokenFile holds the pod token in the main container of a task's Job
// (recipe.PodTokenFile). Tests set another.
var podTokenFile = recipe.PodTokenFile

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
	relay := child.RelaySignals(syscall.SIGTERM, syscall.SIGINT)
	start := readStartSecrets()
	opts, err := parseArgs(argv)
	if err != nil {
		writeTerminationMessage(start, "", err.Error())
		logger.Error("continuo-dbt stopped", "error", err)
		return usageExit
	}
	status, err := runSteps(opts, relay)
	err = asRefusal(err, opts)
	var refused refusal
	var failed nodeFailure
	switch {
	case errors.As(err, &failed):
		printFailure(opts.node, "", failed.message)
		return failed.status
	case errors.As(err, &refused):
		if opts.emptyRun != "" {
			printFailure(opts.node, refused.reason, refused.message)
		}
		writeTerminationMessage(start, refused.reason, refused.message)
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
func runSteps(opts options, relay *child.Relay) (int, error) {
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
	if opts.changesWhatDbtLoads() {
		// dbt loads the project --project-dir names, else the one the image's
		// DBT_PROJECT_DIR names, which then points at its place in the copy.
		declared := ""
		if opts.projectDir == "" {
			declared = os.Getenv("DBT_PROJECT_DIR")
		}
		if project, err = projectDBTLoads(cwd, projectCopy, opts.projectDir, declared); err != nil {
			return 0, err
		}
		// A command that changes to the image's own folder would load the
		// project there, hooks and all; the variable names the copy to it.
		if declared != "" || opts.emptyRun != "" {
			env = withEnv(env, "DBT_PROJECT_DIR", project)
		}
	}
	command := opts.command
	var node emptyRun
	switch {
	case opts.emptyRun != "":
		if node, err = readEmptyRun(opts); err != nil {
			return 0, err
		}
		if command, err = node.prepare(project, projectCopy, command); err != nil {
			return 0, err
		}
		env = withEnv(env, "DBT_WRITE_JSON", "true")
	case opts.changesWhatDbtLoads():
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
	status := runCommand(relay, command, projectCopy, env)
	if opts.emptyRun != "" {
		if status, err = node.ended(project, command, status); err != nil {
			return 0, err
		}
	}
	if status != 0 {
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

// startSecrets is the list of what a message is masked with, from the moment
// the program started, or the error that kept the program from making it. dbt
// reads a Secret from its environment, which keeps the value the container
// started with when Kubernetes later updates the mounted Secret, and it can
// hold a pod token Kubernetes has replaced since. So the list keeps the values
// read at the start and every token the file holds while dbt runs.
type startSecrets struct {
	list *masking.List
	err  error
}

// readStartSecrets reads the Secrets, the pod token and the extra patterns of
// CONTINUO_MASK_PATTERNS as the program starts, and follows the token.
func readStartSecrets() startSecrets {
	values, err := secretValues()
	if err != nil {
		return startSecrets{err: err}
	}
	_, patterns, err := recipe.ParseMaskPatterns(os.Getenv(recipe.MaskPatternsEnv))
	if err != nil {
		return startSecrets{err: fmt.Errorf("%s cannot be read: %w", recipe.MaskPatternsEnv, err)}
	}
	list, err := masking.NewList(values, patterns, podTokenFile)
	if err != nil {
		return startSecrets{err: err}
	}
	go list.Follow()
	return startSecrets{list: list}
}

// writeTerminationMessage writes "<reason>: <message>", or message alone when
// reason is empty, to the container's termination message, which
// execution-controller reads back. message is masked first, as mask masks a
// line of output: it can quote what dbt printed, and the termination message
// leaves the pod without passing through mask. When the Secrets, the pod token
// or the extra patterns cannot be read, the whole message is written as
// [MASKED].
func writeTerminationMessage(start startSecrets, reason pkgmodel.FailureReason, message string) {
	m, err := terminationMasker(start)
	if err != nil {
		logger.Error("cannot mask the termination message, so it is written as "+masking.Replacement, "error", err)
		message = masking.Replacement
	} else {
		message = m.Mask(message)
	}
	if reason != "" {
		message = refusal{reason, message}.Error()
	}
	path := os.Getenv("CONTINUO_DBT_TERMINATION_LOG")
	if path == "" {
		path = "/dev/termination-log"
	}
	if err := os.WriteFile(path, []byte(message), 0o644); err != nil { //nolint:gosec // G306: Kubernetes reads the termination message as another user
		logger.Error("cannot write the termination message", "error", err)
	}
}

// terminationMasker is the masker of start's list, with the values of the
// Secrets as they are now added.
func terminationMasker(start startSecrets) (*masking.Masker, error) {
	if start.err != nil {
		return nil, start.err
	}
	values, err := secretValues()
	if err != nil {
		return nil, err
	}
	start.list.Add(values...)
	return start.list.Refresh()
}

// secretValues are the values of every Secret mounted under secretsRoot. With
// no Secrets folder there is none: a container with no secret role gets no
// such folder.
func secretValues() ([]string, error) {
	if _, err := os.Stat(secretsRoot); errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	} else if err != nil {
		return nil, fmt.Errorf("cannot read the secrets under %s: %w", secretsRoot, err)
	}
	return masking.ReadSecretValues(secretsRoot)
}
