package main

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// runAsProgram makes the test binary continuo-dbt itself when the tests start
// it with this variable set, so they run the program as a pod does.
const runAsProgram = "CONTINUO_DBT_TEST_RUN_AS_PROGRAM"

// secretsRootForTest names, for the program the tests start, the folder it
// reads the Secrets from in place of the pod's.
const secretsRootForTest = "CONTINUO_DBT_TEST_SECRETS_ROOT" //nolint:gosec // G101: the name of a variable that names a folder, no credential

// podTokenForTest names, for the program the tests start, the file it reads the
// pod token from in place of the pod's.
const podTokenForTest = "CONTINUO_DBT_TEST_POD_TOKEN_FILE" //nolint:gosec // G101: the name of a variable that names a file, no credential

func TestMain(m *testing.M) {
	if os.Getenv(runAsProgram) == "1" {
		if root := os.Getenv(secretsRootForTest); root != "" {
			secretsRoot = root
		}
		if file := os.Getenv(podTokenForTest); file != "" {
			podTokenFile = file
		}
		os.Exit(run(os.Args[1:]))
	}
	os.Exit(m.Run())
}

// fakeDbt records the directory it runs in, its arguments and the variables
// continuo-dbt gives it, leaves the run results a test put in its output folder,
// then runs FAKE_SCRIPT and exits FAKE_EXIT, or becomes FAKE_EXEC.
const fakeDbt = `#!/bin/sh
pwd > "$FAKE_OUT/cwd"
echo "${CONTINUO_FULL_REFRESH_RELATION-unset}" > "$FAKE_OUT/relation"
echo "${DBT_WRITE_JSON-unset}" > "$FAKE_OUT/write_json"
echo "${CONTINUO_SEED_LOAD_ROWS-unset}" > "$FAKE_OUT/seed_rows"
echo "$*" > "$FAKE_OUT/args"
[ ! -f "$FAKE_OUT/results" ] || { mkdir -p "${DBT_TARGET_PATH:-target}" && cp "$FAKE_OUT/results" "${DBT_TARGET_PATH:-target}/run_results.json"; }
[ -z "$FAKE_EXEC" ] || exec sh -c "$FAKE_EXEC"
[ -z "$FAKE_SCRIPT" ] || sh -c "$FAKE_SCRIPT"
exit "${FAKE_EXIT:-0}"
`

// box is an image's project, a workdir, and a fake command named dbt on PATH.
type box struct {
	root, project, work, bin, out, termination string
}

func newBox(t *testing.T) box {
	t.Helper()
	root := t.TempDir()
	b := box{root: root, project: filepath.Join(root, "image", "project"), work: filepath.Join(root, "work"),
		bin: filepath.Join(root, "bin"), out: filepath.Join(root, "out"), termination: filepath.Join(root, "termination-log")}
	writeFiles(t, b.project, map[string]string{"dbt_project.yml": "name: finance\nprofile: default\n"})
	// The program copies the directory it starts in, as the system names it
	// (macOS names /tmp /private/tmp).
	resolved, err := filepath.EvalSymlinks(b.project)
	require.NoError(t, err)
	b.project = resolved
	require.NoError(t, os.MkdirAll(b.bin, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(b.bin, "dbt"), []byte(fakeDbt), 0o700)) //nolint:gosec // G306: the fake dbt must be runnable
	require.NoError(t, os.MkdirAll(b.out, 0o750))
	return b
}

func (b box) copyOf() string { return filepath.Join(b.work, b.project) }

// start starts continuo-dbt in the image's project with --workdir, options,
// -- and command.
func (b box) start(t *testing.T, options []string, command []string, env ...string) *exec.Cmd {
	t.Helper()
	return b.startWith(t, append([]string{"--workdir=" + b.work}, options...), command, env...)
}

// startWith starts continuo-dbt in the image's project with exactly options,
// -- and command.
func (b box) startWith(t *testing.T, options []string, command []string, env ...string) *exec.Cmd {
	t.Helper()
	self, err := os.Executable()
	require.NoError(t, err)
	cmd := exec.Command(self, slices.Concat(options, []string{"--"}, command)...) //nolint:gosec // G204: the test binary, run as the program under test
	cmd.Dir = b.project
	cmd.Env = append(os.Environ(), runAsProgram+"=1", "PATH="+b.bin+string(os.PathListSeparator)+os.Getenv("PATH"),
		"FAKE_OUT="+b.out, "CONTINUO_DBT_TERMINATION_LOG="+b.termination, "DBT_TARGET_PATH=")
	cmd.Env = append(cmd.Env, env...)
	return cmd
}

// finish waits for cmd to end: its exit status, termination message and output.
func (b box) finish(t *testing.T, cmd *exec.Cmd) (int, string, string) {
	t.Helper()
	out, err := cmd.CombinedOutput()
	code := 0
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		code = exit.ExitCode()
	} else {
		require.NoError(t, err)
	}
	msg, _ := os.ReadFile(b.termination)
	return code, string(msg), string(out)
}

// run runs continuo-dbt to its end: its exit status, termination message and output.
func (b box) run(t *testing.T, options []string, command []string, env ...string) (int, string, string) {
	t.Helper()
	return b.finish(t, b.start(t, options, command, env...))
}

var seedCommand = []string{"dbt", "seed", "--select", "seed_fx_rates_eur"}

func TestRun_TheCommandRunsInACopyOfTheProjectWithTheCopyAsItsPwd(t *testing.T) {
	b := newBox(t)
	writeFiles(t, b.project, map[string]string{"seeds/seed_fx_rates_eur.csv": "id\n1\n"})

	code, msg, out := b.run(t, nil, seedCommand)

	require.Equal(t, 0, code, out)
	assert.Empty(t, msg)
	assert.Equal(t, b.copyOf(), strings.TrimSpace(readFile(t, filepath.Join(b.out, "cwd"))))
	assert.Equal(t, "seed --select seed_fx_rates_eur", strings.TrimSpace(readFile(t, filepath.Join(b.out, "args"))))
	assert.Equal(t, "unset", strings.TrimSpace(readFile(t, filepath.Join(b.out, "relation"))))

	code, _, out = b.run(t, nil, []string{"env"}, "PWD="+b.project)
	require.Equal(t, 0, code, out)
	assert.Contains(t, strings.Split(out, "\n"), "PWD="+b.copyOf())
}

// The dbt of a seed load on Trino gets every setting the load's recipe gives
// the container, those of the log node telemetry reads among them.
func TestRun_ASeedLoadPassesTheSettingsOfItsRecipeOnToDbt(t *testing.T) {
	raw, err := os.ReadFile("../../../pkg/recipe/testdata/seed-load-trino.recipe.json")
	require.NoError(t, err)
	r, err := recipe.Decode(raw)
	require.NoError(t, err)
	b := newBox(t)
	settings := map[string]string{}
	var env []string
	for _, e := range r.Main().Env {
		if e.Name == "DBT_TARGET_PATH" { // a folder of the pod, so the box's own stands in for it
			e.Value = filepath.Join(b.copyOf(), "target")
		}
		settings[e.Name] = e.Value
		env = append(env, e.Name+"="+e.Value)
	}
	for _, name := range []string{"DBT_ENGINE_LOG_PATH", "DBT_ENGINE_LOG_FORMAT_FILE", "DBT_ENGINE_LOG_LEVEL_FILE", "DBT_ENGINE_LOG_FILE_MAX_BYTES"} {
		require.NotEmpty(t, settings[name], name)
	}
	loads := `mkdir -p "$DBT_TARGET_PATH" && echo '{"results": [{"unique_id": "seed.finance.seed_fx_rates_eur", "status": "success", ` +
		`"adapter_response": {"_message": "INSERT 1 (continuo seed load)"}}]}' > "$DBT_TARGET_PATH/run_results.json"`

	code, msg, out := b.run(t, []string{"--seed-load=trino"}, seedCommand,
		append(env, `FAKE_SCRIPT=env > "$FAKE_OUT/env"; `+loads)...)

	require.Equal(t, 0, code, out)
	assert.Empty(t, msg)
	got := map[string]string{}
	for _, line := range strings.Split(readFile(t, filepath.Join(b.out, "env")), "\n") {
		name, value, _ := strings.Cut(line, "=")
		got[name] = value
	}
	for name, value := range settings {
		assert.Equal(t, value, got[name], name)
	}
}

func TestRun_AFailedCommandKeepsItsExitStatusAndNamesNoReason(t *testing.T) {
	b := newBox(t)
	code, msg, out := b.run(t, nil, seedCommand, "FAKE_EXIT=5")
	assert.Equal(t, 5, code, out)
	assert.Empty(t, msg)
}

func TestRun_ACommandTheImageDoesNotHoldFailsWith127(t *testing.T) {
	b := newBox(t)
	code, _, out := b.run(t, nil, []string{"no-such-dbt", "seed"})
	assert.Equal(t, 127, code, out)
	assert.Contains(t, out, "no-such-dbt")
}

// A command named without a folder is found in PATH as the copy sees it: a
// relative folder of PATH, an empty one included, is read from the copy, and
// a file that is not executable is passed over for the next folder. A name
// with a folder is read from the copy.
func TestRun_ACommandIsFoundInPathFromTheCopy(t *testing.T) {
	b := newBox(t)
	writeFiles(t, b.project, map[string]string{"tools/run-dbt": "not a program\n", "wrappers/run-dbt": fakeDbt})
	chmod(t, filepath.Join(b.project, "wrappers", "run-dbt"), 0o700)
	path := "PATH=tools" + string(os.PathListSeparator) + "wrappers" + string(os.PathListSeparator) + os.Getenv("PATH")

	for _, command := range [][]string{{"run-dbt", "seed"}, {"./wrappers/run-dbt", "seed"}} {
		code, _, out := b.run(t, nil, command, path)
		require.Equal(t, 0, code, "%v: %s", command, out)
		assert.Equal(t, b.copyOf(), strings.TrimSpace(readFile(t, filepath.Join(b.out, "cwd"))), "%v", command)
	}

	writeFiles(t, b.project, map[string]string{"in-root": fakeDbt})
	chmod(t, filepath.Join(b.project, "in-root"), 0o700)
	code, _, out := b.run(t, nil, []string{"in-root", "seed"}, "PATH="+string(os.PathListSeparator)+os.Getenv("PATH"))
	require.Equal(t, 0, code, "an empty folder of PATH is the copy: %s", out)
}

func TestRun_SigtermReachesTheCommand(t *testing.T) {
	b := newBox(t)
	script := `trap "echo stopped > $FAKE_OUT/term; exit 143" TERM; touch $FAKE_OUT/started; while :; do sleep 0.1; done`
	cmd := b.start(t, nil, seedCommand, "FAKE_EXEC="+script)
	require.NoError(t, cmd.Start())
	deadline := time.Now().Add(30 * time.Second)
	for {
		if _, err := os.Stat(filepath.Join(b.out, "started")); err == nil {
			break
		}
		require.True(t, time.Now().Before(deadline), "the command never started")
		time.Sleep(50 * time.Millisecond)
	}

	require.NoError(t, cmd.Process.Signal(syscall.SIGTERM))
	err := cmd.Wait()

	var exit *exec.ExitError
	require.True(t, errors.As(err, &exit), "%v", err)
	assert.Equal(t, 143, exit.ExitCode())
	assert.Equal(t, "stopped", strings.TrimSpace(readFile(t, filepath.Join(b.out, "term"))))
}

func TestRun_AnOverlayIsLaidOverTheCopyAndTheListedPathsAreRemoved(t *testing.T) {
	b := newBox(t)
	writeFiles(t, b.project, map[string]string{"seeds/fx.csv": "id\n1\n", "models/old.sql": "select 1\n"})
	overlay := filepath.Join(b.root, "shared", "overlay")
	writeFiles(t, overlay, map[string]string{"seeds/fx.csv": "id\n1\n2\n"})
	list := filepath.Join(b.root, "shared", "overlay-delete-paths")
	require.NoError(t, os.WriteFile(list, []byte("models/old.sql\n"), 0o600))

	code, _, out := b.run(t, []string{"--overlay", overlay, "--delete-list", list}, seedCommand)

	require.Equal(t, 0, code, out)
	assert.Equal(t, "id\n1\n2\n", readFile(t, filepath.Join(b.copyOf(), "seeds", "fx.csv")))
	assert.NoFileExists(t, filepath.Join(b.copyOf(), "models", "old.sql"))
	assert.FileExists(t, filepath.Join(b.project, "models", "old.sql"), "the image's project is never changed")
}

func TestRun_AStepThatFailsStopsBeforeTheCommandWithExit1(t *testing.T) {
	b := newBox(t)
	writeFiles(t, b.project, map[string]string{"models/kept.sql": "select 2\n"})
	overlay := filepath.Join(b.root, "overlay")
	require.NoError(t, os.MkdirAll(overlay, 0o750))
	list := filepath.Join(b.root, "delete-paths")
	require.NoError(t, os.WriteFile(list, []byte("models\n"), 0o600))

	code, msg, out := b.run(t, []string{"--overlay=" + overlay, "--delete-list=" + list}, seedCommand)

	assert.Equal(t, 1, code, out)
	assert.Contains(t, out, "cannot remove models from the copy of the project: it is a directory")
	assert.Empty(t, msg)
	assert.NoFileExists(t, filepath.Join(b.out, "cwd"), "the command never ran")
}

// fakeDbtLoading is FAKE_SCRIPT for a dbt that writes run results for the seed
// with codeWord once the macro is in the project's macros directory.
func fakeDbtLoading(codeWord string) string {
	results := `{"results": [{"unique_id": "seed.finance.seed_fx_rates_eur", "status": "success", ` +
		`"relation_name": "\"warehouse\".\"analytics\".\"seed_fx_rates_eur\"", "adapter_response": {"code": "` + codeWord + `"}}]}`
	return `grep -rlq CONTINUO_FULL_REFRESH_RELATION macros && mkdir -p "$DBT_TARGET_PATH" && echo '` + results + `' > "$DBT_TARGET_PATH/run_results.json"`
}

func TestRun_AFullRefreshLoadsInACopyThatHoldsTheMacro(t *testing.T) {
	b := newBox(t)
	target := "DBT_TARGET_PATH=" + filepath.Join(b.copyOf(), "target")

	code, msg, out := b.run(t, []string{"--full-refresh=Analytics.Seed_Fx_Rates_EUR"}, seedCommand,
		"FAKE_SCRIPT="+fakeDbtLoading("CREATE"), target)

	require.Equal(t, 0, code, out)
	assert.Empty(t, msg)
	assert.Contains(t, readFile(t, filepath.Join(b.copyOf(), "macros", "continuo_full_refresh.sql")), "macro should_full_refresh()")
	assert.Equal(t, "analytics.seed_fx_rates_eur", strings.TrimSpace(readFile(t, filepath.Join(b.out, "relation"))))
	assert.Equal(t, "true", strings.TrimSpace(readFile(t, filepath.Join(b.out, "write_json"))))
	assert.NoDirExists(t, filepath.Join(b.project, "macros"), "the image's project is never changed")
}

func TestRun_AFullRefreshWhoseDbtKeptTheTableIsRefusedOnTheTerminationMessage(t *testing.T) {
	b := newBox(t)
	code, msg, out := b.run(t, []string{"--full-refresh=analytics.seed_fx_rates_eur"}, seedCommand,
		"FAKE_SCRIPT="+fakeDbtLoading("INSERT"), "DBT_TARGET_PATH="+filepath.Join(b.copyOf(), "target"))

	assert.Equal(t, 3, code, out)
	assert.True(t, strings.HasPrefix(msg, "seed_full_refresh_kept_table: dbt kept the table of analytics.seed_fx_rates_eur"), msg)
}

// fakeDbtRefusingTheLoad is FAKE_SCRIPT for a dbt whose seed load the seed
// load macro refused with text, which quotes what the seed holds.
func fakeDbtRefusingTheLoad(text string) string {
	results := `{"results": [{"unique_id": "seed.finance.seed_fx_rates_eur", "status": "error", ` +
		`"message": "continuo seed load: ` + text + `"}]}`
	return `mkdir -p "$DBT_TARGET_PATH" && echo '` + results + `' > "$DBT_TARGET_PATH/run_results.json"`
}

// A refusal that quotes what dbt printed leaves the pod masked as mask masks
// a line: a value of a Secret the pod mounts and a match of an extra pattern
// become [MASKED] on the termination message.
func TestRun_ASeedLoadRefusalIsMaskedOnTheTerminationMessage(t *testing.T) {
	b := newBox(t)
	secrets := filepath.Join(b.root, "secrets")
	writeFiles(t, secrets, map[string]string{"warehouse/password": "S3cr3t-pa55word\n", "warehouse/user": "loader"})

	code, msg, out := b.run(t, []string{"--seed-load=trino"}, seedCommand,
		"FAKE_SCRIPT="+fakeDbtRefusingTheLoad("the row 3 holds S3cr3t-pa55word and tok-12ab3f for loader"), "FAKE_EXIT=1",
		"DBT_TARGET_PATH="+filepath.Join(b.copyOf(), "target"),
		secretsRootForTest+"="+secrets, recipe.MaskPatternsEnv+`=["tok-[0-9a-f]{6}"]`)

	assert.Equal(t, 3, code, out)
	assert.Equal(t, "seed_load_refused: the row 3 holds [MASKED] and [MASKED] for loader", msg)
}

// A Secret that changes while dbt runs keeps its old value in dbt's
// environment: a refusal quoting the old value is masked as well as one
// quoting the new value.
func TestRun_ARefusalQuotingASecretThatChangedWhileDbtRanIsMasked(t *testing.T) {
	b := newBox(t)
	secrets := filepath.Join(b.root, "secrets")
	writeFiles(t, secrets, map[string]string{"warehouse/password": "old-pa55word-1"})
	rotate := `printf new-pa55word-2 > "` + filepath.Join(secrets, "warehouse", "password") + `" && `

	code, msg, out := b.run(t, []string{"--seed-load=trino"}, seedCommand,
		"FAKE_SCRIPT="+rotate+fakeDbtRefusingTheLoad("the row 3 holds old-pa55word-1, then new-pa55word-2"), "FAKE_EXIT=1",
		"DBT_TARGET_PATH="+filepath.Join(b.copyOf(), "target"), secretsRootForTest+"="+secrets)

	assert.Equal(t, 3, code, out)
	assert.Equal(t, "seed_load_refused: the row 3 holds [MASKED], then [MASKED]", msg)
}

// The code of the node can read the pod token, and dbt can print it. A refusal
// that quotes it is masked, with the token the pod started with and with the
// one Kubernetes has written since.
func TestRun_ARefusalQuotingThePodTokenIsMasked(t *testing.T) {
	b := newBox(t)
	writeFiles(t, b.root, map[string]string{"pod-token/token": "eyJhbGciOi.first.token"}) //nolint:gosec // G101: a made-up token
	file := filepath.Join(b.root, "pod-token", "token")
	refresh := `printf eyJhbGciOi.second.token > "` + file + `" && `

	code, msg, out := b.run(t, []string{"--seed-load=trino"}, seedCommand,
		"FAKE_SCRIPT="+refresh+fakeDbtRefusingTheLoad("the row 3 holds eyJhbGciOi.first.token, then eyJhbGciOi.second.token"), "FAKE_EXIT=1",
		"DBT_TARGET_PATH="+filepath.Join(b.copyOf(), "target"),
		secretsRootForTest+"="+filepath.Join(b.root, "absent"), podTokenForTest+"="+file)

	assert.Equal(t, 3, code, out)
	assert.Equal(t, "seed_load_refused: the row 3 holds [MASKED], then [MASKED]", msg)
}

// A dbt command that runs for hours can read a pod token that comes and goes
// while it runs, and quote it at the end.
func TestRun_ARefusalQuotingAPodTokenThatCameAndWentIsMasked(t *testing.T) {
	b := newBox(t)
	writeFiles(t, b.root, map[string]string{"pod-token/token": "eyJhbGciOi.first.token"}) //nolint:gosec // G101: a made-up token
	file := filepath.Join(b.root, "pod-token", "token")
	// Kubernetes leaves a token in the file for minutes at least.
	refresh := `printf eyJhbGciOi.second.token > "` + file + `" && sleep 3 && printf eyJhbGciOi.third.token > "` + file + `" && `

	code, msg, out := b.run(t, []string{"--seed-load=trino"}, seedCommand,
		"FAKE_SCRIPT="+refresh+fakeDbtRefusingTheLoad("the row 3 holds eyJhbGciOi.second.token"), "FAKE_EXIT=1",
		"DBT_TARGET_PATH="+filepath.Join(b.copyOf(), "target"),
		secretsRootForTest+"="+filepath.Join(b.root, "absent"), podTokenForTest+"="+file)

	assert.Equal(t, 3, code, out)
	assert.Equal(t, "seed_load_refused: the row 3 holds [MASKED]", msg)
}

// With no Secrets folder there is no value to mask, and the refusal is
// written with only the extra patterns masked.
func TestRun_ARefusalWithoutASecretsFolderIsMaskedWithThePatterns(t *testing.T) {
	b := newBox(t)
	code, msg, out := b.run(t, []string{"--seed-load=trino"}, seedCommand,
		"FAKE_SCRIPT="+fakeDbtRefusingTheLoad("the row 3 holds tok-12ab3f"), "FAKE_EXIT=1",
		"DBT_TARGET_PATH="+filepath.Join(b.copyOf(), "target"),
		secretsRootForTest+"="+filepath.Join(b.root, "absent"), recipe.MaskPatternsEnv+`=["tok-[0-9a-f]{6}"]`)

	assert.Equal(t, 3, code, out)
	assert.Equal(t, "seed_load_refused: the row 3 holds [MASKED]", msg)
}

// When the Secrets or the extra patterns cannot be read, no text of the
// refusal leaves the pod: the termination message keeps its reason, with
// [MASKED] for the whole message.
func TestRun_ARefusalThatCannotBeMaskedKeepsOnlyItsReason(t *testing.T) {
	for name, c := range map[string]struct {
		env    func(b box) string
		script string // What dbt does before the load.
	}{
		// A file where the folder should be cannot be read as one.
		"secrets that cannot be read": {env: func(b box) string { return secretsRootForTest + "=" + filepath.Join(b.project, "dbt_project.yml") }},
		// A folder where the file should be cannot be read as one.
		"a pod token that cannot be read": {env: func(b box) string { return podTokenForTest + "=" + b.project }},
		"a pod token that is gone at the end": {
			env:    func(b box) string { return podTokenForTest + "=" + filepath.Join(b.root, "pod-token") },
			script: `rm "$` + podTokenForTest + `" && `,
		},
		"patterns that cannot be read": {env: func(box) string { return recipe.MaskPatternsEnv + "=not json" }},
	} {
		t.Run(name, func(t *testing.T) {
			b := newBox(t)
			writeFiles(t, b.root, map[string]string{"pod-token": "eyJhbGciOi.first.token"}) //nolint:gosec // G101: a made-up token
			code, msg, out := b.run(t, []string{"--seed-load=trino"}, seedCommand,
				"FAKE_SCRIPT="+c.script+fakeDbtRefusingTheLoad("the row 3 holds S3cr3t-pa55word"), "FAKE_EXIT=1",
				"DBT_TARGET_PATH="+filepath.Join(b.copyOf(), "target"), c.env(b))
			assert.Equal(t, 3, code, out)
			assert.Equal(t, "seed_load_refused: [MASKED]", msg)
		})
	}
}

func TestRun_AFullRefreshWhoseLoadFailedKeepsDbtsExitStatusAndIsNotChecked(t *testing.T) {
	b := newBox(t)
	code, msg, out := b.run(t, []string{"--full-refresh", "analytics.seed_fx_rates_eur"}, seedCommand, "FAKE_EXIT=1")
	assert.Equal(t, 1, code, out)
	assert.Empty(t, msg)
}

func TestRun_AFullRefreshWithAProjectDirOutsideTheCopyFailsBeforeTheCommand(t *testing.T) {
	b := newBox(t)
	code, _, out := b.run(t, []string{"--full-refresh=analytics.fx", "--project-dir=../elsewhere"}, seedCommand)
	assert.Equal(t, 1, code, out)
	assert.Contains(t, out, "the project directory ../elsewhere is outside the image's working directory")
	assert.NoFileExists(t, filepath.Join(b.out, "cwd"))
}

// Arguments the program does not understand exit 2 and say so on the
// termination message, before anything is copied.
func TestRun_ArgumentsItDoesNotUnderstandAreAUsageError(t *testing.T) {
	b := newBox(t)
	code, msg, out := b.run(t, []string{"--a-step-of-a-newer-continuo"}, seedCommand)
	assert.Equal(t, 2, code, out)
	assert.True(t, strings.HasPrefix(msg, "continuo-dbt does not understand its arguments ("), msg)
	assert.NoDirExists(t, b.work)
}

func TestRun_ARelativeWorkdirFails(t *testing.T) {
	b := newBox(t)
	self, err := os.Executable()
	require.NoError(t, err)
	cmd := exec.Command(self, "--workdir=work", "--", "dbt") //nolint:gosec // G204: the test binary, run as the program under test
	cmd.Dir = b.project
	cmd.Env = append(os.Environ(), runAsProgram+"=1", "CONTINUO_DBT_TERMINATION_LOG="+b.termination)
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	require.True(t, errors.As(err, &exit))
	assert.Equal(t, 1, exit.ExitCode())
	assert.Contains(t, string(out), "the workdir work is not an absolute path")
}
