// Command mask runs the one command of a Job container that receives a
// secret, and masks every secret value in what the command prints before a
// line leaves the pod. It is a static program in continuo's continuo-dbt
// image, beside continuo-dbt, never in a team's image: the recipe's mask-setup
// init container runs `/mask install /continuo-bin`, which copies mask and
// continuo-dbt into the pod's shared continuo-bin folder, and each container
// that carries a secret role runs, as its one plain command:
//
//	/continuo-bin/mask -- COMMAND [ARG...]
//
// Before it starts COMMAND, mask reads the value of every key of every Secret
// the worker mounted, read-only, under /continuo/secrets (one folder per
// role), and the extra patterns of CONTINUO_MASK_PATTERNS, a JSON list of Go
// regular expressions the worker sets from its own settings. It masks each
// value of at least 8 characters, each line of 8 characters or more of a
// value of several lines, their Base64, URL-encoded and JSON-escaped forms,
// and every match of an extra pattern on the text as printed, as [MASKED],
// matches that overlap or touch as one, in every line COMMAND writes to its
// standard output and its standard error, each kept on its own stream. A line
// is written once its line break arrives, or in pieces past 64 KiB; an extra
// pattern is matched within each piece. The worker reads no Secret: mask does,
// inside the pod.
//
// COMMAND can read the pod token too, in the main container of a task's Job
// (recipe.PodTokenFile), so mask masks it the same way. Kubernetes writes a new
// token into the file while the pod runs. mask reads the file before it starts
// COMMAND, each time COMMAND prints, and once a second, and masks every token
// it read. What COMMAND prints while mask cannot read the file can hold a token
// mask does not know, so each line of it that is not empty is written as
// [MASKED], and mask prints one line that says why, after all COMMAND printed. A
// container with no such file when mask starts has no pod token.
//
// When CONTINUO_NODE_TELEMETRY_URL names the worker's telemetry port, mask
// starts its telemetry process before COMMAND: `mask node-telemetry URL STARTED
// FOLDER`, this program a second time (cmd/internal/telemetry). It tells the
// worker when mask started and when COMMAND ended, and what CPU time and memory
// the container used. When CONTINUO_NODE_TELEMETRY_FOLDER names the folder into
// which dbt v1 writes its log and the Python runtime its spans, it also tells
// when the node's code started, and the kind, the time, the rows and the table of
// each query, as far as the runtime says them, but nothing of its SQL. Nothing
// that happens to it changes what COMMAND does, prints or returns. When the
// worker did not take its last send, mask prints one line that says why, after
// all COMMAND printed.
//
// mask passes SIGTERM, SIGINT, SIGHUP and SIGQUIT on to COMMAND, and its
// standard input. Once COMMAND ended, mask runs on for at most 2 seconds: for a
// process COMMAND started that still holds its output, and for the last send of
// the telemetry process.
//
// Exit status: COMMAND's own status (128 plus the signal's number when a
// signal ended it); 127 when COMMAND cannot be started; 2 when mask does not
// understand its arguments; 1 when it cannot read the secrets, the pod token or
// the extra patterns, before COMMAND starts, or when COMMAND succeeded and mask
// cannot write all it printed.
//
// `mask install DIR` copies the program, and the continuo-dbt beside it, into
// DIR as DIR/mask and DIR/continuo-dbt, readable and runnable by every user,
// and exits 0, or 2 when it is not given exactly one folder, or 1 when a copy
// fails.
package main

import (
	"cmp"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"time"

	"github.com/carolsimone/continuo/execution-controller/cmd/internal/cgroup"
	"github.com/carolsimone/continuo/execution-controller/cmd/internal/child"
	"github.com/carolsimone/continuo/execution-controller/cmd/internal/masking"
	"github.com/carolsimone/continuo/execution-controller/cmd/internal/telemetry"
	"github.com/carolsimone/continuo/pkg/recipe"
)

const (
	failedExit     = 1
	usageExit      = 2
	notStartedExit = 127
)

// secretsRoot is where the worker mounts each role's Secret
// (recipe.SecretsRoot). It is no setting a recipe could change; only a test
// build sets it otherwise (-ldflags -X).
var secretsRoot = recipe.SecretsRoot

// podTokenFile holds the pod token in the main container of a task's Job
// (recipe.PodTokenFile), and cgroupRoot the container's CPU and memory
// counters. Only a test build sets them otherwise, as secretsRoot.
var (
	podTokenFile = recipe.PodTokenFile
	cgroupRoot   = cgroup.Root
)

var logger = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{
	ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
		if a.Key == slog.TimeKey {
			return slog.Attr{}
		}
		return a
	},
})).With("program", "mask")

func main() {
	os.Exit(run(os.Args[1:]))
}

// run is the program on argv, without the program's own name, and returns
// its exit status.
func run(argv []string) int {
	started := time.Now()
	if len(argv) > 0 {
		switch argv[0] {
		case "install":
			return install(argv[1:])
		case telemetry.Command:
			return sendTelemetry(argv[1:])
		}
	}
	return runMasked(argv, started)
}

// runMasked runs the command after argv's `--`, masks what it prints and
// returns mask's exit status. started is when mask started.
func runMasked(argv []string, started time.Time) int {
	relay := child.RelaySignals(syscall.SIGTERM, syscall.SIGINT, syscall.SIGHUP, syscall.SIGQUIT)
	first, command, ok := recipe.WrappedCommand(argv)
	if !ok || len(first) != 0 || len(command) == 0 {
		logger.Error("mask runs as `mask -- COMMAND [ARG...]` or `mask install DIR`", "args", argv)
		return usageExit
	}
	values, err := masking.ReadSecretValues(secretsRoot)
	if err != nil {
		logger.Error("mask starts no command", "error", err)
		return failedExit
	}
	_, patterns, err := recipe.ParseMaskPatterns(os.Getenv(recipe.MaskPatternsEnv))
	if err != nil {
		logger.Error("mask starts no command: "+recipe.MaskPatternsEnv+" cannot be read", "error", err)
		return failedExit
	}
	list, err := masking.NewList(values, patterns, podTokenFile)
	if err != nil {
		logger.Error("mask starts no command", "error", err)
		return failedExit
	}
	go list.Follow()
	stdout, err := newStream(os.Stdout, list)
	if err != nil {
		logger.Error("mask starts no command", "error", err)
		return failedExit
	}
	stderr, err := newStream(os.Stderr, list)
	if err != nil {
		logger.Error("mask starts no command", "error", err)
		return failedExit
	}
	var process *telemetry.Process
	if url := os.Getenv(recipe.TelemetryURLEnv); url != "" {
		process = telemetry.Start(url, os.Getenv(recipe.TelemetryFolderEnv), started)
	}

	cmd := exec.Command(command[0], command[1:]...) //nolint:gosec // G204: the container's own command, which the worker's policy file checked
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, stdout.command, stderr.command
	status, err := relay.Run(cmd)
	// Counted from the start, so a machine that set its clock meanwhile does
	// not move the end.
	exited := started.Add(time.Since(started))
	process.End(exited)
	if err != nil {
		logger.Error("cannot run the command", "command", command[0], "error", err)
		status = notStartedExit
	}

	deadline := exited.Add(telemetry.EndWait)
	if err := errors.Join(stdout.finish(deadline), stderr.finish(deadline)); err != nil {
		stderr.out.endLine()
		logger.Error("cannot write all the command printed", "error", err)
		if status == 0 {
			status = failedExit
		}
	}
	if err := cmp.Or(stdout.masked.PodTokenErr(), stderr.masked.PodTokenErr()); err != nil {
		stderr.out.endLine()
		logger.Warn("some of what the command printed is written as "+masking.Replacement, "reason", err)
	}
	if err := process.Wait(deadline); err != nil {
		stderr.out.endLine()
		logger.Warn("the worker did not take the last node telemetry", "reason", err)
	}
	return status
}

// sendTelemetry is the telemetry process on args, and returns its exit status.
// The mask that started it takes what it writes to its standard error as the
// reason why it failed.
func sendTelemetry(args []string) int {
	if err := telemetry.Run(args, podTokenFile, cgroupRoot); err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		return failedExit
	}
	return 0
}

// install copies the running program, and the continuo-dbt beside it, into
// the one folder args names.
func install(args []string) int {
	if len(args) != 1 {
		logger.Error("mask install takes one folder", "args", args)
		return usageExit
	}
	self, err := os.Executable()
	if err != nil {
		logger.Error("cannot find the running program", "error", err)
		return failedExit
	}
	for name, src := range map[string]string{recipe.MaskProgram: self, recipe.ContinuoDbtProgram: filepath.Join(filepath.Dir(self), recipe.ContinuoDbtProgram)} {
		if err := copyProgram(src, filepath.Join(args[0], name)); err != nil {
			logger.Error("cannot install "+name, "folder", args[0], "error", err)
			return failedExit
		}
	}
	return 0
}

// copyProgram copies the file src to dest, readable and runnable by every
// user and writable by none: it writes dest's name with ".partial" added and
// moves it to dest once whole.
func copyProgram(src, dest string) error {
	in, err := os.Open(src) //nolint:gosec // G304: a program of continuo's own image
	if err != nil {
		return err
	}
	defer func() { _ = in.Close() }()
	tmp := dest + ".partial"
	out, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o700) //nolint:gosec // G302,G304: the folder the setup container names
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		return err
	}
	if err := out.Close(); err != nil {
		return err
	}
	// The team container runs the program as another user.
	if err := os.Chmod(tmp, 0o555); err != nil { //nolint:gosec // G302: a program every user of the pod runs
		return err
	}
	return os.Rename(tmp, dest) //nolint:gosec // G703: dest lies in the folder the setup container names
}
