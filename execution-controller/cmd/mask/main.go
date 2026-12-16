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
// mask passes SIGTERM, SIGINT, SIGHUP and SIGQUIT on to COMMAND, and its
// standard input. Once COMMAND ended, mask waits at most 2 seconds for a
// process COMMAND started that still holds its output.
//
// Exit status: COMMAND's own status (128 plus the signal's number when a
// signal ended it); 127 when COMMAND cannot be started; 2 when mask does not
// understand its arguments; 1 when it cannot read the secrets or the extra
// patterns, before COMMAND starts.
//
// `mask install DIR` copies the program, and the continuo-dbt beside it, into
// DIR as DIR/mask and DIR/continuo-dbt, readable and runnable by every user,
// and exits 0, or 2 when it is not given exactly one folder, or 1 when a copy
// fails.
package main

import (
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"time"

	"github.com/carolsimone/continuo/execution-controller/cmd/internal/child"
	"github.com/carolsimone/continuo/execution-controller/cmd/internal/masking"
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

// lineLimit is the longest piece of a line mask holds back before it writes
// it.
const lineLimit = 64 << 10

// outputWait is how long mask waits, once its command ended, for a process
// the command started that still holds its output.
const outputWait = 2 * time.Second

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
	if len(argv) > 0 && argv[0] == "install" {
		return install(argv[1:])
	}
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
	m := masking.New(values, patterns)
	stdout := masking.NewWriter(os.Stdout, m, lineLimit)
	stderr := masking.NewWriter(os.Stderr, m, lineLimit)
	cmd := exec.Command(command[0], command[1:]...) //nolint:gosec // G204: the container's own command, which the worker's policy file checked
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, stdout, stderr
	cmd.WaitDelay = outputWait
	status, err := relay.Run(cmd)
	if err != nil {
		logger.Error("cannot run the command", "command", command[0], "error", err)
		return notStartedExit
	}
	if err := stdout.Flush(); err != nil {
		logger.Error("cannot write the command's output", "error", err)
	}
	if err := stderr.Flush(); err != nil {
		logger.Error("cannot write the command's errors", "error", err)
	}
	return status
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
