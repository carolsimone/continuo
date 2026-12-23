// Package cmd wires the CLI's top-level cobra command and global flags.
package cmd

import (
	"errors"
	"io"
	"os"

	"github.com/carolsimone/continuo/cli/internal/cmd/dlq"
	"github.com/carolsimone/continuo/cli/internal/cmd/erase"
	"github.com/carolsimone/continuo/cli/internal/cmd/node"
	"github.com/carolsimone/continuo/cli/internal/cmd/precedents"
	"github.com/carolsimone/continuo/cli/internal/cmd/release"
	"github.com/carolsimone/continuo/cli/internal/cmd/run"
	"github.com/carolsimone/continuo/cli/internal/cmd/schedule"
	"github.com/carolsimone/continuo/cli/internal/config"
	"github.com/carolsimone/continuo/cli/internal/output"
	"github.com/spf13/cobra"
)

// Execute parses os.Args, runs the selected command, and returns an exit code.
func Execute() int {
	return executeWith(os.Args[1:], os.Stdout, os.Stderr)
}

func executeWith(args []string, stdout, stderr io.Writer) int {
	root := newRootCommand(stdout, stderr)
	root.SetArgs(args)
	root.SetOut(stdout)
	root.SetErr(stderr)
	err := root.Execute()
	if err == nil {
		return 0
	}
	var cliErr output.CLIError
	if errors.As(err, &cliErr) {
		return cliErr.ExitCode()
	}
	// Every command and the flag-error handler return a CLIError, so anything
	// else comes from cobra's own dispatch: a command name it cannot resolve.
	// That is rejected before any flag is parsed, so --human is read from the
	// raw arguments rather than from the flag set.
	e := output.NewUsageError(err.Error())
	if rawHumanFlag(args) {
		_ = output.HumanError(stderr, e)
	} else {
		_ = output.EmitError(stdout, e)
	}
	return e.ExitCode()
}

// newRootCommand builds the whole command tree: the root's global flags and
// every command group, writing to stdout and stderr.
func newRootCommand(stdout, stderr io.Writer) *cobra.Command {
	in := config.Inputs{
		EnvRunControllerAddr:       os.Getenv("CONTINUO_RUN_CONTROLLER_ADDR"),
		EnvCatalogAddr:             os.Getenv("CONTINUO_CATALOG_ADDR"),
		EnvDeadLetterAddr:          os.Getenv("CONTINUO_DEAD_LETTER_ADDR"),
		EnvReleaseControllerAddr:   os.Getenv("CONTINUO_RELEASE_CONTROLLER_ADDR"),
		EnvExecutionControllerAddr: os.Getenv("CONTINUO_EXECUTION_CONTROLLER_ADDR"),
		EnvAgentRemediationAddr:    os.Getenv("CONTINUO_AGENT_REMEDIATION_ADDR"),
		EnvTimeout:                 os.Getenv("CONTINUO_TIMEOUT"),
		EnvActor:                   os.Getenv("CONTINUO_ACTOR"),
	}
	var (
		flagEndpoint                 string
		flagCatalogEndpoint          string
		flagDeadLetterEndpoint       string
		flagReleaseEndpoint          string
		flagExecutionEndpoint        string
		flagAgentRemediationEndpoint string
		flagTimeout                  string
		flagHuman                    bool
	)

	// Shared config pointer. The schedule, node and run subcommands and their children capture
	// this pointer at registration time; PersistentPreRunE populates *cfg
	// after flags are parsed and before any RunE fires.
	cfg := &config.Config{}

	root := &cobra.Command{
		Use:           "continuo",
		Short:         "LLM-friendly CLI for continuo",
		SilenceErrors: true,
		SilenceUsage:  true,
	}
	root.PersistentFlags().StringVar(&flagEndpoint, "endpoint", "", "gRPC address of run-controller (env: CONTINUO_RUN_CONTROLLER_ADDR)")
	root.PersistentFlags().StringVar(&flagCatalogEndpoint, "catalog-endpoint", "", "gRPC address of catalog (env: CONTINUO_CATALOG_ADDR)")
	root.PersistentFlags().StringVar(&flagDeadLetterEndpoint, "dead-letter-endpoint", "", "gRPC address of dead-letter-controller (env: CONTINUO_DEAD_LETTER_ADDR)")
	root.PersistentFlags().StringVar(&flagReleaseEndpoint, "release-endpoint", "", "gRPC address of release-controller (env: CONTINUO_RELEASE_CONTROLLER_ADDR)")
	root.PersistentFlags().StringVar(&flagExecutionEndpoint, "execution-endpoint", "", "gRPC address of execution-controller's internal port (env: CONTINUO_EXECUTION_CONTROLLER_ADDR)")
	root.PersistentFlags().StringVar(&flagAgentRemediationEndpoint, "agent-remediation-endpoint", "", "gRPC address of agent-remediation (env: CONTINUO_AGENT_REMEDIATION_ADDR)")
	root.PersistentFlags().StringVar(&flagTimeout, "timeout", "", "gRPC deadline (env: CONTINUO_TIMEOUT)")
	root.PersistentFlags().BoolVar(&flagHuman, "human", false, "emit human text on stderr instead of JSON on stdout")
	root.PersistentFlags().Bool("json", true, "forward-compat no-op; JSON is the default")

	root.PersistentPreRunE = func(_ *cobra.Command, _ []string) error {
		in.FlagEndpoint = flagEndpoint
		in.FlagCatalogEndpoint = flagCatalogEndpoint
		in.FlagDeadLetterEndpoint = flagDeadLetterEndpoint
		in.FlagReleaseEndpoint = flagReleaseEndpoint
		in.FlagExecutionEndpoint = flagExecutionEndpoint
		in.FlagAgentRemediationEndpoint = flagAgentRemediationEndpoint
		in.FlagTimeout = flagTimeout
		in.FlagHuman = flagHuman
		*cfg = config.Resolve(in)
		return nil
	}

	// A value pflag cannot parse (a non-numeric or overflowing --limit) or a
	// flag the command does not define fails before any command's Args
	// validator runs, so it is mapped to the usage envelope here, once for
	// every command. Parsing stopped at the bad flag, so --human is honoured
	// only when it appeared before it; otherwise the JSON envelope is emitted.
	root.SetFlagErrorFunc(func(cmd *cobra.Command, err error) error {
		e := output.NewUsageError(err.Error())
		human, _ := cmd.Flags().GetBool("human")
		if human {
			_ = output.HumanError(stderr, e)
		} else {
			_ = output.EmitError(stdout, e)
		}
		return e
	})

	root.AddCommand(schedule.NewCommand(cfg, stdout, stderr))
	root.AddCommand(node.NewCommand(cfg, stdout, stderr))
	root.AddCommand(run.NewCommand(cfg, stdout, stderr))
	root.AddCommand(dlq.NewCommand(cfg, stdout, stderr))
	root.AddCommand(release.NewCommand(cfg, stdout, stderr))
	root.AddCommand(precedents.NewCommand(cfg, stdout, stderr))
	root.AddCommand(erase.NewCommand(cfg, stdout, stderr))
	root.AddCommand(NewDescribeCommand(cfg, stdout, stderr))
	return root
}

// rawHumanFlag reports whether --human appears among the unparsed arguments.
func rawHumanFlag(args []string) bool {
	for _, a := range args {
		if a == "--human" || a == "--human=true" {
			return true
		}
	}
	return false
}
