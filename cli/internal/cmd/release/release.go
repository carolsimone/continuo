// Package release groups "continuo release *" commands: reading what
// release-controller holds about a candidate release.
package release

import (
	"context"
	"fmt"
	"io"
	"strings"

	"github.com/carolsimone/continuo/cli/internal/client"
	"github.com/carolsimone/continuo/cli/internal/config"
	"github.com/carolsimone/continuo/cli/internal/output"
	"github.com/spf13/cobra"
)

// ClientFactory dials and returns a ReleaseClient. In production this is
// client.NewReleaseClient; tests pass a closure returning a fake.
type ClientFactory func(ctx context.Context, endpoint string) (client.ReleaseClient, error)

// NewCommand builds `continuo release` and attaches subcommands. cfg is a
// pointer that root.go fills in via PersistentPreRunE before any subcommand's
// RunE fires.
func NewCommand(cfg *config.Config, stdout, stderr io.Writer) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "release",
		Short: "Read what release-controller holds about a release",
		// A group command does no work itself: bare, it prints its help; with an
		// argument that is not one of its subcommands it reports an unknown
		// command through the usage envelope instead of this help text.
		RunE: func(cmd *cobra.Command, args []string) error {
			if len(args) > 0 {
				return emit(stdout, stderr, humanOutput(cmd), output.NewUsageError(fmt.Sprintf("unknown command %q for %q", args[0], cmd.CommandPath())))
			}
			return cmd.Help()
		},
	}
	cmd.AddCommand(NewNoticesCommand(defaultFactory, cfg, stdout, stderr))
	cmd.AddCommand(NewWarningsCommand(defaultFactory, cfg, stdout, stderr))
	return cmd
}

func defaultFactory(ctx context.Context, endpoint string) (client.ReleaseClient, error) {
	return client.NewReleaseClient(ctx, endpoint)
}

// oneReleaseID accepts exactly one argument, a release id that is not blank.
func oneReleaseID(stdout, stderr io.Writer) cobra.PositionalArgs {
	return func(cmd *cobra.Command, args []string) error {
		if len(args) != 1 || strings.TrimSpace(args[0]) == "" {
			return emit(stdout, stderr, humanOutput(cmd), output.NewUsageError(cmd.Name()+" requires exactly one non-empty argument: <release-id>"))
		}
		return nil
	}
}

// read makes one call to release-controller within the command's timeout and returns its
// answer. A failure is written as the CLIError envelope and returned.
func read[T any](cmd *cobra.Command, factory ClientFactory, cfg *config.Config, stdout, stderr io.Writer, call func(context.Context, client.ReleaseClient) (T, error)) (T, error) {
	ctx, cancel := context.WithTimeout(cmd.Context(), cfg.Timeout)
	defer cancel()

	var none T
	c, err := factory(ctx, cfg.ReleaseControllerEndpoint)
	if err != nil {
		return none, emit(stdout, stderr, cfg.Human, output.FromGRPC(err))
	}
	defer func() { _ = c.Close() }()

	resp, err := call(ctx, c)
	if err != nil {
		return none, emit(stdout, stderr, cfg.Human, output.FromGRPC(err))
	}
	return resp, nil
}

// emit writes the CLIError envelope (stdout JSON, or stderr in human mode) and
// returns it so cobra's Execute preserves the exit-code contract.
func emit(stdout, stderr io.Writer, human bool, e output.CLIError) error {
	if human {
		_ = output.HumanError(stderr, e)
	} else {
		_ = output.EmitError(stdout, e)
	}
	return e
}

// humanOutput reports whether --human is set, read directly from the command's
// flags. Argument validators run before PersistentPreRunE populates cfg, so a
// pre-RunE usage error must read the flag itself.
func humanOutput(cmd *cobra.Command) bool {
	v, _ := cmd.Flags().GetBool("human")
	return v
}
