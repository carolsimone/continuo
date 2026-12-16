// Package erase groups "continuo erase *" commands: failed-log erasure, the
// permanent removal of failed-log copies and of the failure messages and
// failure lines taken from them, at an admin's request.
package erase

import (
	"context"
	"fmt"
	"io"

	"github.com/carolsimone/continuo/cli/internal/client"
	"github.com/carolsimone/continuo/cli/internal/config"
	"github.com/carolsimone/continuo/cli/internal/output"
	"github.com/spf13/cobra"
)

// component is one component that serves a FailedLogErasure service.
type component struct {
	name     string
	endpoint func(*config.Config) string
	dial     func(ctx context.Context, endpoint string) (client.FailedLogErasureClient, error)
	targets  []client.FailedLogErasureTarget
}

// components lists every component that serves a FailedLogErasure service, in
// the order a failed-log erasure calls them: execution-controller first, whose refusal
// while a tenant's worker is connected or an attempt runs stops a tenant's
// failed-log erasure before any other component is called, and run-controller last.
var components = []component{
	{
		name:     "execution-controller",
		endpoint: func(c *config.Config) string { return c.ExecutionControllerEndpoint },
		dial:     client.NewExecutionFailedLogErasureClient,
		targets:  []client.FailedLogErasureTarget{client.EraseTenant, client.EraseAttempts, client.ErasePrecedents},
	},
	{
		name:     "catalog",
		endpoint: func(c *config.Config) string { return c.CatalogEndpoint },
		dial:     client.NewCatalogFailedLogErasureClient,
		targets:  []client.FailedLogErasureTarget{client.EraseTenant, client.ErasePrecedents},
	},
	{
		name:     "release-controller",
		endpoint: func(c *config.Config) string { return c.ReleaseControllerEndpoint },
		dial:     client.NewReleaseFailedLogErasureClient,
		targets:  []client.FailedLogErasureTarget{client.EraseTenant, client.ErasePrecedents},
	},
	{
		name:     "agent-remediation",
		endpoint: func(c *config.Config) string { return c.AgentRemediationEndpoint },
		dial:     client.NewRemediationFailedLogErasureClient,
		targets:  []client.FailedLogErasureTarget{client.EraseTenant, client.ErasePrecedents},
	},
	{
		name:     "run-controller",
		endpoint: func(c *config.Config) string { return c.RunControllerEndpoint },
		dial:     client.NewRunFailedLogErasureClient,
		targets:  []client.FailedLogErasureTarget{client.EraseTenant, client.EraseAttempts},
	},
}

// componentsFor returns, in call order, the components that serve target.
func componentsFor(target client.FailedLogErasureTarget) []component {
	var out []component
	for _, c := range components {
		for _, t := range c.targets {
			if t == target {
				out = append(out, c)
				break
			}
		}
	}
	return out
}

// NewCommand builds `continuo erase` and attaches subcommands. cfg is a
// pointer that root.go fills in via PersistentPreRunE before any subcommand's
// RunE fires.
func NewCommand(cfg *config.Config, stdout, stderr io.Writer) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "erase",
		Short: "Erase failed-log copies and the failure text taken from them",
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
	cmd.AddCommand(NewTenantCommand(cfg, stdout, stderr))
	cmd.AddCommand(NewAttemptsCommand(cfg, stdout, stderr))
	cmd.AddCommand(NewPrecedentsCommand(cfg, stdout, stderr))
	return cmd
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
