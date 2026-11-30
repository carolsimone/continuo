package node

import (
	"context"
	"io"

	"github.com/carolsimone/continuo/cli/internal/client"
	"github.com/carolsimone/continuo/cli/internal/config"
	"github.com/carolsimone/continuo/cli/internal/output"
	"github.com/spf13/cobra"
)

// NewBuildCommand builds `continuo node build <project> <schema> <table> [source-run-id]`.
// It runs the model via dbt build, which both materializes the model and
// runs its tests in the same dbt invocation. Unlike `node test`, a model
// with no tests defined is still built (there is no "skipped for lacking
// tests" outcome for build). With three arguments the run uses the latest
// topology metadata; with a fourth it reuses the metadata snapshot of that
// past run.
//
// The command reports acceptance, not completion: run-controller plans the
// build run and durably records it with its first dispatches. A node the live
// release does not hold is refused (not_found) and no run is created. A task
// whose node another run is writing waits for that run's write before it is
// dispatched.
//
// The initiating identity is not an argument: it comes from cfg.Actor (the
// CONTINUO_ACTOR env var) and is forwarded as gRPC metadata. When empty, the
// run-controller component records its own system identity.
func NewBuildCommand(factory RunClientFactory, cfg *config.Config, stdout, stderr io.Writer) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "build <project> <schema> <table> [source-run-id]",
		Short: "Run and test a model node with dbt build",
		Long: `Run and test a model node with dbt build.

Use when the user asks to build a specific dbt model now, as opposed to only
testing it. dbt build both materializes (runs) the model and runs its tests
in one invocation. There is no "no_tests" skip for a single-node build: a
model with no tests defined is still built. By default the run uses the
model's current (latest) image and manifest version. Pass a past run id to
build the model exactly as that run saw it.

Arguments:
  <project>  The owning project name.
  <schema>   The schema name.
  <table>    The table (model) name.
` + sourceRunArgDoc + `

The initiating identity is not an argument: it is taken from the CONTINUO_ACTOR
environment variable when set, otherwise run-controller records its own
system identity.

This command reports acceptance, not completion. On success the new run is
planned and durably recorded with its first dispatches; a node the live
release does not hold is refused (not_found) and no run is created.
A task whose node another run is writing waits for that run to finish
writing it before it is dispatched: "node history" and "schedule status" show
the task pending, with wait_reason "node_lease" and the run it waits on
(waiting_on_run_id).
Check the outcome of an accepted run with "node history".

` + client.RequestIDHelp + `

Output (stdout, JSON):
  {"run_id":string,"schedule_name":string}

Errors:
  usage      (exit 2)  wrong number of arguments, a malformed source run id, the server rejects the identity triple, or the node is a seed set to +full_refresh: false whose columns changed (seed_full_refresh_disabled; "node full-refresh" overrides the setting)
` + sourceRunErrorsDoc + `
  unavailable(exit 5)  run-controller is unreachable
  maintenance(exit 7)  continuo is in maintenance mode; new work is refused until it is turned off (not retryable)
  internal   (exit 6)  unexpected server error`,
		Example: `  continuo node build finance analytics orders
  continuo node build finance analytics orders 3f9e1c2a-7b4d-4e8f-9a1b-2c3d4e5f6a7b`,
		Annotations: map[string]string{
			"output_schema": `{"run_id":"string","schedule_name":"string"}`,
			"exit_codes":    nodeRunExitCodes,
			"mutating":      "true",
		},
		Args: nodeTargetArgs("build", stdout, stderr),
		RunE: func(cmd *cobra.Command, args []string) error {
			target := parseNodeTarget(args)
			ctx, cancel := context.WithTimeout(cmd.Context(), cfg.Timeout)
			defer cancel()

			c, err := factory(ctx, cfg.RunControllerEndpoint)
			if err != nil {
				return emit(stdout, stderr, cfg.Human, output.FromGRPC(err))
			}
			defer func() { _ = c.Close() }()

			resp, err := c.StartNodeBuild(ctx, client.RequestID(), target.project, target.schema, target.table, target.sourceRunID, cfg.Actor)
			if err != nil {
				return emit(stdout, stderr, cfg.Human, output.FromGRPC(err))
			}

			if cfg.Human {
				return output.HumanSuccess(stderr, "Started single-node build run "+resp.GetRunId()+" for "+target.project+"."+target.schema+"."+target.table)
			}
			payload := map[string]string{
				"run_id":        resp.GetRunId(),
				"schedule_name": resp.GetScheduleName(),
			}
			return output.EmitSuccess(stdout, payload)
		},
	}
	cmd.SilenceErrors = true
	cmd.SilenceUsage = true
	return cmd
}
