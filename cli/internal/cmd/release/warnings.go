package release

import (
	"context"
	"fmt"
	"io"

	"github.com/carolsimone/continuo/cli/internal/client"
	"github.com/carolsimone/continuo/cli/internal/config"
	"github.com/carolsimone/continuo/cli/internal/output"
	releasev1 "github.com/carolsimone/continuo/cli/proto/release/v1"
	"github.com/spf13/cobra"
)

// warningJSON is one release check warning on stdout.
type warningJSON struct {
	NodeID  string `json:"node_id"`
	Message string `json:"message"`
}

// NewWarningsCommand builds `continuo release warnings <release-id>`.
func NewWarningsCommand(factory ClientFactory, cfg *config.Config, stdout, stderr io.Writer) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "warnings <release-id>",
		Short: "Show what a candidate release's check warns of",
		Long: `Show the release check warnings of one candidate release: what the check of the
release found that may fail a later run of a node. A warning never stops a release, so
a release goes live with its warnings. Each one names the column, the type the SQL gives
it, the type the enforced dbt contract allows and what to change; the last one of a node
with many such columns only names the others.

Use when the user asks whether a release has warnings, what may fail after a release, or
how to change a dbt contract whose column may be too small for its SQL. A rejected release
can have warnings too: they are not why it was rejected.

Arguments:
  <release-id>  The candidate release id, e.g. rel-a1b2c3d-201.

Output (stdout, JSON):
  {"release_id":string,"status":string,"warnings":[{"node_id":string,"message":string}]}
  warnings is [] for a release with none, in node id order. While the release is checked,
  it holds the warnings of the nodes checked so far.

Errors:
  usage      (exit 2)  missing, blank or extra release id
  not_found  (exit 3)  no candidate release has this id (a fix's release check id is not one)
  unavailable(exit 5)  release-controller is unreachable
  internal   (exit 6)  unexpected server error`,
		Example: "  continuo release warnings rel-a1b2c3d-201",
		Annotations: map[string]string{
			"output_schema": `{"release_id":"string","status":"string","warnings":"array"}`,
			"exit_codes":    `[0,2,3,5,6]`,
		},
		Args: oneReleaseID(stdout, stderr),
		RunE: func(cmd *cobra.Command, args []string) error {
			resp, err := read(cmd, factory, cfg, stdout, stderr, func(ctx context.Context, c client.ReleaseClient) (*releasev1.GetReleaseWarningsResponse, error) {
				return c.GetReleaseWarnings(ctx, args[0])
			})
			if err != nil {
				return err
			}

			if cfg.Human {
				if err := output.HumanSuccess(stderr, fmt.Sprintf("%s  %s  %d warnings", resp.GetReleaseId(), resp.GetStatus(), len(resp.GetWarnings()))); err != nil {
					return err
				}
				for _, w := range resp.GetWarnings() {
					if err := output.HumanSuccess(stderr, "  "+w.GetNodeId()+"  "+w.GetMessage()); err != nil {
						return err
					}
				}
				return nil
			}
			warnings := make([]warningJSON, 0, len(resp.GetWarnings()))
			for _, w := range resp.GetWarnings() {
				warnings = append(warnings, warningJSON{NodeID: w.GetNodeId(), Message: w.GetMessage()})
			}
			return output.EmitSuccess(stdout, map[string]any{
				"release_id": resp.GetReleaseId(),
				"status":     resp.GetStatus(),
				"warnings":   warnings,
			})
		},
	}
	cmd.SilenceErrors = true
	cmd.SilenceUsage = true
	return cmd
}
