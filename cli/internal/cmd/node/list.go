package node

import (
	"context"
	"fmt"
	"io"
	"strconv"

	"github.com/carolsimone/continuo/cli/internal/config"
	"github.com/carolsimone/continuo/cli/internal/output"
	runv1 "github.com/carolsimone/continuo/cli/proto/run/v1"
	"github.com/spf13/cobra"
)

// nodeSummary is the JSON-serialisable representation of one row of the node list.
// The three statistics run-controller reports as -1 when it has nothing
// to measure (no terminal task, no timed task) are pointers so that sentinel
// is omitted rather than emitted as a misleading negative number. NodeType is
// the node's type in the live release, such as dbt-model; Dormant is true for a
// node continuo builds that belongs to no schedule. Both are always present.
type nodeSummary struct {
	ProjectName       string `json:"project_name"`
	SchemaName        string `json:"schema_name"`
	TableName         string `json:"table_name"`
	NodeType          string `json:"node_type"`
	Dormant           bool   `json:"dormant"`
	TaskCount         int32  `json:"task_count"`
	SuccessRatePct    *int32 `json:"success_rate_pct,omitempty"`
	MedianDurationSec *int32 `json:"median_duration_sec,omitempty"`
	P95DurationSec    *int32 `json:"p95_duration_sec,omitempty"`
	FlakyRatePct      int32  `json:"flaky_rate_pct"`
	LastStatus        string `json:"last_status"`
	LastRunAt         string `json:"last_run_at,omitempty"`
	Operation         string `json:"operation"`
	// TimeoutSeconds is the task timeout the node's tasks get: its declared
	// timeout in the live release, else the install default. TimeoutDeclared
	// says which. Both are always present.
	TimeoutSeconds  int32 `json:"timeout_seconds"`
	TimeoutDeclared bool  `json:"timeout_declared"`
}

type listPayload struct {
	TotalCount int32         `json:"total_count"`
	Nodes      []nodeSummary `json:"nodes"`
}

// defaultListLimit is the page size sent when --limit is not given. The
// server applies the same default to a zero limit; the CLI sends it
// explicitly so --help and describe show a concrete number.
const defaultListLimit int32 = 50

// maxListLimit is the largest page run-controller returns. A larger
// --limit is rejected as a usage error rather than silently clamped, so a
// caller never believes it received a bigger page than the server can give.
const maxListLimit int32 = 200

// validListOperations are the values accepted by --operation.
var validListOperations = map[string]bool{"run": true, "test": true, "build": true}

// NewListCommand builds `continuo node list`.
func NewListCommand(factory RunClientFactory, cfg *config.Config, stdout, stderr io.Writer) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "list",
		Short: "List the nodes with per-node run statistics",
		Long: `List the nodes with per-node run statistics, one page at a time.

Use when the user names a model but not its project or schema, wants to know
which nodes exist in a project, or asks how reliable or slow a model has been.
Each row carries the (project, schema, table) triple every other node
subcommand takes as arguments, so this is the command that resolves a bare
table name into an addressable node.

Statistics cover each node's most recent 50 tasks of the selected operation.
Every node the live release builds is listed, one that never ran included. A
table continuo reads and does not build (type "unknown-external") is never
listed.

Arguments: none. Every filter is a flag.

Flags:
  --search     Table name to look up. Case-insensitive EXACT match on the
               table name, not a substring: "orders" matches "orders" and
               "Orders", never "orders_daily". Default "" (no filter).
  --project    Exact project name. Default "" (all projects).
  --dormant    List only dormant nodes, the ones that belong to no schedule. A
               run started by hand executes them
               ("continuo node run <project> <schema> <table>"). Default
               false (every node of the live release).
  --operation  Which operation's tasks feed the statistics: run | test |
               build. Default "run". An unrecognized value is a usage error.
  --limit      Page size, 1..200. Default 50. A value outside that range is
               a usage error.
  --offset     Number of matching rows to skip, >= 0. Default 0.

Output (stdout, JSON):
  {"total_count":number,
   "nodes":[{"project_name":string,"schema_name":string,"table_name":string,
   "node_type":string,"dormant":bool,
   "task_count":number,"success_rate_pct":number,"median_duration_sec":number,
   "p95_duration_sec":number,"flaky_rate_pct":number,"last_status":string,
   "last_run_at":string,"operation":string,"timeout_seconds":number,
   "timeout_declared":bool}]}
  node_type is the node's type in the live release, such as dbt-model. dormant
  is true for a node continuo builds that belongs to no schedule: a run started
  by hand executes it, and any run whose task creates the table of a seed or of a
  Python node again includes it only to rebuild it, as a view or materialized
  view below that node. It is false for every other node, and is always present.
  task_count is the number of the node's tasks in the statistics window (at
  most 50). A node that never ran has task_count 0 and no last_run_at, and
  last_status is "" for it; it is listed after the nodes that ran. total_count
  is the number of nodes matching the filters regardless of paging; when it
  exceeds offset + len(nodes), request the next page with a larger --offset.
  median_duration_sec and p95_duration_sec are the median and the 95th
  percentile, in seconds, of the time the succeeded attempt of each task in the
  window took: one very slow run raises the second, not the first. Both are
  omitted when the window has no succeeded attempt with a duration. success_rate_pct is omitted when the node has no
  terminal task in the window; last_run_at is omitted when the node has never
  run. For a node that ran, last_status is one of succeeded, failed,
  running, stopping, queued, dispatched, cancelled, skipped, pending.
  timeout_seconds is the task timeout the node's tasks get, always present: its
  declared timeout in the live release when timeout_declared is true, else the
  install default. No match returns {"total_count":0,"nodes":[]}, not an error.

Errors:
  usage      (exit 2)  a positional argument was given, --operation is not
                       run|test|build, --limit is outside 1..200, or --offset
                       is negative
  unavailable(exit 5)  run-controller is unreachable
  internal   (exit 6)  unexpected server error`,
		Example: `  continuo node list --search orders
  continuo node list --project finance --operation test --limit 20 --offset 20
  continuo node list --dormant`,
		Annotations: map[string]string{
			"output_schema": `{"total_count":"number","nodes":[{"project_name":"string","schema_name":"string","table_name":"string","node_type":"string","dormant":"boolean","task_count":"number","success_rate_pct":"number","median_duration_sec":"number","p95_duration_sec":"number","flaky_rate_pct":"number","last_status":"string","last_run_at":"string","operation":"string","timeout_seconds":"number","timeout_declared":"boolean"}]}`,
			"exit_codes":    `[0,2,5,6]`,
		},
		Args: func(cmd *cobra.Command, args []string) error {
			if len(args) != 0 {
				return emit(stdout, stderr, humanOutput(cmd), output.NewUsageError("list takes no positional arguments; use --search <table> to look up a node by name"))
			}
			operation, _ := cmd.Flags().GetString("operation")
			if !validListOperations[operation] {
				return emit(stdout, stderr, humanOutput(cmd), output.NewUsageError("--operation must be one of run, test, build; got "+operation))
			}
			limit, _ := cmd.Flags().GetInt32("limit")
			if limit < 1 || limit > maxListLimit {
				return emit(stdout, stderr, humanOutput(cmd), output.NewUsageError("--limit must be between 1 and "+strconv.Itoa(int(maxListLimit))+"; got "+strconv.Itoa(int(limit))))
			}
			offset, _ := cmd.Flags().GetInt32("offset")
			if offset < 0 {
				return emit(stdout, stderr, humanOutput(cmd), output.NewUsageError("--offset must be >= 0; got "+strconv.Itoa(int(offset))))
			}
			return nil
		},
		RunE: func(cmd *cobra.Command, args []string) error {
			search, _ := cmd.Flags().GetString("search")
			project, _ := cmd.Flags().GetString("project")
			operation, _ := cmd.Flags().GetString("operation")
			dormantOnly, _ := cmd.Flags().GetBool("dormant")
			limit, _ := cmd.Flags().GetInt32("limit")
			offset, _ := cmd.Flags().GetInt32("offset")

			ctx, cancel := context.WithTimeout(cmd.Context(), cfg.Timeout)
			defer cancel()

			c, err := factory(ctx, cfg.RunControllerEndpoint)
			if err != nil {
				return emit(stdout, stderr, cfg.Human, output.FromGRPC(err))
			}
			defer func() { _ = c.Close() }()

			resp, err := c.ListNodes(ctx, search, project, operation, dormantOnly, limit, offset)
			if err != nil {
				return emit(stdout, stderr, cfg.Human, output.FromGRPC(err))
			}

			if cfg.Human {
				return humanList(stderr, resp, offset)
			}
			return output.EmitSuccess(stdout, toListPayload(resp))
		},
	}
	cmd.Flags().String("search", "", "Table name to look up (case-insensitive exact match; default \"\" = all)")
	cmd.Flags().String("project", "", "Exact project name filter (default \"\" = all projects)")
	cmd.Flags().Bool("dormant", false, "List only dormant nodes, the ones that belong to no schedule; a run started by hand executes them (default false = every node)")
	cmd.Flags().String("operation", "run", "Operation whose tasks feed the statistics: run | test | build (default \"run\")")
	cmd.Flags().Int32("limit", defaultListLimit, "Page size, 1..200 (default 50)")
	cmd.Flags().Int32("offset", 0, "Number of matching rows to skip (default 0)")
	cmd.SilenceErrors = true
	cmd.SilenceUsage = true
	return cmd
}

// optionalStat turns run-controller's -1 "not measurable" sentinel into a
// nil pointer so the JSON field is omitted; any other value is kept as-is.
func optionalStat(v int32) *int32 {
	if v < 0 {
		return nil
	}
	return &v
}

func toListPayload(resp *runv1.ListNodesResponse) listPayload {
	out := make([]nodeSummary, 0, len(resp.GetNodes()))
	for _, n := range resp.GetNodes() {
		out = append(out, nodeSummary{
			ProjectName:       n.GetProjectName(),
			SchemaName:        n.GetSchemaName(),
			TableName:         n.GetTableName(),
			NodeType:          n.GetNodeType(),
			Dormant:           n.GetDormant(),
			TaskCount:         n.GetTaskCount(),
			SuccessRatePct:    optionalStat(n.GetSuccessRatePct()),
			MedianDurationSec: optionalStat(n.GetMedianDurationSec()),
			P95DurationSec:    optionalStat(n.GetP95DurationSec()),
			FlakyRatePct:      n.GetFlakyRatePct(),
			LastStatus:        n.GetLastStatus(),
			LastRunAt:         n.GetLastRunAt(),
			Operation:         n.GetOperation(),
			TimeoutSeconds:    n.GetTimeoutSeconds(),
			TimeoutDeclared:   n.GetTimeoutDeclared(),
		})
	}
	return listPayload{TotalCount: resp.GetTotalCount(), Nodes: out}
}

// humanList writes a header, one line per node, and a page summary to stderr:
//
//	NODE  OPERATION  TASKS  SUCCESS_PCT  MEDIAN_SEC  P95_SEC  LAST_STATUS  LAST_RUN_AT  DORMANT
//	<project.schema.table>  <operation>  <tasks>  <pct>  <median>  <p95>  <status>  <at>  <yes|->
//	showing <first>-<last> of <total>
//
// A statistic the server could not measure, a last_status and last_run_at for
// a node that never ran, and the DORMANT cell of a node with a schedule render
// as "-"; a dormant node reads "yes". The summary line makes truncation visible:
// first and last are 1-based positions within the full match set, and an
// empty page renders as "showing 0 of <total>".
func humanList(stderr io.Writer, resp *runv1.ListNodesResponse, offset int32) error {
	if _, err := fmt.Fprintf(stderr, "NODE  OPERATION  TASKS  SUCCESS_PCT  MEDIAN_SEC  P95_SEC  LAST_STATUS  LAST_RUN_AT  DORMANT\n"); err != nil {
		return err
	}
	for _, n := range resp.GetNodes() {
		if _, err := fmt.Fprintf(stderr, "%s.%s.%s  %s  %d  %s  %s  %s  %s  %s  %s\n",
			n.GetProjectName(), n.GetSchemaName(), n.GetTableName(), n.GetOperation(), n.GetTaskCount(),
			dashIfNegative(n.GetSuccessRatePct()), dashIfNegative(n.GetMedianDurationSec()), dashIfNegative(n.GetP95DurationSec()),
			dashIfEmpty(n.GetLastStatus()), dashIfEmpty(n.GetLastRunAt()), yesOrDash(n.GetDormant())); err != nil {
			return err
		}
	}
	count := len(resp.GetNodes())
	if count == 0 {
		_, err := fmt.Fprintf(stderr, "showing 0 of %d\n", resp.GetTotalCount())
		return err
	}
	first := int(offset) + 1
	_, err := fmt.Fprintf(stderr, "showing %d-%d of %d\n", first, first+count-1, resp.GetTotalCount())
	return err
}

func dashIfNegative(v int32) string {
	if v < 0 {
		return "-"
	}
	return strconv.Itoa(int(v))
}

func yesOrDash(b bool) string {
	if b {
		return "yes"
	}
	return "-"
}

func dashIfEmpty(s string) string {
	if s == "" {
		return "-"
	}
	return s
}
