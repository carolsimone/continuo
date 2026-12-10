package node

import (
	"context"
	"fmt"
	"io"
	"strings"

	"github.com/carolsimone/continuo/cli/internal/config"
	"github.com/carolsimone/continuo/cli/internal/output"
	runv1 "github.com/carolsimone/continuo/cli/proto/run/v1"
	"github.com/spf13/cobra"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// fullRefreshPlan is the JSON form of the run a full refresh would create.
type fullRefreshPlan struct {
	ReleaseID         string          `json:"release_id"`
	PromotionSeq      int64           `json:"promotion_seq"`
	Operation         string          `json:"operation"`
	DropSemantics     string          `json:"drop_semantics"`
	ReplacesSeedTable bool            `json:"replaces_seed_table"`
	Tasks             []plannedTask   `json:"tasks"`
	RefreshOnSchedule []scheduledNode `json:"refresh_on_schedule"`
	Refused           bool            `json:"refused"`
	RefusalCode       string          `json:"refusal_code"`
	RefusalMessage    string          `json:"refusal_message"`
}

// plannedTask is one task the run would start with.
type plannedTask struct {
	ProjectName                 string `json:"project_name"`
	SchemaName                  string `json:"schema_name"`
	TableName                   string `json:"table_name"`
	NodeType                    string `json:"node_type"`
	Operation                   string `json:"operation"`
	PlanReason                  string `json:"plan_reason"`
	RebuildSeedKey              string `json:"rebuild_seed_key"`
	OverridesFullRefreshSetting bool   `json:"overrides_full_refresh_setting"`
	DependentsCheckMode         string `json:"dependents_check_mode"`
}

// scheduledNode is a node below the seed that refreshes on its own schedule.
type scheduledNode struct {
	NodeKey      string `json:"node_key"`
	ScheduleName string `json:"schedule_name"`
	Materialized string `json:"materialized"`
}

// replacesSeedTable reports whether the previewed seed load replaces its table
// in one commit instead of dropping it: a late_binding load whose table is not
// dropped first (Trino's seed load macro). An unset drops_seed_table_first reads
// false, so a run-controller that does not send it has its late_binding loads
// read as replaced.
func replacesSeedTable(r *runv1.PreviewSingleNodeRunResponse) bool {
	return r.GetDropSemantics() == "late_binding" && !r.GetDropsSeedTableFirst()
}

// toFullRefreshPlan renders r. A refusal's code is the CLI error code
// node full-refresh exits with for it.
func toFullRefreshPlan(r *runv1.PreviewSingleNodeRunResponse) fullRefreshPlan {
	p := fullRefreshPlan{
		ReleaseID: r.GetReleaseId(), PromotionSeq: r.GetPromotionSeq(), Operation: r.GetOperation(), DropSemantics: r.GetDropSemantics(),
		ReplacesSeedTable: replacesSeedTable(r),
		Tasks:             make([]plannedTask, 0, len(r.GetTasks())), RefreshOnSchedule: make([]scheduledNode, 0, len(r.GetRefreshOnSchedule())),
	}
	for _, t := range r.GetTasks() {
		p.Tasks = append(p.Tasks, plannedTask{
			ProjectName: t.GetProjectName(), SchemaName: t.GetSchemaName(), TableName: t.GetTableName(), NodeType: t.GetNodeType(),
			Operation: t.GetOperation(), PlanReason: t.GetPlanReason(), RebuildSeedKey: t.GetRebuildSeedKey(),
			OverridesFullRefreshSetting: t.GetOverridesFullRefreshSetting(), DependentsCheckMode: t.GetDependentsCheckMode(),
		})
	}
	for _, n := range r.GetRefreshOnSchedule() {
		p.RefreshOnSchedule = append(p.RefreshOnSchedule, scheduledNode{NodeKey: n.GetNodeKey(), ScheduleName: n.GetScheduleName(), Materialized: n.GetMaterialized()})
	}
	if ref := r.GetRefusal(); ref != nil {
		// A code name this client does not know is an unknown error, never OK,
		// whose status would carry no code at all.
		code := codes.Unknown
		if err := code.UnmarshalJSON([]byte(`"` + ref.GetCode() + `"`)); err != nil || code == codes.OK {
			code = codes.Unknown
		}
		p.Refused = true
		p.RefusalCode = string(output.FromGRPC(status.Error(code, ref.GetMessage())).Code)
		p.RefusalMessage = ref.GetMessage()
	}
	return p
}

// steps are the plan as the numbered steps an operator reads, for the full
// refresh of schema.table.
func (p fullRefreshPlan) steps(schema, table string) []string {
	if p.Refused {
		return []string{"This full refresh would be refused: " + p.RefusalMessage}
	}
	fqn := schema + "." + table
	var target *plannedTask
	var rebuilds []string
	for i, t := range p.Tasks {
		if t.RebuildSeedKey != "" {
			rebuilds = append(rebuilds, t.SchemaName+"."+t.TableName)
		} else if strings.EqualFold(t.SchemaName, schema) && strings.EqualFold(t.TableName, table) {
			target = &p.Tasks[i]
		}
	}
	var out []string
	if target == nil || target.NodeType != "dbt-seed" {
		out = append(out, "Drop "+fqn+" and build it again from scratch. Only this node runs."+
			"\n   Views that select from it may be missing or stale until their own models run again.")
		return out
	}
	if target.DependentsCheckMode == "" {
		out = append(out, "Load the CSV into "+fqn+".")
	} else {
		out = append(out, "Check what reads "+fqn+".")
		// On Trino continuo's seed load macro replaces the table in one
		// commit instead of dropping it.
		load := "Drop the table and load the CSV into a new one."
		if p.ReplacesSeedTable {
			load = "Replace the table with the CSV's rows in one commit, never dropping it."
		}
		if target.OverridesFullRefreshSetting {
			load += "\n   This seed sets +full_refresh: false. Your full refresh overrides it for this run only."
		}
		out = append(out, load)
	}
	if n := len(rebuilds); n > 0 {
		noun, pronoun, verb, their := "views", "They", "are", "their"
		if n == 1 {
			noun, pronoun, verb, their = "view", "It", "is", "its"
		}
		state := verb + " missing"
		if p.DropSemantics == "late_binding" {
			state = "may be stale"
		}
		out = append(out, fmt.Sprintf("Rebuild %d continuo %s: %s.\n   %s %s until %s rebuild ends.", n, noun, strings.Join(rebuilds, ", "), pronoun, state, their))
	}
	for _, b := range p.RefreshOnSchedule {
		if b.ScheduleName == "" {
			out = append(out, b.NodeKey+" refreshes only when run by hand.")
		} else {
			out = append(out, b.NodeKey+" refreshes on its own schedule ("+b.ScheduleName+").")
		}
	}
	return out
}

func (p fullRefreshPlan) writeHuman(w io.Writer, schema, table string) error {
	if _, err := fmt.Fprintf(w, "Full refresh %s.%s?\n\n", schema, table); err != nil {
		return err
	}
	for i, s := range p.steps(schema, table) {
		if _, err := fmt.Fprintf(w, "%d. %s\n", i+1, s); err != nil {
			return err
		}
	}
	return nil
}

// NewFullRefreshPreviewCommand builds `continuo node full-refresh-preview
// <project> <schema> <table> [source-run-id]`. It reads the run node
// full-refresh would create for the same arguments and creates no run.
func NewFullRefreshPreviewCommand(factory RunClientFactory, cfg *config.Config, stdout, stderr io.Writer) *cobra.Command {
	var acknowledged []string
	cmd := &cobra.Command{
		Use:   "full-refresh-preview <project> <schema> <table> [source-run-id]",
		Short: "Show what a full refresh of one dbt model or seed would run, without running it",
		Long: `Show what a full refresh of one dbt model or seed would run, without running it.

Use before "node full-refresh": show the user the plan, then ask them to approve
the full refresh with the same arguments. It is read-only and creates no run.

The plan is the run run-controller would create for the same request: each task
with its operation and plan reason, the continuo views a seed's full refresh
rebuilds in the same run, and the nodes below the seed that refresh only on
their own schedule. A model's full refresh is one task. A seed's full refresh
drops the seed's table and loads the CSV into a new one, even when the seed sets
+full_refresh: false: the request overrides the setting for that run
(overrides_full_refresh_setting on the seed's task). Before the load, its
dependents check looks at what reads the seed (dependents_check_mode "check"
stops the load on an object outside continuo that is not acknowledged). On
Trino (replaces_seed_table true) the seed's table is not dropped: continuo's
seed load macro replaces it with the CSV's rows in one commit. On Trino and
DuckDB (drop_semantics "late_binding") the views that read the seed stay and
may be stale, and continuo drops the acknowledged objects once the load has
succeeded.

When node full-refresh would refuse the request (a node the release does not
hold, a node type that cannot be rebuilt from scratch, --acknowledge on a node
that is not a seed, a source run that has not finished), the preview still
succeeds: "refused" is true, "refusal_code" is the error code node full-refresh
would exit with (not_found, usage or conflict) and "refusal_message" says why.

Arguments:
  <project>  The owning project name.
  <schema>   The schema name.
  <table>    The table (model or seed) name.
` + sourceRunArgDoc + `

Flags:
  --acknowledge <schema>.<name>  Repeatable. An object outside continuo that the
                                 seed's full refresh may drop, as for
                                 node full-refresh.

Output (stdout, JSON):
  {"release_id":string,"promotion_seq":number,"operation":string,"drop_semantics":string,
   "replaces_seed_table":boolean,
   "tasks":[{"project_name":string,"schema_name":string,"table_name":string,"node_type":string,
             "operation":string,"plan_reason":string,"rebuild_seed_key":string,
             "overrides_full_refresh_setting":boolean,"dependents_check_mode":string}],
   "refresh_on_schedule":[{"node_key":string,"schedule_name":string,"materialized":string}],
   "refused":boolean,"refusal_code":string,"refusal_message":string}
  release_id is the release the run would use. A task with a rebuild_seed_key
  rebuilds a continuo view the seed's load drops. drop_semantics is
  "schema_bound" when those views are missing until rebuilt, "late_binding" when
  they may be stale, and empty when no table is dropped. replaces_seed_table is
  true when the seed's load replaces its table in one commit instead of dropping
  it (Trino), and false otherwise. A node in
  refresh_on_schedule with an empty schedule_name is dormant and refreshes only
  when run by hand. tasks is empty when refused. Maintenance mode does not refuse
  a preview.

Errors:
  usage      (exit 2)  wrong number of arguments, or a request the server cannot parse (a malformed source run id)
  unavailable(exit 5)  run-controller is unreachable
  internal   (exit 6)  unexpected server error`,
		Example: `  continuo node full-refresh-preview finance analytics orders
  continuo node full-refresh-preview project-1 analytics seed_table_1 --acknowledge ext.finance_report`,
		Annotations: map[string]string{
			"output_schema": `{"release_id":"string","promotion_seq":"number","operation":"string","drop_semantics":"string","replaces_seed_table":"boolean","tasks":[{"project_name":"string","schema_name":"string","table_name":"string","node_type":"string","operation":"string","plan_reason":"string","rebuild_seed_key":"string","overrides_full_refresh_setting":"boolean","dependents_check_mode":"string"}],"refresh_on_schedule":[{"node_key":"string","schedule_name":"string","materialized":"string"}],"refused":"boolean","refusal_code":"string","refusal_message":"string"}`,
			"exit_codes":    `[0,2,5,6]`,
			// The chat may name the objects to acknowledge, as it may for node full-refresh.
			"chat_flags": "acknowledge",
		},
		Args: nodeTargetArgs("full-refresh-preview", stdout, stderr),
		RunE: func(cmd *cobra.Command, args []string) error {
			target := parseNodeTarget(args)
			ctx, cancel := context.WithTimeout(cmd.Context(), cfg.Timeout)
			defer cancel()

			c, err := factory(ctx, cfg.RunControllerEndpoint)
			if err != nil {
				return emit(stdout, stderr, cfg.Human, output.FromGRPC(err))
			}
			defer func() { _ = c.Close() }()

			resp, err := c.PreviewNodeFullRefresh(ctx, target.project, target.schema, target.table, target.sourceRunID, acknowledged)
			if err != nil {
				return emit(stdout, stderr, cfg.Human, output.FromGRPC(err))
			}
			plan := toFullRefreshPlan(resp)
			if cfg.Human {
				return plan.writeHuman(stderr, target.schema, target.table)
			}
			return output.EmitSuccess(stdout, plan)
		},
	}
	cmd.Flags().StringArrayVar(&acknowledged, "acknowledge", nil,
		"an object outside continuo that the seed's full refresh may drop, as <schema>.<name>; repeat for each object the stopped load listed")
	cmd.SilenceErrors = true
	cmd.SilenceUsage = true
	return cmd
}
