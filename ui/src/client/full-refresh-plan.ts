// The plan of a single-node run, as run-controller's PreviewSingleNodeRun
// returns it through GET /api/nodes/:project/:schema/:table/run-preview, and the
// steps an operator reads before confirming a full refresh.

export interface PlannedTask {
  project_name: string;
  schema_name: string;
  table_name: string;
  node_type: string;
  operation: string;
  plan_reason: string;
  // The "<schema>.<table>" of the seed whose load drops the view this task
  // rebuilds; empty on every other task.
  rebuild_seed_key: string;
  overrides_full_refresh_setting: boolean;
  // "check" on a seed's load that creates its table again; empty otherwise.
  dependents_check_mode: string;
}

export interface ScheduledNode {
  node_key: string;
  // Empty for a dormant node, which runs only by hand.
  schedule_name: string;
  materialized: string;
}

export interface RunPreview {
  release_id: string;
  operation: string;
  // "schema_bound" (dropped views are missing until rebuilt), "late_binding"
  // (they may be stale) or empty when no table is dropped.
  drop_semantics: string;
  // True when the seed's load replaces its table in one commit instead of
  // dropping it (Trino's seed load macro).
  replaces_seed_table: boolean;
  tasks: PlannedTask[];
  refresh_on_schedule: ScheduledNode[];
  refusal: { code: string; message: string } | null;
}

export interface PlanStep {
  text: string;
  detail?: string;
}

// MODEL_VIEWS_WARNING is what a full refresh of a model does to the views that
// select from it, which no run of the refresh rebuilds.
export const MODEL_VIEWS_WARNING = 'Views that select from it may be missing or stale until their own models run again.';

// fetchFullRefreshPreview reads the plan of a full refresh of the node: on the
// latest release, or on the release of sourceRunId when given. signal aborts
// the read.
export function fetchFullRefreshPreview(
  project: string, schema: string, table: string, sourceRunId: string | null | undefined, signal: AbortSignal,
): Promise<RunPreview> {
  const params = new URLSearchParams({ operation: 'full_refresh' });
  if (sourceRunId) params.set('source_run_id', sourceRunId);
  const path = [project, schema, table].map(encodeURIComponent).join('/');
  return fetch(`/api/nodes/${path}/run-preview?${params}`, { signal })
    .then(r => (r.ok ? r.json() : Promise.reject(new Error(`HTTP ${r.status}`))));
}

// planSteps reads the plan of a full refresh of schema.table as the numbered
// steps of the run: for a seed, the dependents check, the load, the continuo
// views rebuilt and the nodes below that refresh on their own schedule; for a
// model, its one rebuild; for a refused run, the refusal.
export function planSteps(plan: RunPreview, schema: string, table: string): PlanStep[] {
  if (plan.refusal) return [{ text: `This full refresh would be refused: ${plan.refusal.message}` }];
  const fqn = `${schema}.${table}`;
  const same = (a: string, b: string) => a.toLowerCase() === b.toLowerCase();
  const target = plan.tasks.find(t => t.rebuild_seed_key === '' && same(t.schema_name, schema) && same(t.table_name, table));
  if (!target || target.node_type !== 'dbt-seed') {
    return [{
      text: `Drop ${fqn} and build it again from scratch. Only this node runs.`,
      detail: MODEL_VIEWS_WARNING,
    }];
  }
  const steps: PlanStep[] = [];
  // On Trino continuo's seed load macro replaces the table in one commit
  // instead of dropping it.
  const load = plan.replaces_seed_table
    ? "Replace the table with the CSV's rows in one commit, never dropping it."
    : 'Drop the table and load the CSV into a new one.';
  if (target.dependents_check_mode === '') {
    steps.push({ text: `Load the CSV into ${fqn}.` });
  } else {
    steps.push({ text: `Check what reads ${fqn}.` });
    steps.push(target.overrides_full_refresh_setting
      ? { text: load, detail: 'This seed sets +full_refresh: false. Your full refresh overrides it for this run only.' }
      : { text: load });
  }
  const rebuilds = plan.tasks.filter(t => t.rebuild_seed_key !== '').map(t => `${t.schema_name}.${t.table_name}`);
  if (rebuilds.length > 0) {
    const one = rebuilds.length === 1;
    const state = plan.drop_semantics === 'late_binding' ? 'may be stale' : one ? 'is missing' : 'are missing';
    steps.push({
      text: `Rebuild ${rebuilds.length} continuo ${one ? 'view' : 'views'}: ${rebuilds.join(', ')}.`,
      detail: `${one ? 'It' : 'They'} ${state} until ${one ? 'its' : 'their'} rebuild ends.`,
    });
  }
  for (const n of plan.refresh_on_schedule) {
    steps.push({
      text: n.schedule_name
        ? `${n.node_key} refreshes on its own schedule (${n.schedule_name}).`
        : `${n.node_key} refreshes only when run by hand.`,
    });
  }
  return steps;
}
