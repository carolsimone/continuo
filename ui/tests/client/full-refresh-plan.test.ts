import { describe, it, expect } from 'vitest';
import { planSteps, type RunPreview } from '../../src/client/full-refresh-plan';

const seedTask = {
  project_name: 'project-1', schema_name: 'analytics', table_name: 'seed_table_1', node_type: 'dbt-seed',
  operation: 'run', plan_reason: 'full refresh requested by an operator; +full_refresh: false is overridden for this run, so the table is dropped and created again',
  rebuild_seed_key: '', overrides_full_refresh_setting: true, dependents_check_mode: 'check',
};
const rebuild = (table: string) => ({
  project_name: 'project-1', schema_name: 'analytics', table_name: table, node_type: 'dbt-model', operation: 'run',
  plan_reason: 'rebuild: dropped by the load of analytics.seed_table_1', rebuild_seed_key: 'analytics.seed_table_1',
  overrides_full_refresh_setting: false, dependents_check_mode: '',
});

function preview(over: Partial<RunPreview>): RunPreview {
  return {
    release_id: 'rel-9', operation: 'full_refresh', drop_semantics: 'schema_bound', replaces_seed_table: false,
    tasks: [], refresh_on_schedule: [], refusal: null, ...over,
  };
}

describe('planSteps', () => {
  it('reads a seed full refresh that overrides +full_refresh: false as the steps of the run', () => {
    const steps = planSteps(preview({
      tasks: [seedTask, rebuild('v_seed_latest'), rebuild('v_seed_summary')],
      refresh_on_schedule: [{ node_key: 'analytics.orders_daily', schedule_name: 'daily', materialized: 'table' }],
    }), 'analytics', 'seed_table_1');

    expect(steps).toEqual([
      { text: 'Check what reads analytics.seed_table_1.' },
      {
        text: 'Drop the table and load the CSV into a new one.',
        detail: 'This seed sets +full_refresh: false. Your full refresh overrides it for this run only.',
      },
      {
        text: 'Rebuild 2 continuo views: analytics.v_seed_latest, analytics.v_seed_summary.',
        detail: 'They are missing until their rebuild ends.',
      },
      { text: 'analytics.orders_daily refreshes on its own schedule (daily).' },
    ]);
  });

  it('says the seed load macro replaces the table on Trino and a rebuilt view may be stale, and names a dormant node as run by hand', () => {
    const steps = planSteps(preview({
      drop_semantics: 'late_binding',
      replaces_seed_table: true,
      tasks: [{ ...seedTask, overrides_full_refresh_setting: false, dependents_check_mode: 'report' }, rebuild('v_seed_summary')],
      refresh_on_schedule: [{ node_key: 'analytics.orders_dormant', schedule_name: '', materialized: 'table' }],
    }), 'analytics', 'seed_table_1');

    expect(steps).toEqual([
      { text: 'Check what reads analytics.seed_table_1.' },
      { text: "Replace the table with the CSV's rows in one commit, never dropping it." },
      { text: 'Rebuild 1 continuo view: analytics.v_seed_summary.', detail: 'It may be stale until its rebuild ends.' },
      { text: 'analytics.orders_dormant refreshes only when run by hand.' },
    ]);
  });

  it('says a DuckDB load drops the table, though its rebuilt views may be stale as on Trino', () => {
    const steps = planSteps(preview({
      drop_semantics: 'late_binding',
      replaces_seed_table: false,
      tasks: [seedTask, rebuild('v_seed_summary')],
    }), 'analytics', 'seed_table_1');

    expect(steps).toEqual([
      { text: 'Check what reads analytics.seed_table_1.' },
      {
        text: 'Drop the table and load the CSV into a new one.',
        detail: 'This seed sets +full_refresh: false. Your full refresh overrides it for this run only.',
      },
      { text: 'Rebuild 1 continuo view: analytics.v_seed_summary.', detail: 'It may be stale until its rebuild ends.' },
    ]);
  });

  it('reads a model full refresh as one step', () => {
    const steps = planSteps(preview({
      drop_semantics: '',
      tasks: [{ ...rebuild('orders'), rebuild_seed_key: '', plan_reason: '', operation: 'full_refresh', schema_name: 'mart' }],
    }), 'mart', 'orders');

    expect(steps).toEqual([{
      text: 'Drop mart.orders and build it again from scratch. Only this node runs.',
      detail: 'Views that select from it may be missing or stale until their own models run again.',
    }]);
  });

  it('reads a refusal as the one step', () => {
    const steps = planSteps(preview({ refusal: { code: 'NOT_FOUND', message: 'runplan: the node is not in the release' } }), 'mart', 'ghost');
    expect(steps).toEqual([{ text: 'This full refresh would be refused: runplan: the node is not in the release' }]);
  });
});
