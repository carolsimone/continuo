// @vitest-environment jsdom
import { afterEach, beforeEach, describe, it, expect, vi } from 'vitest';
import { render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import FullRefreshConfirmDialog from '../../src/client/FullRefreshConfirmDialog';
import type { RunPreview } from '../../src/client/full-refresh-plan';

const mockFetch = vi.fn();
beforeEach(() => {
  mockFetch.mockReset();
  vi.stubGlobal('fetch', mockFetch);
});
afterEach(() => vi.unstubAllGlobals());

function jsonResp(body: unknown, status = 200) {
  return Promise.resolve({ ok: status >= 200 && status < 300, status, json: async () => body } as Response);
}

// SEED_PLAN is an operator's full refresh of analytics.seed_table_1, which sets
// +full_refresh: false, on Postgres.
const SEED_PLAN: RunPreview = {
  release_id: 'rel-9', operation: 'full_refresh', drop_semantics: 'schema_bound', replaces_seed_table: false,
  tasks: [
    {
      project_name: 'project-1', schema_name: 'analytics', table_name: 'seed_table_1', node_type: 'dbt-seed', operation: 'run',
      plan_reason: 'full refresh requested by an operator; +full_refresh: false is overridden for this run, so the table is dropped and created again',
      rebuild_seed_key: '', overrides_full_refresh_setting: true, dependents_check_mode: 'check',
    },
    {
      project_name: 'project-1', schema_name: 'analytics', table_name: 'v_seed_latest', node_type: 'dbt-model', operation: 'run',
      plan_reason: 'rebuild: dropped by the load of analytics.seed_table_1', rebuild_seed_key: 'analytics.seed_table_1',
      overrides_full_refresh_setting: false, dependents_check_mode: '',
    },
    {
      project_name: 'project-1', schema_name: 'analytics', table_name: 'v_seed_summary', node_type: 'dbt-model', operation: 'run',
      plan_reason: 'rebuild: dropped by the load of analytics.seed_table_1', rebuild_seed_key: 'analytics.seed_table_1',
      overrides_full_refresh_setting: false, dependents_check_mode: '',
    },
  ],
  refresh_on_schedule: [{ node_key: 'analytics.orders_daily', schedule_name: 'daily', materialized: 'table' }],
  refusal: null,
};

function renderSeedDialog(over: { sourceRunId?: string; objects?: string[] } = {}) {
  const onConfirm = vi.fn();
  render(
    <FullRefreshConfirmDialog
      fqn="project-1.analytics.seed_table_1" project="project-1" schema="analytics" table="seed_table_1" seed
      sourceRunId={over.sourceRunId} objects={over.objects} onConfirm={onConfirm} onClose={() => {}}
    />,
  );
  return onConfirm;
}

describe('FullRefreshConfirmDialog', () => {
  it('shows the plan run-controller would make as numbered steps, before the operator confirms', async () => {
    mockFetch.mockImplementation(() => jsonResp(SEED_PLAN));
    const onConfirm = renderSeedDialog({ objects: ['ext.finance_report'] });

    const steps = await screen.findByRole('list', { name: /what this full refresh does/i });
    const items = within(steps).getAllByRole('listitem').map(li => li.textContent);
    expect(items).toEqual([
      'Check what reads analytics.seed_table_1.',
      'Drop the table and load the CSV into a new one.This seed sets +full_refresh: false. Your full refresh overrides it for this run only.',
      'Rebuild 2 continuo views: analytics.v_seed_latest, analytics.v_seed_summary.They are missing until their rebuild ends.',
      'analytics.orders_daily refreshes on its own schedule (daily).',
    ]);
    expect(mockFetch.mock.calls[0][0]).toBe('/api/nodes/project-1/analytics/seed_table_1/run-preview?operation=full_refresh');
    expect(screen.getByRole('dialog')).not.toHaveTextContent('--full-refresh');
    expect(onConfirm).not.toHaveBeenCalled();

    await userEvent.click(screen.getByRole('checkbox', { name: 'ext.finance_report' }));
    await userEvent.click(screen.getByRole('button', { name: /^full refresh$/i }));
    expect(onConfirm).toHaveBeenCalledWith(['ext.finance_report']);
  });

  it('previews on the release of the run it rebuilds from', async () => {
    mockFetch.mockImplementation(() => jsonResp(SEED_PLAN));
    renderSeedDialog({ sourceRunId: 'run-7' });
    await screen.findByRole('list', { name: /what this full refresh does/i });
    expect(mockFetch.mock.calls[0][0]).toBe('/api/nodes/project-1/analytics/seed_table_1/run-preview?operation=full_refresh&source_run_id=run-7');
  });

  it('says the plan could not be read when the preview fails, and still lets the operator confirm', async () => {
    mockFetch.mockImplementation(() => jsonResp({ error: 'boom' }, 500));
    const onConfirm = renderSeedDialog();

    expect(await screen.findByText(/could not read the plan of this full refresh/i)).toBeInTheDocument();
    expect(screen.queryByRole('list', { name: /what this full refresh does/i })).toBeNull();
    expect(screen.getByRole('dialog')).toHaveTextContent(/continuo views that read it are rebuilt in the same run/i);
    expect(screen.getByRole('dialog')).not.toHaveTextContent('--full-refresh');
    await userEvent.click(screen.getByRole('button', { name: /^full refresh$/i }));
    expect(onConfirm).toHaveBeenCalledWith([]);
  });

  it('keeps Full refresh disabled while the plan loads, and enables it when the read gives up after 10 s', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    try {
      let aborted = false;
      mockFetch.mockImplementation((_url: string, init?: RequestInit) => new Promise<Response>((_res, rej) => {
        init?.signal?.addEventListener('abort', () => { aborted = true; rej(new DOMException('aborted', 'AbortError')); });
      }));
      const onConfirm = renderSeedDialog();

      expect(screen.getByText(/reading the plan/i)).toBeInTheDocument();
      expect(screen.getByRole('button', { name: /^full refresh$/i })).toBeDisabled();
      expect(screen.getByRole('button', { name: /cancel/i })).toBeEnabled();

      await vi.advanceTimersByTimeAsync(10_000);
      expect(aborted).toBe(true);
      expect(await screen.findByText(/could not read the plan of this full refresh/i)).toBeInTheDocument();
      const confirm = screen.getByRole('button', { name: /^full refresh$/i });
      expect(confirm).toBeEnabled();
      confirm.click();
      expect(onConfirm).toHaveBeenCalledWith([]);
    } finally {
      vi.useRealTimers();
    }
  });

  it('warns about the views that read a model when its plan cannot be read', async () => {
    mockFetch.mockImplementation(() => jsonResp({ error: 'boom' }, 500));
    render(
      <FullRefreshConfirmDialog fqn="p.mart.orders" project="p" schema="mart" table="orders" onConfirm={() => {}} onClose={() => {}} />,
    );
    expect(await screen.findByText(/could not read the plan/i)).toBeInTheDocument();
    expect(screen.getByRole('dialog')).toHaveTextContent('Views that select from it may be missing or stale until their own models run again.');
  });

  it('says why the run would be refused', async () => {
    mockFetch.mockImplementation(() => jsonResp({
      ...SEED_PLAN, tasks: [], refresh_on_schedule: [], refusal: { code: 'NOT_FOUND', message: 'runplan: the node is not in the release' },
    }));
    renderSeedDialog();
    await waitFor(() =>
      expect(screen.getByRole('dialog')).toHaveTextContent('This full refresh would be refused: runplan: the node is not in the release'));
  });
});
