// @vitest-environment jsdom
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { fireEvent, render, screen } from '@testing-library/react';
import { MemoryRouter } from 'react-router';
import RemediationPanel from '../../src/client/RemediationPanel';
import type { Task } from '../../src/client/types';
import { anAttempt, EVERY_STAGE_KNOWN } from './fixtures/attempt-telemetry';
import RunTable from './fixtures/RunTable';

// The label of a sub-row stands apart from the row before it. A row with no edge that shows
// lends it the space at its bottom. The colour of an open try's row and the divider under an
// attempt are such an edge, so there the space has to be the sub-row's own.
const stylesheet = readFileSync(join(import.meta.dirname, '../../src/client/styles.css'), 'utf8');

const failedFix = {
  id: 'fix-1', source: 's3://bucket/key.sql', release_id: 'rel-abc', node_id: 'finance.analytics.orders',
  error_signature: 'syntax error', round: 1, try: 1, status: 'failed', confidence: 'high', rationale: 'Adds the column.',
  proposed_sql_uri: '', diff_uri: '', candidate_fix_sql_uri: '', candidate_fix_diff_uri: '', source_resolved: true,
  repo: 'org/repo', commit_sha: 'abc123', file_path: 'models/orders.sql', model: 'orders', created_at: '2026-06-24T10:00:00Z',
  pr_url: '', pr_number: 0, pr_state: '', pr_opened_at: '', pr_opened_by: '', pr_closed_at: '', release_check_id: '', verify_error: '',
  release_checks: [{ project: 'finance', kind: 'dbt', check_id: 'verify-1', phase: 'failed', activated_at: '', error: '' }],
};

let style: HTMLStyleElement;
beforeEach(() => {
  style = document.head.appendChild(document.createElement('style'));
  style.textContent = stylesheet;
  vi.stubGlobal('fetch', async (input: RequestInfo | URL) => new Response(JSON.stringify(
    String(input).startsWith('/api/remediation/fixes') ? { fixes: [failedFix] } : { projects: [] })));
});
afterEach(() => {
  style.remove();
  vi.unstubAllGlobals();
});

const spaceAbove = (label: string) => getComputedStyle(screen.getByText(label).closest('td')!).paddingTop;

it('puts a space above the release checks of a try while the try is open', async () => {
  render(<MemoryRouter><RemediationPanel /></MemoryRouter>);
  fireEvent.click(await screen.findByText('rel-abc'));
  expect(spaceAbove('release check')).toBe('0px');

  const toggle = screen.getByRole('button', { name: 'Details of round 1, try 1' });
  fireEvent.click(toggle);
  expect(spaceAbove('release check')).toBe('7px');

  fireEvent.click(toggle);
  expect(spaceAbove('release check')).toBe('0px');
});

it('puts a space above the outside objects of an attempt, open or closed', () => {
  const seed: Task = {
    task_id: 'seed', project_name: 'core', schema_name: 'a', table_name: 'seed_fx_rates', job_name: 'seed',
    status: 'failed', attempt: 0, max_retries: 2, created_at: null,
  };
  const stopped = anAttempt({
    task_id: 'seed', attempt: 0, job_name: 'seed-0', status: 'failed', telemetry: EVERY_STAGE_KNOWN,
    dependents_check: {
      drop_semantics: 'cascade', completeness: 'complete', checked: true, drops: [],
      dependents: [{ schema: 'bi', name: 'churn', kind: 'view', owner: 'bi_owner', depth: 1, allowed: false }],
    },
  });
  render(<RunTable tasks={[seed]} attemptsByTask={new Map([['seed', [stopped]]])} edges={[]}
    expandedProjects={new Set(['core'])} onProjectToggle={() => {}} />);
  fireEvent.click(screen.getByText('seed_fx_rates').closest('tr')!);
  expect(spaceAbove('outside objects')).toBe('7px');

  fireEvent.click(screen.getByRole('button', { name: 'Stages of attempt 1' }));
  expect(spaceAbove('outside objects')).toBe('7px');
});
