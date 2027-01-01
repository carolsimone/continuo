// @vitest-environment jsdom
import { afterEach, describe, it, expect, vi } from 'vitest';
import { fireEvent, render, screen } from '@testing-library/react';
import { NodeResultsTable } from './node-results';
import type { NodeValidationResult } from './types';

const node = (over: Partial<NodeValidationResult> = {}): NodeValidationResult => ({
  node_id: 'model.core.orders', status: 'failed', stage: 'validation', ...over,
});

describe('NodeResultsTable', () => {
  it('shows an empty state and no table when there are no results', () => {
    render(<NodeResultsTable perNode={[]} />);
    expect(screen.getByText('No per-node results.')).toBeInTheDocument();
    expect(screen.queryByRole('table')).toBeNull();
  });

  it('groups by stage and renders node/status/duration/log columns without a Fix column when fixCell is omitted', () => {
    render(<NodeResultsTable perNode={[
      node({ stage: 'compile', node_id: 'core', status: 'failed' }),
      node({ stage: 'validation', node_id: 'model.core.orders', status: 'ok', duration_ms: 1234, dbt_log_uri: 's3://b/x.log' }),
    ]} />);
    expect(screen.getByText('Compilation')).toBeInTheDocument();
    expect(screen.getByText('Validation')).toBeInTheDocument();
    expect(screen.getByText('model.core.orders')).toBeInTheDocument();
    expect(screen.getByText('1234 ms')).toBeInTheDocument();
    expect(screen.getByText('view')).toBeInTheDocument();
    // No fixCell was given, so no Fix column header anywhere in the table.
    expect(screen.queryByText('Fix')).toBeNull();
  });

  it('renders a Fix column filled by fixCell when one is given', () => {
    render(<NodeResultsTable
      perNode={[node({ stage: 'validation', node_id: 'model.core.orders' })]}
      fixCell={(stage, n) => <span>fix-for-{stage}-{n.node_id}</span>}
    />);
    expect(screen.getByText('Fix')).toBeInTheDocument();
    expect(screen.getByText('fix-for-validation-model.core.orders')).toBeInTheDocument();
  });

  it('shows a dash for duration and log when a node carries neither', () => {
    render(<NodeResultsTable perNode={[node({ duration_ms: undefined, dbt_log_uri: undefined })]} />);
    const dashes = screen.getAllByText('—');
    expect(dashes.length).toBe(2);
  });

  it('shows a parse row\'s own diagnostic in the Log column when it carries no log', () => {
    render(<NodeResultsTable perNode={[node({
      stage: 'parse',
      node_id: 'analytics.fx',
      status: 'failed',
      file_path: 'models/fx.sql',
      detail: 'Expecting ). Line 3, Col: 12.\n  select a b',
    })]} />);
    expect(screen.getByText(/Expecting \)\. Line 3, Col: 12\./)).toBeInTheDocument();
    // The diagnostic replaces the log cell's viewer, not the em dash placeholder
    // of a row that has neither.
    expect(screen.queryByText('view')).toBeNull();
    expect(screen.getAllByText('—').length).toBe(1); // duration only
  });

  it('shows what a failed node said and its log when a row carries both', () => {
    render(<NodeResultsTable perNode={[node({
      dbt_log_uri: 's3://b/x.log',
      detail: 'orders.code: the SQL gives varchar(50), the contract allows varchar(10). Make the size in the contract 50, or remove the size.',
    })]} />);
    expect(screen.getByText(/the SQL gives varchar\(50\), the contract allows varchar\(10\)/)).toBeInTheDocument();
    expect(screen.getByText('view')).toBeInTheDocument();
  });

  it('labels a dbt-test row and words its failure as "does not bind", leaving a model row as ok', () => {
    render(<NodeResultsTable perNode={[
      node({
        node_id: 'test.service_2.not_null_tbind_amount_eur.9f',
        status: 'failed',
        node_type: 'dbt-test',
        stage: 'validation',
      }),
      node({ node_id: 'e2e_schema.tbind', status: 'ok', node_type: 'dbt-model', stage: 'validation' }),
    ]} />);
    expect(screen.getByText('test')).toBeInTheDocument();
    expect(screen.getByText('does not bind')).toBeInTheDocument();
    expect(screen.getByText('ok')).toBeInTheDocument();
    expect(screen.queryByText('failed')).toBeNull();
  });

  it('words a passing dbt-test row as "binds"', () => {
    render(<NodeResultsTable perNode={[
      node({
        node_id: 'test.service_2.not_null_tbind_amount_eur.9f',
        status: 'ok',
        node_type: 'dbt-test',
        stage: 'validation',
      }),
    ]} />);
    expect(screen.getByText('test')).toBeInTheDocument();
    expect(screen.getByText('binds')).toBeInTheDocument();
  });
});

describe('NodeResultsTable log of a node continuo keeps no copy of', () => {
  afterEach(() => vi.unstubAllGlobals());

  // serve answers each log the browser fetches as the ui would: the text and
  // status the route gives, by its path.
  const serve = (routes: Record<string, { status: number; text: string }>) =>
    vi.stubGlobal('fetch', async (input: RequestInfo | URL) => {
      const r = routes[String(input)] ?? { status: 404, text: 'no such route' };
      return new Response(r.text, { status: r.status });
    });

  it('opens a succeeded node\'s log through the worker, by its attempt', async () => {
    serve({ '/api/attempts/a-1/log': { status: 200, text: '1 of 1 OK created sql table model orders\n' } });
    render(<NodeResultsTable perNode={[node({ status: 'ok', attempt_id: 'a-1' })]} />);
    expect(screen.getByText('open full log ↗')).toHaveAttribute('href', '/api/attempts/a-1/log');
    fireEvent.click(screen.getByText('view'));
    expect(await screen.findByText(/1 of 1 OK created sql table model orders/)).toBeInTheDocument();
  });

  it('names where the log lies in the bucket when the worker is offline', async () => {
    serve({ '/api/attempts/a-1/log': { status: 409, text:
      'The worker w1 is offline, so continuo cannot read this log now.\nThe full log lies in your bucket at s3://acme-logs/continuo-logs/val-1/a-1/dbt-job.log\n' } });
    render(<NodeResultsTable perNode={[node({ status: 'ok', attempt_id: 'a-1' })]} />);
    fireEvent.click(screen.getByText('view'));
    expect(await screen.findByText(/lies in your bucket at s3:\/\/acme-logs\/continuo-logs\/val-1\/a-1\/dbt-job\.log/)).toBeInTheDocument();
  });

  it('shows only the first 256 KiB of a long log inline and stops reading the rest', async () => {
    const filler = 'a printed row of the model\n'.repeat(40000); // about 1 MiB
    let cancelled = false;
    vi.stubGlobal('fetch', async () => {
      const bytes = new TextEncoder().encode('the first line\n' + filler + 'the last line\n');
      let at = 0;
      const body = new ReadableStream<Uint8Array>({
        pull(c) {
          if (at >= bytes.length) { c.close(); return; }
          c.enqueue(bytes.slice(at, at + 65536));
          at += 65536;
        },
        cancel() { cancelled = true; },
      });
      return new Response(body, { status: 200 });
    });
    render(<NodeResultsTable perNode={[node({ status: 'ok', attempt_id: 'a-1' })]} />);
    fireEvent.click(screen.getByText('view'));
    expect(await screen.findByText(/only the first 256 KiB/i)).toBeInTheDocument();
    const shown = document.querySelector('pre.log-block')!.textContent!;
    expect(shown.startsWith('the first line\n')).toBe(true);
    expect(shown).not.toContain('the last line');
    expect(new TextEncoder().encode(shown).length).toBeLessThanOrEqual(256 * 1024);
    expect(cancelled).toBe(true);
  });

  it('prefers continuo\'s copy of a failed node\'s log over the read through the worker', () => {
    render(<NodeResultsTable perNode={[node({ dbt_log_uri: 's3://b/x.log', attempt_id: 'a-1' })]} />);
    expect(screen.getByText('open full log ↗')).toHaveAttribute('href', '/api/logs?key=s3%3A%2F%2Fb%2Fx.log');
  });
});
