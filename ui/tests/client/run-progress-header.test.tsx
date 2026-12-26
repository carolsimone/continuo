// @vitest-environment jsdom
import { describe, it, expect } from 'vitest';
import { render, screen } from '@testing-library/react';
import { MemoryRouter } from 'react-router';
import RunProgressHeader from '../../src/client/RunProgressHeader';
import type { Task, TaskAttempt } from '../../src/client/types';
import {
  anAttempt, CONTINUO_LEASE_WAIT_UNKNOWN, EVERY_STAGE_KNOWN, IN_KUBERNETES_START, NO_BREAKDOWN, NOTHING_KEPT,
} from './fixtures/attempt-telemetry';

const t = (status: string): Task => ({
  task_id: Math.random().toString(), project_name: 'core', schema_name: 'a', table_name: 'x',
  job_name: 'j', status, attempt: 0, max_retries: 2, created_at: null,
});

describe('RunProgressHeader', () => {
  it('counts each status bucket and computes percent complete', () => {
    render(<RunProgressHeader run={null} attempts={[]} tasks={[t('succeeded'), t('succeeded'), t('running'), t('failed'), t('pending')]} />);
    expect(screen.getByTestId('count-succeeded')).toHaveTextContent('2');
    expect(screen.getByTestId('count-running')).toHaveTextContent('1');
    expect(screen.getByTestId('count-failed')).toHaveTextContent('1');
    expect(screen.getByTestId('count-pending')).toHaveTextContent('1');
    // done = succeeded+failed = 3 of 5 = 60%
    expect(screen.getByTestId('run-progress-pct')).toHaveTextContent('60%');
  });

  it('counts dispatched and queued tasks on their own, before running, and not toward completion', () => {
    const { container } = render(<RunProgressHeader run={null} attempts={[]} tasks={[t('dispatched'), t('queued'), t('queued'), t('running'), t('succeeded')]} />);
    expect(screen.getByTestId('count-dispatched')).toHaveTextContent('1');
    expect(screen.getByTestId('count-queued')).toHaveTextContent('2');
    expect(screen.getByTestId('count-pending')).toHaveTextContent('0');
    expect(screen.getByTestId('run-progress-pct')).toHaveTextContent('20%');
    const order = [...container.querySelectorAll('.rp-count b')].map((b) => b.getAttribute('data-testid'));
    expect(order.indexOf('count-queued')).toBe(order.indexOf('count-stopping') - 1);
    expect(order.indexOf('count-dispatched')).toBe(order.indexOf('count-queued') - 1);
  });

  it('counts a stopping task in its own bucket, just before running, and not toward completion', () => {
    const { container } = render(<RunProgressHeader run={null} attempts={[]} tasks={[t('stopping'), t('stopping'), t('running'), t('cancelled'), t('succeeded')]} />);
    expect(screen.getByTestId('count-stopping')).toHaveTextContent('2');
    expect(screen.getByTestId('count-pending')).toHaveTextContent('0');
    // done = cancelled + succeeded = 2 of 5 = 40%
    expect(screen.getByTestId('run-progress-pct')).toHaveTextContent('40%');
    const order = [...container.querySelectorAll('.rp-count b')].map((b) => b.getAttribute('data-testid'));
    expect(order.indexOf('count-stopping')).toBe(order.indexOf('count-running') - 1);
    expect(container.querySelectorAll('.rp-stopping').length).toBeGreaterThan(0);
  });

  it('counts cancelled separately and toward completion, not as pending', () => {
    render(<RunProgressHeader run={null} attempts={[]} tasks={[t('succeeded'), t('cancelled')]} />);
    expect(screen.getByTestId('count-cancelled')).toHaveTextContent('1');
    expect(screen.getByTestId('count-pending')).toHaveTextContent('0');
    // a cancelled task is terminal: done = succeeded + cancelled = 2 of 2 = 100%
    expect(screen.getByTestId('run-progress-pct')).toHaveTextContent('100%');
  });

  it('draws no bar segment for a status with no tasks, yet still counts it', () => {
    const { container } = render(<RunProgressHeader run={null} attempts={[]} tasks={[t('succeeded'), t('running')]} />);
    expect(container.querySelector('.rp-seg.rp-failed')).toBeNull();
    expect(container.querySelector('.rp-seg.rp-succeeded')).not.toBeNull();
    expect(screen.getByTestId('count-failed')).toHaveTextContent('0');
  });

  it('groups the thousands of a large run in its total too', () => {
    const tasks = Array.from({ length: 2000 }, () => t('succeeded'));
    render(<RunProgressHeader run={null} attempts={[]} tasks={tasks} />);
    expect(screen.getByText('2,000 of 2,000 nodes complete')).toBeInTheDocument();
  });

  it('says node for a run of one task, as the Runs card does', () => {
    render(<RunProgressHeader run={null} attempts={[]} tasks={[t('running')]} />);
    expect(screen.getByText('0 of 1 node complete')).toBeInTheDocument();
  });

  it('marks the failed count when a task failed', () => {
    const { container } = render(<RunProgressHeader run={null} attempts={[]} tasks={[t('failed'), t('running')]} />);
    expect(container.querySelector('.rp-count--alert')).toHaveTextContent('1 failed');
  });

  it('reads the same percentage as the Runs card for a share that rounds on a floating-point edge', () => {
    const tasks = [...Array.from({ length: 23 }, () => t('succeeded')), ...Array.from({ length: 17 }, () => t('pending'))];
    render(<RunProgressHeader run={null} attempts={[]} tasks={tasks} />);
    expect(screen.getByTestId('run-progress-pct')).toHaveTextContent('58%');
  });

  it('links a run to its release', () => {
    render(<MemoryRouter><RunProgressHeader run={null} attempts={[]} tasks={[]} releaseId="rel-a1b2c3d-201" /></MemoryRouter>);
    expect(screen.getByRole('link', { name: 'rel-a1b2c3d-201' })).toHaveAttribute('href', '/releases/rel-a1b2c3d-201');
  });

  it('shows no release link when the run has no release', () => {
    render(<MemoryRouter><RunProgressHeader run={null} attempts={[]} tasks={[]} releaseId={null} /></MemoryRouter>);
    expect(screen.queryByRole('link')).toBeNull();
    expect(screen.queryByText(/Release/)).toBeNull();
  });
});

describe('RunProgressHeader — node time', () => {
  // A run of 1m 10.500s.
  const ended = {
    status: 'succeeded', created_at: '2026-12-24T06:00:00.000Z', completed_at: '2026-12-24T06:01:10.500Z',
  } as const;
  const goingOn = { status: 'running', created_at: '2026-12-24T06:00:00.000Z', completed_at: null } as const;

  function nodeTime(run: typeof ended | typeof goingOn | null, attempts: TaskAttempt[]) {
    const { container } = render(<RunProgressHeader tasks={[t('succeeded')]} run={run} attempts={attempts} />);
    return {
      what: container.querySelector('.node-time__what')?.textContent,
      systems: Array.from(container.querySelectorAll('.system-name'), (name) => name.textContent),
    };
  }

  it('says how long the run took, and what each system spent of the time of its nodes', () => {
    const shown = nodeTime(ended, [
      anAttempt({ task_id: 't1', telemetry: EVERY_STAGE_KNOWN }), anAttempt({ task_id: 't2', telemetry: EVERY_STAGE_KNOWN }),
    ]);
    expect(shown.what).toBe('Run length 1m 10.500s · node time 1m 36.600s');
    expect(shown.systems).toEqual(['continuo 5.840s', 'Kubernetes 6.760s', 'runtime 12.800s', 'warehouse 1m 11.200s']);
    expect(screen.getByRole('img').getAttribute('aria-label'))
      .toBe('continuo 5.840s; Kubernetes 6.760s; runtime 12.800s; warehouse 1m 11.200s');
    // Two nodes at once take longer together than the run did.
    expect(screen.getByText(/nodes run in parallel, so it can be longer than the run/i)).toBeInTheDocument();
  });

  it('gives a run that goes on no length, and its node time so far', () => {
    expect(nodeTime(goingOn, [
      anAttempt({ status: 'failed', telemetry: EVERY_STAGE_KNOWN }),
      anAttempt({ attempt: 1, status: 'queued', telemetry: IN_KUBERNETES_START }),
    ]).what).toBe('Node time 57.300s so far');
  });

  it('gives a run whose own times are not known no length', () => {
    expect(nodeTime(null, [anAttempt({ telemetry: EVERY_STAGE_KNOWN })]).what).toBe('Node time 48.300s');
  });

  it('says what of the node time is unknown', () => {
    expect(nodeTime(ended, [anAttempt({ telemetry: CONTINUO_LEASE_WAIT_UNKNOWN })])).toEqual({
      what: 'Run length 1m 10.500s · node time 46.800s + unknown',
      systems: ['continuo 1.420s + unknown', 'Kubernetes 3.380s', 'runtime 6.400s', 'warehouse 35.600s', 'unknown'],
    });
  });

  it('gives a system no node has got to yet a dash', () => {
    expect(nodeTime(goingOn, [anAttempt({ status: 'queued', telemetry: IN_KUBERNETES_START })]).systems)
      .toEqual(['continuo 90ms', 'Kubernetes 8.910s', 'runtime —', 'warehouse —']);
  });

  it('gives the time that has no breakdown apart, and says that some of it can be the warehouse\'s', () => {
    const known = anAttempt({ task_id: 't1', telemetry: EVERY_STAGE_KNOWN });
    const notTold = anAttempt({ task_id: 't2', telemetry: NO_BREAKDOWN });
    expect(nodeTime(ended, [known, notTold]).systems).toEqual([
      'continuo 5.840s', 'Kubernetes 6.760s', 'runtime 6.400s', 'warehouse 35.600s + no breakdown',
      'runtime (no breakdown) 42.000s',
    ]);
    // When that is all there is of the runtime, it stands in the runtime's place: the colours of
    // Kubernetes and the warehouse are hard to tell apart side by side.
    expect(nodeTime(ended, [notTold]).systems).toEqual([
      'continuo 2.920s', 'Kubernetes 3.380s', 'runtime (no breakdown) 42.000s', 'warehouse no breakdown',
    ]);
  });

  it('gives the time that went to stages of unknown length', () => {
    expect(nodeTime(ended, [anAttempt({ telemetry: NOTHING_KEPT })]).systems).toEqual([
      'continuo 1.300s + unknown', 'Kubernetes unknown', 'runtime (no breakdown) 42.000s', 'warehouse no breakdown',
      'unknown 5.000s',
    ]);
  });

  it('shows no node time before an attempt is dispatched', () => {
    expect(nodeTime(goingOn, [])).toEqual({ what: undefined, systems: [] });
    expect(nodeTime(ended, [anAttempt({ status: 'failed' })])).toEqual({ what: undefined, systems: [] });
  });
});
