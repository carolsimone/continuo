// @vitest-environment jsdom
import { describe, it, expect } from 'vitest';
import { render, screen } from '@testing-library/react';
import { MemoryRouter } from 'react-router';
import RunProgressHeader from '../../src/client/RunProgressHeader';
import type { Task, TaskAttempt } from '../../src/client/types';
import {
  anAttempt, CONTINUO_LEASE_WAIT_UNKNOWN, current, ended as endedStage, EVERY_STAGE_KNOWN, IN_KUBERNETES_START, NO_BREAKDOWN,
  NOTHING_KEPT, telemetryOf,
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

  // splitOf is the split of a run whose nodes spent these milliseconds in each system.
  function splitOf(continuo: number, kubernetes: number, runtime: number, warehouse: number) {
    const stages = [
      endedStage('continuo_wait', continuo), endedStage('kubernetes_start', kubernetes),
      endedStage('runtime_work', runtime), endedStage('warehouse_time', warehouse),
    ];
    return nodeTime(ended, [anAttempt({ telemetry: telemetryOf(stages, continuo + kubernetes + runtime + warehouse) })]);
  }

  it('leads with the share of each system, and gives its time after it, to the second', () => {
    const runs = [
      endedStage('continuo_wait', 1_124_315), endedStage('kubernetes_start', 1_186_240),
      endedStage('runtime_work', 1_493_708), endedStage('warehouse_time', 49_428),
    ];
    const shown = nodeTime(goingOn, [
      anAttempt({ task_id: 't1', telemetry: telemetryOf(runs, 3_853_691) }),
      anAttempt({ task_id: 't2', status: 'running', telemetry: telemetryOf([current('runtime', 7_055)], 7_055) }),
    ]);
    expect(shown).toEqual({
      what: 'Node time 1h 4m 21s so far',
      systems: [
        'continuo 29% · 18m 44s', 'Kubernetes 31% · 19m 46s', 'runtime 39% · 24m 54s',
        'warehouse 1.3% · 49s + no breakdown yet', 'runtime (no breakdown yet) 0.2% · 7s',
      ],
    });
    expect(screen.getByRole('img').getAttribute('aria-label')).toBe(shown.systems.join('; '));
    // The share stands out, and the time beside it does not.
    expect(screen.getByText('29%').tagName).toBe('B');
    expect(screen.getByText('· 18m 44s')).toHaveClass('system-name__time');
  });

  it.each([
    ['a share below 0.1% is never 0%', [499_750, 499_750, 250, 250], ['50% · 8m 20s', '50% · 8m 20s', '<0.1% · 0.3s', '<0.1% · 0.3s']],
    ['time under a second keeps one decimal', [400, 960, 40, 98_600], ['0.4% · 0.4s', '1.0% · 1s', '<0.1% · <0.1s', '99% · 1m 39s']],
    ['a share that rounds to 10% has no decimal', [9_960, 9_940, 80_100, 0], ['10% · 10s', '9.9% · 10s', '80% · 1m 20s', '0% · 0s']],
    ['a time that rounds to a minute is one', [59_600, 3_599_700, 0, 0], ['1.6% · 1m 0s', '98% · 1h 0m 0s', '0% · 0s', '0% · 0s']],
  ])('%s', (_name, [continuo, kubernetes, runtime, warehouse], want) => {
    expect(splitOf(continuo, kubernetes, runtime, warehouse).systems.map((text) => text!.replace(/^\w+ /, ''))).toEqual(want);
  });

  it('says how long the run took, and what each system spent of the time of its nodes', () => {
    const shown = nodeTime(ended, [
      anAttempt({ task_id: 't1', telemetry: EVERY_STAGE_KNOWN }), anAttempt({ task_id: 't2', telemetry: EVERY_STAGE_KNOWN }),
    ]);
    expect(shown.what).toBe('Run length 1m 11s · node time 1m 37s');
    expect(shown.systems).toEqual(['continuo 6.0% · 6s', 'Kubernetes 7.0% · 7s', 'runtime 13% · 13s', 'warehouse 74% · 1m 11s']);
    expect(screen.getByRole('img').getAttribute('aria-label'))
      .toBe('continuo 6.0% · 6s; Kubernetes 7.0% · 7s; runtime 13% · 13s; warehouse 74% · 1m 11s');
    // Two nodes at once take longer together than the run did.
    expect(screen.getByText(/nodes run in parallel, so it can be longer than the run/i)).toBeInTheDocument();
  });

  it('gives a run that goes on no length, and its node time so far', () => {
    expect(nodeTime(goingOn, [
      anAttempt({ status: 'failed', telemetry: EVERY_STAGE_KNOWN }),
      anAttempt({ attempt: 1, status: 'queued', telemetry: IN_KUBERNETES_START }),
    ]).what).toBe('Node time 57s so far');
  });

  it('gives a run whose own times are not known no length', () => {
    expect(nodeTime(null, [anAttempt({ telemetry: EVERY_STAGE_KNOWN })]).what).toBe('Node time 48s');
  });

  it('says what of the node time is unknown', () => {
    expect(nodeTime(ended, [anAttempt({ telemetry: CONTINUO_LEASE_WAIT_UNKNOWN })])).toEqual({
      what: 'Run length 1m 11s · node time 47s + unknown',
      systems: ['continuo 3.0% · 1s + unknown', 'Kubernetes 7.2% · 3s', 'runtime 14% · 6s', 'warehouse 76% · 36s', 'unknown'],
    });
  });

  it('gives a system no node has got to yet a dash', () => {
    expect(nodeTime(goingOn, [anAttempt({ status: 'queued', telemetry: IN_KUBERNETES_START })]).systems)
      .toEqual(['continuo 1.0% · 0.1s', 'Kubernetes 99% · 9s', 'runtime —', 'warehouse —']);
  });

  it('gives the time that has no breakdown apart, and says that some of it can be the warehouse\'s', () => {
    const known = anAttempt({ task_id: 't1', telemetry: EVERY_STAGE_KNOWN });
    const notTold = anAttempt({ task_id: 't2', telemetry: NO_BREAKDOWN });
    expect(nodeTime(ended, [known, notTold]).systems).toEqual([
      'continuo 6.0% · 6s', 'Kubernetes 7.0% · 7s', 'runtime 6.6% · 6s', 'warehouse 37% · 36s + no breakdown',
      'runtime (no breakdown) 43% · 42s',
    ]);
    // When that is all there is of the runtime, it stands in the runtime's place: the colours of
    // Kubernetes and the warehouse are hard to tell apart side by side.
    expect(nodeTime(ended, [notTold]).systems).toEqual([
      'continuo 6.0% · 3s', 'Kubernetes 7.0% · 3s', 'runtime (no breakdown) 87% · 42s', 'warehouse no breakdown',
    ]);
  });

  it('gives the time that went to stages of unknown length', () => {
    expect(nodeTime(ended, [anAttempt({ telemetry: NOTHING_KEPT })]).systems).toEqual([
      'continuo 2.7% · 1s + unknown', 'Kubernetes unknown', 'runtime (no breakdown) 87% · 42s', 'warehouse no breakdown',
      'unknown 10% · 5s',
    ]);
  });

  it('shows no node time before an attempt is dispatched', () => {
    expect(nodeTime(goingOn, [])).toEqual({ what: undefined, systems: [] });
    expect(nodeTime(ended, [anAttempt({ status: 'failed' })])).toEqual({ what: undefined, systems: [] });
  });
});
