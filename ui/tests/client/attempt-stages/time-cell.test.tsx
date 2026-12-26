// @vitest-environment jsdom
import { describe, it, expect } from 'vitest';
import { render, screen } from '@testing-library/react';
import { AttemptTime, TaskTime } from '../../../src/client/attempt-stages/TimeCell';
import {
  anAttempt, CONTINUO_LEASE_WAIT_UNKNOWN, END_NOT_RECORDED, END_UNSEEN, EVERY_STAGE_KNOWN, IN_CONTINUO_END, IN_KUBERNETES_START,
  IN_RUNTIME, NO_BREAKDOWN, NOTHING_KEPT,
} from '../fixtures/attempt-telemetry';

const bar = () => screen.getByRole('img');
const titles = (parts: ArrayLike<Element>) => Array.from(parts, part => part.getAttribute('title'));
const partsDrawn = () => titles(bar().children);
const partsThatPulse = () => titles(bar().querySelectorAll('.stage-part--current'));

describe('AttemptTime', () => {
  it('shows the whole time of an attempt beside a bar of its stages', () => {
    const { container } = render(
      <AttemptTime attempt={anAttempt({ telemetry: EVERY_STAGE_KNOWN })} longest={96_600} runtime="dbt" />,
    );
    expect(container.textContent).toBe('48.300s');
    expect(bar()).toHaveAccessibleName(
      'continuo lease wait 1.500s; continuo wait 120ms; Kubernetes wait 400ms; Kubernetes start 2.980s; '
      + 'dbt start 3.100s; warehouse time 35.600s; dbt work 3.300s; continuo end 1.300s',
    );
    expect(partsDrawn()).toEqual([
      'continuo lease wait 1.500s', 'continuo wait 120ms', 'Kubernetes wait 400ms', 'Kubernetes start 2.980s',
      'dbt start 3.100s', 'warehouse time 35.600s', 'dbt work 3.300s', 'continuo end 1.300s',
    ]);
    // The bar's length is the attempt's share of the longest one beside it.
    expect(bar().style.width).toBe('50%');
  });

  it('names the stage a running attempt is in, whose part of the bar pulses', () => {
    const { container } = render(
      <AttemptTime attempt={anAttempt({ status: 'queued', telemetry: IN_KUBERNETES_START })} longest={9_000} runtime="dbt" />,
    );
    expect(container.textContent).toBe('9.000s so far · in Kubernetes start');
    expect(partsThatPulse()).toEqual(['Kubernetes start 7.000s so far']);
  });

  it('gives the time that has no breakdown a look of its own, neither the one of a system nor the one of unknown time', () => {
    render(<AttemptTime attempt={anAttempt({ telemetry: NO_BREAKDOWN })} longest={48_300} runtime="Python" />);
    const part = screen.getByTitle('Python (no breakdown) 42.000s');
    expect(part.className).toBe('stage-part stage-part--no-breakdown');
  });

  it('says "no breakdown yet" while the attempt goes on, also when its runtime has exited', () => {
    const { container, rerender } = render(
      <AttemptTime attempt={anAttempt({ attempt: 1, status: 'running', telemetry: IN_RUNTIME })} longest={55_000} runtime="Python" />,
    );
    expect(container.textContent).toBe('21.000s so far · in Python');
    expect(partsThatPulse()).toEqual(['Python (no breakdown yet) 12.000s so far']);
    rerender(
      <AttemptTime attempt={anAttempt({ attempt: 1, status: 'running', telemetry: IN_CONTINUO_END })} longest={55_000} runtime="Python" />,
    );
    expect(partsDrawn().slice(3)).toEqual(['Python (no breakdown yet) 42.000s', 'continuo end 4.000s so far']);
  });

  it('says so when it is not known which stage a running attempt is in', () => {
    const { container } = render(
      <AttemptTime
        attempt={anAttempt({
          attempt: 1, status: 'running',
          telemetry: { ...NOTHING_KEPT, stages: NOTHING_KEPT.stages.slice(1, 4), whole_milliseconds: 5_000 },
        })}
        longest={5_000}
        runtime="dbt"
      />,
    );
    expect(container.textContent).toBe('5.000s so far · current stage unknown');
  });

  it('says that a part is missing from the whole time when nobody recorded the end of the attempt', () => {
    const { container } = render(
      <AttemptTime attempt={anAttempt({ attempt: 1, telemetry: END_NOT_RECORDED })} longest={45_500} runtime="dbt" />,
    );
    expect(container.textContent).toBe('45.500s + unknown');
  });

  it('says that the continuo lease wait is missing from the whole time when nobody recorded it, and draws it hollow', () => {
    const { container } = render(
      <AttemptTime attempt={anAttempt({ telemetry: CONTINUO_LEASE_WAIT_UNKNOWN })} longest={46_800} runtime="dbt" />,
    );
    expect(container.textContent).toBe('46.800s + unknown');
    expect(bar().children[0]).toHaveAttribute('title', 'continuo lease wait unknown');
    expect(bar().children[0]).toHaveClass('stage-part--unknown');
  });

  it('draws nothing for a stage that took no time, and still says 0ms', () => {
    render(<AttemptTime attempt={anAttempt({ telemetry: END_UNSEEN })} longest={300_000} runtime="dbt" />);
    expect(bar()).toHaveAccessibleName(
      'continuo lease wait 0ms; continuo wait 120ms; Kubernetes wait 400ms; Kubernetes start 2.980s; '
      + 'dbt (no breakdown) and continuo end unknown (4m 56.500s together)',
    );
    expect(partsDrawn()).not.toContain('continuo lease wait 0ms');
  });

  it('shows a dash for an attempt that was never dispatched', () => {
    const { container } = render(<AttemptTime attempt={anAttempt({ status: 'failed' })} longest={0} runtime="dbt" />);
    expect(container.textContent).toBe('—');
    expect(screen.queryByRole('img')).toBeNull();
  });
});

describe('TaskTime', () => {
  it("adds up a retried task's attempts and splits them by system", () => {
    const { container } = render(
      <TaskTime
        attempts={[
          anAttempt({ status: 'failed', telemetry: EVERY_STAGE_KNOWN }),
          anAttempt({ attempt: 1, status: 'queued', telemetry: IN_KUBERNETES_START }),
        ]}
        longest={57_300}
        runtime="dbt"
      />,
    );
    expect(container.textContent).toBe('57.300s so far · 2 attempts · in Kubernetes start');
    expect(bar()).toHaveAccessibleName('continuo 3.010s; Kubernetes 12.290s so far; dbt 6.400s; warehouse 35.600s');
    expect(partsThatPulse()).toEqual(['Kubernetes 12.290s so far']);
  });

  it('keeps the time that has no breakdown apart from the systems, and lets it pulse while the runtime goes on', () => {
    render(
      <TaskTime
        attempts={[
          anAttempt({ status: 'failed', telemetry: EVERY_STAGE_KNOWN }),
          anAttempt({ attempt: 1, status: 'running', telemetry: IN_RUNTIME }),
        ]}
        longest={69_300}
        runtime="dbt"
      />,
    );
    expect(partsDrawn()).toEqual([
      'continuo 3.010s', 'Kubernetes 12.290s', 'dbt 6.400s', 'warehouse 35.600s + no breakdown yet',
      'dbt (no breakdown yet) 12.000s so far',
    ]);
    expect(partsThatPulse()).toEqual(['dbt (no breakdown yet) 12.000s so far']);
  });

  it('shows the unknown time as a part of its own, after the systems', () => {
    const { container } = render(<TaskTime attempts={[anAttempt({ telemetry: NOTHING_KEPT })]} longest={48_300} runtime="dbt" />);
    expect(container.textContent).toBe('48.300s + unknown');
    expect(bar()).toHaveAccessibleName(
      'continuo 1.300s + unknown; Kubernetes unknown; dbt (no breakdown) 42.000s; warehouse no breakdown; '
      + 'stages of unknown length 5.000s',
    );
    expect(partsDrawn()).toEqual([
      'continuo 1.300s + unknown', 'dbt (no breakdown) 42.000s', 'stages of unknown length 5.000s',
    ]);
  });

  it('draws an unknown continuo lease wait hollow too, though it is not in the whole time', () => {
    render(<TaskTime attempts={[anAttempt({ telemetry: CONTINUO_LEASE_WAIT_UNKNOWN })]} longest={46_800} runtime="dbt" />);
    expect(partsDrawn()).toEqual([
      'continuo 1.420s + unknown', 'Kubernetes 3.380s', 'dbt 6.400s', 'warehouse 35.600s', 'a stage of unknown length',
    ]);
  });

  it('shows a dash for a task with no attempt', () => {
    const { container } = render(<TaskTime attempts={[]} longest={0} runtime="dbt" />);
    expect(container.textContent).toBe('—');
  });
});
