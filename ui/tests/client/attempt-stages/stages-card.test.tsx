// @vitest-environment jsdom
import { describe, it, expect } from 'vitest';
import { render, screen } from '@testing-library/react';
import StagesCard from '../../../src/client/attempt-stages/StagesCard';
import type { AttemptTelemetry, StageTime, TaskAttempt } from '../../../src/client/types';
import {
  anAttempt, CONTINUO_LEASE_WAIT_UNKNOWN, END_UNSEEN, EVERY_STAGE_KNOWN, IN_CONTINUO_END, IN_KUBERNETES_START, IN_RUNTIME,
  NO_BREAKDOWN, NOTHING_KEPT,
} from '../fixtures/attempt-telemetry';

// The card of an attempt whose task has a continuo lease wait.
const card = (over: Partial<TaskAttempt>) => <StagesCard attempt={anAttempt(over)} taskHasContinuoLeaseWait />;

// Each row of the card: its stage, its time and the note in the place of its bar.
const rows = () => screen.getAllByRole('listitem').map(row => Array.from(row.children, cell => cell.textContent));
// Where a stage's bar starts and how long it is, on the axis of the whole time.
const barOf = (stage: string) => {
  const bar = screen.getByTitle(new RegExp(`^${stage} `));
  return [bar.style.marginLeft, bar.style.width];
};

describe('StagesCard', () => {
  it('lists every stage of an attempt, in the order they happened, with its time and where its pod ran', () => {
    const { container } = render(card({ telemetry: EVERY_STAGE_KNOWN }));
    expect(rows()).toEqual([
      ['continuo lease wait', '1.500s', ''],
      ['continuo wait', '120ms', ''],
      ['Kubernetes wait', '400ms', ''],
      ['Kubernetes start', '2.980s', ''],
      ['runtime start', '3.100s', ''],
      ['warehouse time', '35.600s', ''],
      ['runtime work', '3.300s', ''],
      ['continuo end', '1.300s', ''],
    ]);
    expect(container.querySelector('.stages-card__what')?.textContent).toBe('attempt 1 · 48.300s');
    expect(container.querySelector('.stages-card__where')?.textContent).toBe('pod orders-t1-x7k2m · machine machine-1');
  });

  it('draws each stage where it happened in the whole time', () => {
    const telemetry: AttemptTelemetry = {
      stages: [
        { stage: 'continuo_wait', state: 'ended', milliseconds: 1_000 },
        { stage: 'kubernetes_wait', state: 'ended', milliseconds: 0 },
        { stage: 'kubernetes_start', state: 'ended', milliseconds: 3_000 },
        { stage: 'runtime', state: 'ended', milliseconds: 5_000 },
        { stage: 'continuo_end', state: 'ended', milliseconds: 1_000 },
      ],
      whole_milliseconds: 10_000, pod_name: null, machine_name: null,
    };
    const { container } = render(card({ telemetry }));
    expect(barOf('continuo wait')).toEqual(['0%', '10%']);
    expect(barOf('Kubernetes start')).toEqual(['10%', '30%']);
    expect(barOf('runtime')).toEqual(['40%', '50%']);
    expect(barOf('continuo end')).toEqual(['90%', '10%']);
    // A stage that took no time has no bar, and says 0ms.
    expect(rows()[1]).toEqual(['Kubernetes wait', '0ms', '']);
    expect(screen.queryByTitle(/^Kubernetes wait/)).toBeNull();
    expect(Array.from(container.querySelectorAll('.stages-axis__tick'), t => t.textContent)).toEqual(['0', '2s', '4s', '6s', '8s', '10s']);
  });

  it('marks the stage a running attempt is in, and gives a later attempt no continuo lease wait', () => {
    const { container } = render(card({ attempt: 1, status: 'queued', telemetry: IN_KUBERNETES_START }));
    expect(rows()).toEqual([
      ['continuo lease wait', '—', 'first attempt only'],
      ['continuo wait', '90ms', ''],
      ['Kubernetes wait', '1.910s', ''],
      ['Kubernetes start', '7.000s so far', ''],
    ]);
    expect(container.querySelector('.stages-card__what')?.textContent).toBe('attempt 2 · 9.000s so far');
    expect(Array.from(container.querySelectorAll('[aria-current="step"]'), row => row.firstChild?.textContent)).toEqual(['Kubernetes start']);
    expect(container.querySelectorAll('.stage-part--current')).toHaveLength(1);
  });

  it('marks the runtime of an ended attempt "no breakdown" when nobody told how it splits', () => {
    const { rerender } = render(card({ telemetry: NO_BREAKDOWN }));
    expect(rows()[4]).toEqual(['runtime (no breakdown)', '42.000s', '']);
    expect(screen.getByTitle('runtime (no breakdown) 42.000s')).toBeInTheDocument();
    // One that goes on has no mark, also when its runtime has exited: the split comes with
    // the end of the attempt.
    rerender(card({ attempt: 1, status: 'running', telemetry: IN_RUNTIME }));
    expect(rows()[4]).toEqual(['runtime', '12.000s so far', '']);
    rerender(card({ attempt: 1, status: 'running', telemetry: IN_CONTINUO_END }));
    expect(rows().slice(4)).toEqual([['runtime', '42.000s', ''], ['continuo end', '4.000s so far', '']]);
    expect(screen.getByTitle('runtime 42.000s')).toBeInTheDocument();
  });

  it('says "unknown" for a stage nobody told the length of, and how long such stages took together', () => {
    const { container } = render(card({ telemetry: NOTHING_KEPT }));
    expect(rows()).toEqual([
      ['continuo lease wait', 'unknown', 'not recorded, so the whole time leaves it out'],
      ['continuo wait', 'unknown', ''],
      ['Kubernetes wait', 'unknown', ''],
      ['Kubernetes start', 'unknown', ''],
      ['runtime (no breakdown)', '42.000s', ''],
      ['continuo end', '1.300s', ''],
    ]);
    expect(container.querySelector('.stages-card__note')?.textContent)
      .toBe('The other stages marked unknown took 5.000s together.');
    expect(container.querySelector('.stages-card__what')?.textContent).toBe('attempt 1 · 48.300s + unknown');
    expect(container.querySelector('.stages-card__where')?.textContent).toBe('pod — · machine —');
  });

  it('says only what is missing, and nothing when no stage is unknown', () => {
    const { container, rerender } = render(card({ telemetry: CONTINUO_LEASE_WAIT_UNKNOWN }));
    const note = () => container.querySelector('.stages-card__note')?.textContent;
    expect(note()).toBeUndefined();
    expect(rows()[0]).toEqual(['continuo lease wait', 'unknown', 'not recorded, so the whole time leaves it out']);
    rerender(card({ telemetry: END_UNSEEN }));
    expect(note()).toBe('The stages marked unknown took 4m 56.500s together.');
    expect(rows().slice(4)).toEqual([['runtime (no breakdown)', 'unknown', ''], ['continuo end', 'unknown', '']]);
    rerender(card({ telemetry: EVERY_STAGE_KNOWN }));
    expect(note()).toBeUndefined();
  });

  it('draws an unknown stage hollow, over the stretch it lies in, and the stages after it from the end', () => {
    const stage = (name: StageTime['stage'], milliseconds: number | null): StageTime => (
      { stage: name, state: milliseconds === null ? 'unknown' : 'ended', milliseconds }
    );
    const { rerender } = render(card({ telemetry: {
      stages: [
        stage('continuo_lease_wait', null), stage('continuo_wait', 1_000), stage('kubernetes_wait', null),
        stage('kubernetes_start', null), stage('runtime', 4_000), stage('continuo_end', 1_000),
      ],
      whole_milliseconds: 10_000, pod_name: null, machine_name: null,
    } }));
    expect(barOf('continuo wait')).toEqual(['0%', '10%']);
    // Kubernetes wait and start lie somewhere in the 4 seconds after the first.
    expect(barOf('Kubernetes wait')).toEqual(['10%', '40%']);
    expect(barOf('Kubernetes start')).toEqual(['10%', '40%']);
    expect(screen.getByTitle(/^Kubernetes start/).className).toContain('stage-part--unknown');
    expect(barOf('runtime')).toEqual(['50%', '40%']);
    expect(barOf('continuo end')).toEqual(['90%', '10%']);

    // With unknown stages on both sides, nobody knows where Kubernetes start lies.
    rerender(card({ telemetry: {
      stages: [
        stage('continuo_wait', null), stage('kubernetes_wait', null), stage('kubernetes_start', 3_000),
        stage('runtime', null), stage('continuo_end', null),
      ],
      whole_milliseconds: 10_000, pod_name: null, machine_name: null,
    } }));
    expect(rows()[2]).toEqual(['Kubernetes start', '3.000s', '']);
    expect(screen.queryByTitle(/^Kubernetes start/)).toBeNull();
    expect(barOf('Kubernetes wait')).toEqual(['0%', '70%']);
    expect(barOf('runtime')).toEqual(['30%', '70%']);
  });

  it.each([
    [850, ['0', '200ms', '400ms', '600ms', '800ms']],
    [48_300, ['0', '10s', '20s', '30s', '40s']],
    [221_000, ['0', '1m', '2m', '3m']],
    [7_200_000, ['0', '30m', '1h', '1h 30m', '2h']],
  ])('puts at most six round times on the axis of %i ms', (whole, ticks) => {
    const { container } = render(card({ telemetry: { ...END_UNSEEN, whole_milliseconds: whole } }));
    expect(Array.from(container.querySelectorAll('.stages-axis__tick'), t => t.textContent)).toEqual(ticks);
  });
});
