// @vitest-environment jsdom
import { describe, expect, it } from 'vitest';
import { fireEvent, render, screen } from '@testing-library/react';
import RunChart from '../../../src/client/attempt-stages/RunChart';
import type { NodeMedians, NodeRun, TaskAttempt } from '../../../src/client/types';
import {
  anAttempt, CONTINUO_LEASE_WAIT_UNKNOWN, ended, EVERY_STAGE_KNOWN, IN_KUBERNETES_START, MEDIANS, NO_BREAKDOWN, telemetryOf,
} from '../fixtures/attempt-telemetry';
import { marksOf } from '../fixtures/table';

// The run of a node created on the given day of May, as the history holds it.
const runOn = (day: number, attempts: TaskAttempt[], over: Partial<NodeRun> = {}): NodeRun => ({
  run_id: `r${day}`, schedule_name: 'daily', kind: 'cron', node_type: 'dbt-model', run_status: 'succeeded', task_id: `t${day}`,
  task_status: 'succeeded', attempt: 0, failure_class: null, failure_reason: null, image_tag: 'v1', operation: 'run',
  created_at: createdOn(day), started_at: null, completed_at: null, error_message: null, log_s3_key: null, run_results_uri: null,
  attempts, ...over,
});
const createdOn = (day: number) => `2026-05-${String(day).padStart(2, '0')}T10:00:00Z`;
const atText = (day: number) => new Date(createdOn(day)).toLocaleString();
const took = (milliseconds: number) => anAttempt({ telemetry: telemetryOf([ended('runtime', milliseconds)], milliseconds) });

const chart = (runs: NodeRun[], medians?: NodeMedians) => <RunChart runs={runs} medians={medians} />;
const bars = () => screen.getAllByRole('img');
const heightOf = (bar: HTMLElement) => bar.style.height;
const readout = (container: HTMLElement) => container.querySelector('.run-chart__shown')!;
const words = (container: HTMLElement) => readout(container).querySelector('.run-chart__run')!.textContent;
const parts = (container: HTMLElement) =>
  Array.from(readout(container).querySelectorAll('.system-name'), name => name.textContent);

describe('RunChart', () => {
  it('draws one bar per run, the oldest first, split by system on one scale', () => {
    // The history lists the newest run first.
    render(chart([
      runOn(12, [anAttempt({ telemetry: EVERY_STAGE_KNOWN })]),
      runOn(11, [took(24_150)], { task_status: 'failed', node_type: 'python-node' }),
    ]));
    expect(screen.getByRole('list', { name: 'Time per run, the oldest first' })).toBeInTheDocument();
    expect(bars().map(bar => bar.getAttribute('aria-label'))).toEqual([
      `${atText(11)}: failed, 24.150s; Python (no breakdown) 24.150s; warehouse no breakdown`,
      `${atText(12)}: succeeded, 48.300s; continuo 2.920s; Kubernetes 3.380s; dbt 6.400s; warehouse 35.600s`,
    ]);
    expect(bars().map(heightOf)).toEqual(['50%', '100%']);
    expect(Array.from(bars()[1].children, part => [part.className, (part as HTMLElement).style.flexGrow])).toEqual([
      ['stage-part stage-part--continuo', '2920'], ['stage-part stage-part--kubernetes', '3380'],
      ['stage-part stage-part--runtime', '6400'], ['stage-part stage-part--warehouse', '35600'],
    ]);
  });

  it('adds up the attempts of a run, and says so of a time that goes on or is not whole', () => {
    render(chart([
      runOn(13, [anAttempt({ status: 'failed', telemetry: EVERY_STAGE_KNOWN }), anAttempt({ attempt: 1, status: 'queued', telemetry: IN_KUBERNETES_START })], { task_status: 'queued' }),
      runOn(12, [anAttempt({ telemetry: CONTINUO_LEASE_WAIT_UNKNOWN })]),
    ]));
    expect(bars()[0]).toHaveAccessibleName(expect.stringContaining('succeeded, 46.800s + unknown; '));
    expect(bars()[1]).toHaveAccessibleName(expect.stringContaining('queued, 57.300s so far, 2 attempts; '));
    expect(bars()[1].querySelectorAll('.stage-part--current')).toHaveLength(1);
  });

  it('has a place without a bar for a run that never started, and says its status', () => {
    const { container } = render(chart([
      runOn(12, [], { task_status: 'skipped' }), runOn(11, [took(10_000)]), runOn(10, [anAttempt({ telemetry: null })], { task_status: 'failed' }),
    ]));
    expect(bars()).toHaveLength(1);
    const places = screen.getAllByRole('listitem');
    expect(places).toHaveLength(3);
    expect(places[0]).toHaveTextContent(`${atText(10)}: failed, never started`);
    expect(places[2]).toHaveTextContent(`${atText(12)}: skipped, never started`);
    expect(Array.from(container.querySelectorAll('.rp-dot'), dot => dot.className))
      .toEqual(['rp-dot rp-failed', 'rp-dot rp-succeeded', 'rp-dot rp-skipped']);
    fireEvent.pointerEnter(places[2]);
    expect(words(container)).toBe(`${atText(12)} · Cron run · skipped · never started`);
  });

  it('says of a run that waits that it has not started yet', () => {
    const { container } = render(chart([runOn(12, [], { task_status: 'pending' }), runOn(11, [took(10_000)])]));
    fireEvent.pointerEnter(screen.getAllByRole('listitem')[1]);
    expect(words(container)).toBe(`${atText(12)} · Cron run · pending · not started yet`);
  });

  it('says of a run that inherited the node, such as a rebase, that it did not run the node itself', () => {
    const { container } = render(chart([runOn(12, [], { kind: 'rebase' }), runOn(11, [took(10_000)])]));
    const [, inherited] = screen.getAllByRole('listitem');
    expect(inherited).toHaveTextContent(`${atText(12)}: succeeded, inherited from an earlier run`);
    fireEvent.pointerEnter(inherited);
    expect(words(container)).toBe(`${atText(12)} · Rebase · succeeded · inherited from an earlier run`);
  });

  it('shows the numbers of the newest run that has any', () => {
    const { container } = render(chart([runOn(12, [], { task_status: 'pending' }), runOn(11, [took(10_000)]), runOn(10, [took(20_000)])]));
    expect(words(container)).toBe(`${atText(11)} · Cron run · succeeded · 10.000s`);
  });

  it('shows the numbers of the newest run, and of the run the pointer is on', () => {
    const { container } = render(chart([
      runOn(12, [anAttempt({ telemetry: EVERY_STAGE_KNOWN })]),
      runOn(11, [anAttempt({ status: 'failed', telemetry: NO_BREAKDOWN }), anAttempt({ attempt: 1, telemetry: NO_BREAKDOWN })], { kind: 'manual' }),
    ]));
    expect(words(container)).toBe(`${atText(12)} · Cron run · succeeded · 48.300s`);
    expect(parts(container)).toEqual(['continuo 2.920s', 'Kubernetes 3.380s', 'dbt 6.400s', 'warehouse 35.600s']);

    const [older] = screen.getAllByRole('listitem');
    fireEvent.pointerEnter(older);
    expect(words(container)).toBe(`${atText(11)} · Manual run · succeeded · 1m 36.600s · 2 attempts`);
    expect(parts(container)).toEqual(['continuo 5.840s', 'Kubernetes 6.760s', 'dbt (no breakdown) 1m 24.000s', 'warehouse no breakdown']);
    fireEvent.pointerLeave(screen.getByRole('list'));
    expect(words(container)).toBe(`${atText(12)} · Cron run · succeeded · 48.300s`);
  });

  it('draws the median of the whole times across the bars, with its name and number', () => {
    const medianOf = (value: number): NodeMedians => ({ ...MEDIANS, whole_milliseconds: { value, runs: 10 } });
    const { container, rerender } = render(chart([runOn(12, [took(80_000)])], medianOf(20_000)));
    const line = () => container.querySelector<HTMLElement>('.run-chart__median');
    expect(line()!.style.bottom).toBe('25%');
    expect(line()).toHaveTextContent('median 20.000s');
    // A median above every bar of the window has its place too.
    rerender(chart([runOn(12, [took(80_000)])], medianOf(160_000)));
    expect(line()!.style.bottom).toBe('100%');
    expect(bars().map(heightOf)).toEqual(['50%']);
    rerender(chart([runOn(12, [took(80_000)])], { ...MEDIANS, whole_milliseconds: null }));
    expect(line()).toBeNull();
  });

  it('puts round times on the scale, and the days of at most six runs under the bars', () => {
    const { container } = render(chart(Array.from({ length: 28 }, (_, i) => runOn(28 - i, [took(48_300)]))));
    expect(Array.from(container.querySelectorAll('.run-chart__tick'), t => t.textContent)).toEqual(['0', '10s', '20s', '30s', '40s']);
    const days = Array.from(container.querySelectorAll('.run-chart__when'), t => t.textContent);
    expect(days.length).toBeLessThanOrEqual(6);
    expect(days[0]).toBe(new Date(createdOn(1)).toLocaleDateString(undefined, { month: 'short', day: 'numeric' }));
  });

  it('tells runs of one day apart by their time', () => {
    const at = (minute: number) => `2026-05-05T12:${minute}:00Z`;
    const { container } = render(chart([30, 20, 10].map(minute => runOn(5, [took(1_000)], { task_id: `m${minute}`, created_at: at(minute) }))));
    const timeOf = (minute: number) => new Date(at(minute)).toLocaleTimeString(undefined, { hour: '2-digit', minute: '2-digit' });
    expect(Array.from(container.querySelectorAll('.run-chart__when'), t => t.textContent))
      .toEqual([new Date(at(10)).toLocaleDateString(undefined, { month: 'short', day: 'numeric' }), timeOf(20), timeOf(30)]);
  });

  // The style sheet hides the narrow dates of a wide chart, and the wide ones of a narrow chart.
  it('gives a run its time only after its day, in a wide chart and in a narrow one, which has every second date', () => {
    const created = ['05T12:00', '06T12:00', '06T12:10', '06T12:20', '06T12:30'].map(at => `2026-05-${at}:00Z`);
    const { container } = render(chart(created.map((created_at, i) => runOn(5, [took(1_000)], { task_id: `r${i}`, created_at })).reverse()));
    const day = (iso: string) => new Date(iso).toLocaleDateString(undefined, { month: 'short', day: 'numeric' });
    const time = (iso: string) => new Date(iso).toLocaleTimeString(undefined, { hour: '2-digit', minute: '2-digit' });
    const texts = (selector: string) => Array.from(container.querySelectorAll(selector), t => t.textContent);
    expect(texts('.run-chart__when:not(.run-chart__when--narrow)'))
      .toEqual([day(created[0]), day(created[1]), time(created[2]), time(created[3]), time(created[4])]);
    expect(texts('.run-chart__when:not(.run-chart__when--wide)')).toEqual([day(created[0]), day(created[2]), time(created[4])]);
  });

  it('marks no run as slower: one that took ten times the median is drawn as any other', () => {
    render(chart([runOn(12, [took(415_000)]), runOn(11, [took(41_500)]), runOn(10, [took(41_500)])], MEDIANS));
    const [first, second] = screen.getAllByRole('listitem');
    const slow = screen.getAllByRole('listitem')[2];
    fireEvent.pointerEnter(second);
    expect(marksOf(slow)).toEqual(marksOf(first));
  });

  it('is not there when no run of the node ever started', () => {
    const { container } = render(chart([runOn(12, [], { task_status: 'skipped' })], MEDIANS));
    expect(container).toBeEmptyDOMElement();
  });
});
