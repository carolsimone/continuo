// @vitest-environment jsdom
import { describe, expect, it } from 'vitest';
import { fireEvent, render, screen } from '@testing-library/react';
import ScheduleRunChart from '../../../src/client/performance/ScheduleRunChart';
import { createdOn, NODE_TIME, NODE_TIME_NO_BREAKDOWN, timedRun } from '../fixtures/schedule-performance';
import { marksOf } from '../fixtures/table';

const atText = (day: number) => new Date(createdOn(day)).toLocaleString();
const places = () => screen.getAllByRole('listitem');
const barOf = (place: HTMLElement) => place.querySelector<HTMLElement>('.run-chart__bar');
const lengthOf = (place: HTMLElement) => place.querySelector<HTMLElement>('.run-chart__length');
const words = (container: HTMLElement) => container.querySelector('.run-chart__run')!.textContent;
const parts = (container: HTMLElement) =>
  Array.from(container.querySelectorAll('.run-chart__shown .system-name'), name => name.textContent);

describe('ScheduleRunChart', () => {
  it('draws the node time of each run as a bar split by system, and its length as a line, on one scale', () => {
    // The server lists the newest run first.
    render(<ScheduleRunChart runs={[timedRun(26, 65_000), timedRun(25, 260_000, { node_time: NODE_TIME_NO_BREAKDOWN })]} />);
    expect(screen.getByRole('list', { name: 'Node time and length of each run, the oldest first' })).toBeInTheDocument();
    const [older, newer] = places();
    expect([barOf(older)!.style.height, barOf(newer)!.style.height]).toEqual(['25%', '50%']);
    expect([lengthOf(older)!.style.bottom, lengthOf(newer)!.style.bottom]).toEqual(['100%', '25%']);
    expect(Array.from(barOf(newer)!.children, part => [part.className, (part as HTMLElement).style.flexGrow])).toEqual([
      ['stage-part stage-part--continuo', '5000'], ['stage-part stage-part--kubernetes', '25000'],
      ['stage-part stage-part--runtime', '40000'], ['stage-part stage-part--warehouse', '60000'],
    ]);
    expect(barOf(newer)).toHaveAccessibleName(
      `${atText(26)}: Cron run, node time 2m 10.000s, run length 1m 5.000s; `
      + 'continuo 5.000s; Kubernetes 25.000s; runtime 40.000s; warehouse 1m 0.000s',
    );
    expect(barOf(older)).toHaveAccessibleName(
      `${atText(25)}: Cron run, node time 1m 5.000s + unknown, run length 4m 20.000s; `
      + 'continuo 2.000s + unknown; Kubernetes 13.000s; runtime (no breakdown) 50.000s; warehouse no breakdown; '
      + 'a stage of unknown length',
    );
  });

  it('shows the numbers of the newest run, and of the run the pointer or the keyboard is on', () => {
    const { container } = render(<ScheduleRunChart runs={[
      timedRun(26, 65_000), timedRun(25, 260_000, { kind: 'manual', node_time: NODE_TIME_NO_BREAKDOWN }),
    ]} />);
    const newest = `${atText(26)} · Cron run · node time 2m 10.000s · run length 1m 5.000s`;
    const older = `${atText(25)} · Manual run · node time 1m 5.000s + unknown · run length 4m 20.000s`;
    expect(words(container)).toBe(newest);
    expect(parts(container)).toEqual(['continuo 5.000s', 'Kubernetes 25.000s', 'runtime 40.000s', 'warehouse 1m 0.000s']);

    fireEvent.pointerEnter(places()[0]);
    expect(words(container)).toBe(older);
    fireEvent.pointerLeave(screen.getByRole('list'));
    expect(words(container)).toBe(newest);

    expect(places().map(place => place.tabIndex)).toEqual([0, 0]);
    fireEvent.focus(places()[0]);
    expect(words(container)).toBe(older);
    fireEvent.blur(places()[0]);
    expect(words(container)).toBe(newest);
  });

  it('shows the run the keyboard comes to while the pointer rests on another, and the one the pointer goes to next', () => {
    const { container } = render(<ScheduleRunChart runs={[26, 25, 24].map(day => timedRun(day, 65_000))} />);
    const [first, second, third] = places();
    const isShown = (day: number) => expect(words(container)).toContain(atText(day));
    fireEvent.pointerEnter(first);
    fireEvent.focus(second);
    isShown(25);
    fireEvent.blur(second);
    fireEvent.focus(third);
    isShown(26);
    fireEvent.pointerEnter(second);
    isShown(25);
    fireEvent.pointerLeave(screen.getByRole('list'));
    isShown(26);
  });

  it('shows the run the pointer rests on, or that was tapped, again when the keyboard leaves the chart', () => {
    const { container } = render(<ScheduleRunChart runs={[26, 25, 24].map(day => timedRun(day, 65_000))} />);
    const [first, second] = places();
    fireEvent.pointerEnter(first);
    fireEvent.focus(second);
    fireEvent.blur(second);
    expect(words(container)).toContain(atText(24));
  });

  it('names the first run of a bar, and how many reruns and rebases took the schedule to its end after it', () => {
    const { container } = render(<ScheduleRunChart runs={[
      timedRun(26, 60_000, { kind: 'rebase', earlier_runs: [timedRun(25, 30_000, { status: 'failed' })], length_milliseconds: 90_000 }),
      timedRun(24, 180_000, {
        kind: 'rerun', length_milliseconds: 360_000,
        earlier_runs: [timedRun(22, 60_000, { status: 'failed' }), timedRun(23, 120_000, { status: 'failed', kind: 'rerun' })],
      }),
    ]} />);
    const [two, one] = places();
    expect(words(container)).toBe(`${atText(25)} · Cron run · 1 rebase · node time 2m 10.000s · run length 1m 30.000s`);
    fireEvent.pointerEnter(two);
    expect(words(container)).toBe(`${atText(22)} · Cron run · 2 reruns · node time 2m 10.000s · run length 6m 0.000s`);
    expect(barOf(two)!.getAttribute('aria-label')).toContain(
      `${atText(22)}: Cron run, 2 reruns, node time 2m 10.000s, run length 6m 0.000s; `,
    );
    expect([lengthOf(two)!.style.bottom, lengthOf(one)!.style.bottom]).toEqual(['100%', '25%']);
    const dayOf = (day: number) => new Date(createdOn(day)).toLocaleDateString(undefined, { month: 'short', day: 'numeric' });
    expect(places().map(place => place.querySelector('.run-chart__when')!.textContent)).toEqual([dayOf(22), dayOf(25)]);
  });

  it('orders the bars by the date under them, also when a rerun finished an old run after a newer one', () => {
    const { container } = render(<ScheduleRunChart runs={[
      timedRun(27, 60_000, { kind: 'rerun', earlier_runs: [timedRun(24, 60_000, { status: 'failed' })] }),
      timedRun(26, 60_000),
      timedRun(25, 60_000),
    ]} />);
    const dates = places().map(place => {
      fireEvent.pointerEnter(place);
      return words(container)!.split(' · ')[0];
    });

    expect(dates).toEqual([24, 25, 26].map(atText));
  });

  it('counts the reruns and the rebases of a bar apart', () => {
    const { container } = render(<ScheduleRunChart runs={[timedRun(26, 60_000, {
      kind: 'rerun', length_milliseconds: 90_000,
      earlier_runs: [timedRun(23, 1_000, { kind: 'manual' }), timedRun(24, 1_000, { kind: 'rerun' }), timedRun(25, 1_000, { kind: 'rebase' })],
    })]} />);
    expect(words(container)).toContain(' · Manual run · 2 reruns · 1 rebase · node time ');
  });

  it('has no dot under a bar: every bar is of a schedule that got to its end', () => {
    const { container } = render(<ScheduleRunChart runs={[timedRun(26, 65_000)]} />);
    expect(container.querySelector('.rp-dot')).toBeNull();
  });

  it('shows the status and the whole length of each run of an older server, which lists failed runs too', () => {
    const older = { earlier_runs: undefined, length_milliseconds: undefined };
    const { container } = render(<ScheduleRunChart runs={[
      timedRun(26, 65_000, { ...older, kind: 'rerun' }), timedRun(25, 260_000, { ...older, status: 'failed' }),
    ]} />);
    const [failed] = places();
    expect(places().map(place => place.querySelector('.rp-dot')!.className)).toEqual(['rp-dot rp-failed', 'rp-dot rp-succeeded']);
    expect(words(container)).toBe(`${atText(26)} · Rerun · succeeded · node time 2m 10.000s · run length 1m 5.000s`);
    expect(barOf(failed)!.getAttribute('aria-label')).toContain(`${atText(25)}: failed, node time 2m 10.000s, run length 4m 20.000s; `);
  });

  it('draws runs of which none started a node', () => {
    const { container } = render(<ScheduleRunChart runs={[timedRun(26, 2_000, { kind: 'rerun', node_time: null })]} />);
    const empty = places()[0];
    expect(barOf(empty)).toBeNull();
    expect(lengthOf(empty)!.style.bottom).toBe('100%');
    expect(empty).toHaveTextContent(`${atText(26)}: Rerun, no node started, run length 2.000s`);
    expect(words(container)).toBe(`${atText(26)} · Rerun · no node started · run length 2.000s`);
  });

  it('marks no run as slower: one that took ten times as long is drawn as any other', () => {
    const slow = { ...NODE_TIME, whole_milliseconds: 1_300_000 };
    render(<ScheduleRunChart runs={[
      timedRun(26, 65_000), timedRun(25, 65_000), timedRun(24, 65_000), timedRun(23, 650_000, { node_time: slow }),
    ]} />);
    const [slowest, , another] = places();
    expect(marksOf(slowest)).toEqual(marksOf(another));
  });
});
