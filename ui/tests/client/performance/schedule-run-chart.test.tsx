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
      `${atText(26)}: succeeded, node time 2m 10.000s, run length 1m 5.000s; `
      + 'continuo 5.000s; Kubernetes 25.000s; runtime 40.000s; warehouse 1m 0.000s',
    );
    expect(barOf(older)).toHaveAccessibleName(
      `${atText(25)}: succeeded, node time 1m 5.000s + unknown, run length 4m 20.000s; `
      + 'continuo 2.000s + unknown; Kubernetes 13.000s; runtime (no breakdown) 50.000s; warehouse no breakdown; '
      + 'a stage of unknown length',
    );
  });

  it('shows the numbers of the newest run, and of the run the pointer or the keyboard is on', () => {
    const { container } = render(<ScheduleRunChart runs={[
      timedRun(26, 65_000), timedRun(25, 260_000, { status: 'failed', kind: 'rerun', node_time: NODE_TIME_NO_BREAKDOWN }),
    ]} />);
    const newest = `${atText(26)} · Cron run · succeeded · node time 2m 10.000s · run length 1m 5.000s`;
    const older = `${atText(25)} · Rerun · failed · node time 1m 5.000s + unknown · run length 4m 20.000s`;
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

  it('has the length and the status of a run in which no node started, and no bar', () => {
    const { container } = render(<ScheduleRunChart runs={[
      timedRun(26, 2_000, { status: 'failed', node_time: null }), timedRun(25, 65_000),
    ]} />);
    const empty = places()[1];
    expect(barOf(empty)).toBeNull();
    expect(lengthOf(empty)).not.toBeNull();
    expect(empty.querySelector('.rp-dot')).toHaveClass('rp-failed');
    expect(empty).toHaveTextContent(`${atText(26)}: failed, no node started, run length 2.000s`);
    fireEvent.pointerEnter(empty);
    expect(words(container)).toBe(`${atText(26)} · Cron run · failed · no node started · run length 2.000s`);
  });

  it('draws runs of which none started a node', () => {
    const { container } = render(<ScheduleRunChart runs={[timedRun(26, 2_000, { status: 'failed', node_time: null })]} />);
    expect(words(container)).toBe(`${atText(26)} · Cron run · failed · no node started · run length 2.000s`);
    expect(lengthOf(places()[0])!.style.bottom).toBe('100%');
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
