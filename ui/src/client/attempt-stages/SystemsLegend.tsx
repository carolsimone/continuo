import { formatMilliseconds, hasUnknown, NO_BREAKDOWN, SYSTEMS, systemTimeText, type System, type TimeSplit } from './stages';

// SystemSwatch is the square of a system's colour that stands beside its name; the
// one of unknown time is hollow, as its part of a bar is.
export function SystemSwatch({ system }: { system: System | 'unknown' }) {
  return <span className={`system-swatch stage-part--${system.toLowerCase()}`} aria-hidden="true" />;
}

// SystemName is a system's name beside its swatch, and its time when it is given one.
// The runtime says that it has no breakdown: its start, its queries and its work are
// one part.
export function SystemName({ system, time }: { system: System; time?: string }) {
  return (
    <span className="system-name">
      <SystemSwatch system={system} />
      {system}{system === 'runtime' && ` (${NO_BREAKDOWN})`}{time && <b>{` ${time}`}</b>}
    </span>
  );
}

// SystemsLegend says which colour is which system, and, when a stage of split is
// unknown, that a hollow part is unknown. times adds how much of split each took.
export default function SystemsLegend({ split, times = false }: { split: TimeSplit; times?: boolean }) {
  return (
    <div className="systems-legend">
      {SYSTEMS.map(system => (
        <SystemName key={system} system={system} time={times ? systemTimeText(split.systems[system]) : undefined} />
      ))}
      {hasUnknown(split) && (
        <span className="system-name">
          <SystemSwatch system="unknown" />
          unknown{times && split.unknown > 0 && <b>{` ${formatMilliseconds(split.unknown)}`}</b>}
        </span>
      )}
    </div>
  );
}
