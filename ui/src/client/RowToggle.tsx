import type { ReactNode } from 'react';

// RowToggle is what the first cell of a row holds when the row can open the rows beneath
// it: the chevron, then the cell's own words. The chevron is a button, which takes the
// focus and says what it opens (`label`) and whether that is open, so the row around it
// stays a row of cells for a screen reader. The row takes the same onToggle as its
// onClick, which makes all of it a target for the mouse; a click on the button stops at
// the button. A row with nothing to open, or one that is always open, has no onToggle,
// and an empty space keeps its words in line with those of the other rows.
export default function RowToggle({ label, isOpen, onToggle, children }: {
  label: string;
  isOpen: boolean;
  onToggle: (() => void) | undefined;
  children: ReactNode;
}) {
  return (
    <div className="row-toggle">
      {onToggle
        ? (
          <button
            type="button"
            className="row-toggle__button"
            aria-label={label}
            aria-expanded={isOpen}
            onClick={e => { e.stopPropagation(); onToggle(); }}
          >
            <span className={`row-toggle__chevron${isOpen ? ' row-toggle__chevron--open' : ''}`} aria-hidden="true">▸</span>
          </button>
        )
        : <span className="row-toggle__space" aria-hidden="true" />}
      <div>{children}</div>
    </div>
  );
}
