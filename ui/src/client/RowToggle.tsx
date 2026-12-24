import type { ReactNode } from 'react';

// RowToggle is what the first cell of a row holds when the row can open the row beneath
// it: the chevron, then the cell's own words. The chevron is a button, which takes the
// focus, says what it opens (`opens`) and whether that is open, and the row around it
// stays a row of cells for a screen reader. The button has no handler of its own: a
// click on it, which Enter and Space make too, reaches the row, and the row's onClick
// does the opening and closing. A row with nothing to open gives no `opens`, and an empty
// space keeps its words in line with those of the other rows.
export default function RowToggle({ opens, isOpen, children }: {
  opens: string | undefined;
  isOpen: boolean;
  children: ReactNode;
}) {
  return (
    <div className="row-toggle">
      {opens
        ? (
          <button type="button" className="row-toggle__button" aria-label={opens} aria-expanded={isOpen}>
            <span className={`remediation-chevron${isOpen ? ' remediation-chevron--open' : ''}`} aria-hidden="true">▸</span>
          </button>
        )
        : <span className="row-toggle__space" aria-hidden="true" />}
      <div>{children}</div>
    </div>
  );
}
