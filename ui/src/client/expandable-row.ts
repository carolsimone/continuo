import type { KeyboardEvent } from 'react';

// expandableRow gives a table row that opens and closes the row beneath it what a
// button has: a click, Enter and Space toggle it, it takes the focus, and it says
// whether it is open.
export function expandableRow(open: boolean, toggle: () => void) {
  return {
    role: 'button',
    tabIndex: 0,
    'aria-expanded': open,
    onClick: toggle,
    onKeyDown: (e: KeyboardEvent) => {
      if (e.key !== 'Enter' && e.key !== ' ') return;
      e.preventDefault();
      toggle();
    },
  };
}

// toggled is a set with one key more, or without it when it held it.
export function toggled<T>(set: ReadonlySet<T>, key: T): Set<T> {
  const next = new Set(set);
  if (!next.delete(key)) next.add(key);
  return next;
}
