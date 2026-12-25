// cellsOf gives the words of each cell of a row, without the marks a screen reader
// skips.
export function cellsOf(row: Element): string[] {
  return Array.from(row.children, (cell) => {
    const copy = cell.cloneNode(true) as Element;
    copy.querySelectorAll('[aria-hidden="true"]').forEach((mark) => mark.remove());
    return copy.textContent ?? '';
  });
}

// openStateOf gives what the button of a row says of the row beneath it: 'true' while
// that one is open, 'false' while it is closed, null when the row has nothing to open.
export function openStateOf(row: Element): string | null {
  return row.querySelector('button[aria-expanded]')?.getAttribute('aria-expanded') ?? null;
}

// marksOf gives how a row is drawn, whatever it says: every element in it with its
// classes and its attributes.
export function marksOf(row: Element): string[] {
  return [row, ...Array.from(row.querySelectorAll('*'))].map((el) => {
    const attributes = Array.from(el.attributes, (a) => a.name).sort().join(' ');
    return `${el.tagName.toLowerCase()}.${el.getAttribute('class') ?? ''} [${attributes}]`;
  });
}
