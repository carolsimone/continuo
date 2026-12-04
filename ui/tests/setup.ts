import '@testing-library/jest-dom/vitest';
import { afterEach } from 'vitest';
import { cleanup } from '@testing-library/react';

// jsdom doesn't ship scrollIntoView; the Nodes panel calls it after a
// node selection.
if (typeof Element !== 'undefined' && !Element.prototype.scrollIntoView) {
  Element.prototype.scrollIntoView = function () {};
}

// jsdom doesn't ship Element.scrollTo; the latest graph scrolls its own area
// with it. The stub moves the area at once, so a test reads where it went.
if (typeof Element !== 'undefined' && !Element.prototype.scrollTo) {
  Element.prototype.scrollTo = function (this: Element, x?: ScrollToOptions | number, y?: number) {
    const to = typeof x === 'object' ? x : { left: x, top: y };
    if (to.left !== undefined) this.scrollLeft = to.left;
    if (to.top !== undefined) this.scrollTop = to.top;
  } as Element['scrollTo'];
}

afterEach(() => {
  cleanup();
});
