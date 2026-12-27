import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { describe, expect, it } from 'vitest';

// What jsdom cannot see of a name in a table: one that opens a page looks like a link, and
// one that opens nothing does not.
const css = readFileSync(fileURLToPath(new URL('../../src/client/styles.css', import.meta.url)), 'utf8')
  .replace(/\/\*[\s\S]*?\*\//g, '');

const rules = [...css.matchAll(/([^{}]+)\{([^{}]*)\}/g)].flatMap(([, selectors, body]) =>
  selectors.split(',').map(selector => ({ selector: selector.trim(), body: body.replace(/\s+/g, ' ').trim() })));
const bodyOf = (selector: string) => rules.filter(r => r.selector === selector).map(r => r.body).join(' ');

describe('styles.css names that open a page', () => {
  // The name is the link itself (Releases, Performance), holds it (List, Nodes) or is the
  // date of a run (a node's history).
  it.each(['a.nodes-node-name', '.nodes-node-name a', '.nodes-run-date'])('gives %s the link colour, and an underline under the pointer', (link) => {
    expect(bodyOf(link)).toContain('color: #4338ca;');
    expect(bodyOf(link)).toContain('text-decoration: none;');
    expect(bodyOf(`${link}:hover`)).toBe('text-decoration: underline;');
    expect(bodyOf(`${link}:focus-visible`)).toContain('outline: 2px solid #a5b4fc;');
  });

  it('leaves a name that opens nothing dark', () => {
    expect(bodyOf('.nodes-node-name')).toContain('color: #1e293b;');
  });

  it('keeps the status colours of a node box, and underlines its name alone', () => {
    expect(bodyOf('.swim-node')).toContain('text-decoration: none;');
    expect(bodyOf('.swim-node:hover')).toBe('');
    expect(bodyOf('.swim-node:hover .swim-node__name')).toBe('text-decoration: underline;');
    expect(bodyOf('.swim-node:focus-visible')).toContain('outline: 2px solid #a5b4fc;');
  });
});
