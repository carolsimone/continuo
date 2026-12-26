import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { describe, expect, it } from 'vitest';

// What jsdom cannot see of the query list, which opens inside a Stages card, inside the
// attempts table.
const css = readFileSync(fileURLToPath(new URL('../../src/client/styles.css', import.meta.url)), 'utf8')
  .replace(/\/\*[\s\S]*?\*\//g, '');

const rules = [...css.matchAll(/([^{}]+)\{([^{}]*)\}/g)].map(([, selectors, body]) => ({
  selectors: selectors.split(/,(?![^(]*\))/).map(s => s.trim()),
  body: body.replace(/\s+/g, ' ').trim(),
}));

function declarationOf(selector: string): string {
  const rule = rules.find(r => r.selectors.includes(selector));
  if (!rule) throw new Error(`no rule for ${selector}`);
  return rule.body;
}

describe('styles.css query list', () => {
  it('puts every line of a card on the columns of the card, and the list across all of them', () => {
    for (const line of ['.stages-list', '.stages-list > li', '.stage-row']) {
      expect(declarationOf(line)).toBe('display: grid; grid-column: 1 / -1; grid-template-columns: subgrid;');
    }
    expect(declarationOf('.query-list')).toContain('grid-column: 1 / -1;');
  });

  it('scrolls a long list in a box of its own', () => {
    expect(declarationOf('.query-list__box')).toContain('overflow: auto;');
    expect(declarationOf('.query-list__box--list')).toContain('max-height:');
  });

  // A rule that reached the tables inside the attempts table would take the sticky head from
  // a long list, which then scrolls away.
  it('keeps the rules of the attempts table to its own rows', () => {
    const own = /^\.run-attempts__table > (thead|tbody) > tr[^ ]*( > t[hd][^ ]*)?$/;
    const attempts = rules.flatMap(r => r.selectors).filter(s => s.includes('.run-attempts__table'));
    expect(attempts.length).toBeGreaterThan(0);
    expect(attempts.filter(s => !own.test(s))).toEqual([]);
    expect(declarationOf('.nodes-table thead th')).toContain('position: sticky; top: 0;');
  });
});
