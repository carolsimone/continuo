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

  it('places the parts of a step and the bars of a stage on a track, whatever else the track holds', () => {
    for (const [track, part] of [['.query-steps__track', '.query-steps__part'], ['.stage-row__track', '.stage-row__bar']]) {
      expect(declarationOf(track)).toContain('position: relative;');
      expect(declarationOf(part)).toContain('position: absolute;');
    }
  });

  it('gives the steps the width the other columns leave, and never less than a length worth reading', () => {
    expect(declarationOf('.query-table tbody td.query-steps')).toContain('width: 100%; min-width: 300px;');
  });

  it('runs the line where the model started through every row, over the padding of its cells', () => {
    const [, padding] = /padding: (\d+)px/.exec(declarationOf('.query-table tbody td'))!;
    const [, top, bottom] = /top: -(\d+)px; bottom: -(\d+)px;/.exec(declarationOf('.query-steps__model'))!;
    expect([Number(top), Number(bottom)]).toEqual([Number(padding) + 1, Number(padding) + 1]);
  });

  // A short part whose outline had sides would be the runtime's own green, and nothing else.
  it('keeps a short part between two queries of a cut list apart from the time of the runtime', () => {
    for (const part of ['.stage-row__bar--one-of-many.stage-part--no-breakdown', '.query-steps__part.stage-part--no-breakdown']) {
      expect(declarationOf(part)).toBe('box-shadow: inset 0 1.5px #00b894, inset 0 -1.5px #00b894;');
    }
  });
});
