import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { describe, expect, it } from 'vitest';

// A schedule's latest page: the graph card takes the width the right column
// leaves, the right column is 320 px wide, and Hide folds it into a 40 px bar
// as tall and as sticky as the graph card.
const css = readFileSync(fileURLToPath(new URL('../../src/client/styles.css', import.meta.url)), 'utf8')
  .replace(/\/\*[\s\S]*?\*\//g, '');

const rules = [...css.matchAll(/([^{}]+)\{([^{}]*)\}/g)].map((m) => ({
  selectors: m[1].split(',').map((s) => s.trim()),
  body: m[2].replace(/\s+/g, ' ').trim(),
}));

// Every declaration the rules naming the selector give it, joined.
function declarationOf(selector: string): string {
  const found = rules.filter((r) => r.selectors.includes(selector)).map((r) => r.body);
  if (found.length === 0) throw new Error(`no rule for ${selector}`);
  return found.join(' ');
}

describe('latest page layout in styles.css', () => {
  it('fixes the right column at 320 px and gives the graph card the rest', () => {
    expect(declarationOf('.detail-right-col')).toContain('flex: 0 0 320px;');
    expect(declarationOf('.detail-graph-card')).toContain('flex: 1;');
  });

  it('folds the right column into a 40 px bar as tall and as sticky as the graph card', () => {
    expect(declarationOf('.detail-right-col--folded')).toContain('flex-basis: 40px;');
    expect(declarationOf('.past-runs-bar')).toContain('width: 40px;');
    // One rule gives both their height and sticky top.
    const shared = rules.find((r) => r.selectors.includes('.detail-graph-card') && r.selectors.includes('.past-runs-bar'));
    for (const declaration of ['height: calc(100vh - 160px);', 'min-height: 480px;', 'position: sticky;', 'top: 16px;']) {
      expect(shared?.body).toContain(declaration);
    }
    expect(declarationOf('.past-runs-bar span')).toContain('writing-mode: vertical-rl;');
  });

  it('sizes the Selected node card to its content, so Past Runs takes the rest of the column', () => {
    expect(declarationOf('.detail-right-col > .selected-node-card')).toContain('flex: 0 0 auto;');
  });
});
