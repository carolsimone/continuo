import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { describe, expect, it } from 'vitest';

// A schedule's latest page: the graph card takes the width the right column
// leaves, the right column is 320 px wide, and Hide folds it into a 40 px bar
// as tall and as sticky as the graph card.
const css = readFileSync(fileURLToPath(new URL('../../src/client/styles.css', import.meta.url)), 'utf8')
  .replace(/\/\*[\s\S]*?\*\//g, '');

function declarationOf(selector: string): string {
  for (const m of css.matchAll(/([^{}]+)\{([^{}]*)\}/g)) {
    if (m[1].split(',').map((s) => s.trim()).includes(selector)) return m[2].replace(/\s+/g, ' ').trim();
  }
  throw new Error(`no rule for ${selector}`);
}

describe('latest page layout in styles.css', () => {
  it('fixes the right column at 320 px and gives the graph card the rest', () => {
    expect(declarationOf('.detail-right-col')).toContain('flex: 0 0 320px;');
    expect(declarationOf('.detail-graph-card')).toContain('flex: 1;');
  });

  it('folds the right column into a 40 px bar as tall and as sticky as the graph card', () => {
    expect(declarationOf('.detail-right-col--folded')).toContain('flex-basis: 40px;');
    const graphCard = declarationOf('.detail-graph-card');
    const bar = declarationOf('.past-runs-bar');
    for (const rule of ['height: calc(100vh - 160px);', 'min-height: 480px;', 'position: sticky;', 'top: 16px;']) {
      expect(graphCard).toContain(rule);
      expect(bar).toContain(rule);
    }
    expect(declarationOf('.past-runs-bar span')).toContain('writing-mode: vertical-rl;');
  });

  it('sizes the Selected node card to its content, so Past Runs takes the rest of the column', () => {
    expect(declarationOf('.detail-right-col > .selected-node-card')).toContain('flex: 0 0 auto;');
  });

  it('floats no focus legend over the graph', () => {
    expect(css).not.toContain('.graph-focus-legend');
  });
});
