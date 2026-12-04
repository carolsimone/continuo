import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { describe, expect, it } from 'vitest';

// A node chip of the latest graph takes its look's colours from custom
// properties the view sets per node, and a focus role overrides them with a
// class, as boxes and arrows take their roles.
const css = readFileSync(fileURLToPath(new URL('../../src/client/styles.css', import.meta.url)), 'utf8')
  .replace(/\/\*[\s\S]*?\*\//g, '');

function declarationOf(selector: string): string {
  for (const m of css.matchAll(/([^{}]+)\{([^{}]*)\}/g)) {
    if (m[1].split(',').map((s) => s.trim()).includes(selector)) return m[2].replace(/\s+/g, ' ').trim();
  }
  throw new Error(`no rule for ${selector}`);
}

describe('project rows styles in styles.css', () => {
  it('keeps the label column at the left while the rows scroll sideways', () => {
    const labels = declarationOf('.rows-labels');
    expect(labels).toContain('position: sticky;');
    expect(labels).toContain('left: 0;');
    expect(labels).toContain('background: #fff;');
  });

  it('scrolls the graph smoothly unless the reader asks for less motion', () => {
    expect(declarationOf('.rows-scroll')).toContain('scroll-behavior: smooth;');
    expect(css).toMatch(/prefers-reduced-motion: reduce\)\s*\{\s*\.rows-scroll \{ scroll-behavior: auto; \}/);
  });

  it("paints a chip in its look's colours with a solid border", () => {
    const chip = declarationOf('.rows-chip');
    expect(chip).toContain('background: var(--chip-fill);');
    expect(chip).toContain('border: 1.5px solid var(--chip-border);');
    expect(chip).toContain('color: var(--chip-text, #1e293b);');
  });

  it('overrides the fill and the border for each focus role', () => {
    expect(declarationOf('.rows-chip--selected')).toContain('background: #eef2ff; border-color: #6366f1; border-width: 2px;');
    expect(declarationOf('.rows-chip--upstream')).toContain('background: #eef2ff; border-color: #a5b4fc;');
    expect(declarationOf('.rows-chip--downstream')).toContain('background: #f0fdf4; border-color: #86efac;');
    expect(declarationOf('.rows-chip--dim')).toContain('background: #fff; border-color: #e5e7eb; border-width: 1px; opacity: 0.2;');
  });

  it('gives closed boxes and arrows the same focus roles', () => {
    expect(declarationOf('.rows-box--upstream')).toContain('rgba(165, 180, 252');
    expect(declarationOf('.rows-box--downstream')).toContain('rgba(134, 239, 172');
    expect(declarationOf('.rows-box--dim')).toContain('opacity: 0.2;');
    expect(declarationOf('.rows-arrow--upstream')).toContain('stroke: #a5b4fc;');
    expect(declarationOf('.rows-arrow--downstream')).toContain('stroke: #86efac;');
    expect(declarationOf('.rows-arrow--dim')).toContain('opacity: 0.2;');
  });
});
