import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { describe, expect, it } from 'vitest';

// Each line of a release's strip of release check warnings starts with a node
// id, `<project>.<schema>.<table>`, which has no space to break at. Without
// these rules a long one makes the strip, and the whole page with it, wider
// than the window. jsdom loads no stylesheet, so they are pinned here.
const css = readFileSync(fileURLToPath(new URL('../../src/client/styles.css', import.meta.url)), 'utf8')
  .replace(/\/\*[\s\S]*?\*\//g, '');

function ruleBody(selector: string): string {
  const bodies: string[] = [];
  for (const match of css.matchAll(/([^{}]+)\{([^{}]*)\}/g)) {
    if (match[1].split(',').map(s => s.trim()).includes(selector)) bodies.push(match[2]);
  }
  return bodies.join('\n');
}

describe('styles.css strip of release check warnings', () => {
  it('breaks a long node id instead of making the page wider', () => {
    expect(ruleBody('.info-strip__body')).toMatch(/min-width:\s*0/);
    expect(ruleBody('.info-strip__body')).toMatch(/overflow-wrap:\s*anywhere/);
  });

  it('scrolls a long list inside the strip', () => {
    expect(ruleBody('.info-strip__list')).toMatch(/max-height:/);
    expect(ruleBody('.info-strip__list')).toMatch(/overflow:\s*auto/);
  });
});
