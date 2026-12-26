import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { describe, expect, it } from 'vitest';

// What jsdom cannot see of the live Stages card: the columns of its names and its times keep
// their width while the numbers change, so a narrow page has no room for the bars beside them.
const css = readFileSync(fileURLToPath(new URL('../../src/client/styles.css', import.meta.url)), 'utf8')
  .replace(/\/\*[\s\S]*?\*\//g, '');

// The rules for a live attempt that has 640px or less.
const narrow = /@container \(max-width: 640px\) \{((?:[^{}]*\{[^{}]*\})*)\s*\}/.exec(css)?.[1] ?? '';

// declarationsOf gives what the rules that name the selector declare.
function declarationsOf(selector: string, from: string): string {
  return [...from.matchAll(/([^{}]+)\{([^{}]*)\}/g)]
    .filter(([, selectors]) => selectors.split(',').some(s => s.trim() === selector))
    .map(([, , body]) => body.replace(/\s+/g, ' ').trim())
    .join(' ');
}

describe('styles.css live Stages card', () => {
  it('measures the room a live attempt has, whatever stands beside the page', () => {
    expect(declarationsOf('.live-attempt', css)).toContain('container-type: inline-size;');
  });

  it('puts each bar under the name and the time of its stage where the room is narrow', () => {
    expect(declarationsOf('.live-attempt .stages-grid', narrow)).toContain('grid-template-columns: minmax(0, 1fr) minmax(136px, max-content);');
    for (const beneath of ['.live-attempt .stages-axis__ticks', '.live-attempt .stage-row__track']) {
      expect(declarationsOf(beneath, narrow)).toContain('grid-column: 1 / -1;');
    }
    expect(declarationsOf('.live-attempt .stage-row', narrow)).toContain('height: auto;');
  });

  it('lets long words wrap there', () => {
    expect(declarationsOf('.live-attempt .stage-row__name', narrow)).toContain('white-space: normal;');
    expect(declarationsOf('.live-attempt .stages-card__waiting', narrow)).toContain('white-space: normal;');
  });
});
