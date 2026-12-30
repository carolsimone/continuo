import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { describe, expect, it } from 'vitest';

// What jsdom cannot see of the live Stages card: what changes every second stands in a place of
// one width, so that it moves nothing else, and a narrow page has no room for the bars beside
// the names and the times.
const css = readFileSync(fileURLToPath(new URL('../../src/client/styles.css', import.meta.url)), 'utf8')
  .replace(/\/\*[\s\S]*?\*\//g, '');

// upTo gives the rules for a live attempt that has px pixels or less.
const upTo = (px: number) =>
  new RegExp(`@container \\(max-width: ${px}px\\) \\{((?:[^{}]*\\{[^{}]*\\})*)\\s*\\}`).exec(css)?.[1] ?? '';
const narrow = upTo(780);

// declarationsOf gives what the rules that name the selector declare.
function declarationsOf(selector: string, from: string): string {
  return [...from.matchAll(/([^{}]+)\{([^{}]*)\}/g)]
    .filter(([, selectors]) => selectors.split(',').some(s => s.trim() === selector))
    .map(([, , body]) => body.replace(/\s+/g, ' ').trim())
    .join(' ');
}

describe('styles.css live Stages card', () => {
  it('gives each number of the line under the head a place of one width, and wraps whole places', () => {
    const line = declarationsOf('.stages-card__live', css);
    expect(line).toContain('display: flex;');
    expect(line).toContain('flex-wrap: wrap;');
    expect(declarationsOf('.stages-card__live > *', css)).toContain('min-width: min(200px, 100%);');
  });

  it('gives the memory peak a place with room for the memory limit behind it', () => {
    expect(declarationsOf('.stages-card__live > .stages-card__peak', css)).toContain('min-width: min(284px, 100%);');
  });

  it('keeps the place of the query it waits for while no query waits', () => {
    const waiting = declarationsOf('.stages-card__live > .stages-card__waiting', css);
    expect(waiting).toContain('min-width: min(290px, 100%);');
    expect(waiting).toContain('min-height: 1lh;');
    // Where the card is narrower than the longest text of a query, that text takes two lines.
    expect(declarationsOf('.live-attempt .stages-card__live > .stages-card__waiting', upTo(352))).toContain('min-height: 2lh;');
  });

  it('keeps the legend in its place while the whole time gets longer', () => {
    expect(declarationsOf('.stages-card--live .stages-card__what', css)).toContain('min-width: 204px;');
  });

  it('gives the legend a line of its own beside the median, so that a longer legend breaks no line', () => {
    expect(declarationsOf('.stages-card--medians .systems-legend', css)).toContain('flex-basis: 100%;');
  });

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

  it('gives the medians a column as wide as the longest of them, which a stage that comes later can bring', () => {
    expect(declarationsOf('.stages-card--live.stages-card--medians .stages-grid', css)).toContain(
      'grid-template-columns: minmax(206px, max-content) minmax(136px, max-content) minmax(140px, max-content) minmax(0, 1fr);',
    );
  });

  it('puts each median there under the time it belongs to, and says what it is, as no column head does', () => {
    expect(declarationsOf('.live-attempt .stages-card--medians .stages-grid', narrow))
      .toContain('grid-template-columns: minmax(0, 1fr) minmax(136px, max-content);');
    expect(declarationsOf('.live-attempt .stage-row__median', narrow)).toContain('grid-column: 2;');
    expect(declarationsOf('.live-attempt .stages-axis__median', narrow)).toContain('display: none;');
    expect(declarationsOf('.stage-row__median-word', css)).toContain('position: absolute;');
    expect(declarationsOf('.live-attempt .stage-row__median-word', narrow)).toContain('position: static;');
  });

  it('wraps a long name there the same way whether the attempt is in the stage or not', () => {
    const name = declarationsOf('.live-attempt .stage-row__name', narrow);
    expect(name).toContain('white-space: normal;');
    expect(name).toContain('font-weight: 400;');
  });

  it('puts the number of queries there under the name, where it has room to grow', () => {
    expect(declarationsOf('.live-attempt .stage-row__queries', narrow)).toContain('display: block; white-space: nowrap;');
    expect(declarationsOf('.live-attempt .stage-row__queries .stages-card__sep', narrow)).toContain('display: none;');
  });
});
