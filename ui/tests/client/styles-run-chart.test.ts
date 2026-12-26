import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { describe, expect, it } from 'vitest';

// What jsdom cannot see of the chart of a node's runs: how its bars stand, and that nothing
// moves when the pointer goes from one run to the next.
const css = readFileSync(fileURLToPath(new URL('../../src/client/styles.css', import.meta.url)), 'utf8')
  .replace(/\/\*[\s\S]*?\*\//g, '');

function declarationsOf(selector: string): string {
  return [...css.matchAll(/([^{}]+)\{([^{}]*)\}/g)]
    .filter(([, selectors]) => selectors.split(',').some(s => s.trim() === selector))
    .map(([, , body]) => body.replace(/\s+/g, ' ').trim())
    .join(' ');
}

describe('styles.css chart of the runs', () => {
  it('stacks the parts of a bar from the baseline up, rounded at the end of the time only', () => {
    const bar = declarationsOf('.run-chart__bar');
    expect(bar).toContain('flex-direction: column-reverse;');
    expect(bar).toContain('gap: 2px;');
    expect(bar).toContain('border-radius: 4px 4px 0 0;');
    expect(bar).toContain('overflow: hidden;');
    expect(declarationsOf('.run-chart__bar > .stage-part:nth-child(n)')).toContain('border-radius: 0;');
  });

  it('keeps the bars thin and apart, however many runs there are', () => {
    expect(declarationsOf('.run-chart__bar')).toContain('width: min(100% - 2px, 24px);');
    expect(declarationsOf('.run-chart__place')).toContain('flex: 1 1 0; min-width: 0;');
  });

  it('shows a bar for a time that is very short beside the longest', () => {
    expect(declarationsOf('.run-chart__bar')).toContain('min-height: 3px;');
  });

  it('keeps room for the numbers of any run, so that the bars stay where they are', () => {
    expect(declarationsOf('.run-chart__shown')).toContain('min-height: 42px;');
  });

  it('draws the median dashed and lets the pointer through to the bars', () => {
    const median = declarationsOf('.run-chart__median');
    expect(median).toContain('repeating-linear-gradient(');
    expect(median).toContain('pointer-events: none;');
  });

  it('draws the length of a run dark, apart from the colours it crosses, and lets the pointer through to the bar', () => {
    const length = declarationsOf('.run-chart__length');
    expect(length).toContain('background: #0f172a;');
    expect(length).toContain('box-shadow: 0 0 0 1px #fff;');
    expect(length).toContain('pointer-events: none;');
    expect(declarationsOf('.run-chart__length-key')).toContain('background: #0f172a;');
  });

  it('shows which run the keyboard is on', () => {
    expect(declarationsOf('.run-chart__place:focus-visible')).toContain('outline: 2px solid');
  });

  it('has a rule for each part of the chart', () => {
    for (const part of ['', '--median', '--tall', '__run', '__plot', '__line', '__tick', '__runs', '__place--shown', '__when', '__when--narrow', '__when--wide']) {
      expect(declarationsOf(`.run-chart${part}`) + declarationsOf(`.run-chart${part} .run-chart__plot`), part).not.toBe('');
    }
  });
});
