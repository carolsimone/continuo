import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { describe, expect, it } from 'vitest';

// What jsdom cannot see of the table of a node's history: that it is narrow enough for the
// page beside the open assistant, and that it alone is.
const css = readFileSync(fileURLToPath(new URL('../../src/client/styles.css', import.meta.url)), 'utf8')
  .replace(/\/\*[\s\S]*?\*\//g, '');

const rules = [...css.matchAll(/([^{}]+)\{([^{}]*)\}/g)].flatMap(([, selectors, body]) =>
  selectors.split(',').map(selector => ({ selector: selector.trim(), body: body.replace(/\s+/g, ' ').trim() })));
const rulesWith = (declaration: string) => rules.filter(r => r.body.includes(declaration)).map(r => r.selector);

describe('styles.css node history', () => {
  it('breaks the time of a system between its parts, in the rows of the history and in no other table', () => {
    expect(rules.find(r => r.selector === '.nodes-ts')?.body).toContain('white-space: nowrap;');
    expect(rulesWith('white-space: normal;').filter(selector => selector.includes('nodes-ts')))
      .toEqual(['.history-table > tbody > tr > td > .nodes-ts']);
    expect(rulesWith('white-space: nowrap;')).toContain('.nodes-ts__part');
  });

  it('has 8 pixels at the sides of its own cells, and not at those of the attempts beneath a row', () => {
    const sides = rulesWith('padding-left: 8px; padding-right: 8px;');
    expect(sides).toEqual(['.history-table > thead > tr > th', '.history-table > tbody > tr > td']);
  });

  it('starts the attempts of a run under the words of its first cell', () => {
    const attempts = rules.filter(r => r.selector.endsWith('tr.remediation-group__body > td'));
    // Both rules weigh the same, so the last one counts.
    expect(attempts.at(-1)).toEqual({
      selector: '.history-table > tbody > tr.remediation-group__body > td', body: 'padding: 0 8px 12px 28px;',
    });
  });
});
