import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { describe, expect, it } from 'vitest';
import { partClass, SYSTEMS, type PartKind } from '../../src/client/attempt-stages/stages';

// What jsdom cannot see of a time bar: a part whose class has no rule is invisible, and two
// kinds of time that look the same cannot be told apart.
const css = readFileSync(fileURLToPath(new URL('../../src/client/styles.css', import.meta.url)), 'utf8')
  .replace(/\/\*[\s\S]*?\*\//g, '');

// lookOf gives how the first rule of a class paints it.
function lookOf(kind: PartKind): string {
  const rule = new RegExp(`(?:^|[\\s,}])\\.${partClass(kind)}\\s*\\{([^}]*)\\}`).exec(css);
  return rule?.[1].replace(/\s+/g, ' ').trim() ?? '';
}

describe('styles.css time bar', () => {
  it('gives each kind of time a look of its own', () => {
    const looks = [...SYSTEMS, 'no breakdown' as const, 'unknown' as const].map(lookOf);
    expect(looks.filter(look => look.includes('background:'))).toHaveLength(6);
    expect(new Set(looks).size).toBe(6);
  });

  it('outlines the time that is of no one system, so it is not told by its colour alone', () => {
    const outlined = [...SYSTEMS, 'no breakdown' as const, 'unknown' as const].filter(kind => lookOf(kind).includes('inset'));
    expect(outlined).toEqual(['no breakdown', 'unknown']);
  });
});
