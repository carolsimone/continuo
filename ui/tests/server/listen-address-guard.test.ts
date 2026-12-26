import { describe, it, expect } from 'vitest';
import { readdirSync, readFileSync } from 'fs';
import path from 'path';

// A test server on a free port listens on 127.0.0.1. One that listens on every address can
// get, on macOS, a port another program already has on 127.0.0.1, and a call to it then
// gets that program's answer.
const TESTS_DIR = path.resolve(__dirname, '..');
const NO_ADDRESS = /\blisten\(\s*0\b(?!\s*,\s*'127\.0\.0\.1')/g;

describe('test servers', () => {
  it('listen on 127.0.0.1, never on every address', () => {
    const files = readdirSync(TESTS_DIR, { recursive: true, encoding: 'utf8' }).filter((f) => /\.tsx?$/.test(f));
    const offenders = files.flatMap((f) => {
      const text = readFileSync(path.join(TESTS_DIR, f), 'utf8');
      return [...text.matchAll(NO_ADDRESS)].map(({ index }) => {
        const line = text.slice(0, index).split('\n').length;
        return `${f}:${line}: ${text.split('\n')[line - 1].trim()}`;
      });
    });
    expect(files.length).toBeGreaterThan(0);
    expect(offenders).toEqual([]);
  });
});
