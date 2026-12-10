import { readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';

// The test reads the script's text instead of running it. The failure it
// guards against happens only under the macOS sandbox of a Claude Code
// session: the `tsx` command opens an IPC socket in the temp folder, the
// sandbox refuses it (listen EPERM), and no test run recreates that sandbox.
const scripts: Record<string, string> = JSON.parse(
  readFileSync(new URL('../../package.json', import.meta.url), 'utf8'),
).scripts;

// processesOf returns the commands `concurrently` starts: the double-quoted
// arguments of the script.
function processesOf(script: string): string[] {
  return [...script.matchAll(/"([^"]+)"/g)].map((match) => match[1]);
}

describe('npm run dev:mock', () => {
  it('starts the fake services, the ui server and vite under concurrently', () => {
    const script = scripts['dev:mock'];
    expect(script).toContain('concurrently -k -n backend,server,vite ');
    expect(processesOf(script)).toHaveLength(3);
  });

  it('runs no process with the tsx command, which the sandbox refuses', () => {
    for (const command of processesOf(scripts['dev:mock'])) {
      expect(command.split(/\s+/)[0], command).not.toBe('tsx');
    }
  });
});
