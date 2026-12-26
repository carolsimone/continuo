import { describe, it, expect } from 'vitest';
import { LiveOutput, type OutputFrame } from '../../../src/client/live-output/live-output';
import { aQuery } from '../fixtures/query-list';

function printed(cursor: string, offset: number, bytes: Uint8Array | string, container = 'dbt-job'): OutputFrame {
  const raw = typeof bytes === 'string' ? new TextEncoder().encode(bytes) : bytes;
  return { type: 'printed', cursor, container, offset, data: btoa(String.fromCharCode(...raw)) };
}

describe('LiveOutput', () => {
  it('joins the chunks of a container into its text, and keeps the last cursor', () => {
    const out = new LiveOutput();
    out.apply({ type: 'container_started', cursor: '1-1', container: 'dbt-job', at: '2026-12-15T10:00:00.000Z' });
    out.apply(printed('1-2', 0, 'Running with dbt\n1 of 2 ST'));
    out.apply(printed('1-3', 26, 'ART sql table model\n'));
    expect(out.containers).toHaveLength(1);
    expect(out.containers[0]).toMatchObject({ name: 'dbt-job', startedAt: '2026-12-15T10:00:00.000Z', cut: false });
    expect(out.containers[0].text).toBe('Running with dbt\n1 of 2 START sql table model\n');
    expect(out.cursor).toBe('1-3');
  });

  it('joins a character whose bytes two chunks split', () => {
    const out = new LiveOutput();
    const bytes = new TextEncoder().encode('Zürich\n');
    out.apply(printed('1-1', 0, bytes.slice(0, 2)));
    out.apply(printed('1-2', 2, bytes.slice(2)));
    expect(out.containers[0].text).toBe('Zürich\n');
  });

  it('keeps each container apart, in the order they started, with how each ended', () => {
    const out = new LiveOutput();
    out.apply({ type: 'container_started', cursor: '1-1', container: 'compile', at: null });
    out.apply(printed('1-2', 0, 'compiling\n', 'compile'));
    out.apply({ type: 'container_ended', cursor: '1-3', container: 'compile', exit_code: 0, reason: 'Completed', at: null });
    out.apply({ type: 'container_started', cursor: '1-4', container: 'dbt-job', at: null });
    out.apply(printed('1-5', 0, 'running\n'));
    expect(out.containers.map((c) => [c.name, c.text, c.ended?.exitCode])).toEqual([
      ['compile', 'compiling\n', 0],
      ['dbt-job', 'running\n', undefined],
    ]);
    expect(out.containers[0].ended).toEqual({ exitCode: 0, reason: 'Completed', at: null });
  });

  it('marks output the buffer no longer held, and drops bytes it holds already', () => {
    const out = new LiveOutput();
    out.apply(printed('1-1', 100, 'late line\n'));
    expect(out.containers[0].cut).toBe(true);
    expect(out.containers[0].text).toBe('late line\n');
    out.apply(printed('1-2', 200, 'after a gap\n'));
    expect(out.containers[0].text).toBe('late line\n… output cut …\nafter a gap\n');
    out.apply(printed('1-3', 206, 'a gap\nmore\n'));
    expect(out.containers[0].text).toBe('late line\n… output cut …\nafter a gap\nmore\n');
  });

  it('keeps only the newest characters of a long output', () => {
    const out = new LiveOutput(12);
    out.apply(printed('1-1', 0, 'aaaaaaaa\n'));
    out.apply(printed('1-2', 9, 'bbbbbbbb\n'));
    expect(out.containers[0].text).toBe('bbbbbbbb\n');
    expect(out.containers[0].cut).toBe(true);
  });

  it('keeps the same newest lines of a long output wherever the chunks split it', () => {
    const outputs = [
      'aaaa\nbbbb\ncccc\n',
      'aaaa\nbbbb\ncccc\ndd',
      'a\nbb\nccc\ndddd\neeeee\nf\n',
      'short\nthis line is longer than the bound\nend\n',
      'Zürich\nGenève\nMünchen\nKöln\n',
      'x \x1b[32mgreen\x1b[0m\nyyyy\nzz\n',
    ];
    const keptBy = (chunks: Uint8Array[]) => {
      const out = new LiveOutput(10);
      let offset = 0;
      chunks.forEach((chunk, i) => {
        out.apply(printed(`1-${i + 1}`, offset, chunk));
        offset += chunk.length;
      });
      return { text: out.containers[0].text, cut: out.containers[0].cut };
    };
    for (const output of outputs) {
      const bytes = new TextEncoder().encode(output);
      const whole = keptBy([bytes]);
      expect(whole.text.length, output).toBeLessThanOrEqual(10);
      for (let i = 1; i < bytes.length; i++) {
        expect(keptBy([bytes.slice(0, i), bytes.slice(i)]), `${JSON.stringify(output)} split at ${i}`).toEqual(whole);
        for (let j = i + 1; j < bytes.length; j++) {
          expect(
            keptBy([bytes.slice(0, i), bytes.slice(i, j), bytes.slice(j)]),
            `${JSON.stringify(output)} split at ${i} and ${j}`,
          ).toEqual(whole);
        }
      }
    }
  });

  it('keeps the newest whole lines that fit within the bound', () => {
    const out = new LiveOutput(10);
    out.apply(printed('1-1', 0, 'aaaa\nbbbb\ncccc\n'));
    expect(out.containers[0].text).toBe('bbbb\ncccc\n');
    expect(out.containers[0].cut).toBe(true);
  });

  it('keeps the end of a line longer than the bound', () => {
    const out = new LiveOutput(10);
    out.apply(printed('1-1', 0, 'aaaa\n0123456789abcdef\n'));
    expect(out.containers[0].text).toBe('789abcdef\n');
  });

  it("shows dbt's coloured lines without their colour codes", () => {
    const out = new LiveOutput();
    out.apply(
      printed(
        '1-1',
        0,
        '\x1b[0m20:53:07  Running with dbt=1.12.0-b1\n\x1b[0m20:53:08  \x1b[32mCompleted successfully\x1b[0m\n',
      ),
    );
    expect(out.containers[0].text).toBe('20:53:07  Running with dbt=1.12.0-b1\n20:53:08  Completed successfully\n');
  });

  it('drops a colour code two chunks split, wherever the split falls', () => {
    const line = 'ok \x1b[1;32mdone\x1b[0m\n';
    for (let at = 1; at < line.length; at++) {
      const out = new LiveOutput();
      out.apply(printed('1-1', 0, line.slice(0, at)));
      out.apply(printed('1-2', at, line.slice(at)));
      expect(out.containers[0].text, `split at ${at}`).toBe('ok done\n');
    }
  });

  it('keeps text that only looks like a colour code', () => {
    const out = new LiveOutput();
    out.apply(printed('1-1', 0, 'list[0m] and \x1b(B and \x1b[é\n'));
    expect(out.containers[0].text).toBe('list[0m] and \x1b(B and \x1b[é\n');
  });

  it('drops a long colour code two chunks split, wherever the split falls', () => {
    const line = 'ok \x1b[0;1;3;4;38;2;255;255;255;48;2;255;255;255mdone\n';
    for (let at = 1; at < line.length; at++) {
      const out = new LiveOutput();
      out.apply(printed('1-1', 0, line.slice(0, at)));
      out.apply(printed('1-2', at, line.slice(at)));
      expect(out.containers[0].text, `split at ${at}`).toBe('ok done\n');
    }
  });

  it('drops a sequence of up to 128 characters and shows a longer one as text, whole or split', () => {
    // ESC [, n - 3 parameter bytes and the final byte m: n characters.
    const sequenceOf = (n: number) => '\x1b[' + '1'.repeat(n - 3) + 'm';
    for (const [length, shown] of [
      [128, 'a  b\n'],
      [129, `a ${sequenceOf(129)} b\n`],
    ] as const) {
      const line = `a ${sequenceOf(length)} b\n`;
      for (let at = 0; at < line.length; at++) {
        const out = new LiveOutput();
        if (at > 0) out.apply(printed('1-1', 0, line.slice(0, at)));
        out.apply(printed('1-2', at, line.slice(at)));
        expect(out.containers[0].text, `${length} characters, split at ${at}`).toBe(shown);
      }
    }
  });

  it('does not join the start of a code to the output after a gap', () => {
    const out = new LiveOutput();
    out.apply(printed('1-1', 0, 'before\n\x1b[3'));
    out.apply(printed('1-2', 100, '2m after\n'));
    expect(out.containers[0].text).toBe('before\n… output cut …\n2m after\n');
  });

  it('holds the acceptance, the worker connection and the end', () => {
    const out = new LiveOutput();
    out.apply({ type: 'accepted', at: '2026-12-15T10:00:00.000Z' });
    out.apply({ type: 'connection', worker_id: 'w1', up: false, down_since: '2026-12-15T10:05:00.000Z' });
    expect(out.accepted).toBe('2026-12-15T10:00:00.000Z');
    expect(out.connection).toEqual({ workerId: 'w1', up: false, downSince: '2026-12-15T10:05:00.000Z' });
    out.apply({ type: 'connection', worker_id: 'w1', up: true, down_since: null });
    expect(out.connection?.up).toBe(true);
    out.apply({ type: 'ended', status: 'failed' });
    expect(out.ended).toBe('failed');
  });
});

const NUMBERS = {
  type: 'numbers', at: '2026-12-15T10:01:00.000Z', stage: 'warehouse_time',
  memory_bytes: 671_088_640, memory_peak_bytes: 703_594_496, cpu_time_milliseconds: 70_000,
  runtime_start_milliseconds: 41_000, warehouse_time_milliseconds: 82_000, runtime_work_milliseconds: 0,
  waiting: { position: 2, kind: 'CREATE', milliseconds: 10_000 },
  query_totals: [{ kind: 'SELECT', count: 1, milliseconds: 251, rows: 14 }],
} as const satisfies OutputFrame;

describe('LiveOutput — live numbers', () => {
  it('keeps the newest numbers of the attempt with the queries that ended so far, apart from its output', () => {
    const out = new LiveOutput();
    expect(out.numbers).toBeNull();
    out.apply(printed('1-2', 0, 'Running with dbt\n'));
    out.apply({ type: 'queries', queries: [aQuery(1, 'SELECT', 251, { rows: 14 })] });
    out.apply(NUMBERS);
    const { type: _, ...told } = NUMBERS;
    expect(out.numbers).toEqual({ ...told, queries: [aQuery(1, 'SELECT', 251, { rows: 14 })] });

    // The query list comes only when it changed, ahead of the numbers it came with.
    out.apply({ ...NUMBERS, at: '2026-12-15T10:01:01.000Z' });
    expect(out.numbers).toMatchObject({ at: '2026-12-15T10:01:01.000Z', queries: [aQuery(1, 'SELECT', 251, { rows: 14 })] });

    // No frame of theirs moves the cursor, from which a viewer that connects again reads on.
    expect(out.cursor).toBe('1-2');
    expect(out.containers).toHaveLength(1);
  });

  it('tells new queries only with the numbers they came with', () => {
    const out = new LiveOutput();
    out.apply({ type: 'queries', queries: [] });
    out.apply({ ...NUMBERS, query_totals: [] });
    const before = out.numbers;
    out.apply({ type: 'queries', queries: [aQuery(1, 'SELECT', 251)] });
    expect(out.numbers).toBe(before);
    out.apply(NUMBERS);
    expect(out.numbers?.queries).toEqual([aQuery(1, 'SELECT', 251)]);
  });
});
