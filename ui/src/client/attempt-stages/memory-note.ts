import { isLiveAttempt } from '../detail-page-helpers';
import type { FailureReason } from '../../server/generated/vocabulary.gen';
import type { TaskAttempt } from '../types';
import { formatMemory, formatMemoryLimit } from './stages';

// The two reasons of an attempt that was killed for its memory. The task gets another attempt
// with twice the memory after the first, and none after the second, whose Job had the most
// memory a Job of its project can get.
const MEMORY_KILL: FailureReason = 'oom_killed';
const MEMORY_KILL_AT_MAXIMUM: FailureReason = 'oom_killed_at_maximum';

const MIB = 2 ** 20;
const GIB = 2 ** 30;

// memoryNote says which of the attempts of one task were killed for their memory, how much the
// task got after that and which setting to change, with the setting between backticks. project
// is the task's. It is empty when none was killed, and until the memory limit of an attempt
// after the first kill is known, unless no attempt goes on. The CLI's note says the same
// (cli/internal/cmd/run/memory_note.go), and the file testdata/memory_notes.json beside it
// holds the cases of both.
export function memoryNote(attempts: TaskAttempt[], project: string): string {
  const said: string[] = [];
  let killedAt = 0;
  let moreIsKnown = false;
  for (const a of attempts) {
    if (said.length > 0 && limitOf(a) > 0) moreIsKnown = true;
    const atMaximum = a.failure_reason === MEMORY_KILL_AT_MAXIMUM;
    if (!atMaximum && a.failure_reason !== MEMORY_KILL) continue;
    const limit = limitOf(a);
    killedAt = Math.max(killedAt, limit);
    const at = limit > 0 ? formatMemoryLimit(limit) : 'its memory limit';
    if (atMaximum) {
      const who = attempts.length === 1 ? 'Killed' : `Try ${a.attempt + 1} was killed`;
      return [...said, `${who} at ${at}, the maximum for project ${project}.`, 'An admin can raise it (worker.maxJobSize).'].join(' ');
    }
    said.push(`Try ${a.attempt + 1} was killed at ${at}.`);
  }
  if (said.length === 0) return '';

  if (isLiveAttempt(attempts[attempts.length - 1]) && !moreIsKnown) return '';
  const enough = largestNotKilled(attempts);
  if (enough) said.push(memoryOfTry(enough));
  const setting = enough ? wholeUnits(limitOf(enough)) : 0;
  if (setting > killedAt) {
    said.push(`Set \`memory: ${memorySetting(setting)}\` on this node.`);
  } else if (killedAt > 0) {
    said.push(`Set \`memory\` on this node to more than ${formatMemoryLimit(killedAt)}.`);
  } else {
    return '';
  }
  return said.join(' ');
}

// largestNotKilled is the attempt that succeeded, or else the one with the most memory of those
// that were not killed for it, the last one when several had as much. An attempt whose limit
// nobody told, or that ended before its main container started, shows nothing about memory and
// does not count.
function largestNotKilled(attempts: TaskAttempt[]): TaskAttempt | undefined {
  let best: TaskAttempt | undefined;
  for (const a of attempts) {
    if (a.failure_reason === MEMORY_KILL || limitOf(a) === 0 || (!a.started_at && !isLiveAttempt(a))) continue;
    if (a.status === 'succeeded' || !best || limitOf(a) >= limitOf(best)) best = a;
  }
  return best;
}

// memoryOfTry says how much memory an attempt has, or had and used.
function memoryOfTry(a: TaskAttempt): string {
  const limit = formatMemoryLimit(limitOf(a));
  if (isLiveAttempt(a)) return `Try ${a.attempt + 1} has ${limit}.`;
  const peak = a.telemetry?.memory_peak_bytes ?? null;
  return `Try ${a.attempt + 1} ran with ${limit}${peak === null ? '' : ` and used ${memoryUsed(peak)}`}.`;
}

// limitOf is the memory limit of an attempt's main container, 0 when nobody told it.
const limitOf = (a: TaskAttempt): number => a.telemetry?.memory_limit_bytes ?? 0;

// memoryUsed writes an amount of memory a container used: 1.3 GiB, or 921.6 MiB below 1 GiB.
const memoryUsed = (bytes: number): string => (bytes >= GIB ? `${(bytes / GIB).toFixed(1)} GiB` : formatMemory(bytes));

// wholeUnits is an amount of memory rounded down to what the memory setting of a node can say,
// a whole number of Mi. It is never above the amount, which may be the most the node's project
// allows.
const wholeUnits = (bytes: number): number => bytes - (bytes % MIB);

// memorySetting writes a whole number of Mi as the memory setting of a node takes it: 2Gi, or
// 1536Mi.
const memorySetting = (bytes: number): string => (bytes % GIB === 0 ? `${bytes / GIB}Gi` : `${bytes / MIB}Mi`);
