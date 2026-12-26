// The frames of the live output socket (/ws/attempt-output), as the ui server
// sends them.
import type { OutputFrame } from '../../server/ws/output-frame';
import type { AttemptStatus } from '../../server/generated/vocabulary.gen';
import type { ListedQuery, LiveTelemetry } from '../types';

export type { OutputFrame };

// ContainerOutput is what a viewer holds of one container of the attempt.
export interface ContainerOutput {
  name: string;
  startedAt: string | null;
  ended: { exitCode: number; reason: string; at: string | null } | null;
  text: string;
  // cut is true when the start of the container's output is not shown: the
  // live buffer no longer held it, or the viewer dropped it to stay small.
  cut: boolean;
  // next is the position, in the container's output, of the next byte the
  // viewer expects.
  next: number;
}

// LiveNews is what the live output of an attempt told last beside its output: the numbers of
// its pod, null while the pod told none, and whether the attempt has ended.
export interface LiveNews {
  taskId: string;
  attempt: number;
  numbers: LiveTelemetry | null;
  hasEnded: boolean;
}

// GAP is the line that stands for output the live buffer no longer held.
const GAP = '… output cut …\n';

// DEFAULT_MAX_CHARS is how many characters of a container's output a viewer
// keeps: the newest, whole lines.
const DEFAULT_MAX_CHARS = 1_000_000;

// CONTROL_SEQUENCE is a terminal control sequence (ECMA-48 CSI): ESC [, then
// parameter bytes, intermediate bytes and one final byte. dbt colours its
// lines with them (ESC [ 0 m, ESC [ 32 m); the viewer drops them, colours and
// all.
const CONTROL_SEQUENCE = /\x1b\[[0-?]*[ -/]*[@-~]/g;

// UNFINISHED is the start of a control sequence with no final byte yet: a
// chunk that ends inside one leaves the rest of it to the next chunk.
const UNFINISHED = /^\x1b(\[[0-?]*[ -/]*)?$/;

// MAX_SEQUENCE is the longest control sequence a viewer drops, ESC and final
// byte included: a longer one is no colour code, and shows as text. The same
// bound decides what a viewer holds back, so a sequence shows the same
// wherever the chunks split it.
const MAX_SEQUENCE = 128;

// asShown is a control sequence as a viewer shows it: nothing, or the
// sequence itself when it is longer than MAX_SEQUENCE.
function asShown(sequence: string): string {
  return sequence.length <= MAX_SEQUENCE ? '' : sequence;
}

// withoutControls splits text into what a viewer shows, every control
// sequence of at most MAX_SEQUENCE characters dropped, and the unfinished
// sequence it ends with, held back until the next chunk completes it when it
// can still end within MAX_SEQUENCE.
function withoutControls(text: string): { shown: string; held: string } {
  const esc = text.lastIndexOf('\x1b');
  if (esc >= 0 && text.length - esc < MAX_SEQUENCE && UNFINISHED.test(text.slice(esc))) {
    return { shown: text.slice(0, esc).replace(CONTROL_SEQUENCE, asShown), held: text.slice(esc) };
  }
  return { shown: text.replace(CONTROL_SEQUENCE, asShown), held: '' };
}

function bytesOf(base64: string): Uint8Array {
  const raw = atob(base64);
  const out = new Uint8Array(raw.length);
  for (let i = 0; i < raw.length; i++) out[i] = raw.charCodeAt(i);
  return out;
}

// LiveOutput is what a viewer of one attempt holds: each container's text,
// in the order the containers appeared, how each ended, what the attempt's pod
// told last while it runs, the attempt's acceptance, its worker's connection, its
// end, and the cursor of the last entry, which a viewer that connects again passes
// on. apply takes the frames in the order the socket delivers them.
export class LiveOutput {
  containers: ContainerOutput[] = [];
  numbers: LiveTelemetry | null = null;
  accepted: string | null = null;
  connection: { workerId: string; up: boolean; downSince: string | null } | null = null;
  ended: AttemptStatus | null = null;
  cursor = '';
  private decoders = new Map<string, TextDecoder>();
  // held is, per container, the unfinished control sequence its last chunk
  // ended with.
  private held = new Map<string, string>();
  // queries is the newest query list. The server sends one when it changed, ahead of
  // the numbers it came with, which tell it.
  private queries: ListedQuery[] = [];

  constructor(private readonly maxChars = DEFAULT_MAX_CHARS) {}

  private container(name: string): ContainerOutput {
    let c = this.containers.find((x) => x.name === name);
    if (!c) {
      c = { name, startedAt: null, ended: null, text: '', cut: false, next: 0 };
      this.containers.push(c);
    }
    return c;
  }

  apply(frame: OutputFrame): void {
    switch (frame.type) {
      case 'accepted':
        this.accepted = frame.at;
        return;
      case 'connection':
        this.connection = { workerId: frame.worker_id, up: frame.up, downSince: frame.down_since };
        return;
      case 'queries':
        this.queries = frame.queries;
        return;
      case 'numbers': {
        const { type: _, ...numbers } = frame;
        this.numbers = { ...numbers, queries: this.queries };
        return;
      }
      case 'ended':
        this.ended = frame.status;
        return;
      case 'error':
        return;
      case 'container_started':
        this.container(frame.container).startedAt = frame.at;
        break;
      case 'container_ended':
        this.container(frame.container).ended = { exitCode: frame.exit_code, reason: frame.reason, at: frame.at };
        break;
      case 'printed':
        this.print(frame.container, frame.offset, bytesOf(frame.data));
        break;
    }
    this.cursor = frame.cursor;
  }

  private print(name: string, offset: number, bytes: Uint8Array): void {
    const c = this.container(name);
    let decoder = this.decoders.get(name);
    if (!decoder) {
      decoder = new TextDecoder('utf-8');
      this.decoders.set(name, decoder);
    }
    if (offset > c.next) {
      // The bytes between were dropped from the live buffer, the rest of a
      // held control sequence with them.
      this.held.delete(name);
      const rest = decoder.decode();
      if (c.text === '' && rest === '') {
        c.cut = true;
      } else {
        c.text += rest + (c.text.endsWith('\n') || rest.endsWith('\n') ? '' : '\n') + GAP;
      }
    } else if (offset < c.next) {
      bytes = bytes.slice(c.next - offset);
      offset = c.next;
    }
    const { shown, held } = withoutControls((this.held.get(name) ?? '') + decoder.decode(bytes, { stream: true }));
    this.held.set(name, held);
    c.text += shown;
    c.next = offset + bytes.length;
    if (c.text.length > this.maxChars) {
      c.text = newestLines(c.text, this.maxChars);
      c.cut = true;
    }
  }
}

// newestLines is the end of text, longer than maxChars, that a viewer keeps:
// from the first line start among the last maxChars characters, or those
// characters whole when no line starts there before the end (a line longer
// than maxChars). It depends on the text alone, and keeping it of a text and
// then adding more gives what keeping it of the whole text gives, so viewers
// that took the same bytes in different chunks keep the same text.
function newestLines(text: string, maxChars: number): string {
  const from = text.length - maxChars;
  const lineStart = text[from - 1] === '\n' ? from : text.indexOf('\n', from) + 1;
  return text.slice(lineStart > 0 && lineStart < text.length ? lineStart : from);
}
