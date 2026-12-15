// The frames of the live output socket (/ws/attempt-output), as the ui server
// sends them.
import type { OutputFrame } from '../../server/ws/output-frame';
import type { AttemptStatus } from '../../server/generated/vocabulary.gen';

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

// GAP is the line that stands for output the live buffer no longer held.
const GAP = '… output cut …\n';

// DEFAULT_MAX_CHARS is how many characters of a container's output a viewer
// keeps: the newest, whole lines.
const DEFAULT_MAX_CHARS = 1_000_000;

function bytesOf(base64: string): Uint8Array {
  const raw = atob(base64);
  const out = new Uint8Array(raw.length);
  for (let i = 0; i < raw.length; i++) out[i] = raw.charCodeAt(i);
  return out;
}

// LiveOutput is what a viewer of one attempt holds: each container's text,
// in the order the containers appeared, how each ended, the attempt's
// acceptance, its worker's connection, its end, and the cursor of the last
// entry, which a viewer that connects again passes on. apply takes the
// frames in the order the socket delivers them.
export class LiveOutput {
  containers: ContainerOutput[] = [];
  accepted: string | null = null;
  connection: { workerId: string; up: boolean; downSince: string | null } | null = null;
  ended: AttemptStatus | null = null;
  cursor = '';
  private decoders = new Map<string, TextDecoder>();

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
      // The bytes between were dropped from the live buffer.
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
    c.text += decoder.decode(bytes, { stream: true });
    c.next = offset + bytes.length;
    if (c.text.length > this.maxChars) {
      let kept = c.text.slice(-this.maxChars);
      const lineEnd = kept.indexOf('\n');
      if (lineEnd >= 0 && lineEnd < kept.length - 1) kept = kept.slice(lineEnd + 1);
      c.text = kept;
      c.cut = true;
    }
  }
}
