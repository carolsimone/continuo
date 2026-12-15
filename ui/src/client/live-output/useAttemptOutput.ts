import { useEffect, useState } from 'react';
import { LiveOutput, type OutputFrame } from './live-output';

// Where a live output socket stands: connecting (no frame yet), live
// (frames come), waiting (execution-controller holds no such attempt yet:
// it is still dispatched, or the socket asks again shortly), ended (the
// attempt ended; the socket is not opened again), failed (the request is
// one the server cannot answer; it is not asked again).
export type OutputState = 'connecting' | 'live' | 'waiting' | 'ended' | 'failed';

export interface AttemptOutput {
  output: LiveOutput;
  state: OutputState;
  // version changes with every frame taken, so a component re-renders.
  version: number;
}

// RETRY_MAX_MS bounds the wait before the socket is opened again after it
// closed; it doubles from one second. NOT_FOUND_RETRY_MS is the wait after
// execution-controller held no such attempt yet.
const RETRY_MAX_MS = 15000;
const NOT_FOUND_RETRY_MS = 2000;

// useAttemptOutput follows the live output of attempt `attempt` of the task
// over /ws/attempt-output. A socket that closes before the attempt ended is
// opened again with the cursor of the last entry taken, so the viewer
// neither misses nor repeats output.
export function useAttemptOutput(taskId: string, attempt: number): AttemptOutput {
  const [output] = useState(() => new LiveOutput());
  const [state, setState] = useState<OutputState>('connecting');
  const [version, setVersion] = useState(0);

  useEffect(() => {
    let unmounted = false;
    let done = false;
    let retry = 0;
    let timer: ReturnType<typeof setTimeout> | undefined;
    let ws: WebSocket | undefined;

    function again(delay: number) {
      if (!unmounted && !done) timer = setTimeout(connect, delay);
    }

    function connect() {
      const proto = window.location.protocol === 'https:' ? 'wss' : 'ws';
      const qs = new URLSearchParams({ task: taskId, attempt: String(attempt) });
      if (output.cursor) qs.set('after', output.cursor);
      ws = new WebSocket(`${proto}://${window.location.host}/ws/attempt-output?${qs}`);
      let waitAfterClose: number | null = null;
      ws.onmessage = (ev) => {
        const frame = JSON.parse(ev.data) as OutputFrame;
        if (frame.type === 'error') {
          if (frame.code === 'invalid') {
            done = true;
            setState('failed');
          } else if (frame.code === 'not_found') {
            waitAfterClose = NOT_FOUND_RETRY_MS;
            setState('waiting');
          }
          return;
        }
        retry = 0;
        output.apply(frame);
        setVersion((v) => v + 1);
        if (frame.type === 'ended') {
          done = true;
          setState('ended');
        } else {
          setState('live');
        }
      };
      ws.onclose = () => {
        if (waitAfterClose !== null) {
          again(waitAfterClose);
          return;
        }
        again(Math.min(1000 * 2 ** retry, RETRY_MAX_MS));
        retry += 1;
      };
    }

    connect();
    return () => {
      unmounted = true;
      if (timer) clearTimeout(timer);
      ws?.close();
    };
  }, [taskId, attempt, output]);

  return { output, state, version };
}
