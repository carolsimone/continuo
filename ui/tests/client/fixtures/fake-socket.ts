import { act } from '@testing-library/react';

// FakeSocket stands in for the browser's WebSocket: each one the page opens is kept, with
// its URL, and the test delivers frames and closes it. A test sets it with
// vi.stubGlobal('WebSocket', FakeSocket), and empties opened before.
export class FakeSocket {
  static opened: FakeSocket[] = [];
  onmessage: ((ev: { data: string }) => void) | null = null;
  onclose: (() => void) | null = null;
  closed = false;
  constructor(public url: string) {
    FakeSocket.opened.push(this);
  }
  deliver(...frames: object[]) {
    act(() => frames.forEach(frame => this.onmessage?.({ data: JSON.stringify(frame) })));
  }
  drop() {
    act(() => this.onclose?.());
  }
  close() {
    this.closed = true;
  }
}
