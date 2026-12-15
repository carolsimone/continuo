import { describe, it, expect } from 'vitest';
import { applyServerMessage, initialChatState, appendUserText, resolveConfirm } from '../../src/client/chat/chat-state';

describe('chat-state reducer', () => {
  it('builds a user → tool → assistant transcript and replaces partials on final', () => {
    let s = appendUserText(initialChatState, 'how is daily?');
    s = applyServerMessage(s, { type: 'tool', command: 'continuo schedule status daily' });
    s = applyServerMessage(s, { type: 'text', text: 'partial' });
    s = applyServerMessage(s, { type: 'final', text: 'All 40 tasks green.' });
    expect(s.items).toEqual([
      { kind: 'user', text: 'how is daily?' },
      { kind: 'tool', command: 'continuo schedule status daily' },
      { kind: 'assistant', text: 'All 40 tasks green.', done: true },
    ]);
  });

  it('opens a fresh assistant bubble per turn', () => {
    let s = appendUserText(initialChatState, 'q1');
    s = applyServerMessage(s, { type: 'final', text: 'a1' });
    s = appendUserText(s, 'q2');
    s = applyServerMessage(s, { type: 'final', text: 'a2' });
    expect(s.items.filter((i) => i.kind === 'assistant')).toEqual([
      { kind: 'assistant', text: 'a1', done: true },
      { kind: 'assistant', text: 'a2', done: true },
    ]);
  });

  it('renders an error item', () => {
    const s = applyServerMessage(initialChatState, { type: 'error', code: 'agent_failed', message: 'boom' });
    expect(s.items).toContainEqual({ kind: 'error', message: 'boom' });
  });

  it('opens a second assistant bubble when text follows a tool, final replacing only the last', () => {
    let s = appendUserText(initialChatState, 'q');
    s = applyServerMessage(s, { type: 'text', text: 'Looking' });
    s = applyServerMessage(s, { type: 'tool', command: 'continuo schedule list' });
    s = applyServerMessage(s, { type: 'text', text: 'Working' });
    s = applyServerMessage(s, { type: 'final', text: 'Done' });
    expect(s.items).toEqual([
      { kind: 'user', text: 'q' },
      { kind: 'assistant', text: 'Looking', done: false },
      { kind: 'tool', command: 'continuo schedule list' },
      { kind: 'assistant', text: 'Done', done: true },
    ]);
  });
});

describe('notices', () => {
  const refusalText = '**Model refusal:** the model provider declined to answer this request for its own safety reasons. Rephrase the request, or ask an operator.';

  it('replaces the half-written answer with a model_refusal notice and ends the turn', () => {
    let s = appendUserText(initialChatState, 'a refused question');
    s = applyServerMessage(s, { type: 'text', text: 'Here is how ' });
    s = applyServerMessage(s, { type: 'notice', code: 'model_refusal', text: refusalText });
    expect(s.items).toEqual([
      { kind: 'user', text: 'a refused question' },
      { kind: 'notice', code: 'model_refusal', text: refusalText },
    ]);
    expect(s.streaming).toBe(false);
  });

  it('replaces the refused answer even when the person queued another question after it', () => {
    let s = appendUserText(initialChatState, 'a refused question');
    s = applyServerMessage(s, { type: 'text', text: 'Here is how ' });
    s = appendUserText(s, 'a queued question');
    s = applyServerMessage(s, { type: 'notice', code: 'model_refusal', text: refusalText });
    expect(s.items).toEqual([
      { kind: 'user', text: 'a refused question' },
      { kind: 'notice', code: 'model_refusal', text: refusalText },
      { kind: 'user', text: 'a queued question' },
    ]);
  });

  it('ignores the empty final that follows a refusal notice', () => {
    let s = appendUserText(initialChatState, 'q');
    s = applyServerMessage(s, { type: 'text', text: 'Here is how ' });
    s = applyServerMessage(s, { type: 'notice', code: 'model_refusal', text: refusalText });
    s = applyServerMessage(s, { type: 'final', text: '' });
    expect(s.items).toEqual([
      { kind: 'user', text: 'q' },
      { kind: 'notice', code: 'model_refusal', text: refusalText },
    ]);
    expect(s.streaming).toBe(false);
  });

  it('keeps the text of an earlier step of a refused turn', () => {
    let s = appendUserText(initialChatState, 'q');
    s = applyServerMessage(s, { type: 'text', text: 'Looking' });
    s = applyServerMessage(s, { type: 'tool', command: 'continuo schedule list' });
    s = applyServerMessage(s, { type: 'notice', code: 'model_refusal', text: refusalText });
    expect(s.items).toEqual([
      { kind: 'user', text: 'q' },
      { kind: 'assistant', text: 'Looking', done: false },
      { kind: 'tool', command: 'continuo schedule list' },
      { kind: 'notice', code: 'model_refusal', text: refusalText },
    ]);
  });

  it('shows a cut_off notice after the answer it is about', () => {
    let s = appendUserText(initialChatState, 'list everything');
    s = applyServerMessage(s, { type: 'text', text: 'a, b' });
    s = applyServerMessage(s, { type: 'final', text: 'a, b' });
    s = applyServerMessage(s, { type: 'notice', code: 'cut_off', text: '**Cut off:** stops here.' });
    expect(s.items).toEqual([
      { kind: 'user', text: 'list everything' },
      { kind: 'assistant', text: 'a, b', done: true },
      { kind: 'notice', code: 'cut_off', text: '**Cut off:** stops here.' },
    ]);
    expect(s.streaming).toBe(false);
  });

  it('shows the notices of a reloaded thread where they happened', () => {
    const s = applyServerMessage(initialChatState, {
      type: 'history',
      messages: [
        { role: 'user', text: 'a refused question' },
        { role: 'notice', code: 'model_refusal', text: refusalText },
        { role: 'user', text: 'next' },
        { role: 'assistant', text: 'Sure.' },
      ],
    });
    expect(s.items).toEqual([
      { kind: 'user', text: 'a refused question' },
      { kind: 'notice', code: 'model_refusal', text: refusalText },
      { kind: 'user', text: 'next' },
      { kind: 'assistant', text: 'Sure.', done: true },
    ]);
  });
});

describe('confirm flow state', () => {
  it('appends a confirm item and blocks input while pending', () => {
    const s = applyServerMessage(initialChatState, {
      type: 'confirm_request', actionId: 'a1', summary: 'Run `continuo schedule run daily`?',
    });
    const last = s.items[s.items.length - 1];
    expect(last).toEqual({ kind: 'confirm', actionId: 'a1', summary: 'Run `continuo schedule run daily`?', resolved: null });
    expect(s.pendingConfirm).toBe('a1');
  });

  it('resolveConfirm marks the item and unblocks input', () => {
    let s = applyServerMessage(initialChatState, { type: 'confirm_request', actionId: 'a1', summary: 'x' });
    s = resolveConfirm(s, 'a1', true);
    const last = s.items[s.items.length - 1] as any;
    expect(last.resolved).toBe(true);
    expect(s.pendingConfirm).toBeNull();
  });
});

describe('history + thread', () => {
  it('thread replaces session id semantics', () => {
    const s = applyServerMessage(initialChatState, { type: 'thread', threadId: 't-9' });
    expect(s.threadId).toBe('t-9');
  });

  it('history replaces items with replayed transcript', () => {
    const s = applyServerMessage(initialChatState, {
      type: 'history',
      messages: [
        { role: 'user', text: 'q' },
        { role: 'tool', command: 'schedule_status' },
        { role: 'assistant', text: 'a' },
      ],
    });
    expect(s.items).toEqual([
      { kind: 'user', text: 'q' },
      { kind: 'tool', command: 'schedule_status' },
      { kind: 'assistant', text: 'a', done: true },
    ]);
  });

  it('history replay clears stale streaming/pendingConfirm flags', () => {
    const stale = { ...initialChatState, streaming: true, pendingConfirm: 'old' };
    const s = applyServerMessage(stale, { type: 'history', messages: [{ role: 'user', text: 'q' }] });
    expect(s.streaming).toBe(false);
    expect(s.pendingConfirm).toBeNull();
  });
});

describe('thread_not_found recovery', () => {
  it('clears the threadId so the next connection opens a fresh thread', () => {
    let s = applyServerMessage(initialChatState, { type: 'thread', threadId: 't-gone' });
    expect(s.threadId).toBe('t-gone');
    s = applyServerMessage(s, { type: 'error', code: 'thread_not_found', message: 'not found' });
    expect(s.threadId).toBeNull();
    expect(s.items).toContainEqual({ kind: 'error', message: 'not found' });
  });

  it('leaves the threadId intact for a generic error', () => {
    let s = applyServerMessage(initialChatState, { type: 'thread', threadId: 't-1' });
    s = applyServerMessage(s, { type: 'error', code: 'agent_unavailable', message: 'down' });
    expect(s.threadId).toBe('t-1');
  });
});

describe('error never leaves input stuck disabled', () => {
  it('an error while a confirm is pending clears pendingConfirm', () => {
    let s = applyServerMessage(initialChatState, { type: 'confirm_request', actionId: 'a1', summary: 'x' });
    expect(s.pendingConfirm).toBe('a1');
    s = applyServerMessage(s, { type: 'error', code: 'agent_failed', message: 'agent crashed' });
    expect(s.pendingConfirm).toBeNull();
    expect(s.items).toContainEqual({ kind: 'error', message: 'agent crashed' });
    // the confirm item remains in the transcript (unresolved is harmless once the agent is gone)
    expect(s.items.some((i) => i.kind === 'confirm')).toBe(true);
  });
});
