export type ServerMessage =
  | { type: 'thread'; threadId: string }
  | { type: 'history'; messages: { role: string; text?: string; command?: string; code?: string }[] }
  | { type: 'tool'; command: string }
  | { type: 'text'; text: string }
  | { type: 'final'; text: string }
  | { type: 'confirm_request'; actionId: string; summary: string }
  | { type: 'error'; code: string; message: string }
  // A notice is a line continuo writes into the thread: shown and kept, never
  // sent to the model. It comes at the end of its turn.
  | { type: 'notice'; code: string; text: string };
