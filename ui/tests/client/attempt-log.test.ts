import { describe, it, expect } from 'vitest';
import { attemptLogHref } from '../../src/client/attempt-log';

describe('attemptLogHref', () => {
  it('opens continuo\'s copy of a failed attempt\'s log by its key', () => {
    expect(attemptLogHref({ task_id: 't-1', attempt: 2, log_s3_key: 'logs/task-executions/a b.log' }, true))
      .toBe('/api/attempts/t-1/logs?key=logs%2Ftask-executions%2Fa%20b.log');
  });

  it('opens the full log from the customer\'s bucket for an ended attempt continuo keeps no copy of', () => {
    expect(attemptLogHref({ task_id: 't-1', attempt: 2, log_s3_key: null }, true)).toBe('/api/attempts/t-1/2/log');
  });

  it('opens no log of an attempt that has not ended', () => {
    expect(attemptLogHref({ task_id: 't-1', attempt: 0, log_s3_key: null }, false)).toBeNull();
  });
});
