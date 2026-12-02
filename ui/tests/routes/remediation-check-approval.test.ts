import { describe, it, expect, vi } from 'vitest';
import express from 'express';
import request from 'supertest';
import { createRemediationRouter } from '../../src/server/routes/remediation';
import type { RemediationClient } from '../../src/server/clients/remediation-client';

// grpcError builds the error @grpc/grpc-js rejects with: a code, a message
// that carries the status prefix, and the server's own text as details.
function grpcError(code: number, details: string): Error {
  const err: any = new Error(`${code} ${details}`);
  err.code = code;
  err.details = details;
  return err;
}

const GRPC_INVALID_ARGUMENT = 3;
const GRPC_NOT_FOUND = 5;
const GRPC_FAILED_PRECONDITION = 9;
const GRPC_UNAVAILABLE = 14;

function makeRemediation(answerCheckApproval: RemediationClient['answerCheckApproval']): RemediationClient {
  return {
    listFixes: vi.fn(),
    getFix: vi.fn(),
    beginPullRequest: vi.fn(),
    recordPullRequest: vi.fn(),
    failPullRequest: vi.fn(),
    answerCheckApproval,
  };
}

function appWith(remediation: RemediationClient, userId?: string) {
  const app = express();
  app.use(express.json());
  if (userId !== undefined) {
    app.use((req: any, _res: any, next: any) => {
      req.user = { userId, role: 'operator', email: '', name: '' };
      next();
    });
  }
  app.use('/api/remediation', createRemediationRouter(remediation, undefined, vi.fn()));
  return app;
}

describe('POST /api/remediation/fixes/:id/check-approval', () => {
  it('sends Run the check as RUN_CHECK, with the user who answered, and returns the fix', async () => {
    const answer = vi.fn().mockResolvedValue({ id: 'f1', status: 'awaiting_approval' });
    const res = await request(appWith(makeRemediation(answer), 'alice'))
      .post('/api/remediation/fixes/f1/check-approval')
      .send({ answer: 'run' });

    expect(res.status).toBe(200);
    expect(res.body).toEqual({ id: 'f1', status: 'awaiting_approval' });
    expect(answer).toHaveBeenCalledWith({ id: 'f1', answer: 'CHECK_APPROVAL_ANSWER_RUN_CHECK', answered_by: 'alice' });
  });

  it('sends Reject as REJECT, with no name when the ui knows no user', async () => {
    const answer = vi.fn().mockResolvedValue({ id: 'f1' });
    const res = await request(appWith(makeRemediation(answer)))
      .post('/api/remediation/fixes/f1/check-approval')
      .send({ answer: 'reject' });

    expect(res.status).toBe(200);
    expect(answer).toHaveBeenCalledWith({ id: 'f1', answer: 'CHECK_APPROVAL_ANSWER_REJECT', answered_by: '' });
  });

  it.each([['maybe'], ['constructor'], [['run']], [undefined]])('refuses the answer %j with 400, without calling agent-remediation', async (given) => {
    const answer = vi.fn();
    const res = await request(appWith(makeRemediation(answer)))
      .post('/api/remediation/fixes/f1/check-approval')
      .send({ answer: given });

    expect(res.status).toBe(400);
    expect(res.body.error).toBe('answer must be "run" or "reject"');
    expect(answer).not.toHaveBeenCalled();
  });

  it.each([
    [GRPC_NOT_FOUND, 404, 'fix not found'],
    [GRPC_FAILED_PRECONDITION, 409, 'the check approval of this fix was answered already: alice chose run'],
    [GRPC_INVALID_ARGUMENT, 400, 'answer must be RUN_CHECK or REJECT'],
  ])('answers gRPC code %i with %i and the server text', async (code, status, text) => {
    const answer = vi.fn().mockRejectedValue(grpcError(code, text));
    const res = await request(appWith(makeRemediation(answer)))
      .post('/api/remediation/fixes/f1/check-approval')
      .send({ answer: 'run' });

    expect(res.status).toBe(status);
    expect(res.body.error).toBe(text);
  });

  it('answers 502 when agent-remediation cannot be reached', async () => {
    const answer = vi.fn().mockRejectedValue(grpcError(GRPC_UNAVAILABLE, 'connect refused'));
    const res = await request(appWith(makeRemediation(answer)))
      .post('/api/remediation/fixes/f1/check-approval')
      .send({ answer: 'run' });

    expect(res.status).toBe(502);
    expect(res.body.error).toBe('agent-remediation request failed');
  });
});
