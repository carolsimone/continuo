import { Router, type Response } from 'express';
import * as grpc from '@grpc/grpc-js';
import type { LogRead, ReadLogRequest } from '../clients/execution-client';
import type { GrpcClient } from '../clients/grpc-client';
import { grpcDetails, sendGrpcError } from './grpc-status';
import { serveStoredFile } from './stored-files';
import { numberOrNull, toQueryTotals } from './task-attempt';

// MAX_ATTEMPT is the largest attempt number the routes read.
const MAX_ATTEMPT = 2147483647;
const NO_ATTEMPT_NUMBER = 'the attempt number is a whole number from 0';

// attemptNumber reads an attempt's number from a route, null when it is none.
function attemptNumber(raw: string): number | null {
  const attempt = /^\d{1,10}$/.test(raw) ? Number(raw) : MAX_ATTEMPT + 1;
  return attempt <= MAX_ATTEMPT ? attempt : null;
}

// readLogStatus maps how execution-controller's ReadLog failed onto the HTTP
// status the browser sees: no such attempt, or no log of it in the
// customer's bucket, is 404; a worker that did not answer 504; one that
// cannot send the log 502; anything else 503.
function readLogStatus(code: number | undefined): number {
  switch (code) {
    case grpc.status.NOT_FOUND:
    case grpc.status.FAILED_PRECONDITION:
      return 404;
    case grpc.status.INVALID_ARGUMENT:
      return 400;
    case grpc.status.DEADLINE_EXCEEDED:
      return 504;
    case grpc.status.ABORTED:
      return 502;
    default:
      return 503;
  }
}

// createAttemptsRouter serves the logs and the query lists of attempts under
// /api/attempts. client is run-controller's RunService, which holds the query
// lists. readLog is execution-controller's ReadLog; without it the routes that
// read a log from the customer's bucket answer 503. readStoredFile is
// execution-controller's ReadStoredFile; without it the route that reads
// continuo's copy of a failed attempt's log answers 503.
export function createAttemptsRouter(
  client: GrpcClient,
  readLog?: (req: ReadLogRequest) => LogRead,
  readStoredFile?: (key: string) => Promise<string>,
) {
  const router = Router();

  // GET /api/attempts/:id/logs?key= — continuo's copy of a failed attempt's
  // log, at the S3 key or address the attempt reports (log_s3_key), read
  // through execution-controller, which opens it with its tenant's key.
  router.get('/:id/logs', serveStoredFile(readStoredFile));

  // GET /api/attempts/:taskId/:attempt/log — the full log of a production
  // attempt continuo keeps no copy of, a succeeded one's, by its task and
  // number (passOn).
  router.get('/:taskId/:attempt/log', (req, res) => {
    const attempt = attemptNumber(req.params.attempt);
    if (attempt === null) return res.status(400).type('text/plain').send(NO_ATTEMPT_NUMBER);
    passOn(readLog, { task_id: req.params.taskId, attempt }, res);
  });

  // GET /api/attempts/:taskId/:attempt/queries — the query list of a production
  // attempt, by its task and number: what became of the list, the queries it
  // holds in the order they were sent, how many the attempt sent, and those
  // added up per kind.
  router.get('/:taskId/:attempt/queries', (req, res) => {
    const attempt = attemptNumber(req.params.attempt);
    if (attempt === null) return res.status(400).json({ error: NO_ATTEMPT_NUMBER });
    client.listAttemptQueries({ task_id: req.params.taskId, attempt }, (err: any, r: any) => {
      if (err) return sendGrpcError(res, err);
      res.json({
        state: r.state,
        queries: (r.queries ?? []).map(toListedQuery),
        total_count: Number(r.total_count ?? 0),
        totals: (r.totals ?? []).map(toQueryTotals),
      });
    });
  });

  // GET /api/attempts/:attemptId/log — the full log of an attempt continuo
  // keeps no copy of, by the attempt's id: a release check leg's node names
  // its attempt so (attempt_id), since it has no task of its own (passOn).
  router.get('/:attemptId/log', (req, res) => {
    passOn(readLog, { attempt_id: req.params.attemptId }, res);
  });

  return router;
}

// toListedQuery maps one query of a query list onto the HTTP response. A table
// the node's runtime did not name and rows the warehouse did not report cross as
// null.
function toListedQuery(q: any) {
  return {
    position: Number(q.position),
    kind: q.kind,
    table: q.table || null,
    sent_after_milliseconds: Number(q.sent_after_milliseconds ?? 0),
    milliseconds: Number(q.milliseconds ?? 0),
    rows: numberOrNull(q.rows),
    before_code_start: Boolean(q.before_code_start),
    failed: Boolean(q.failed),
  };
}

// passOn answers res with the log ReadLog reads for req: execution-controller
// asks the worker, which reads it from the customer's bucket and sends it, and
// the log is passed on as it arrives; nothing of it is stored. With the worker
// offline it answers 409, naming where the log lies in the bucket; without
// readLog, 503.
function passOn(readLog: ((req: ReadLogRequest) => LogRead) | undefined, req: ReadLogRequest, res: Response) {
  if (!readLog) {
    res.status(503).type('text/plain').send('this ui reads no logs from the customer\'s bucket');
    return;
  }
  const call = readLog(req);
  // The status goes with the log's first byte or its end, so a worker that
  // does not answer, or cannot send the log, still gets its own status: the
  // header alone says only where the log is.
  let complete = true;
  let started = false;
  let answered = false;
  const start = () => {
    if (!started) {
      started = true;
      res.status(200).type('text/plain');
    }
  };
  res.on('close', () => call.cancel());
  call.on('data', (m: any) => {
    if (answered) return;
    if (m.header) {
      const h = m.header;
      if (!h.worker_up) {
        answered = true;
        res.status(409).type('text/plain').send(
          `The worker ${h.worker_id} is offline, so continuo cannot read this log now.\n` +
          `The full log lies in your bucket at ${h.location}\n`);
        return;
      }
      complete = h.complete;
      return;
    }
    if (m.data && m.data.length > 0) {
      start();
      // A browser that takes the log more slowly than it comes holds the
      // call back, so the log waits in the relay, never in this process.
      if (!res.write(m.data)) {
        call.pause();
        res.once('drain', () => call.resume());
      }
    }
  });
  call.on('error', (err: any) => {
    if (answered || err?.code === grpc.status.CANCELLED) return;
    answered = true;
    const reason = grpcDetails(err) || 'execution-controller cannot read the log now';
    if (!started) {
      res.status(readLogStatus(err?.code)).type('text/plain').send(reason + '\n');
      return;
    }
    res.end(`\n[continuo] the log stopped here: ${reason}\n`);
  });
  call.on('end', () => {
    if (answered) return;
    answered = true;
    start();
    if (!complete) {
      res.write('\n[continuo] the copy of this log in your bucket is not complete: the worker could not write all of it there.\n');
    }
    res.end();
  });
}
