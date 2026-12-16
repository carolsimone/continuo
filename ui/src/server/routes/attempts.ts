import { Router } from 'express';
import * as grpc from '@grpc/grpc-js';
import { getLogObject } from '../clients/s3';
import type { LogRead, ReadLogRequest } from '../clients/execution-client';
import { grpcDetails } from './grpc-status';

// MAX_ATTEMPT is the largest attempt number the log route reads.
const MAX_ATTEMPT = 2147483647;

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

// createAttemptsRouter serves the logs of task attempts under /api/attempts.
// readLog is execution-controller's ReadLog; without it the route that reads
// a log from the customer's bucket answers 503.
export function createAttemptsRouter(readLog?: (req: ReadLogRequest) => LogRead) {
  const router = Router();

  // GET /api/attempts/:id/logs?key= — continuo's copy of a failed attempt's
  // log, read from object storage at the S3 key the attempt reports
  // (log_s3_key).
  router.get('/:id/logs', async (req, res) => {
    const key = req.query.key as string;
    if (!key) {
      return res.status(400).json({ error: 'key query param is required' });
    }
    try {
      const content = await getLogObject(key);
      res.setHeader('Content-Type', 'text/plain');
      res.send(content);
    } catch (err: any) {
      res.status(502).json({ error: 'Failed to fetch log from storage' });
    }
  });

  // GET /api/attempts/:taskId/:attempt/log — the full log of an attempt
  // continuo keeps no copy of, a succeeded one's: execution-controller asks
  // the worker, which reads it from the customer's bucket and sends it, and
  // the route passes it on as it arrives; nothing of it is stored. With the
  // worker offline it answers 409, naming where the log lies in the bucket.
  router.get('/:taskId/:attempt/log', (req, res) => {
    const raw = req.params.attempt;
    const attempt = /^\d{1,10}$/.test(raw) ? Number(raw) : -1;
    if (attempt < 0 || attempt > MAX_ATTEMPT) {
      return res.status(400).type('text/plain').send('the attempt number is a whole number from 0');
    }
    if (!readLog) {
      return res.status(503).type('text/plain').send('this ui reads no logs from the customer\'s bucket');
    }
    const call = readLog({ task_id: req.params.taskId, attempt });
    let complete = true;
    let started = false;
    res.on('close', () => call.cancel());
    call.on('data', (m: any) => {
      if (m.header) {
        const h = m.header;
        if (!h.worker_up) {
          res.status(409).type('text/plain').send(
            `The worker ${h.worker_id} is offline, so continuo cannot read this log now.\n` +
            `The full log lies in your bucket at ${h.location}\n`);
          started = true;
          return;
        }
        complete = h.complete;
        res.status(200).type('text/plain');
        started = true;
        return;
      }
      if (m.data && m.data.length > 0) res.write(m.data);
    });
    call.on('error', (err: any) => {
      if (err?.code === grpc.status.CANCELLED) return;
      const reason = grpcDetails(err) || 'execution-controller cannot read the log now';
      if (!started) {
        res.status(readLogStatus(err?.code)).type('text/plain').send(reason + '\n');
        return;
      }
      if (!res.writableEnded) res.end(`\n[continuo] the log stopped here: ${reason}\n`);
    });
    call.on('end', () => {
      if (res.writableEnded) return;
      if (!complete) {
        res.write('\n[continuo] the copy of this log in your bucket is not complete: the worker could not write all of it there.\n');
      }
      res.end();
    });
  });

  return router;
}
