import { Router } from 'express';
import type { ExecutionClient } from '../clients/execution-client';
import { sendGrpcError } from './grpc-status';
import { toISO } from './timestamp';

// checkToJson renders the last result of one of a worker's checks: its time
// as an ISO string, null while the check has not run, and off true for a
// check the worker's settings switch off.
function checkToJson(c: any) {
  return {
    check: c.check ?? '',
    passed: Boolean(c.passed),
    problem: c.problem ?? '',
    checked_at: toISO(c.checked_at),
    running: Boolean(c.running),
    off: Boolean(c.off),
  };
}

// workerToJson renders one worker of WorkerQuery.ListWorkers for the browser:
// timestamps as ISO strings (null when unset), the takeover count as a
// number, the clock offset as null until the worker has reported one, and
// the last result of each of its checks.
function workerToJson(w: any) {
  return {
    tenant_id: w.tenant_id ?? '',
    worker_id: w.worker_id ?? '',
    connected: Boolean(w.connected),
    connected_since: toISO(w.connected_since),
    disconnected_since: toISO(w.disconnected_since),
    from_address: w.from_address ?? '',
    version: w.version ?? '',
    clock_offset_seconds: w.clock_offset_known ? Number(w.clock_offset_seconds) : null,
    held_by_instance: w.held_by_instance ?? '',
    ready: Boolean(w.ready),
    failed_check: w.failed_check ?? '',
    takeovers: Number(w.takeovers ?? 0),
    renewed_at: toISO(w.renewed_at),
    checks: (w.checks ?? []).map(checkToJson),
  };
}

// createWorkersRouter serves GET /api/workers: every worker's connection and
// checks, as execution-controller's internal port (WorkerQuery.ListWorkers)
// answers it, which the workers page polls; and POST
// /api/workers/:tenant/:worker/checks, an operator's request that the worker
// run its checks again (WorkerQuery.RunWorkerChecks), answered 202 once
// recorded: the worker runs them when the request reaches it, and the next
// polls show the new results.
export function createWorkersRouter(client: ExecutionClient) {
  const router = Router();
  router.get('/', async (_req, res) => {
    try {
      const out = await client.listWorkers({});
      res.json({ workers: (out?.workers ?? []).map(workerToJson), read_at: toISO(out?.read_at) });
    } catch (err: any) {
      sendGrpcError(res, err);
    }
  });
  router.post('/:tenant/:worker/checks', async (req, res) => {
    try {
      await client.runWorkerChecks({ tenant_id: req.params.tenant, worker_id: req.params.worker });
      res.status(202).json({ requested: true });
    } catch (err: any) {
      sendGrpcError(res, err);
    }
  });
  return router;
}
