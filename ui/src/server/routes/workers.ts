import { Router } from 'express';
import type { ExecutionClient } from '../clients/execution-client';
import { sendGrpcError } from './grpc-status';
import { toISO } from './timestamp';

// workerToJson renders one worker of WorkerQuery.ListWorkers for the browser:
// timestamps as ISO strings (null when unset), the takeover count as a
// number, and the clock offset as null until the worker has reported one.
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
  };
}

// createWorkersRouter serves GET /api/workers: every worker's connection, as
// execution-controller's internal port (WorkerQuery.ListWorkers) answers it.
// The workers page polls it.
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
  return router;
}
