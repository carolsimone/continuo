import { Router } from 'express';
import { serveStoredFile } from './stored-files';

// createLogsRouter serves GET /api/logs?key=: the text of one stored object
// (a leg's dbt log, a fix's diff), by its key or its s3:// URI, read through
// execution-controller's ReadStoredFile (getLog), which opens a sealed file
// with its tenant's key; without it the route answers 503. It sits outside
// /api/releases so no release id can reach it.
export function createLogsRouter(getLog?: (key: string) => Promise<string>) {
  const router = Router();
  router.get('/', serveStoredFile(getLog));
  return router;
}
