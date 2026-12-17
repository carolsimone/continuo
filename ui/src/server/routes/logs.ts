import { Router } from 'express';
import { storedFileKey, storedFileStatus } from './stored-files';

// createLogsRouter serves GET /api/logs?key=: the text of one stored object
// (a leg's dbt log, a fix's diff), by its key or its s3:// URI, read through
// execution-controller's ReadStoredFile (getLog), which opens a sealed file
// with its tenant's key; without it the route answers 503. It sits outside
// /api/releases so no release id can reach it.
export function createLogsRouter(getLog?: (key: string) => Promise<string>) {
  const router = Router();
  router.get('/', async (req, res) => {
    const key = (req.query.key as string) || '';
    if (!key) return res.status(400).json({ error: 'key query param is required' });
    if (!getLog) return res.status(503).json({ error: 'execution-controller is not configured' });
    try {
      const content = await getLog(storedFileKey(key));
      res.setHeader('Content-Type', 'text/plain');
      res.send(content);
    } catch (err: any) {
      res.status(storedFileStatus(err?.code)).json({ error: 'Failed to fetch log from storage' });
    }
  });
  return router;
}
