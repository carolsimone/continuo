import * as grpc from '@grpc/grpc-js';
import type { Request, Response } from 'express';

// storedFileKey is the key in continuo's bucket of raw, a key or its
// s3://<bucket>/ address: execution-controller's ReadStoredFile takes a key.
export function storedFileKey(raw: string): string {
  const m = raw.match(/^s3:\/\/[^/]+\/(.+)$/);
  return m ? m[1] : raw;
}

// storedFileStatus maps how execution-controller's ReadStoredFile failed onto
// the HTTP status the browser sees: no file at the key is 404, a key that
// names none 400, anything else (a file that does not open, a read that
// failed) 502.
export function storedFileStatus(code: number | undefined): number {
  switch (code) {
    case grpc.status.NOT_FOUND:
      return 404;
    case grpc.status.INVALID_ARGUMENT:
      return 400;
    default:
      return 502;
  }
}

// serveStoredFile answers GET ...?key= with the text of the file continuo
// stores at the key (a key or its s3:// address), read through
// execution-controller's ReadStoredFile (readStoredFile), which opens a file of
// a tenant's sealed folder with the tenant's key: no key is 400, no
// readStoredFile 503, and a failed read the status storedFileStatus gives.
export function serveStoredFile(readStoredFile?: (key: string) => Promise<string>) {
  return async (req: Request, res: Response) => {
    const key = (req.query.key as string) || '';
    if (!key) return res.status(400).json({ error: 'key query param is required' });
    if (!readStoredFile) return res.status(503).json({ error: 'execution-controller is not configured' });
    try {
      const content = await readStoredFile(storedFileKey(key));
      res.setHeader('Content-Type', 'text/plain');
      res.send(content);
    } catch (err: any) {
      res.status(storedFileStatus(err?.code)).json({ error: 'Failed to fetch log from storage' });
    }
  };
}
