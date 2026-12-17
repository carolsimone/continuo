import * as grpc from '@grpc/grpc-js';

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
