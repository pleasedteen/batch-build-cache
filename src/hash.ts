import { createHash } from 'node:crypto';

/** SHA-256 hex digest of a buffer. Used as the content-addressed blob id. */
export function sha256(data: Buffer): string {
  return createHash('sha256').update(data).digest('hex');
}
