import { appendFileSync, renameSync } from 'node:fs';
import path from 'node:path';

/**
 * Tiny append-only debug logger. The log file lives inside the cache
 * directory so it counts towards the on-disk size bound; it is kept small by
 * rotating past a fixed size.
 */
export class Logger {
  private readonly file: string;
  private readonly maxBytes: number;
  private bytes = 0;

  constructor(cacheDir: string, maxBytes = 64 * 1024) {
    this.file = path.join(cacheDir, 'cache.log');
    this.maxBytes = maxBytes;
  }

  log(level: 'info' | 'warn' | 'error', msg: string): void {
    const line = `${new Date().toISOString()} [${level}] [pid ${process.pid}] ${msg}\n`;
    try {
      appendFileSync(this.file, line);
      this.bytes += Buffer.byteLength(line);
      if (this.bytes > this.maxBytes) {
        // Best-effort rotation. Correctness never depends on this.
        try {
          renameSync(this.file, this.file + '.old');
          this.bytes = 0;
        } catch {
          /* another process rotated first */
        }
      }
    } catch {
      /* logging must never break cache operations */
    }
  }
}
