import { randomFillSync } from 'node:crypto';
import { writeFileSync } from 'node:fs';
import { BuildCache } from '../cache.js';
import { directoryFileBytes } from '../fsutil.js';
import { sha256 } from '../hash.js';

/**
 * Verification worker. Each worker is an independent OS process opened against
 * the same cache directory. Events are emitted as one JSON object per line on
 * stdout; writeFileSync + file descriptor 1 makes the line durable even if the
 * process is killed immediately afterwards.
 */
function emit(event: Record<string, unknown>): void {
  writeFileSync(1, JSON.stringify({ t: Date.now(), pid: process.pid, ...event }) + '\n');
}

function parseArgs(): Record<string, string> {
  const out: Record<string, string> = {};
  for (let i = 2; i < process.argv.length; i += 2) {
    out[process.argv[i].replace(/^--/, '')] = process.argv[i + 1];
  }
  return out;
}

function randomBody(seed: number, size: number): Buffer {
  const buf = Buffer.alloc(size);
  const rnd = Buffer.alloc(8);
  randomFillSync(rnd);
  buf.writeBigUInt64LE(BigInt(seed) ^ rnd.readBigUInt64LE(0), 0);
  // Deterministic-ish fill from the seed, cheap for multi-MiB bodies.
  let state = (BigInt(seed) * 0x9e3779b97f4a7c15n + rnd.readBigUInt64LE(0)) &
    0xffffffffffffffffn;
  for (let off = 8; off + 8 <= buf.length; off += 8) {
    state ^= state << 13n;
    state ^= state >> 7n;
    state ^= state << 17n;
    state &= 0xffffffffffffffffn;
    buf.writeBigUInt64LE(state, off);
  }
  return buf;
}

const args = parseArgs();
const mode = args.mode;
const cacheDir = args.dir;
const quotaBytes = Number(args.quota);

async function main(): Promise<void> {
  const cache = await BuildCache.open({ cacheDir, quotaBytes });

  if (mode === 'reader') {
    const keys = args.keys.split(',');
    const iterations = Number(args.iterations);
    const pauseMs = Number(args.pauseMs ?? 0);
    let hits = 0;
    let retries = 0;
    let misses = 0;
    let pausedOnce = false;
    for (let i = 0; i < iterations; i++) {
      const result = await cache.readBatch(keys, {
        afterItem: async (index) => {
          // Exactly one long pause between the first two artifacts, as required.
          if (!pausedOnce && index === 0 && pauseMs > 0) {
            pausedOnce = true;
            emit({ ev: 'pause-start', iteration: i });
            await new Promise((r) => setTimeout(r, pauseMs));
            emit({ ev: 'pause-end', iteration: i });
          }
        },
      });
      if (result.hit) {
        hits++;
        // Re-verify every body independently; all bodies share one stateId.
        for (const item of result.items) {
          if (sha256(item.data) !== item.hash) throw new Error(`reader verify failed for ${item.key}`);
        }
        if (typeof result.stateId !== 'number') throw new Error('missing state id on full hit');
      } else if (result.retryable) {
        retries++;
      } else {
        misses++;
        emit({ ev: 'miss', missing: result.missingKeys, corrupt: result.corruptKeys });
      }
    }
    emit({ ev: 'reader-done', hits, retries, misses });
  } else if (mode === 'publisher') {
    const keys = args.keys.split(',');
    const iterations = Number(args.iterations);
    const bodySize = Number(args.bodySize);
    let commits = 0;
    for (let i = 0; i < iterations; i++) {
      const items = keys.map((key, j) => ({
        key,
        data: randomBody(i * 1000 + j + process.pid, bodySize),
      }));
      const result = await cache.publishBatch(items);
      commits++;
      emit({ ev: 'committed', iteration: i, stateId: result.stateId, evicted: result.evictedKeys.length });
    }
    emit({ ev: 'publisher-done', commits });
  } else if (mode === 'watcher') {
    const durationMs = Number(args.durationMs);
    const intervalMs = Number(args.intervalMs ?? 100);
    const end = Date.now() + durationMs;
    let maxBytes = 0;
    let samples = 0;
    while (Date.now() < end) {
      const bytes = directoryFileBytes(cacheDir);
      samples++;
      if (bytes > maxBytes) maxBytes = bytes;
      await new Promise((r) => setTimeout(r, intervalMs));
    }
    emit({ ev: 'watcher-done', maxBytes, samples });
  } else if (mode === 'crasher') {
    const keys = args.keys.split(',');
    const bodySize = Number(args.bodySize);
    const crashAt = args.crashAt as 'afterStaging' | 'beforeCommit' | 'afterCommit';
    const items = keys.map((key, j) => ({ key, data: randomBody(99_000 + j, bodySize) }));
    try {
      await cache.publishBatch(items, {
        afterStaging: () => {
          emit({ ev: 'hook', at: 'afterStaging' });
          if (crashAt === 'afterStaging') hardKill();
        },
        beforeCommit: () => {
          emit({ ev: 'hook', at: 'beforeCommit' });
          if (crashAt === 'beforeCommit') hardKill();
        },
        afterCommit: () => {
          emit({ ev: 'hook', at: 'afterCommit' });
          if (crashAt === 'afterCommit') hardKill();
        },
      });
      emit({ ev: 'crasher-finished' });
    } catch (err) {
      emit({ ev: 'crasher-error', message: (err as Error).message });
    }
  } else {
    throw new Error(`unknown mode: ${mode}`);
  }

  cache.close();
}

/** Immediate, unclean termination: no finally blocks, no flush — simulates kill -9. */
function hardKill(): void {
  emit({ ev: 'hard-kill' });
  process.kill(process.pid, 'SIGKILL');
  // SIGKILL is delivered asynchronously; block until it lands.
  setImmediate(() => {});
}

main().catch((err) => {
  emit({ ev: 'worker-fatal', message: (err as Error).stack ?? String(err) });
  process.exit(1);
});
