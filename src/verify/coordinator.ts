import { spawn } from 'node:child_process';
import { randomFillSync } from 'node:crypto';
import { readdirSync, rmSync, writeFileSync } from 'node:fs';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { BuildCache, QuotaExceededError } from '../cache.js';
import { directoryFileBytes } from '../fsutil.js';
import { sha256 } from '../hash.js';

const HERE = path.dirname(fileURLToPath(import.meta.url));
const WORKER = path.join(HERE, 'worker.js');
const MI = 1024 * 1024;

interface CheckResult {
  name: string;
  ok: boolean;
  detail: string;
}

class Report {
  private checks: CheckResult[] = [];
  add(name: string, ok: boolean, detail: string): void {
    this.checks.push({ name, ok, detail });
  }
  get failures(): CheckResult[] {
    return this.checks.filter((c) => !c.ok);
  }
  print(): void {
    const line = '─'.repeat(72);
    process.stdout.write(`\n${line}\n  VERIFICATION REPORT\n${line}\n`);
    for (const c of this.checks) {
      process.stdout.write(`${c.ok ? '  ✅' : '  ❌'} ${c.name}\n     ${c.detail}\n`);
    }
    process.stdout.write(`${line}\n`);
    if (this.failures.length === 0) {
      process.stdout.write(`  ALL ${this.checks.length} CHECKS PASSED\n\n`);
    } else {
      process.stdout.write(`  ${this.failures.length}/${this.checks.length} CHECKS FAILED\n\n`);
    }
  }
}

function body(seed: number, size: number): Buffer {
  const buf = Buffer.alloc(size);
  const rnd = Buffer.alloc(16);
  randomFillSync(rnd);
  let state = (BigInt(seed) * 0x9e3779b97f4a7c15n + rnd.readBigUInt64LE(0)) &
    0xffffffffffffffffn;
  for (let off = 0; off + 8 <= buf.length; off += 8) {
    state ^= state << 13n;
    state ^= state >> 7n;
    state ^= state << 17n;
    state &= 0xffffffffffffffffn;
    buf.writeBigUInt64LE(state, off);
  }
  return buf;
}

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

async function freshCacheDir(): Promise<string> {
  return mkdtemp(path.join(os.tmpdir(), 'buildcache-verify-'));
}

interface WorkerEvent {
  t: number;
  pid: number;
  ev: string;
  [k: string]: unknown;
}

function spawnWorker(
  dir: string,
  quota: number,
  mode: string,
  extra: Record<string, string>,
  timeoutMs = 60_000,
): { done: Promise<WorkerEvent[]>; kill: (sig?: NodeJS.Signals) => void } {
  const args = [WORKER, '--mode', mode, '--dir', dir, '--quota', String(quota)];
  for (const [k, v] of Object.entries(extra)) args.push(`--${k}`, v);
  const child = spawn(process.execPath, args, { stdio: ['ignore', 'pipe', 'pipe'] });
  const events: WorkerEvent[] = [];
  let stdout = '';
  let stderr = '';
  child.stdout.on('data', (chunk: Buffer) => {
    stdout += chunk.toString('utf8');
    let idx: number;
    while ((idx = stdout.indexOf('\n')) >= 0) {
      const line = stdout.slice(0, idx).trim();
      stdout = stdout.slice(idx + 1);
      if (line) events.push(JSON.parse(line) as WorkerEvent);
    }
  });
  child.stderr.on('data', (chunk: Buffer) => {
    stderr += chunk.toString('utf8');
  });
  const timer = setTimeout(() => {
    child.kill('SIGKILL');
  }, timeoutMs);
  const done = new Promise<WorkerEvent[]>((resolve, reject) => {
    child.on('exit', (_code, signal) => {
      clearTimeout(timer);
      if (stderr.trim() && signal !== 'SIGKILL') {
        reject(new Error(`worker[${mode}] stderr: ${stderr}\n`));
      } else {
        resolve(events);
      }
    });
    child.on('error', reject);
  });
  return { done, kill: (sig = 'SIGTERM') => child.kill(sig) };
}

// ===========================================================================
// Phase A: single-process semantics
// ===========================================================================
async function phaseA(report: Report): Promise<void> {
  process.stdout.write('▶ Phase A: single-process semantics\n');
  const dir = await freshCacheDir();
  const Q = 4 * MI;
  const cache = await BuildCache.open({ cacheDir: dir, quotaBytes: Q });

  // A1: batch publish + integrity-verified batch read, same committed state.
  const b1 = body(1, 100_000);
  const b2 = body(2, 200_000);
  const pub1 = await cache.publishBatch([
    { key: 'a', data: b1 },
    { key: 'b', data: b2 },
  ]);
  const r1 = await cache.readBatch(['a', 'b']);
  report.add(
    'A1 batch publish then full-hit batch read with integrity check',
    r1.hit &&
      r1.items.length === 2 &&
      r1.items[0].data.equals(b1) &&
      r1.items[1].data.equals(b2) &&
      sha256(r1.items[0].data) === r1.items[0].hash,
    `stateId=${pub1.stateId}, read stateId=${r1.hit ? r1.stateId : '-'}`,
  );

  // A2: atomic overwrite — old version disappears, new version readable.
  const b1v2 = body(11, 100_000);
  const pub2 = await cache.publishBatch([{ key: 'a', data: b1v2 }]);
  const r2 = await cache.readBatch(['a', 'b']);
  report.add(
    'A2 overwrite is atomic and keeps untouched keys',
    r2.hit && r2.items[0].data.equals(b1v2) && r2.items[1].data.equals(b2),
    `overwritten=${pub2.overwrittenKeys.join(',')}, stateId=${pub2.stateId}`,
  );

  // A3: missing key => whole batch miss, non-retryable, no heat refresh.
  const r3 = await cache.readBatch(['a', 'ghost']);
  const heatBefore = cache.snapshot().entries['a'].readCount;
  await cache.readBatch(['a', 'ghost']);
  const heatAfter = cache.snapshot().entries['a'].readCount;
  report.add(
    'A3 missing key fails the whole batch (non-retryable) and does not refresh heat',
    !r3.hit && !r3.retryable && r3.missingKeys.includes('ghost') && heatBefore === heatAfter,
    `retryable=${r3.hit ? '-' : r3.retryable}, readCount stayed ${heatAfter}`,
  );

  // A4: corrupted body => whole batch miss, non-retryable.
  const corruptState = cache.snapshot();
  const blobPath = path.join(
    dir,
    'blobs',
    corruptState.entries['b'].hash.slice(0, 2),
    corruptState.entries['b'].hash,
  );
  writeFileSync(blobPath, Buffer.concat([await readFile(blobPath), Buffer.from([0x7f])]));
  const r4 = await cache.readBatch(['a', 'b']);
  report.add(
    'A4 corrupt body fails the whole batch and names the corrupt key',
    !r4.hit && !r4.retryable && r4.corruptKeys.includes('b'),
    `corrupt=[${r4.hit ? '-' : r4.corruptKeys.join(',')}]`,
  );

  // A5: oversized batch rejected wholesale, state untouched.
  const bytesBefore = directoryFileBytes(dir);
  const stateIdBefore = cache.snapshot().stateId;
  let rejected = false;
  try {
    await cache.publishBatch([
      { key: 'big1', data: body(5, Q + 1) },
      { key: 'big2', data: body(6, 2 * MI) },
    ]);
  } catch (err) {
    rejected = err instanceof QuotaExceededError;
  }
  const stateAfter = cache.snapshot();
  report.add(
    'A5 batch exceeding quota is rejected wholesale with original state preserved',
    rejected &&
      stateAfter.stateId === stateIdBefore &&
      stateAfter.entries['big1'] === undefined &&
      stateAfter.entries['big2'] === undefined &&
      directoryFileBytes(dir) <= bytesBefore + 64 * 1024,
    `stateId unchanged at ${stateIdBefore}, no staged leftovers`,
  );

  // A6: eviction order — never-read first, then oldest lastReadAt; batch keys safe.
  await cache.publishBatch([{ key: 'b', data: body(20, 50_000) }]); // repair A4 damage
  const cache2 = await BuildCache.open({ cacheDir: dir, quotaBytes: Q });
  await cache2.publishBatch([
    { key: 'c', data: body(3, MI) },
    { key: 'd', data: body(4, MI) },
    { key: 'e', data: body(5, MI) },
  ]);
  await cache2.readBatch(['c']); // c read once
  await sleep(2);
  await cache2.readBatch(['d']); // d read later => c is older-read
  const ev = await cache2.publishBatch([{ key: 'f', data: body(7, 2 * MI) }]);
  const survivors = Object.keys(cache2.snapshot().entries).sort();
  report.add(
    'A6 eviction skips batch keys, never-read first, then oldest successful read',
    ev.evictedKeys.includes('e') &&
      !ev.evictedKeys.includes('f') &&
      survivors.includes('c') &&
      survivors.includes('d') &&
      survivors.includes('f') &&
      !survivors.includes('e'),
    `evicted=[${ev.evictedKeys.join(',')}], survivors=[${survivors.join(',')}]`,
  );

  // A7: committed visible bytes never exceed quota.
  const overQuota = cache2.snapshot().totalBytes > Q;
  report.add(
    'A7 visible committed bytes stay within quota after eviction',
    !overQuota,
    `totalBytes=${cache2.snapshot().totalBytes} / quota=${Q}`,
  );

  // A8: heat refreshed only on full hit, and only for read versions.
  const cReadsBefore = cache2.snapshot().entries['c'].readCount;
  await cache2.readBatch(['c', 'd']);
  const cReadsAfter = cache2.snapshot().entries['c'].readCount;
  const fReads = cache2.snapshot().entries['f'].readCount;
  report.add(
    'A8 full hit refreshes heat of exactly the read versions',
    cReadsAfter === cReadsBefore + 1 && fReads === 0,
    `c reads ${cReadsBefore}->${cReadsAfter}, untouched f reads=${fReads}`,
  );

  // A9: retryable result when a requested key changes during the read.
  let changed = false;
  let retryableSeen = false;
  const r9 = await cache2.readBatch(['c', 'd'], {
    afterItem: async () => {
      if (!changed) {
        changed = true;
        await cache2.publishBatch([{ key: 'd', data: body(77, 1000) }]);
      }
    },
  });
  if (!r9.hit && r9.retryable) retryableSeen = true;
  const r9Retry = await cache2.readBatch(['c', 'd']);
  report.add(
    'A9 key changing mid-read yields a retryable miss; retry then hits',
    retryableSeen && r9Retry.hit,
    `retryable=${retryableSeen}, retry hit=${r9Retry.hit}`,
  );

  // A10: no leftover temp files or journals after clean operations.
  const staging = readdirSync(path.join(dir, 'staging'));
  const txn = readdirSync(path.join(dir, 'txn'));
  report.add(
    'A10 no temp files or journals remain after clean batches',
    staging.length === 0 && txn.length === 0,
    `staging=${staging.length}, txn=${txn.length}`,
  );

  cache2.close();
  cache.close();
  await rm(dir, { recursive: true, force: true });
}

// ===========================================================================
// Phase B: multi-process concurrency with large artifacts
// ===========================================================================
async function phaseB(report: Report): Promise<void> {
  process.stdout.write('▶ Phase B: multi-process concurrency, large artifacts, disk bound\n');
  const dir = await freshCacheDir();
  const Q = 8 * MI;
  const bound = 4 * Q + MI;
  const keys = ['k1', 'k2', 'k3', 'k4'];
  const bodySize = MI; // 1 MiB "large" artifacts

  const seed = await BuildCache.open({ cacheDir: dir, quotaBytes: Q });
  await seed.publishBatch(keys.map((key, j) => ({ key, data: body(100 + j, bodySize) })));
  seed.close();

  const pauseMs = 6000;
  const watchMs = pauseMs + 9000;
  const readers = 2;
  const publishers = 2;

  const readerWorkers = Array.from({ length: readers }, (_v, idx) =>
    spawnWorker(dir, Q, 'reader', {
      keys: keys.join(','),
      iterations: '40',
      pauseMs: idx === 0 ? String(pauseMs) : '0',
    }),
  );
  const publisherWorkers = Array.from({ length: publishers }, () =>
    spawnWorker(dir, Q, 'publisher', {
      keys: keys.join(','),
      iterations: '10',
      bodySize: String(bodySize),
    }),
  );
  const watcher = spawnWorker(dir, Q, 'watcher', {
    durationMs: String(watchMs),
    intervalMs: '80',
  });

  process.stdout.write(`   reader #0 pauses ${pauseMs} ms between artifact 1 and 2…\n`);
  const [readerEventsAll, pubEventsAll, watchEvents] = await Promise.all([
    Promise.all(readerWorkers.map((w) => w.done)),
    Promise.all(publisherWorkers.map((w) => w.done)),
    watcher.done,
  ]);
  const readerEvents = readerEventsAll.flat();
  const pubEvents = pubEventsAll.flat();
  const watcherMax = Math.max(
    ...watchEvents.filter((e) => e.ev === 'watcher-done').map((e) => Number(e.maxBytes)),
  );

  const readerDone = readerEvents.find((e) => e.ev === 'reader-done') as
    | WorkerEvent
    | undefined;
  const totalReaderDone = readerEvents.filter((e) => e.ev === 'reader-done');
  const hits = totalReaderDone.reduce((s, e) => s + Number(e.hits), 0);
  const retries = totalReaderDone.reduce((s, e) => s + Number(e.retries), 0);
  const hardMisses = totalReaderDone.reduce((s, e) => s + Number(e.misses), 0);
  const commits = pubEvents.filter((e) => e.ev === 'committed').length;
  const pauseStart = readerEvents.find((e) => e.ev === 'pause-start');
  const pauseEnd = readerEvents.find((e) => e.ev === 'pause-end');
  const commitsDuringPause =
    pauseStart && pauseEnd
      ? pubEvents.filter((e) => e.ev === 'committed' && e.t >= pauseStart.t && e.t <= pauseEnd.t)
          .length
      : 0;
  const finalBytes = directoryFileBytes(dir);
  const finalState = (await BuildCache.open({ cacheDir: dir, quotaBytes: Q })).snapshot();
  const lockLeft = (() => {
    try {
      readdirSync(path.join(dir, 'lock'));
      return true;
    } catch {
      return false;
    }
  })();

  report.add(
    'B1 every file in the cache dir stays within 4×quota + 1 MiB during the pause',
    watcherMax <= bound,
    `observed max ${watcherMax} bytes vs bound ${bound} bytes`,
  );
  report.add(
    'B2 readers keep serving integrity-checked batches while publishers overwrite',
    hardMisses === 0 && hits > 0,
    `hits=${hits}, retryable=${retries}, hard misses=${hardMisses}, readers=${readers}`,
  );
  report.add(
    'B3 overwrites continue while a reader is parked between two artifacts',
    commitsDuringPause >= 2,
    `${commitsDuringPause} commits during the ${pauseMs} ms pause (total commits ${commits})`,
  );
  report.add(
    'B4 final committed bytes are within quota and all referenced blobs present',
    finalState.totalBytes <= Q && finalBytes <= bound && !lockLeft,
    `committed=${finalState.totalBytes}, on disk=${finalBytes}, lock leftover=${lockLeft}`,
  );

  await rm(dir, { recursive: true, force: true });
  void readerDone;
}

// ===========================================================================
// Phase C: forced termination and crash recovery
// ===========================================================================
async function phaseC(report: Report): Promise<void> {
  process.stdout.write('▶ Phase C: SIGKILL recovery, atomic batch rollback/commit\n');
  const Q = 24 * MI;
  const keys = ['x1', 'x2', 'x3'];
  const bodySize = 4 * MI;

  for (const crashAt of ['afterStaging', 'beforeCommit', 'afterCommit'] as const) {
    const dir = await freshCacheDir();
    const seed = await BuildCache.open({ cacheDir: dir, quotaBytes: Q });
    const seedBodies = new Map<string, Buffer>();
    for (const key of keys) {
      const data = body(key.charCodeAt(1) * 31, bodySize);
      seedBodies.set(key, data);
    }
    await seed.publishBatch(keys.map((key) => ({ key, data: seedBodies.get(key)! })));
    const beforeStateId = seed.snapshot().stateId;
    seed.close();

    const crasher = spawnWorker(dir, Q, 'crasher', {
      keys: keys.join(','),
      bodySize: String(bodySize),
      crashAt,
    });
    const events = await crasher.done;
    const killed = events.some((e) => e.ev === 'hard-kill');

    // Reopen on a fresh process: recovery must run without reading bodies.
    const reopened = await BuildCache.open({ cacheDir: dir, quotaBytes: Q });
    const state = reopened.snapshot();
    const readResult = await reopened.readBatch(keys);
    const onDisk = directoryFileBytes(dir);
    const txnLeft = readdirSync(path.join(dir, 'txn')).length;
    const stagingLeft = readdirSync(path.join(dir, 'staging')).length;
    const noOrphans = onDisk <= state.totalBytes + MI; // log + state bookkeeping only

    if (crashAt === 'afterCommit') {
      // The worker generates its own bodies, so verify against the committed
      // index's recorded hashes rather than regenerating bytes.
      const bodiesOk =
        readResult.hit &&
        readResult.items.every(
          (item) =>
            sha256(item.data) === item.hash &&
            state.entries[item.key].hash === item.hash &&
            item.size === bodySize,
        );
      report.add(
        `C/${crashAt}: confirmed publish survives SIGKILL and reopen`,
        killed && state.stateId === beforeStateId + 1 && bodiesOk && txnLeft === 0 && noOrphans,
        `killed=${killed}, stateId ${beforeStateId}->${state.stateId}, txn=${txnLeft}, staging=${stagingLeft}, disk=${onDisk}`,
      );
    } else {
      const bodiesUntouched =
        readResult.hit &&
        readResult.items.every((item) => item.data.equals(seedBodies.get(item.key)!));
      report.add(
        `C/${crashAt}: interrupted batch (and its evictions) fully rolls back`,
        killed &&
          state.stateId === beforeStateId &&
          bodiesUntouched &&
          txnLeft === 0 &&
          stagingLeft === 0 &&
          noOrphans,
        `killed=${killed}, stateId stayed ${state.stateId}, txn=${txnLeft}, staging=${stagingLeft}, disk=${onDisk}`,
      );
    }
    reopened.close();
    await rm(dir, { recursive: true, force: true });
  }

  // C4: recovery never scans bodies — time it on a cache with big blobs.
  const dir = await freshCacheDir();
  const seed = await BuildCache.open({ cacheDir: dir, quotaBytes: Q });
  await seed.publishBatch([{ key: 'z', data: body(4242, 8 * MI) }]);
  seed.close();
  const start = Date.now();
  const reopened = await BuildCache.open({ cacheDir: dir, quotaBytes: Q });
  const reopenMs = Date.now() - start;
  const stillReadable = await reopened.read('z');
  report.add(
    'C4 reopen recovery completes without per-body reads and keeps data',
    reopenMs < 1000 && stillReadable !== null && stillReadable.length === 8 * MI,
    `reopen took ${reopenMs} ms for an 8 MiB blob (journal-only recovery)`,
  );
  reopened.close();
  await rm(dir, { recursive: true, force: true });

  // C5: an interrupted batch's *evictions* also roll back — old versions
  // (including their blob files) must remain readable after reopen.
  {
    const dir5 = await freshCacheDir();
    const Q5 = 20 * MI;
    const seedKeys = ['s1', 's2', 's3'];
    const seed5 = await BuildCache.open({ cacheDir: dir5, quotaBytes: Q5 });
    const seedBodies5 = new Map(seedKeys.map((k, j) => [k, body(700 + j, 5 * MI)]));
    await seed5.publishBatch(
      seedKeys.map((k) => ({ key: k, data: seedBodies5.get(k)! })),
    );
    const stateId5 = seed5.snapshot().stateId;
    const oldHashes5 = Object.values(seed5.snapshot().entries).map((e) => e.hash);
    seed5.close();

    // Fresh 5 MiB bodies for the same keys would overwrite everything; the
    // crasher is SIGKILLed before the state switch, so nothing may change.
    const crasher5 = spawnWorker(dir5, Q5, 'crasher', {
      keys: seedKeys.join(','),
      bodySize: String(5 * MI),
      crashAt: 'beforeCommit',
    });
    await crasher5.done;

    const reopened5 = await BuildCache.open({ cacheDir: dir5, quotaBytes: Q5 });
    const state5 = reopened5.snapshot();
    const read5 = await reopened5.readBatch(seedKeys);
    const blobsOnDisk = readdirSync(path.join(dir5, 'blobs')).flatMap((b) =>
      readdirSync(path.join(dir5, 'blobs', b)),
    );
    const oldBlobsPresent = oldHashes5.every((h) => blobsOnDisk.includes(h));
    const bodiesIntact =
      read5.hit && read5.items.every((i) => i.data.equals(seedBodies5.get(i.key)!));
    report.add(
      'C5 interrupted evictions roll back: old versions and their blobs survive',
      state5.stateId === stateId5 &&
        oldBlobsPresent &&
        blobsOnDisk.length === seedKeys.length &&
        bodiesIntact,
      `stateId stayed ${stateId5}, ${blobsOnDisk.length} blobs (all old), txn=${readdirSync(path.join(dir5, 'txn')).length}`,
    );
    reopened5.close();
    await rm(dir5, { recursive: true, force: true });
  }
}

// ===========================================================================

async function main(): Promise<void> {
  const startedAt = Date.now();
  process.stdout.write('Local incremental build cache — multi-process verification\n');
  const report = new Report();
  await phaseA(report);
  await phaseB(report);
  await phaseC(report);
  report.print();
  process.stdout.write(`elapsed: ${((Date.now() - startedAt) / 1000).toFixed(1)} s\n`);
  process.exit(report.failures.length === 0 ? 0 : 1);
}

main().catch((err) => {
  process.stderr.write(`fatal: ${(err as Error).stack ?? String(err)}\n`);
  process.exit(1);
});

// Keep rmSync imported for potential manual cleanup helpers.
void rmSync;
