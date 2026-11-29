import {
  existsSync,
  readFileSync,
  readdirSync,
  renameSync,
  writeFileSync,
} from 'node:fs';
import { readFile } from 'node:fs/promises';
import path from 'node:path';
import { sha256 } from './hash.js';
import {
  atomicWriteJson,
  atomicWriteJsonSync,
  ensureDirSync,
  fsyncDir,
  tryUnlink,
} from './fsutil.js';
import { acquireLock } from './lock.js';
import { Logger } from './logger.js';

export interface EntryRecord {
  key: string;
  /** Content hash (SHA-256 hex); together with size it forms the entry identity. */
  hash: string;
  size: number;
  createdAt: number;
  /** Epoch ms of the last *successful* batch read; 0 means never successfully read. */
  lastReadAt: number;
  readCount: number;
}

export interface CacheState {
  /** Monotonic generation of the committed state; bumped on every publish/heat flush. */
  stateId: number;
  totalBytes: number;
  entries: Record<string, EntryRecord>;
}

export interface PublishItem {
  key: string;
  data: Buffer | Uint8Array;
}

export interface PublishResult {
  accepted: true;
  stateId: number;
  newKeys: string[];
  overwrittenKeys: string[];
  evictedKeys: string[];
  /** Blob files deleted in this transaction (old versions and unreferenced bodies). */
  removedBlobHashes: string[];
  committedBytes: number;
}

export class QuotaExceededError extends Error {
  readonly requestedBytes: number;
  readonly quotaBytes: number;
  constructor(requestedBytes: number, quotaBytes: number) {
    super(
      `Batch rejected: ${requestedBytes} bytes of new bodies exceed quota ${quotaBytes} bytes; state left untouched`,
    );
    this.name = 'QuotaExceededError';
    this.requestedBytes = requestedBytes;
    this.quotaBytes = quotaBytes;
  }
}

export class CorruptionError extends Error {
  readonly key: string;
  readonly hash: string;
  constructor(key: string, hash: string) {
    super(`Corrupt body for key ${key}: content does not match hash ${hash}`);
    this.name = 'CorruptionError';
    this.key = key;
    this.hash = hash;
  }
}

export interface ReadItem {
  key: string;
  data: Buffer;
  hash: string;
  size: number;
}

export type BatchReadResult =
  | {
      hit: true;
      /** Committed state id whose bodies were returned (heat flips afterwards do not change bodies). */
      stateId: number;
      items: ReadItem[];
    }
  | {
      hit: false;
      /** True when retrying the same request may succeed because the keys changed mid-read. */
      retryable: boolean;
      missingKeys: string[];
      corruptKeys: string[];
      changedKeys: string[];
    };

export interface ReadHooks {
  /**
   * Invoked after the body at position `index` (0-based) has been verified,
   * before reading the next one. Lets a reader pause between two artifacts.
   */
  afterItem?: (index: number, key: string) => void | Promise<void>;
}

export interface PublishHooks {
  /** Staging of all bodies is durable, before the journal/state switch. */
  afterStaging?: () => void;
  /** Journal is durable and state switch is next. */
  beforeCommit?: () => void;
  /** State is committed, old blob cleanup is next. */
  afterCommit?: () => void;
}

export interface CacheOptions {
  cacheDir: string;
  quotaBytes: number;
  lockTimeoutMs?: number;
}

interface Journal {
  gen: number;
  items: EntryRecord[];
  /** Hashes of blob files that the committed state no longer references. */
  removeBlobHashes: string[];
  nextStateId: number;
}

function emptyState(): CacheState {
  return { stateId: 0, totalBytes: 0, entries: {} };
}

/**
 * Local incremental build cache.
 *
 * Layout inside cacheDir:
 *   state/state.json   - committed key index (atomically replaced)
 *   blobs/xx/<hash>    - content-addressed bodies
 *   txn/               - transaction journals (absent once a txn finishes)
 *   staging/           - in-flight temp bodies
 *   lock/              - inter-process exclusive lock
 *   cache.log          - small rotating debug log
 */
export class BuildCache {
  readonly cacheDir: string;
  readonly quotaBytes: number;
  private readonly lockTimeoutMs: number;
  private readonly stateFile: string;
  private readonly blobsDir: string;
  private readonly txnDir: string;
  private readonly stagingDir: string;
  private readonly lockDir: string;
  private readonly logger: Logger;

  private constructor(opts: CacheOptions) {
    this.cacheDir = opts.cacheDir;
    this.quotaBytes = opts.quotaBytes;
    this.lockTimeoutMs = opts.lockTimeoutMs ?? 30_000;
    this.stateFile = path.join(opts.cacheDir, 'state', 'state.json');
    this.blobsDir = path.join(opts.cacheDir, 'blobs');
    this.txnDir = path.join(opts.cacheDir, 'txn');
    this.stagingDir = path.join(opts.cacheDir, 'staging');
    this.lockDir = path.join(opts.cacheDir, 'lock');
    this.logger = new Logger(opts.cacheDir);
  }

  /** Open (or create) a cache and run crash recovery for interrupted batches. */
  static async open(opts: CacheOptions): Promise<BuildCache> {
    if (!Number.isFinite(opts.quotaBytes) || opts.quotaBytes <= 0) {
      throw new Error(`quotaBytes must be a positive number, got ${opts.quotaBytes}`);
    }
    const cache = new BuildCache(opts);
    for (const dir of [
      opts.cacheDir,
      path.dirname(cache.stateFile),
      cache.blobsDir,
      cache.txnDir,
      cache.stagingDir,
    ]) {
      ensureDirSync(dir);
    }
    const lock = acquireLock(cache.lockDir, cache.lockTimeoutMs);
    try {
      cache.recover();
    } finally {
      lock.release();
    }
    cache.logger.log('info', `cache opened, quota=${cache.quotaBytes} bytes`);
    return cache;
  }

  private blobPath(hash: string): string {
    return path.join(this.blobsDir, hash.slice(0, 2), hash);
  }

  private readStateUnlocked(): CacheState {
    try {
      const raw = readFileSync(this.stateFile, 'utf8');
      const parsed = JSON.parse(raw) as CacheState;
      if (
        typeof parsed.stateId !== 'number' ||
        typeof parsed.totalBytes !== 'number' ||
        !parsed.entries
      ) {
        throw new Error('Malformed state file');
      }
      return parsed;
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code === 'ENOENT') return emptyState();
      throw err;
    }
  }

  /** Read the committed state without taking the lock (safe for diagnostics). */
  snapshot(): CacheState {
    return this.readStateUnlocked();
  }

  // ---------------------------------------------------------------------------
  // Crash recovery
  // ---------------------------------------------------------------------------

  private recover(): void {
    // 1. Remove every temp file left in staging.
    for (const name of readdirSync(this.stagingDir)) {
      tryUnlink(path.join(this.stagingDir, name));
    }
    // Remove leftover temp files next to the state file.
    const stateDir = path.dirname(this.stateFile);
    for (const name of readdirSync(stateDir)) {
      if (name.startsWith('state.json.tmp-')) {
        tryUnlink(path.join(stateDir, name));
      }
    }

    const state = this.readStateUnlocked();

    // 2. Resolve transaction journals. A journal exists only when a batch did
    //    not run to completion. No body is ever read here: the journal alone
    //    tells us whether to commit-forward or roll back.
    const journals = readdirSync(this.txnDir)
      .filter((n) => n.startsWith('journal-') && n.endsWith('.json'))
      .sort();
    for (const name of journals) {
      const file = path.join(this.txnDir, name);
      const journal = readJsonIfExistsSync<Journal>(file);
      if (!journal) {
        tryUnlink(file);
        continue;
      }
      if (journal.gen === state.stateId && journal.nextStateId === state.stateId + 1) {
        // Prepared but not committed: roll the whole batch back.
        const referenced = new Set(Object.values(state.entries).map((e) => e.hash));
        for (const item of journal.items) {
          if (!referenced.has(item.hash)) tryUnlink(this.blobPath(item.hash));
        }
        for (const h of journal.removeBlobHashes) {
          // A rollback must keep old versions: only delete blobs the state
          // still does not reference (safety net; normally these are staged).
          if (!referenced.has(h)) tryUnlink(this.blobPath(h));
        }
        this.logger.log('warn', `rolled back interrupted batch gen=${journal.gen}`);
        tryUnlink(file);
      } else if (journal.nextStateId === state.stateId) {
        // Committed (state already switched) but cleanup did not finish:
        // finish deleting the old versions.
        for (const h of journal.removeBlobHashes) tryUnlink(this.blobPath(h));
        this.logger.log('warn', `completed cleanup for committed batch gen=${journal.gen}`);
        tryUnlink(file);
      } else {
        // Stray journal from an unrelated timeline: orphan GC below resolves
        // the blobs; just drop the journal.
        tryUnlink(file);
      }
    }
    fsyncDir(this.txnDir);

    // 3. Garbage-collect every blob not referenced by the committed state.
    //    This bounds directory size regardless of where a crash happened.
    const referenced = new Set(Object.values(state.entries).map((e) => e.hash));
    for (const bucket of readdirSync(this.blobsDir)) {
      const bucketDir = path.join(this.blobsDir, bucket);
      for (const name of readdirSync(bucketDir)) {
        if (!referenced.has(name)) {
          tryUnlink(path.join(bucketDir, name));
        }
      }
    }
    fsyncDir(this.blobsDir);
  }

  // ---------------------------------------------------------------------------
  // Batch publish
  // ---------------------------------------------------------------------------

  async publishBatch(items: PublishItem[], hooks: PublishHooks = {}): Promise<PublishResult> {
    if (items.length === 0) {
      const s = this.readStateUnlocked();
      return {
        accepted: true,
        stateId: s.stateId,
        newKeys: [],
        overwrittenKeys: [],
        evictedKeys: [],
        removedBlobHashes: [],
        committedBytes: 0,
      };
    }

    // Deduplicate keys inside the batch: last writer wins, deterministically.
    const deduped = new Map<string, Buffer>();
    let newBodyBytes = 0;
    for (const item of items) {
      const data = Buffer.from(item.data);
      const prev = deduped.get(item.key);
      if (prev) newBodyBytes -= prev.length;
      deduped.set(item.key, data);
      newBodyBytes += data.length;
    }

    // Reject the whole batch up front when its bodies cannot fit at all;
    // nothing is staged and the committed state is untouched.
    if (newBodyBytes > this.quotaBytes) {
      throw new QuotaExceededError(newBodyBytes, this.quotaBytes);
    }

    const lock = acquireLock(this.lockDir, this.lockTimeoutMs);
    try {
      const state = this.readStateUnlocked();
      const now = Date.now();

      // Stage every body into content-addressed storage first.
      const prepared = new Map<string, { entry: EntryRecord; data: Buffer }>();
      const stagedHashes = new Set<string>();
      try {
      for (const [key, data] of deduped) {
        const hash = sha256(data);
        const alreadyInState = state.entries[key]?.hash === hash;
        const alreadyStaged = stagedHashes.has(hash);
        if (!alreadyInState && !alreadyStaged && !existsSync(this.blobPath(hash))) {
          const bucket = path.join(this.blobsDir, hash.slice(0, 2));
          ensureDirSync(bucket);
          const tmp = path.join(
            this.stagingDir,
            `staging-${process.pid}-${Math.random().toString(36).slice(2, 10)}.tmp`,
          );
          writeFileSync(tmp, data);
          renameSync(tmp, this.blobPath(hash));
          fsyncDir(bucket);
          stagedHashes.add(hash);
        } else {
          stagedHashes.add(hash);
        }
        prepared.set(key, {
          entry: {
            key,
            hash,
            size: data.length,
            createdAt: now,
            // Preserve heat when the body is identical to the current one.
            lastReadAt: state.entries[key]?.hash === hash ? state.entries[key].lastReadAt : 0,
            readCount: state.entries[key]?.hash === hash ? state.entries[key].readCount : 0,
          },
          data,
        });
      }
      hooks.afterStaging?.();

      // Build the candidate index and account for overwrites.
      const newEntries: Record<string, EntryRecord> = { ...state.entries };
      const newKeys: string[] = [];
      const overwrittenKeys: string[] = [];
      let total = state.totalBytes;

      for (const [key, { entry }] of prepared) {
        const old = state.entries[key];
        if (!old) {
          newKeys.push(key);
          total += entry.size;
        } else if (old.hash !== entry.hash) {
          overwrittenKeys.push(key);
          total += entry.size - old.size;
        }
        newEntries[key] = entry;
      }

      // Eviction: only versions of keys NOT published in this batch are
      // eligible. Never-read versions first, then least-recently-successfully-
      // read. Deterministic tie-break by key.
      const batchKeys = new Set(deduped.keys());
      const evictedKeys: string[] = [];
      const candidates = () =>
        Object.values(newEntries)
          .filter((e) => !batchKeys.has(e.key))
          .sort((a, b) => {
            const aNever = a.lastReadAt === 0 ? 0 : 1;
            const bNever = b.lastReadAt === 0 ? 0 : 1;
            if (aNever !== bNever) return aNever - bNever;
            if (a.lastReadAt !== b.lastReadAt) return a.lastReadAt - b.lastReadAt;
            return a.key < b.key ? -1 : a.key > b.key ? 1 : 0;
          });

      while (total > this.quotaBytes) {
        const victim = candidates()[0];
        if (!victim) throw new QuotaExceededError(newBodyBytes, this.quotaBytes);
        delete newEntries[victim.key];
        total -= victim.size;
        evictedKeys.push(victim.key);
      }

      // Which on-disk blobs become unreferenced when this state switches?
      const referencedAfter = new Set(Object.values(newEntries).map((e) => e.hash));
      const onDiskHashes = new Set<string>([
        ...Object.values(state.entries).map((e) => e.hash),
        ...stagedHashes,
      ]);
      const removeBlobHashes = [...onDiskHashes].filter((h) => !referencedAfter.has(h));

      const nextStateId = state.stateId + 1;
      const nextState: CacheState = {
        stateId: nextStateId,
        totalBytes: total,
        entries: newEntries,
      };
      const journal: Journal = {
        gen: state.stateId,
        items: [...prepared.values()].map((p) => p.entry),
        removeBlobHashes,
        nextStateId,
      };

      // Journal first (durable record of intent), then the atomic state switch.
      atomicWriteJsonSync(path.join(this.txnDir, `journal-${state.stateId}.json`), journal);
      fsyncDir(this.txnDir);
      hooks.beforeCommit?.();

      atomicWriteJsonSync(this.stateFile, nextState);
      hooks.afterCommit?.();

      // Cleanup old/unreferenced bodies. A crash here is safe: recovery
      // finishes the deletion using the journal.
      for (const h of removeBlobHashes) {
        tryUnlink(this.blobPath(h));
      }
      fsyncDir(this.blobsDir);
      tryUnlink(path.join(this.txnDir, `journal-${state.stateId}.json`));
      fsyncDir(this.txnDir);

      this.logger.log(
        'info',
        `published batch keys=${deduped.size} new=${newKeys.length} overwritten=${overwrittenKeys.length} evicted=${evictedKeys.length} stateId=${nextStateId}`,
      );
      return {
        accepted: true,
        stateId: nextStateId,
        newKeys,
        overwrittenKeys,
        evictedKeys,
        removedBlobHashes: removeBlobHashes,
        committedBytes: total,
      };
      } catch (err) {
        // A failure before the journal/state switch means nothing committed.
        // Remove bodies staged by this attempt that the old state does not
        // reference, so a rejected/failed batch leaves no orphan blobs.
        const committedHashes = new Set(
          Object.values(state.entries).map((e) => e.hash),
        );
        for (const h of stagedHashes) {
          if (!committedHashes.has(h)) tryUnlink(this.blobPath(h));
        }
        this.logger.log('error', `publish batch failed: ${(err as Error).message}`);
        throw err;
      }
    } finally {
      lock.release();
    }
  }

  // ---------------------------------------------------------------------------
  // Batch read
  // ---------------------------------------------------------------------------

  async readBatch(keys: string[], hooks: ReadHooks = {}): Promise<BatchReadResult> {
    const uniqueKeys = [...new Set(keys)];
    const before = this.readStateUnlocked();
    const identityOf = (s: CacheState, key: string): string | null => {
      const e = s.entries[key];
      return e ? `${e.hash}:${e.size}` : null;
    };

    const missingKeys: string[] = [];
    const corruptKeys: string[] = [];
    const loaded: Array<{ key: string; data: Buffer; hash: string; size: number }> = [];

    for (let i = 0; i < uniqueKeys.length; i++) {
      const key = uniqueKeys[i];
      const entry = before.entries[key];
      if (!entry) {
        missingKeys.push(key);
      } else {
        let data: Buffer;
        try {
          data = await readFile(this.blobPath(entry.hash));
        } catch (err) {
          if ((err as NodeJS.ErrnoException).code === 'ENOENT') {
            // The body vanished. If the key changed concurrently a retry can
            // succeed; otherwise it is a genuine, non-retryable miss.
            const current = this.readStateUnlocked();
            if (identityOf(current, key) !== identityOf(before, key)) {
              return this.miss({ changedKeys: [key] });
            }
            missingKeys.push(key);
            if (i < uniqueKeys.length - 1) await hooks.afterItem?.(i, key);
            continue;
          }
          throw err;
        }
        if (data.length !== entry.size || sha256(data) !== entry.hash) {
          corruptKeys.push(key);
        } else {
          loaded.push({ key, data, hash: entry.hash, size: entry.size });
        }
      }
      if (i < uniqueKeys.length - 1) {
        await hooks.afterItem?.(i, key);
      }
    }

    // Re-snapshot: every returned body must come from the same committed
    // state. Any requested key whose identity changed makes the whole batch
    // retryable, even if all bodies happened to verify.
    const after = this.readStateUnlocked();
    const changedKeys: string[] = [];
    for (const key of uniqueKeys) {
      if (identityOf(after, key) !== identityOf(before, key)) changedKeys.push(key);
    }

    if (changedKeys.length > 0) {
      return this.miss({ changedKeys });
    }
    if (missingKeys.length > 0 || corruptKeys.length > 0) {
      // No concurrent change: this is a real, non-retryable miss. Heat is not
      // refreshed because the batch did not fully hit.
      return this.miss({ missingKeys, corruptKeys });
    }

    // Full hit from one committed state. Refresh heat only for the versions
    // actually read, under the lock, re-checking identity first.
    const lock = acquireLock(this.lockDir, this.lockTimeoutMs);
    try {
      const latest = this.readStateUnlocked();
      const raced = uniqueKeys.some(
        (key) => identityOf(latest, key) !== identityOf(before, key),
      );
      if (raced) {
        const racedKeys = uniqueKeys.filter(
          (key) => identityOf(latest, key) !== identityOf(before, key),
        );
        return this.miss({ changedKeys: racedKeys });
      }
      const now = Date.now();
      let dirty = false;
      for (const item of loaded) {
        const entry = latest.entries[item.key];
        // Identity is unchanged, so this is the version we actually read.
        entry.lastReadAt = now;
        entry.readCount += 1;
        dirty = true;
      }
      if (dirty) {
        latest.stateId += 1;
        await atomicWriteJson(this.stateFile, latest);
      }
      return {
        hit: true,
        stateId: before.stateId,
        items: keys.map((key) => {
          const item = loaded.find((l) => l.key === key)!;
          return { key, data: item.data, hash: item.hash, size: item.size };
        }),
      };
    } finally {
      lock.release();
    }
  }

  private miss(parts: {
    missingKeys?: string[];
    corruptKeys?: string[];
    changedKeys?: string[];
  }): BatchReadResult {
    return {
      hit: false,
      retryable: (parts.changedKeys?.length ?? 0) > 0,
      missingKeys: parts.missingKeys ?? [],
      corruptKeys: parts.corruptKeys ?? [],
      changedKeys: parts.changedKeys ?? [],
    };
  }

  /** Convenience single-key read; returns null on any miss. */
  async read(key: string): Promise<Buffer | null> {
    const result = await this.readBatch([key]);
    return result.hit ? result.items[0].data : null;
  }

  close(): void {
    this.logger.log('info', 'cache closed');
  }
}

function readJsonIfExistsSync<T>(file: string): T | null {
  try {
    return JSON.parse(readFileSync(file, 'utf8')) as T;
  } catch (err) {
    if ((err as NodeJS.ErrnoException).code === 'ENOENT') return null;
    throw err;
  }
}
