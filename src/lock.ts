import {
  closeSync,
  fsyncSync,
  mkdirSync,
  openSync,
  readFileSync,
  readdirSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import path from 'node:path';

export class LockTimeoutError extends Error {
  constructor(timeoutMs: number) {
    super(`Timed out after ${timeoutMs} ms waiting for cache lock`);
    this.name = 'LockTimeoutError';
  }
}

interface LockOwner {
  pid: number;
  /** Start time of the owning process, in clock ticks after boot (Linux /proc field 22). */
  starttime: number;
  token: string;
  createdAt: number;
}

/** Read field 22 (starttime) of /proc/<pid>/stat. Returns 0 when unavailable. */
function procStarttime(pid: number): number {
  try {
    const raw = readFileSync(`/proc/${pid}/stat`, 'utf8');
    // The comm field may contain spaces and parentheses, so split on the
    // last closing parenthesis instead of naive whitespace splitting.
    const afterComm = raw.slice(raw.lastIndexOf(')') + 2);
    const fields = afterComm.split(' ');
    // Field 3 (state) is index 0 here; starttime is field 22 -> index 19.
    return Number(fields[19]) || 0;
  } catch {
    return 0;
  }
}

/**
 * Check whether the process that owns a lock is still alive. On Linux the
 * (pid, starttime) pair uniquely identifies an incarnation: a recycled pid
 * with a different start time is a different process and must not be treated
 * as the owner.
 */
function ownerAlive(owner: LockOwner): boolean {
  try {
    process.kill(owner.pid, 0);
  } catch (err) {
    if ((err as NodeJS.ErrnoException).code === 'ESRCH') return false;
    // EPERM means the process exists but is not signalable by us.
    if ((err as NodeJS.ErrnoException).code === 'EPERM') return true;
    return false;
  }
  const start = procStarttime(owner.pid);
  if (start === 0) return true; // Cannot verify on this platform: assume alive.
  return start === owner.starttime;
}

export interface CacheLock {
  release(): void;
}

/**
 * Acquire an exclusive inter-process lock for a cache directory.
 *
 * The lock is a directory created atomically with mkdir (O_EXCL semantics),
 * containing an owner file. Stale locks left by crashed processes are
 * reclaimed only after the owning (pid, starttime) incarnation is proven dead.
 */
export function acquireLock(
  lockDir: string,
  timeoutMs = 30_000,
  pollMs = 25,
): CacheLock {
  const ownerFile = path.join(lockDir, 'owner.json');
  const myToken = `${process.pid}-${Date.now()}-${Math.random().toString(36).slice(2)}`;
  const deadline = Date.now() + timeoutMs;

  for (;;) {
    const owner: LockOwner = {
      pid: process.pid,
      starttime: procStarttime(process.pid),
      token: myToken,
      createdAt: Date.now(),
    };
    try {
      // recursive:false -> throws EEXIST if the lock directory is present.
      mkdirSync(lockDir, { recursive: false });
      writeFileSync(ownerFile, JSON.stringify(owner), { encoding: 'utf8' });
      const fd = openSync(ownerFile, 'r');
      try {
        // Ensure the owner record is durable before any locked work starts.
        fsyncSync(fd);
      } finally {
        closeSync(fd);
      }
      break;
    } catch (err) {
      const code = (err as NodeJS.ErrnoException).code;
      if (code !== 'EEXIST') throw err;

      // Inspect the existing lock.
      let existing: LockOwner | null = null;
      try {
        existing = JSON.parse(readFileSync(ownerFile, 'utf8')) as LockOwner;
      } catch {
        existing = null;
      }
      if (existing && !ownerAlive(existing)) {
        // Owner is definitively dead: reclaim the stale lock directory.
        try {
          rmSync(lockDir, { recursive: true, force: true });
          continue;
        } catch (rmErr) {
          const rmCode = (rmErr as NodeJS.ErrnoException).code;
          if (rmCode !== 'ENOENT' && rmCode !== 'EBUSY') throw rmErr;
        }
      }
      if (Date.now() >= deadline) throw new LockTimeoutError(timeoutMs);
      const wait = Math.min(pollMs, Math.max(1, deadline - Date.now()));
      // Synchronous busy-wait is intentional: all locked sections here are
      // short and it keeps the locking model free of async interleavings.
      const end = Date.now() + wait;
      while (Date.now() < end) {
        // busy spin
      }
    }
  }

  let released = false;
  return {
    release(): void {
      if (released) return;
      released = true;
      try {
        // Only remove the lock if we still own this incarnation of it.
        const current = JSON.parse(readFileSync(ownerFile, 'utf8')) as LockOwner;
        if (current.token !== myToken) return;
      } catch {
        return;
      }
      try {
        rmSync(lockDir, { recursive: true, force: true });
      } catch (err) {
        if ((err as NodeJS.ErrnoException).code !== 'ENOENT') throw err;
      }
    },
  };
}

/** Best-effort check used by diagnostics. */
export function lockHeld(lockDir: string): boolean {
  try {
    readdirSync(lockDir);
    return true;
  } catch (err) {
    if ((err as NodeJS.ErrnoException).code === 'ENOENT') return false;
    throw err;
  }
}

/** Used by tests to force-unlock without process machinery. */
export function forceRemoveLock(lockDir: string): void {
  try {
    rmSync(lockDir, { recursive: true, force: true });
  } catch (err) {
    if ((err as NodeJS.ErrnoException).code !== 'ENOENT') throw err;
  }
}

