import { createHash } from 'node:crypto';
import { mkdirSync } from 'node:fs';
import { DatabaseSync } from 'node:sqlite';
import { setTimeout as delay } from 'node:timers/promises';
import { resolve } from 'node:path';
import { runtimeDir } from './paths.js';

type Mode = 'read' | 'write';
type Waiter = { resolve: () => void; owner: string; mode: Mode; queuedAt: number };

type LockState = {
  writer: string | null;
  writeDepth: number;
  readers: Map<string, number>;
  queue: Waiter[];
};

export type LockLease = {
  keys: string[];
  mode: Mode;
  waitMs: number;
  release: () => void;
};

export class LockManager {
  private readonly locks = new Map<string, LockState>();
  private readonly sharedLocks = new Map<
    string,
    { db: DatabaseSync; owner: string; depth: number }
  >();
  private readonly sharedLockDirectory: string;
  private conflictsPrevented = 0;

  constructor(sharedLockDirectory = resolve(runtimeDir(), 'resource-locks')) {
    this.sharedLockDirectory = sharedLockDirectory;
    mkdirSync(sharedLockDirectory, { recursive: true });
  }

  get status() {
    let waiting = 0;
    let readers = 0;
    let writers = 0;
    for (const state of this.locks.values()) {
      waiting += state.queue.length;
      readers += state.readers.size;
      if (state.writer) writers += 1;
    }
    return {
      activeKeys: this.locks.size,
      readers,
      writers,
      waiting,
      conflictsPrevented: this.conflictsPrevented,
    };
  }

  markConflict(): void {
    this.conflictsPrevented += 1;
  }

  private state(key: string): LockState {
    let state = this.locks.get(key);
    if (!state) {
      state = { writer: null, writeDepth: 0, readers: new Map(), queue: [] };
      this.locks.set(key, state);
    }
    return state;
  }

  private canRead(state: LockState, owner: string): boolean {
    if (state.writer === owner) return true;
    if (state.writer) return false;
    if ((state.readers.get(owner) ?? 0) > 0) return true;
    return state.queue.length === 0;
  }

  private canWrite(state: LockState, owner: string): boolean {
    if (state.writer === owner) return true;
    return state.writer === null && state.readers.size === 0;
  }

  private grant(state: LockState, owner: string, mode: Mode): void {
    if (mode === 'write') {
      if (state.writer === owner) state.writeDepth += 1;
      else {
        state.writer = owner;
        state.writeDepth = 1;
      }
      return;
    }
    state.readers.set(owner, (state.readers.get(owner) ?? 0) + 1);
  }

  private async acquireOne(
    key: string,
    owner: string,
    mode: Mode,
    signal?: AbortSignal,
  ): Promise<number> {
    signal?.throwIfAborted();
    const state = this.state(key);
    const canAcquire = mode === 'read' ? this.canRead(state, owner) : this.canWrite(state, owner);
    if (canAcquire) {
      this.grant(state, owner, mode);
      return 0;
    }
    const queuedAt = performance.now();
    await new Promise<void>((resolve, reject) => {
      const waiter: Waiter = {
        resolve: () => {
          signal?.removeEventListener('abort', abort);
          resolve();
        },
        owner,
        mode,
        queuedAt,
      };
      const abort = () => {
        const index = state.queue.indexOf(waiter);
        if (index < 0) return;
        state.queue.splice(index, 1);
        reject(signal?.reason);
        this.processQueue(key, state);
        if (!state.writer && !state.readers.size && !state.queue.length) this.locks.delete(key);
      };
      state.queue.push(waiter);
      signal?.addEventListener('abort', abort, { once: true });
    });
    return Math.round(performance.now() - queuedAt);
  }

  private processQueue(key: string, state: LockState): void {
    if (state.writer || state.readers.size > 0 || state.queue.length === 0) return;
    const first = state.queue.shift()!;
    this.grant(state, first.owner, first.mode);
    first.resolve();
    if (first.mode === 'write') return;
    while (state.queue[0]?.mode === 'read' && !state.writer) {
      const next = state.queue.shift()!;
      this.grant(state, next.owner, 'read');
      next.resolve();
    }
  }

  private releaseOne(key: string, owner: string, mode: Mode): void {
    const state = this.locks.get(key);
    if (!state) return;
    if (mode === 'write' && state.writer === owner) {
      state.writeDepth -= 1;
      if (state.writeDepth === 0) state.writer = null;
    } else if (mode === 'read') {
      const depth = state.readers.get(owner) ?? 0;
      if (depth <= 1) state.readers.delete(owner);
      else state.readers.set(owner, depth - 1);
    }
    this.processQueue(key, state);
    if (!state.writer && state.readers.size === 0 && state.queue.length === 0)
      this.locks.delete(key);
  }

  private sharedLockPath(key: string): string {
    const digest = createHash('sha256').update(key).digest('hex');
    return resolve(this.sharedLockDirectory, `${digest}.sqlite`);
  }

  private async acquireSharedOne(
    key: string,
    owner: string,
    signal?: AbortSignal,
  ): Promise<number> {
    const held = this.sharedLocks.get(key);
    if (held) {
      // The in-process lock has already established that only this owner can
      // reenter a write lock (or this reader can reenter its read lock).
      if (held.owner === owner) {
        held.depth += 1;
        return 0;
      }
    }

    const queuedAt = performance.now();
    while (true) {
      signal?.throwIfAborted();
      let db: DatabaseSync | undefined;
      try {
        db = new DatabaseSync(this.sharedLockPath(key));
        // SQLite's process-shared write transaction is exclusive, so reads
        // from other brokers serialize too; keep this fence fail-closed.
        db.exec('PRAGMA busy_timeout=0; BEGIN IMMEDIATE');
        this.sharedLocks.set(key, { db, owner, depth: 1 });
        return Math.round(performance.now() - queuedAt);
      } catch (error) {
        try {
          db?.close();
        } catch {
          // A failed BEGIN has no transaction to retain.
        }
        const message = error instanceof Error ? error.message : String(error);
        if (!/database is locked|database is busy|SQLITE_BUSY/i.test(message)) throw error;
        await delay(25, undefined, { signal });
      }
    }
  }

  private releaseSharedOne(key: string, owner: string): void {
    const held = this.sharedLocks.get(key);
    if (!held || held.owner !== owner) return;
    held.depth -= 1;
    if (held.depth > 0) return;
    this.sharedLocks.delete(key);
    let failure: unknown;
    try {
      held.db.exec('COMMIT');
    } catch (error) {
      failure = error;
      try {
        held.db.exec('ROLLBACK');
      } catch {
        // Closing the connection below still releases SQLite's OS lock.
      }
    } finally {
      try {
        held.db.close();
      } catch (error) {
        failure ??= error;
      }
    }
    if (failure) throw failure;
  }

  private releaseShared(keys: string[], owner: string): void {
    const failures: unknown[] = [];
    for (const key of keys) {
      try {
        this.releaseSharedOne(key, owner);
      } catch (error) {
        failures.push(error);
      }
    }
    if (failures.length)
      throw new AggregateError(failures, 'One or more shared resource locks failed to release');
  }

  async acquire(
    keys: string[],
    owner: string,
    mode: Mode = 'write',
    signal?: AbortSignal,
  ): Promise<LockLease> {
    const ordered = [...new Set(keys.filter(Boolean))].sort();
    const acquired: string[] = [];
    const sharedAcquired: string[] = [];
    let waitMs = 0;
    try {
      for (const key of ordered) {
        waitMs += await this.acquireOne(key, owner, mode, signal);
        acquired.push(key);
        // A queued grant and cancellation can occur before this continuation.
        // Record the acquired key first so rollback cannot leak the lock.
        signal?.throwIfAborted();
      }
      for (const key of ordered) {
        waitMs += await this.acquireSharedOne(key, owner, signal);
        sharedAcquired.push(key);
      }
    } catch (error) {
      let cleanupError: unknown;
      try {
        this.releaseShared([...sharedAcquired].reverse(), owner);
      } catch (failure) {
        cleanupError = failure;
      } finally {
        for (const key of acquired.reverse()) this.releaseOne(key, owner, mode);
      }
      if (cleanupError)
        throw new AggregateError(
          [error, cleanupError],
          'Resource lock acquisition failed and cleanup was incomplete',
        );
      throw error;
    }
    let released = false;
    return {
      keys: ordered,
      mode,
      waitMs,
      release: () => {
        // A lease is a single acquisition. Repeated or delayed release must
        // never consume another acquisition, even when its owner is identical.
        if (released) return;
        released = true;
        try {
          this.releaseShared([...ordered].reverse(), owner);
        } finally {
          for (const key of [...ordered].reverse()) this.releaseOne(key, owner, mode);
        }
      },
    };
  }
}
