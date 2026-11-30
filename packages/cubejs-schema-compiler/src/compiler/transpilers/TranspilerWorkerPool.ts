import path from 'path';
import workerpool from 'workerpool';

// A worker takes ~300 ms to start (it loads Babel), more than a small model takes to compile, so
// compiles share one pool and it outlives them briefly. Idle workers keep the process alive, so the
// pool is terminated once no compile has used it for this long; Jest force-exits a test worker
// that is still alive 500 ms after its tests finish.
export const TRANSPILER_POOL_IDLE_TIMEOUT_MS = 100;

type PoolEntry = {
  pool: workerpool.Pool;
  users: number;
  idleTimer: NodeJS.Timeout | null;
};

const pools = new Map<number, PoolEntry>();

// `maxWorkers` 0 leaves the size to workerpool
export function acquireTranspilerPool(maxWorkers: number): workerpool.Pool {
  let entry = pools.get(maxWorkers);
  if (!entry) {
    entry = {
      pool: workerpool.pool(
        path.join(__dirname, 'transpiler_worker'),
        maxWorkers > 0 ? { maxWorkers } : undefined,
      ),
      users: 0,
      idleTimer: null,
    };
    pools.set(maxWorkers, entry);
  }

  if (entry.idleTimer) {
    clearTimeout(entry.idleTimer);
    entry.idleTimer = null;
  }

  entry.users++;
  return entry.pool;
}

export function releaseTranspilerPool(pool: workerpool.Pool): void {
  const found = [...pools].find(([, entry]) => entry.pool === pool);
  if (!found) {
    return;
  }

  const [maxWorkers, entry] = found;
  entry.users--;
  if (entry.users === 0) {
    entry.idleTimer = setTimeout(() => {
      pools.delete(maxWorkers);
      entry.pool.terminate();
    }, TRANSPILER_POOL_IDLE_TIMEOUT_MS);
    entry.idleTimer.unref();
  }
}
