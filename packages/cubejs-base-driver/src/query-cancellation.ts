import type { CancelablePromise, LoggerFn, Pool } from '@cubejs-backend/shared';

/**
 * State behind the cancel() of one driver call. The driver says how to stop what is running at the
 * moment, and checks before it starts anything.
 */
export class QueryCancellation {
  private cancelled = false;

  private stop: (() => void) | null = null;

  // Set once the database has been asked to stop. The request may still be on its way, so the
  // connection it was sent for must not run another statement.
  public request: Promise<unknown> | null = null;

  // Resolves once the database has the request, or at once when nothing is running
  public readonly cancel = async (): Promise<void> => {
    this.cancelled = true;
    this.stop?.();
    await this.request;
  };

  public throwIfCancelled(): void {
    if (this.cancelled) {
      throw new Error('Query was cancelled');
    }
  }

  // What cancel() does from now on, null when there is nothing left to stop. After a cancel() which
  // did not end the call, the new stop runs at once.
  public onCancel(stop: (() => void) | null): void {
    this.stop = stop;

    if (this.cancelled) {
      stop?.();
    }
  }

  public interrupt(send: () => Promise<unknown>): void {
    if (!this.request) {
      this.request = send();
      // Nobody may be waiting for cancel(), e.g. when a stream is destroyed by its reader
      this.request.catch((): undefined => undefined);
    }
  }
}

/**
 * Gives a connection back to its pool. One the database was asked to stop is destroyed instead: a
 * request which arrives late would stop the next statement.
 */
export async function releaseConnection<T>(
  pool: Pool<T>,
  connection: T,
  cancellation?: QueryCancellation,
  logger?: LoggerFn,
): Promise<void> {
  cancellation?.onCancel(null);

  if (!cancellation?.request) {
    return pool.release(connection);
  }

  await cancellation.request.catch((error) => logger?.('Query cancel error', {
    error: (error.stack || error).toString()
  }));

  return pool.destroy(connection);
}

export function cancelable<T>(fn: (cancellation: QueryCancellation) => Promise<T>): CancelablePromise<T> {
  const cancellation = new QueryCancellation();

  return Object.assign(fn(cancellation), { cancel: cancellation.cancel });
}
