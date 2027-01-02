/**
 * @copyright Cube Dev, Inc.
 * @license Apache-2.0
 * @fileoverview Named pool wrapper around generic-pool with enhanced error messages.
 */

import genericPool, { Pool as GenericPool, Factory, Options } from 'generic-pool';

import { REDACTED } from './log-redaction';
import { pausePromise } from './promises';

const MIN_CREATE_DELAY = 100;
const MAX_CREATE_DELAY = 5000;

// Client libraries quote the connection URL in their errors, and the text goes to the API client
const withoutCredentials = (message: string): string => message
  .replace(/\/\/[^\s/@]+@/g, `//${REDACTED}@`)
  .replace(/\b(password|passwd|pwd|secret|token)=[^\s;&,"')]+/gi, `$1=${REDACTED}`);

export class PoolTimeoutError extends Error {
  public constructor(
    protected readonly poolName: string,
    cause?: Error
  ) {
    super(`ResourceRequest timed out (${poolName})${cause?.message ? `: ${withoutCredentials(cause.message)}` : ''}`, cause && { cause });
  }
}

export type PoolFactory<T> = Factory<T>;
export type PoolOptions = Options;
// Allow passing specific options from Pool options in the specific driver
export type PoolUserOptions = Pick<
  PoolOptions,
  'acquireTimeoutMillis' | 'evictionRunIntervalMillis' | 'softIdleTimeoutMillis' | 'idleTimeoutMillis'
>;

/**
 * Uses composition instead of inheritance because generic-pool doesn't export
 * a Pool class, the Pool type is an interface, not an extendable class.
 */
export class Pool<T> {
  private readonly pool: GenericPool<T>;

  private readonly name: string;

  // Failed create() calls in a row
  private createFailures = 0;

  private lastCreateFailure: { error: Error } | null = null;

  public constructor(name: string, private readonly factory: PoolFactory<T>, options?: Options) {
    this.name = name;
    this.pool = genericPool.createPool<T>({
      create: () => this.create(),
      destroy: (resource) => factory.destroy(resource),
      ...(factory.validate && { validate: (resource: T) => factory.validate!(resource) }),
    }, options);
  }

  // generic-pool calls create() again as soon as it fails, for as long as somebody waits. Without a
  // pause a refused login is repeated hundreds of times a second, and can lock the account.
  private async create(): Promise<T> {
    if (this.createFailures > 0) {
      const delay = Math.min(MIN_CREATE_DELAY * 2 ** (this.createFailures - 1), MAX_CREATE_DELAY);
      // Up to a half more, so that several nodes don't come back at the same moment
      await pausePromise(delay * (1 + Math.random() / 2));
    }

    try {
      const resource = await this.factory.create();
      this.createFailures = 0;
      this.lastCreateFailure = null;
      return resource;
    } catch (error) {
      this.createFailures += 1;
      this.lastCreateFailure = { error: error instanceof Error ? error : new Error(String(error)) };
      throw error;
    }
  }

  // Runs `fn`, and explains its timeout with the error of create(), if one failed meanwhile
  private async withTimeoutError<U>(fn: () => PromiseLike<U>): Promise<U> {
    const before = this.lastCreateFailure;

    try {
      return await fn();
    } catch (error) {
      if (error instanceof Error && error.name === 'TimeoutError') {
        throw new PoolTimeoutError(
          this.name,
          this.lastCreateFailure !== before ? this.lastCreateFailure?.error : undefined
        );
      }

      throw error;
    }
  }

  public async acquire(priority?: number): Promise<T> {
    return this.withTimeoutError(() => this.pool.acquire(priority));
  }

  public async release(resource: T): Promise<void> {
    return this.pool.release(resource);
  }

  public async destroy(resource: T): Promise<void> {
    return this.pool.destroy(resource);
  }

  public async drain(): Promise<void> {
    return this.pool.drain();
  }

  public async clear(): Promise<void> {
    return this.pool.clear();
  }

  public async use<U>(cb: (resource: T) => U | Promise<U>): Promise<U> {
    return this.withTimeoutError(() => this.pool.use(cb));
  }

  // State accessors
  public get size(): number {
    return this.pool.size;
  }

  public get available(): number {
    return this.pool.available;
  }

  public get borrowed(): number {
    return this.pool.borrowed;
  }

  public get pending(): number {
    return this.pool.pending;
  }

  public get max(): number {
    return this.pool.max;
  }

  public get min(): number {
    return this.pool.min;
  }

  public get options(): { max: number; min: number } {
    return { max: this.pool.max, min: this.pool.min };
  }

  // Event handling
  public on(event: 'factoryCreateError' | 'factoryDestroyError', listener: (err: Error) => void): this {
    this.pool.on(event, listener);
    return this;
  }

  // For backward compatibility (drivers use pool._factory for testConnection)
  public get _factory(): Factory<T> {
    return this.factory;
  }
}
