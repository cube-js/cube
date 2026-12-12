import crypto from 'crypto';
import { CacheMode, createCancelablePromise, pausePromise } from '@cubejs-backend/shared';
import { ColumnarBatch, QueuePriority } from '@cubejs-backend/base-driver';

import { CacheEntry, CacheKey, ContinueWaitError, QueryCache, QueryCacheOptions, QueryWithParams } from '../../src';
import { evaluateLocalRefreshKey } from '../../src/orchestrator/utils';

export type QueryCacheTestOptions = QueryCacheOptions & {
  beforeAll?: () => Promise<void>,
  afterAll?: () => Promise<void>,
};

class QueryCacheOpened extends QueryCache {
  public readonly logger = jest.fn(super.logger);

  public static columnarQuery(...args: Parameters<typeof QueryCache.columnarQuery>) {
    return super.columnarQuery(...args);
  }

  public storedEntry(cacheKey: CacheKey): Promise<CacheEntry | null> {
    return this.cacheDriver.get<CacheEntry>(this.queryCacheKey(cacheKey));
  }
}

export const QueryCacheTest = (name: string, options: QueryCacheTestOptions) => {
  describe(`QueryQueue${name}`, () => {
    const cache = new QueryCacheOpened(
      crypto.randomBytes(16).toString('hex'),
      () => {
        throw new Error('driverFactory is not implemented, mock should be used...');
      },
      jest.fn(() => {
        throw new Error('logger is not implemented, mock should be used...');
      }),
      options,
    );

    beforeEach(() => {
      cache.logger.mockClear();
    });

    beforeAll(async () => {
      if (options?.beforeAll) {
        await options?.beforeAll();
      }
    });

    afterAll(async () => {
      await cache.cleanup();

      if (options?.afterAll) {
        await options?.afterAll();
      }
    });

    describe('cached local refresh key evaluation', () => {
      const caches: QueryCache[] = [];
      const descriptor = { interval: 600, utcOffset: 0, dayOffset: 0 };
      const sql = 'SELECT FLOOR(UNIX_TIMESTAMP() / 600) as refresh_key';
      const make = (prefix = crypto.randomBytes(16).toString('hex'), logger = jest.fn()) => {
        const factory = jest.fn(async () => {
          throw new Error('local refresh keys must not create a database client');
        });
        const localCache = new QueryCache(prefix, factory, logger, {
          ...options,
          localRefreshKey: true,
          refreshKeyRenewalThreshold: 86400,
          externalDriverFactory: factory,
        });
        caches.push(localCache);
        return { cache: localCache, factory };
      };
      afterEach(async () => {
        jest.restoreAllMocks();
        await Promise.all(caches.splice(0).map(localCache => localCache.cleanup()));
      });

      test.each([false, true])('shares a cached local result without a database client (external=%s)', async external => {
        const prefix = crypto.randomBytes(16).toString('hex');
        const first = make(prefix);
        const second = make(prefix);
        const q: QueryWithParams = [sql, [], { external, localRefreshKey: descriptor }];
        const before = evaluateLocalRefreshKey(descriptor);
        const value = await first.cache.cacheRefreshKeyResult(q, 3600, { dataSource: 'default', waitForRenew: true });
        expect([before[0].refresh_key, evaluateLocalRefreshKey(descriptor)[0].refresh_key]).toContain(value[0].refresh_key);
        expect(await second.cache.cacheRefreshKeyResult(q, 86400, { dataSource: 'default', waitForRenew: true })).toEqual(value);
        const key = first.cache.refreshKeyCacheKey(q, 'default');
        expect(await second.cache.getCacheDriver().get(key)).toMatchObject({ result: value, renewalKey: key });
        expect(first.factory).not.toHaveBeenCalled();
        expect(second.factory).not.toHaveBeenCalled();
      });

      test.each([
        { external: false, renew: false },
        { external: true, renew: false },
        { external: false, renew: true },
        { external: true, renew: true },
      ])('evaluates without a queue on a miss or renewal (external=$external, renew=$renew)', async ({ external, renew }) => {
        const logger = jest.fn();
        const { cache: localCache, factory } = make(undefined, logger);
        const noQueue = () => { throw new Error('local refresh keys must not use a queue'); };
        const sourceQueue = jest.spyOn(localCache, 'getQueue').mockImplementation(noQueue);
        const externalQueue = jest.spyOn(localCache, 'getExternalQueue').mockImplementation(noQueue);
        const q: QueryWithParams = [sql, [], { external, localRefreshKey: descriptor }];
        const key = localCache.refreshKeyCacheKey(q, 'default');
        if (renew) {
          await localCache.getCacheDriver().set(key, {
            time: Date.now() - 86400 * 1000 - 1,
            result: [{ refresh_key: 'stale' }],
            renewalKey: key,
          }, 864000);
        }
        const before = evaluateLocalRefreshKey(descriptor);
        const value = await localCache.cacheRefreshKeyResult(q, 3600, {
          dataSource: 'default', waitForRenew: true, requestId: 'local-refresh',
        });
        expect([before, evaluateLocalRefreshKey(descriptor)]).toContainEqual(value);
        expect(await localCache.getCacheDriver().get(key)).toMatchObject({
          result: value, renewalKey: key, requestId: 'local-refresh',
        });
        expect(sourceQueue).not.toHaveBeenCalled();
        expect(externalQueue).not.toHaveBeenCalled();
        expect(factory).not.toHaveBeenCalled();
        expect(logger).toHaveBeenCalledWith('Renewed', expect.objectContaining({
          requestId: 'local-refresh', spanId: expect.any(String),
        }));
        expect(logger).toHaveBeenCalledWith('Outgoing network usage', expect.objectContaining({
          service: 'cache', requestId: 'local-refresh', spanId: expect.any(String), bytes: expect.any(Number),
        }));
      });
    });

    it('withLock', async () => {
      const RANDOM_KEY_CACHE = crypto.randomBytes(16).toString('hex');

      const testLock = async () => {
        let started = 0;
        let finished = 0;

        const doLock = (sleep: number) => cache.withLock(
          RANDOM_KEY_CACHE,
          60 * 10,
          async () => {
            started++;

            await pausePromise(sleep);

            finished++;
          },
        );

        const locks: Promise<boolean>[] = [
          doLock(1000)
        ];

        await pausePromise(100);

        locks.push(doLock(1000));
        locks.push(doLock(1000));

        const results = await Promise.all(locks);
        expect(results[0]).toEqual(true);
        expect(results[1]).toEqual(false);
        expect(results[2]).toEqual(false);

        expect(started).toEqual(1);
        expect(finished).toEqual(1);
      };

      await testLock();

      await pausePromise(500);

      await testLock();
    });

    it('withLock + cancel (test free of lock + cancel inheritance)', async () => {
      const RANDOM_KEY_CACHE = crypto.randomBytes(16).toString('hex');

      const lockPromise = cache.withLock(
        RANDOM_KEY_CACHE,
        60 * 10,
        () => createCancelablePromise(async (tkn) => {
          await tkn.with(
            // This timeout is useful to test that withLock.cancel use callback as tkn.with
            // If doesn't use it, test will fail with timeout
            pausePromise(60 * 60 * 1000)
          );
        }),
      );

      await lockPromise.cancel(true);
      await lockPromise;

      let callbackWasExecuted = false;

      // withLock return boolean, where true success execution & lock
      const statusOfResolve = await cache.withLock(
        RANDOM_KEY_CACHE,
        60 * 10,
        async () => {
          callbackWasExecuted = true;
        },
      );

      expect(statusOfResolve).toEqual(true);
      expect(callbackWasExecuted).toEqual(true);
    });

    describe('cacheQueryResult renewal logic', () => {
      const renewalKeyA = QueryCache.queryCacheKey({ query: 'key-a', values: [] });
      const renewalKeyOld = QueryCache.queryCacheKey({ query: 'key-old', values: [] });
      const renewalKeyNew = QueryCache.queryCacheKey({ query: 'key-new', values: [] });

      const seedCache = async (cacheKey: CacheKey, entry: CacheEntry) => {
        const redisKey = cache.queryCacheKey(cacheKey);
        await cache.getCacheDriver().set(redisKey, entry, 3600);
      };

      const callCacheQueryResult = async (
        cacheKey: CacheKey,
        cacheEntry: Omit<CacheEntry, 'renewalKey'> & { renewalKey?: CacheKey },
        opts: {
          renewalThreshold?: number;
          renewalKey?: CacheKey;
          waitForRenew?: boolean;
          requestId?: string;
          renewCycle?: boolean;
        }
      ) => {
        // cacheQueryResult hashes options.renewalKey via queryCacheKey(),
        // and fetchNew() stores that hash in the entry. Replicate that for seeding.
        const seededEntry = {
          ...cacheEntry,
          renewalKey: cacheEntry.renewalKey
            ? cache.queryCacheKey(cacheEntry.renewalKey)
            : undefined,
        };
        await seedCache(cacheKey, seededEntry);

        const fetchNewCalled = { value: false, blocked: false };

        const spy = jest.spyOn(cache, 'queryWithRetryAndRelease').mockImplementation(async () => {
          fetchNewCalled.value = true;
          return 'new-result';
        });

        try {
          const result = await cache.cacheQueryResult(
            'SELECT 1',
            [],
            cacheKey,
            3600,
            {
              renewalThreshold: opts.renewalThreshold ?? 600,
              renewalKey: opts.renewalKey,
              waitForRenew: opts.waitForRenew ?? false,
              requestId: opts.requestId,
              dataSource: 'default',
              renewCycle: opts.renewCycle,
            }
          );

          fetchNewCalled.blocked = result === 'new-result';

          return { result, fetchNewCalled: fetchNewCalled.value, blocked: fetchNewCalled.blocked };
        } finally {
          spy.mockRestore();
        }
      };

      it('expired + waitForRenew: blocks on fetchNew', async () => {
        const cacheKey = QueryCache.queryCacheKey({ query: 'expired-wait', values: [] });
        const entry = {
          time: Date.now() - 700 * 1000,
          result: 'cached-data',
          renewalKey: renewalKeyA,
        };

        const { result, blocked } = await callCacheQueryResult(cacheKey, entry, {
          renewalThreshold: 600,
          renewalKey: renewalKeyA,
          waitForRenew: true,
          requestId: 'req-1',
        });

        expect(blocked).toBe(true);
        expect(result).toBe('new-result');
        expect(cache.logger.mock.calls.map(c => c[0])).toContain('Waiting for renew');
      });

      it('expired + no waitForRenew: returns cached, background refresh', async () => {
        const cacheKey = QueryCache.queryCacheKey({ query: 'expired-no-wait', values: [] });
        const entry = {
          time: Date.now() - 700 * 1000,
          result: 'cached-data',
          renewalKey: renewalKeyA,
        };

        const { result, fetchNewCalled, blocked } = await callCacheQueryResult(cacheKey, entry, {
          renewalThreshold: 600,
          renewalKey: renewalKeyA,
          waitForRenew: false,
          requestId: 'req-2',
        });

        expect(result).toBe('cached-data');
        expect(fetchNewCalled).toBe(true);
        expect(blocked).toBe(false);
        expect(cache.logger.mock.calls.map(c => c[0])).toContain('Renewing existing key');
      });

      it('key mismatch + not expired + waitForRenew: blocks on fetchNew', async () => {
        const cacheKey = QueryCache.queryCacheKey({ query: 'key-mismatch-user', values: [] });
        const entry = {
          time: Date.now() - 100 * 1000,
          result: 'cached-data',
          renewalKey: renewalKeyOld,
        };

        const { result, blocked } = await callCacheQueryResult(cacheKey, entry, {
          renewalThreshold: 600,
          renewalKey: renewalKeyNew,
          waitForRenew: true,
          renewCycle: false,
          requestId: 'req-3',
        });

        expect(blocked).toBe(true);
        expect(result).toBe('new-result');
        expect(cache.logger.mock.calls.map(c => c[0])).toContain('Waiting for renew');
      });

      it('key mismatch + not expired + renew cycle: blocks on fetchNew', async () => {
        const cacheKey = QueryCache.queryCacheKey({ query: 'key-mismatch-renew', values: [] });
        const entry = {
          time: Date.now() - 100 * 1000,
          result: 'cached-data',
          renewalKey: renewalKeyOld,
        };

        const { result, blocked } = await callCacheQueryResult(cacheKey, entry, {
          renewalThreshold: 600,
          renewalKey: renewalKeyNew,
          waitForRenew: true,
          renewCycle: true,
          requestId: 'req-4',
        });

        expect(blocked).toBe(true);
        expect(result).toBe('new-result');
        expect(cache.logger.mock.calls.map(c => c[0])).toContain('Waiting for renew');
      });

      it('same request + expired: returns cached, background refresh', async () => {
        const cacheKey = QueryCache.queryCacheKey({ query: 'same-req-expired', values: [] });
        const entry = {
          time: Date.now() - 700 * 1000,
          result: 'cached-data',
          renewalKey: renewalKeyOld,
          requestId: 'abc-123-span-1',
        };

        const { result, fetchNewCalled, blocked } = await callCacheQueryResult(cacheKey, entry, {
          renewalThreshold: 600,
          renewalKey: renewalKeyNew,
          waitForRenew: true,
          requestId: 'abc-123-span-2',
        });

        expect(result).toBe('cached-data');
        expect(fetchNewCalled).toBe(true);
        expect(blocked).toBe(false);
        expect(cache.logger.mock.calls.map(c => c[0])).toContain('Same request cache hit (background refresh)');
      });

      it('same request + key mismatch only: returns cached, background refresh', async () => {
        const cacheKey = QueryCache.queryCacheKey({ query: 'same-req-key-mismatch', values: [] });
        const entry = {
          time: Date.now() - 100 * 1000,
          result: 'cached-data',
          renewalKey: renewalKeyOld,
          requestId: 'conn-456-sub-789-span-aaa',
        };

        const { result, fetchNewCalled, blocked } = await callCacheQueryResult(cacheKey, entry, {
          renewalThreshold: 600,
          renewalKey: renewalKeyNew,
          waitForRenew: true,
          requestId: 'conn-456-sub-789-span-bbb',
        });

        expect(result).toBe('cached-data');
        expect(fetchNewCalled).toBe(true);
        expect(blocked).toBe(false);
        expect(cache.logger.mock.calls.map(c => c[0])).toContain('Same request cache hit (background refresh)');
      });

      it('same request + renewCycle + key mismatch: must block on fetchNew (not return stale cache)', async () => {
        const cacheKey = QueryCache.queryCacheKey({ query: 'same-req-renew-cycle', values: [] });
        const entry = {
          time: Date.now() - 100 * 1000,
          result: 'stale-data',
          renewalKey: renewalKeyOld,
          requestId: 'req-cycle-span-1',
        };

        const { result, blocked } = await callCacheQueryResult(cacheKey, entry, {
          renewalThreshold: 600,
          renewalKey: renewalKeyNew,
          waitForRenew: true,
          renewCycle: true,
          requestId: 'req-cycle-span-2',
        });

        // renewCycle must always fetch fresh data even when requestId matches
        expect(blocked).toBe(true);
        expect(result).toBe('new-result');
        expect(cache.logger.mock.calls.map(c => c[0])).toContain('Waiting for renew');
      });

      it('same request + renewCycle + expired: must block on fetchNew', async () => {
        const cacheKey = QueryCache.queryCacheKey({ query: 'same-req-renew-cycle-expired', values: [] });
        const entry = {
          time: Date.now() - 700 * 1000,
          result: 'stale-data',
          renewalKey: renewalKeyOld,
          requestId: 'req-exp-cycle-span-1',
        };

        const { result, blocked } = await callCacheQueryResult(cacheKey, entry, {
          renewalThreshold: 600,
          renewalKey: renewalKeyNew,
          waitForRenew: true,
          renewCycle: true,
          requestId: 'req-exp-cycle-span-2',
        });

        expect(blocked).toBe(true);
        expect(result).toBe('new-result');
        expect(cache.logger.mock.calls.map(c => c[0])).toContain('Waiting for renew');
      });

      it('key matches + not expired: returns cached, no fetchNew', async () => {
        const cacheKey = QueryCache.queryCacheKey({ query: 'key-match-fresh', values: [] });
        const entry = {
          time: Date.now() - 100 * 1000,
          result: 'cached-data',
          renewalKey: renewalKeyA,
        };

        const { result, fetchNewCalled, blocked } = await callCacheQueryResult(cacheKey, entry, {
          renewalThreshold: 600,
          renewalKey: renewalKeyA,
          waitForRenew: true,
          requestId: 'req-7',
        });

        expect(result).toBe('cached-data');
        expect(fetchNewCalled).toBe(false);
        expect(blocked).toBe(false);
        expect(cache.logger.mock.calls.map(c => c[0])).not.toContain('Waiting for renew');
        expect(cache.logger.mock.calls.map(c => c[0])).not.toContain('Renewing existing key');
      });
    });

    describe('cachedQueryResult cold cache (backgroundRenew: false)', () => {
      beforeAll(() => {
        expect(cache.options.backgroundRenew).toBe(false);
      });

      it('executes the main query only once instead of racing two fetches for the same key', async () => {
        const mainQuery = `SELECT cold-cache-main-${crypto.randomBytes(8).toString('hex')}`;
        const cacheKeyQuery = `SELECT cold-cache-refresh-key-${crypto.randomBytes(8).toString('hex')}`;

        // Mock below QueryCache and above QueryQueue so duplicate cache submissions remain observable.
        const querySpy = jest.spyOn(cache, 'queryWithRetryAndRelease').mockImplementation(async (query) => {
          if (query === mainQuery) {
            return [{ result: 'ok' }];
          }

          if (query === cacheKeyQuery) {
            return [{ refresh_key: '1' }];
          }

          throw new Error(`Unexpected query: ${JSON.stringify(query)}`);
        });
        const queryCallCount = (targetQuery: string) => querySpy.mock.calls
          .filter(([query]) => query === targetQuery).length;
        const renewQuerySpy = jest.spyOn(cache, 'renewQuery');
        const startRenewCycle = cache.startRenewCycle.bind(cache);
        let mainQueryCallsAtRenewCycleStart: number | undefined;
        const renewCycleSpy = jest.spyOn(cache, 'startRenewCycle').mockImplementation((...args) => {
          mainQueryCallsAtRenewCycleStart = queryCallCount(mainQuery);
          return startRenewCycle(...args);
        });
        let renewCyclePromise: Promise<unknown> | undefined;

        try {
          const result = await cache.cachedQueryResult(
            {
              query: mainQuery,
              values: [],
              cacheKeyQueries: [[cacheKeyQuery, []]],
              requestId: 'cold-cache-req',
              dataSource: 'default',
            },
            [],
          );

          const renewCycleCallIndex = renewQuerySpy.mock.calls.findIndex(
            ([, , , , , , renewOptions]) => renewOptions.renewCycle
          );
          if (renewCycleCallIndex !== -1) {
            renewCyclePromise = renewQuerySpy.mock.results[renewCycleCallIndex].value;
            await renewCyclePromise;
          }

          expect(renewCycleCallIndex).not.toBe(-1);
          expect(result.data).toEqual([{ result: 'ok' }]);
          expect(mainQueryCallsAtRenewCycleStart).toBe(1);
          expect(queryCallCount(cacheKeyQuery)).toBe(1);
          expect(queryCallCount(mainQuery)).toBe(1);
          expect(renewCycleSpy).toHaveBeenCalledTimes(1);
        } finally {
          await renewCyclePromise?.catch((): void => undefined);
          renewCycleSpy.mockRestore();
          renewQuerySpy.mockRestore();
          querySpy.mockRestore();
        }
      });

      it.each([
        { type: 'ContinueWaitError', error: new ContinueWaitError() },
        { type: 'a generic error', error: new Error('driver failed') },
      ])('does not start a renew cycle when the foreground renewal fails with $type', async ({ error }) => {
        const renewQuerySpy = jest.spyOn(cache, 'renewQuery').mockRejectedValue(error);
        const renewCycleSpy = jest.spyOn(cache, 'startRenewCycle');

        try {
          await expect(cache.cachedQueryResult(
            {
              query: 'SELECT continue-wait-main',
              values: [],
              cacheKeyQueries: [['SELECT continue-wait-refresh-key', []]],
              requestId: 'continue-wait-req',
              dataSource: 'default',
            },
            [],
          )).rejects.toBe(error);

          expect(renewCycleSpy).not.toHaveBeenCalled();
        } finally {
          renewCycleSpy.mockRestore();
          renewQuerySpy.mockRestore();
        }
      });

      // The queue fast track only engages at `QueuePriority.Interactive`, so a request-blocked
      // query that loses its priority on the way down silently falls back to the slow path.
      it.each<{ type: string, cacheMode?: CacheMode, queuePriority?: number, expected: number }>([
        { type: 'the default', cacheMode: undefined, queuePriority: undefined, expected: QueuePriority.Interactive },
        { type: 'an explicit queuePriority', cacheMode: undefined, queuePriority: 42, expected: 42 },
        { type: 'must-revalidate', cacheMode: 'must-revalidate', queuePriority: undefined, expected: QueuePriority.Interactive },
      ])('submits the main query and its refresh key with $type priority', async ({ cacheMode, queuePriority, expected }) => {
        const suffix = crypto.randomBytes(8).toString('hex');
        const mainQuery = `SELECT priority-main-${suffix}`;
        const cacheKeyQuery = `SELECT priority-refresh-key-${suffix}`;

        const querySpy = jest.spyOn(cache, 'queryWithRetryAndRelease').mockImplementation(async (query) => {
          if (query === mainQuery) {
            return [{ result: 'ok' }];
          }

          return [{ refresh_key: suffix }];
        });
        const renewCycleSpy = jest.spyOn(cache, 'startRenewCycle').mockImplementation(() => undefined);

        try {
          await cache.cachedQueryResult(
            {
              query: mainQuery,
              values: [],
              cacheMode,
              queuePriority,
              cacheKeyQueries: [[cacheKeyQuery, []]],
              requestId: `priority-req-${suffix}`,
              dataSource: 'default',
            },
            [],
          );

          const priorityOf = (targetQuery: string) => querySpy.mock.calls
            .filter(([query]) => query === targetQuery)
            .map(([, , queryOptions]) => queryOptions.priority);

          expect(priorityOf(mainQuery)).toEqual([expected]);
          expect(priorityOf(cacheKeyQuery)).toEqual([expected]);
        } finally {
          renewCycleSpy.mockRestore();
          querySpy.mockRestore();
        }
      });

      // The branch that bypasses the cache: `cacheKeyQueriesFrom` always returns an array, so
      // an empty `cacheKeyQueries` still renews — only these two query shapes reach it.
      it.each([
        { type: 'an external query that skips the cache and queue', queryBody: { external: true } },
        { type: 'a persistent query', queryBody: { persistent: true } },
      ])('submits $type with Interactive priority', async ({ queryBody }) => {
        const localCache = new QueryCacheOpened(
          crypto.randomBytes(16).toString('hex'),
          () => {
            throw new Error('driverFactory is not implemented, mock should be used...');
          },
          jest.fn(),
          { ...options, skipExternalCacheAndQueue: true },
        );
        const querySpy = jest.spyOn(localCache, 'queryWithRetryAndRelease')
          .mockImplementation(async () => [{ result: 'ok' }]);

        try {
          await localCache.cachedQueryResult(
            {
              ...queryBody,
              query: 'SELECT skip-cache-main',
              values: [],
              cacheKeyQueries: [],
              requestId: 'skip-cache-req',
              dataSource: 'default',
            },
            [],
          );

          expect(querySpy.mock.calls.map(([, , queryOptions]) => queryOptions.priority))
            .toEqual([QueuePriority.Interactive]);
        } finally {
          querySpy.mockRestore();
          await localCache.cleanup();
        }
      });
    });

    describe('local refresh key', () => {
      const REFRESH_KEY_SQL = 'SELECT FLOOR((UNIX_TIMESTAMP()) / 600) as refresh_key';
      const descriptor = { interval: 600, utcOffset: 0, dayOffset: 0, cron: false };

      const newCache = (additionalOptions: Partial<QueryCacheOptions> = {}) => (
        new QueryCacheOpened(
          crypto.randomBytes(16).toString('hex'),
          () => {
            throw new Error('driverFactory is not implemented, mock should be used...');
          },
          jest.fn(),
          { ...options, ...additionalOptions },
        )
      );

      const loadRefreshKey = async (
        queryOptions: QueryWithParams[2],
        additionalOptions: Partial<QueryCacheOptions> = {},
      ) => {
        const localCache = newCache(additionalOptions);
        const spy = jest.spyOn(localCache, 'queryWithRetryAndRelease')
          .mockImplementation(async () => [{ refresh_key: 12345 }]);

        try {
          const [result] = await Promise.all(
            localCache.loadRefreshKeys(
              [[REFRESH_KEY_SQL, [], queryOptions]],
              60,
              { dataSource: 'default' },
            )
          );

          return {
            result,
            executed: spy.mock.calls.length,
            logged: localCache.logger.mock.calls,
          };
        } finally {
          spy.mockRestore();
          await localCache.cleanup();
        }
      };

      it('evaluates locally without touching the driver', async () => {
        const now = jest.spyOn(Date, 'now').mockReturnValue(97_800_000);

        try {
          const { result, executed } = await loadRefreshKey(
            { external: true, renewalThreshold: 60, localRefreshKey: descriptor },
            { localRefreshKey: true },
          );
          expect(executed).toBe(0);
          expect(result).toEqual([{ refresh_key: '163' }]);
        } finally {
          now.mockRestore();
        }
      });

      it('runs the query when the flag is off', async () => {
        const { result, executed } = await loadRefreshKey(
          { external: true, renewalThreshold: 60, localRefreshKey: descriptor },
          { localRefreshKey: false },
        );

        expect(executed).toBe(1);
        expect(result).toEqual([{ refresh_key: 12345 }]);
      });

      it('runs the query when there is no descriptor', async () => {
        const { executed } = await loadRefreshKey(
          { external: false, renewalThreshold: 10 },
          { localRefreshKey: true },
        );

        expect(executed).toBe(1);
      });

      it('runs the query when the descriptor is malformed', async () => {
        const { executed } = await loadRefreshKey(
          { external: true, renewalThreshold: 60, localRefreshKey: { ...descriptor, interval: 0 } },
          { localRefreshKey: true },
        );

        expect(executed).toBe(1);
      });

      it('runs the query when the flag is unset', async () => {
        const { result, executed } = await loadRefreshKey({
          external: true,
          renewalThreshold: 60,
          localRefreshKey: descriptor,
        });

        expect(executed).toBe(1);
        expect(result).toEqual([{ refresh_key: 12345 }]);
      });

      // Falling back to the SQL path is intended for every declined branch, so nothing reports
      // it; the ordinary cache messages are still expected.
      it.each([
        { name: 'the flag is off', additionalOptions: { localRefreshKey: false } },
        { name: 'the flag is unset', additionalOptions: {} },
      ])('does not report the declined local evaluation when $name', async ({ additionalOptions }) => {
        const { logged } = await loadRefreshKey(
          { external: true, renewalThreshold: 60, localRefreshKey: descriptor },
          additionalOptions,
        );

        expect(logged.map(([message]) => message).filter(m => /local/i.test(m))).toEqual([]);
      });
    });

    it('queryCacheKey format', () => {
      const key1 = QueryCache.queryCacheKey({
        query: 'select data',
        values: ['value'],
        preAggregations: [],
        invalidate: ['SELECT NOW()', [], false, 'default'],
        persistent: true,
      });
      expect(key1[0]).toEqual('select data');
      expect(key1[1]).toEqual(['value']);
      expect(key1[2]).toEqual([]);
      expect(key1[3]).toEqual(['SELECT NOW()', [], false, 'default']);
      // @ts-ignore
      expect(key1.persistent).toEqual(true);

      const key2 = QueryCache.queryCacheKey({
        query: 'select data',
        values: ['value'],
        preAggregations: [],
        invalidate: ['SELECT NOW()', [], false, 'default'],
        persistent: false,
      });
      expect(key2[0]).toEqual('select data');
      expect(key2[1]).toEqual(['value']);
      expect(key2[2]).toEqual([]);
      expect(key2[3]).toEqual(['SELECT NOW()', [], false, 'default']);
      // @ts-ignore
      expect(key2.persistent).toEqual(false);

      const key3 = QueryCache.queryCacheKey({
        query: 'select data',
        values: ['value'],
        persistent: true,
      });
      expect(key3[0]).toEqual('select data');
      expect(key3[1]).toEqual(['value']);
      expect(key3[2]).toEqual([]);
      expect(key3[3]).toBeUndefined();
      // @ts-ignore
      expect(key3.persistent).toEqual(true);

      const key4 = QueryCache.queryCacheKey({
        query: 'select data',
        values: ['value'],
        persistent: false,
      });
      expect(key4[0]).toEqual('select data');
      expect(key4[1]).toEqual(['value']);
      expect(key4[2]).toEqual([]);
      expect(key4[3]).toBeUndefined();
      // @ts-ignore
      expect(key4.persistent).toEqual(false);
    });

    describe('columnar results', () => {
      const rows = [
        { id: 1, name: 'a', amount: '10.5' },
        { id: 2, name: null, amount: '0' },
      ];

      const newCache = (columnar: boolean, query: jest.Mock) => {
        const client: any = { query };

        process.env.CUBEJS_CACHE_AND_QUEUE_COLUMNAR = `${columnar}`;

        try {
          return new QueryCacheOpened(
            crypto.randomBytes(16).toString('hex'),
            async () => client,
            jest.fn(),
            { ...options, externalDriverFactory: async () => client, queueOptions: async () => ({ concurrency: 2 }) },
          );
        } finally {
          delete process.env.CUBEJS_CACHE_AND_QUEUE_COLUMNAR;
        }
      };

      const newQueryBody = () => ({
        query: `SELECT columnar-${crypto.randomBytes(8).toString('hex')}`,
        values: [] as string[],
        cacheKeyQueries: [] as QueryWithParams[],
        requestId: 'columnar-req',
        dataSource: 'default',
      });

      it.each([
        { type: 'rows, which it pivots', response: () => rows },
        { type: 'a ColumnarBatch', response: () => ColumnarBatch.fromRows(rows) },
      ])('stores a batch and returns rows when the driver answers with $type', async ({ response }) => {
        const query = jest.fn(async (..._args: any[]) => response());
        const localCache = newCache(true, query);
        const queryBody = newQueryBody();

        try {
          expect((await localCache.cachedQueryResult(queryBody, [])).data).toEqual(rows);
          expect(query.mock.calls.map(([, , queryOptions]) => queryOptions.columnar)).toEqual([true]);

          const stored = await localCache.storedEntry(QueryCache.queryCacheKey(queryBody));
          expect(Array.isArray(stored?.result)).toBe(false);
          expect(ColumnarBatch.from(stored?.result).members).toEqual(['id', 'name', 'amount']);

          // Served from the cache
          expect((await localCache.cachedQueryResult(queryBody, [])).data).toEqual(rows);
          expect((await localCache.resultFromCacheIfExists(queryBody))?.data).toEqual(rows);
          expect(query).toHaveBeenCalledTimes(1);
        } finally {
          await localCache.cleanup();
        }
      });

      it('returns rows for a query that bypasses the cache', async () => {
        const query = jest.fn(async (..._args: any[]) => rows);
        const localCache = newCache(true, query);

        try {
          const result = await localCache.cachedQueryResult({ ...newQueryBody(), cacheKeyQueries: undefined }, []);

          expect(result.data).toEqual(rows);
          expect(query.mock.calls.map(([, , queryOptions]) => queryOptions.columnar)).toEqual([true]);
        } finally {
          await localCache.cleanup();
        }
      });

      it('leaves a result that is not a row set as is', async () => {
        const response = { types: [] as unknown[], csvRows: 'a,b', rowCount: 1 };
        const localCache = newCache(true, jest.fn(async () => response));

        try {
          expect((await localCache.cachedQueryResult(newQueryBody(), [])).data).toEqual(response);
        } finally {
          await localCache.cleanup();
        }
      });

      it('keeps the cancel handle of the driver query', async () => {
        const cancel = jest.fn(async (): Promise<void> => undefined);
        const client: any = { query: () => Object.assign(Promise.resolve(rows), { cancel }) };

        const result = QueryCacheOpened.columnarQuery(client, 'SELECT 1', [], {}, true);
        await result.cancel?.();

        expect(cancel).toHaveBeenCalledTimes(1);
        expect(ColumnarBatch.isColumnarBatch(await result)).toBe(true);
      });

      it.each([
        { type: 'rows', response: () => rows },
        { type: 'a ColumnarBatch, which it turns into rows', response: () => ColumnarBatch.fromRows(rows) },
      ])('still asks the driver for a batch but stores rows when disabled and the driver answers with $type', async ({ response }) => {
        const query = jest.fn(async (..._args: any[]) => response());
        const localCache = newCache(false, query);
        const queryBody = newQueryBody();

        try {
          expect((await localCache.cachedQueryResult(queryBody, [])).data).toEqual(rows);
          expect(query.mock.calls.map(([, , queryOptions]) => queryOptions.columnar)).toEqual([true]);
          expect((await localCache.storedEntry(QueryCache.queryCacheKey(queryBody)))?.result).toEqual(rows);
        } finally {
          await localCache.cleanup();
        }
      });

      it('reads an entry written in the columnar format when disabled', async () => {
        const queryBody = newQueryBody();
        const cacheKey = QueryCache.queryCacheKey(queryBody);
        const prefix = crypto.randomBytes(16).toString('hex');
        const driverFactory = async () => {
          throw new Error('driverFactory is not implemented, mock should be used...');
        };
        const writer = new QueryCacheOpened(prefix, driverFactory, jest.fn(), options);
        const reader = new QueryCacheOpened(prefix, driverFactory, jest.fn(), options);

        try {
          await writer.cacheQueryResult(queryBody.query, [], cacheKey, 3600, {
            dataSource: 'default',
            fetchResult: async () => ColumnarBatch.fromRows(rows),
          });

          const cached = await reader.cacheQueryResult(queryBody.query, [], cacheKey, 3600, {
            dataSource: 'default',
            fetchResult: async () => {
              throw new Error('the entry must be served from the cache');
            },
          });

          expect(cached).toEqual(rows);
          expect((await reader.resultFromCacheIfExists(queryBody))?.data).toEqual(rows);
        } finally {
          await writer.cleanup();
          await reader.cleanup();
        }
      });
    });
  });
};
