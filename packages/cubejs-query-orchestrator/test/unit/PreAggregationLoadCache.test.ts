import crypto from 'crypto';
import {
  PreAggregationLoadCache,
  PreAggregations,
  QueryCache,
  type PreAggregationDescription,
  type QueryWithParams,
  type TableCacheEntry,
} from '../../src';
import { asDriver, partialMock, unusedDriverFactory } from './mocks';

const preAggregation = partialMock<PreAggregationDescription>({
  preAggregationsSchema: 'stb_pre_aggregations',
  tableName: 'stb_pre_aggregations.orders_daily',
  dataSource: 'default',
  external: true,
});

const TABLE = 'orders_daily_abcdefgh_ijklmnop_1kaaaaa';

class TestLoadCache extends PreAggregationLoadCache {
  public readonly pendingReads: ((tables: TableCacheEntry[]) => void)[] = [];

  protected async tablesFromCache(_preAggregation: PreAggregationDescription, forceRenew: boolean = false): Promise<TableCacheEntry[]> {
    if (forceRenew) {
      return [];
    }
    return new Promise(resolve => {
      this.pendingReads.push(resolve);
    });
  }
}

describe('PreAggregationLoadCache', () => {
  test('gives version entries to every caller waiting for them when the cache is reset meanwhile', async () => {
    const loadCache = new TestLoadCache(
      unusedDriverFactory,
      partialMock<QueryCache>({ getKey: (catalog, key) => `${catalog}:${key}` }),
      partialMock<PreAggregations>({ options: {} }),
    );

    const first = loadCache.getVersionEntries(preAggregation);
    // Lets the first call store its promise, which the second one then waits for
    await new Promise(resolve => setImmediate(resolve));
    const second = loadCache.getVersionEntries(preAggregation);

    // What a partition of the same request does once its build ends
    await loadCache.reset(preAggregation);
    loadCache.pendingReads.forEach(resolve => resolve([{ table_name: TABLE }]));

    const byTableName = { 'stb_pre_aggregations.orders_daily': expect.objectContaining({ content_version: 'abcdefgh' }) };
    expect(await first).toMatchObject({ byTableName });
    expect(await second).toMatchObject({ byTableName });
    expect(loadCache.pendingReads).toHaveLength(1);
  });
});

describe('how often a refresh key query of a pre-aggregation runs', () => {
  const MINUTE = 60 * 1000;
  const HOUR = 60 * MINUTE;
  const start = Date.parse('2024-01-01T00:00:00.000Z');
  // The queue keeps real timers: only the clock that cache entries are checked with moves
  const realTimers = [
    'hrtime', 'nextTick', 'performance', 'queueMicrotask', 'setImmediate', 'clearImmediate',
    'setInterval', 'clearInterval', 'setTimeout', 'clearTimeout',
  ] as const;

  const setup = (refreshKeyRenewalThreshold?: number) => {
    const query = jest.fn(async () => [{ refresh_key: String(Date.now()) }]);
    const driverFactory = async () => asDriver({ query });
    const queryCache = new QueryCache(crypto.randomBytes(16).toString('hex'), driverFactory, jest.fn(), {
      cacheAndQueueDriver: 'memory',
      refreshKeyRenewalThreshold,
      queueOptions: async () => ({ concurrency: 2 }),
    });
    const preAggregations = new PreAggregations('TEST', driverFactory, jest.fn(), queryCache, {
      cacheAndQueueDriver: 'memory',
      queueOptions: async () => ({ concurrency: 1 }),
    });
    return { query, queryCache, preAggregations };
  };

  const everyQuery = (renewalThreshold: number): QueryWithParams => (
    ['SELECT MAX(updated_at) FROM orders', [], { renewalThreshold }]
  );

  // A refresh worker's run each 10 minutes, with a load cache of its own
  const runFor = async (hours: number, run: () => Promise<unknown>) => {
    for (let elapsed = 0; elapsed < hours * HOUR; elapsed += 10 * MINUTE) {
      jest.setSystemTime(start + elapsed);
      await run();
    }
  };

  beforeEach(() => jest.useFakeTimers({ now: start, doNotFake: [...realTimers] }));
  afterEach(() => jest.useRealTimers());

  test.each([
    // The query runs again once more than `every` has passed: on the run 10 minutes after
    { name: 'every: 30 minutes', every: 30 * 60, runs: 36 },
    { name: 'every: 2 hours', every: 2 * 60 * 60, runs: 12 },
    { name: 'every: 1 day', every: 24 * 60 * 60, runs: 1 },
    { name: 'a threshold set for the instance', every: 30 * 60, threshold: 2 * 60 * 60, runs: 12 },
  ])('$name', async ({ every, threshold, runs }) => {
    const { query, queryCache, preAggregations } = setup(threshold);

    await runFor(24, () => new PreAggregationLoadCache(unusedDriverFactory, queryCache, preAggregations)
      .keyQueryResult(everyQuery(every), true, 0));

    expect(query).toHaveBeenCalledTimes(runs);
  });

  test.each([
    { name: 'a lambda source query', every: 24 * 60 * 60, expireSecs: 60 * 60, readAfter: 2 * HOUR },
    { name: 'a regular query', every: 7 * 24 * 60 * 60, expireSecs: 24 * 60 * 60, readAfter: 25 * HOUR },
  ])('a refresh key inherited from the cube that $name cached first', async ({ every, expireSecs, readAfter }) => {
    const { query, queryCache, preAggregations } = setup();
    const read = () => new PreAggregationLoadCache(unusedDriverFactory, queryCache, preAggregations)
      .keyQueryResult(everyQuery(every), true, 0);

    const [cached] = await Promise.all(queryCache.loadRefreshKeys([everyQuery(every)], expireSecs, { dataSource: 'default' }));
    jest.setSystemTime(start + readAfter);
    expect(await read()).toEqual(cached);
    expect(query).toHaveBeenCalledTimes(1);

    jest.setSystemTime(start + every * 1000 + 1);
    expect(await read()).not.toEqual(cached);
    expect(query).toHaveBeenCalledTimes(2);
  });

  test('the watermark of a refresh group with every: 1 day', async () => {
    const { query, preAggregations } = setup();
    const group = { id: 'orders.etl', invalidateKeyQueries: [everyQuery(24 * 60 * 60)], version: 'v1' };

    await runFor(24, () => preAggregations.updateRefreshGroupSnapshot(group, [{ preAggregation, partitions: [] }], 'check'));

    expect(query).toHaveBeenCalledTimes(1);
  });
});
