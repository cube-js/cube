import { PreAggregationLoadCache, type PreAggregationDescription, type PreAggregations, type QueryCache, type TableCacheEntry } from '../../src';
import { partialMock, unusedDriverFactory } from './mocks';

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
