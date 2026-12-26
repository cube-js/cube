import {
  BUILD_RANGE_END_LOCAL,
  BUILD_RANGE_START_LOCAL,
  FROM_PARTITION_RANGE,
  TO_PARTITION_RANGE,
  timeSeries,
  QueryDateRange,
  watermarkParam,
  getEnv,
} from '@cubejs-backend/shared';
import crypto from 'crypto';
import { LRUCache } from 'lru-cache';
import type { DownloadTableData, TableStructure } from '@cubejs-backend/base-driver';

import { PreAggregationLoadCache, PreAggregationLoader, PreAggregationPartitionRangeLoader, PreAggregations, QueryCache, QueryCacheOptions, LocalCacheDriver, version, type DriverFactory, type LambdaQuery, type LoadPreAggregationResult, type RefreshGroupSnapshot, type RefreshGroupKeyDescription, type VersionEntriesObj, getStructureVersion, type PreAggregationDescription, type PreAggregationsOptions, type PreAggregationTableToTempTable, type QueryBody, type QueryWithParams, type PreAggsPartitionRangeLoaderOpts, type PreAggregationLoaderOptions, type RefreshClient, type WatermarkQueries, type WatermarkValues, watermarkValueFromResult, replaceWatermarksInDescription } from '../../src';
import { evaluateLocalRefreshKey } from '../../src/orchestrator/utils';
import { asDriver, partialMock, unusedDriverFactory } from './mocks';

class MockDriver {
  public tables: string[] = [];

  public executedQueries: string[] = [];

  public cancelledQueries: string[] = [];

  public now: number = Date.now();

  public schema: string | null = null;

  public query(query: string): Promise<string[]> & { cancel?: () => Promise<void> } {
    this.executedQueries.push(query);
    const promise: Promise<string[]> & { cancel?: () => Promise<void> } = query.match('orders_too_big')
      ? new Promise(resolve => setTimeout(() => resolve([query]), 3000))
      : Promise.resolve([query]);
    promise.cancel = async () => {
      this.cancelledQueries.push(query);
    };
    return promise;
  }

  public async getTablesQuery(schema: string) {
    return this.tables.map(t => ({ table_name: t.replace(`${schema}.`, '') }));
  }

  public async createSchemaIfNotExists(schema: string): Promise<null> {
    this.schema = schema;
    return null;
  }

  public loadPreAggregationIntoTable(preAggregationTableName: string, loadSql: string) {
    this.tables.push(preAggregationTableName.substring(0, 100));
    return this.query(loadSql);
  }

  public async dropTable(tableName: string) {
    this.tables = this.tables.filter(t => t !== tableName);
    return this.query(`DROP TABLE ${tableName}`);
  }

  public async downloadTable(table: string) {
    return { rows: await this.query(`SELECT * FROM ${table}`) };
  }

  public async tableColumnTypes(_table: string): Promise<TableStructure> {
    return [];
  }

  public async uploadTable(table: string, columns: TableStructure, _tableData: DownloadTableData) {
    await this.createTable(table, columns);
  }

  public createTable(quotedTableName: string, _columns: TableStructure) {
    this.tables.push(quotedTableName);
  }

  public readOnly() {
    return false;
  }

  public nowTimestamp() {
    return this.now;
  }
}

type RangeLoaderOptions = PreAggsPartitionRangeLoaderOpts;
type TestRangeLoaderOptions = Partial<Omit<RangeLoaderOptions, 'lambdaQuery'>> & { lambdaQuery?: Partial<LambdaQuery> };

const mockPreAggregation = (overrides: Partial<PreAggregationDescription> = {}): Partial<PreAggregationDescription> => ({
  tableName: 'test_table',
  partitionGranularity: 'day',
  timezone: 'UTC',
  timestampFormat: 'YYYY-MM-DDTHH:mm:ss.SSS',
  timestampPrecision: 3,
  dataSource: 'default',
  partitionInvalidateKeyQueries: [],
  preAggregationStartEndQueries: [
    ['SELECT MIN(ts)', [], {}],
    ['SELECT MAX(ts)', [], {}]
  ],
  loadSql: ['CREATE TABLE test_table AS SELECT * FROM source_table WHERE ts >= $1 and ts <= $2', [FROM_PARTITION_RANGE, TO_PARTITION_RANGE]],
  sql: ['SELECT * FROM source_table WHERE ts >= $1 and ts <= $2', [FROM_PARTITION_RANGE, TO_PARTITION_RANGE]],
  previewSql: ['SELECT * FROM SELECT * FROM dev_pre_aggregations.test_table__daily LIMIT 1000', []],
  ...overrides,
});

// Widens the protected entry points that the tests drive directly.
class TestPartitionRangeLoader extends PreAggregationPartitionRangeLoader {
  public getInvalidationKeyValues(range: [string, string]) {
    return super.getInvalidationKeyValues(range);
  }

  public partitionPreAggregationDescription(range: QueryDateRange, buildRange: QueryDateRange) {
    return super.partitionPreAggregationDescription(range, buildRange);
  }

  public partitionRanges(ignoreMatchedDateRange?: boolean) {
    return super.partitionRanges(ignoreMatchedDateRange);
  }

  public loadRangeQuery(rangeQuery: QueryWithParams, partitionRange?: QueryDateRange) {
    return super.loadRangeQuery(rangeQuery, partitionRange);
  }

  public downloadLambdaTable(fromDate: string, lambdaTypes: TableStructure) {
    return super.downloadLambdaTable(fromDate, lambdaTypes);
  }

  public lambdaSourceDataCovered(buildRangeEnd?: string) {
    return super.lambdaSourceDataCovered(buildRangeEnd);
  }

  public getPreAggregation() {
    return this.preAggregation;
  }
}

const createLoader = (overrides: Partial<PreAggregationDescription> = {}, options: TestRangeLoaderOptions = {}, loadCache: Partial<PreAggregationLoadCache> = {}) => {
  const loader = new TestPartitionRangeLoader(
    unusedDriverFactory,
    () => undefined, // logger
    partialMock<QueryCache>({ options: {} as QueryCacheOptions }),
    partialMock<PreAggregations>({}),
    mockPreAggregation(overrides) as PreAggregationDescription,
    [], // preAggregationsTablesToTempTables
    partialMock<PreAggregationLoadCache>(loadCache),
    options as RangeLoaderOptions,
  );

  jest.spyOn(loader, 'loadRangeQuery').mockImplementation(async (query: QueryWithParams, _partitionRange?: QueryDateRange) => {
    if (query[0].includes('MIN')) {
      return [{ value: '2024-01-01T00:00:00.000' }];
    }
    return [{ value: '2024-01-03T23:59:59.999' }];
  });

  return loader;
};

describe('loadBuildRange', () => {
  const utcDates = {
    longStart: '2021-01-01T12:00:00.000',
    longEnd: '2024-01-05T12:00:00.000',
    springStart: '2024-03-10T06:30:00.000',
    springEnd: '2024-03-10T07:30:00.000',
    fallBeforeTransition: '2024-11-03T04:30:00.000',
    fallStart: '2024-11-03T05:30:00.000',
    fallEnd: '2024-11-03T06:30:00.000',
    renewedStart: '2024-03-11T06:30:00.000',
    renewedEnd: '2024-11-04T06:30:00.000',
    reversedStart: '2024-03-12T06:30:00.000',
    unpartitionedStart: '2024-01-01T00:00:00.000',
    unpartitionedEnd: '2024-01-03T23:59:59.999',
    now: '2024-07-01T12:34:56.789',
  };
  type DateName = keyof typeof utcDates;
  type DatePair = [DateName, DateName];
  type QueryResultPair = [DateName | null, DateName | null];

  afterEach(() => {
    jest.restoreAllMocks();
    jest.useRealTimers();
  });

  describe.each(['UTC', 'America/New_York'])('%s', (timezone) => {
    const localDates: Record<DateName, string> = timezone === 'UTC' ? utcDates : {
      longStart: '2021-01-01T07:00:00.000',
      longEnd: '2024-01-05T07:00:00.000',
      springStart: '2024-03-10T01:30:00.000',
      springEnd: '2024-03-10T03:30:00.000',
      fallBeforeTransition: '2024-11-03T00:30:00.000',
      // Distinct UTC instants intentionally share the repeated local hour (EDT/EST).
      fallStart: '2024-11-03T01:30:00.000',
      fallEnd: '2024-11-03T01:30:00.000',
      renewedStart: '2024-03-11T02:30:00.000',
      renewedEnd: '2024-11-04T01:30:00.000',
      reversedStart: '2024-03-12T02:30:00.000',
      unpartitionedStart: '2023-12-31T19:00:00.000',
      unpartitionedEnd: '2024-01-03T18:59:59.999',
      now: '2024-07-01T08:34:56.789',
    };

    describe.each([3, 6])('precision %i', (timestampPrecision) => {
      const scenarios: { name: string; initial: QueryResultPair; renewed?: QueryResultPair; buildRange: DatePair; result: DatePair }[] = [
        { name: 'long range', initial: ['longStart', 'longEnd'], buildRange: ['longStart', 'longEnd'], result: ['longStart', 'longEnd'] },
        { name: 'spring DST', initial: ['springStart', 'springEnd'], buildRange: ['springStart', 'springEnd'], result: ['springStart', 'springEnd'] },
        { name: 'fall DST', initial: ['fallBeforeTransition', 'fallEnd'], buildRange: ['fallBeforeTransition', 'fallEnd'], result: ['fallBeforeTransition', 'fallEnd'] },
        { name: 'fall DST repeated local hour', initial: ['fallStart', 'fallEnd'], buildRange: ['fallStart', 'fallEnd'], result: ['fallStart', 'fallEnd'] },
        { name: 'renewed dates', initial: ['springStart', 'fallEnd'], renewed: ['renewedStart', 'renewedEnd'], buildRange: ['springStart', 'fallEnd'], result: ['renewedStart', 'renewedEnd'] },
        { name: 'empty', initial: [null, null], buildRange: ['now', 'now'], result: ['now', 'now'] },
        { name: 'empty start', initial: [null, 'springEnd'], buildRange: ['springEnd', 'springEnd'], result: ['springEnd', 'springEnd'] },
        { name: 'empty end', initial: ['springStart', null], buildRange: ['springStart', 'springStart'], result: ['springStart', 'springStart'] },
        { name: 'empty renewal', initial: ['springStart', 'fallEnd'], renewed: [null, null], buildRange: ['springStart', 'fallEnd'], result: ['now', 'now'] },
        { name: 'empty renewed start', initial: ['springStart', 'fallEnd'], renewed: [null, 'renewedEnd'], buildRange: ['springStart', 'fallEnd'], result: ['renewedEnd', 'renewedEnd'] },
        { name: 'reversed', initial: ['reversedStart', 'springStart'], buildRange: ['reversedStart', 'springStart'], result: ['reversedStart', 'springStart'] },
      ];
      // Empty-result fallback uses now()'s millisecond format, even at precision 6.
      const expectedRange = (names: DatePair): QueryDateRange => names.map(
        name => localDates[name] + (name === 'now' ? '' : '0'.repeat(timestampPrecision - 3))
      ) as QueryDateRange;

      it.each(scenarios)('preserves both query stages, renewal keys and dates: $name', async ({ initial, renewed = initial, buildRange, result }) => {
        jest.useFakeTimers({ now: new Date(`${utcDates.now}Z`) });
        const timestampFormat = `YYYY-MM-DDTHH:mm:ss.${'S'.repeat(timestampPrecision)}`;
        const preAggregation = mockPreAggregation({
          timezone,
          timestampPrecision,
          timestampFormat,
          invalidateKeyQueries: [['SELECT key FROM test_table WHERE ts BETWEEN ? AND ?', [FROM_PARTITION_RANGE, TO_PARTITION_RANGE], { renewalThreshold: 60 }]],
        });
        const cacheQueryResult = jest.fn();

        for (const name of [...initial, ...renewed]) {
          cacheQueryResult.mockResolvedValueOnce(name ? [{ value: `${utcDates[name]}Z` }] : []);
        }
        const keyQueryResult = jest.fn().mockImplementation(async query => query[1]);
        const loader = new TestPartitionRangeLoader(
          unusedDriverFactory, jest.fn(), partialMock<QueryCache>({ options: {} as QueryCacheOptions, cacheQueryResult }), partialMock<PreAggregations>({}),
          preAggregation as PreAggregationDescription, [], partialMock<PreAggregationLoadCache>({ keyQueryResult }),
          { maxPartitions: 10000, maxSourceRowLimit: 10000, waitForRenew: true, requestId: 'range-test' },
        );
        const invalidation = jest.spyOn(loader, 'getInvalidationKeyValues');
        const series = timeSeries('day', expectedRange(buildRange), { timestampPrecision });
        // A reversed range falls back to the partition of its end.
        const [endPartition] = timeSeries('day', [expectedRange(buildRange)[1], expectedRange(buildRange)[1]], { timestampPrecision });
        const boundaries = series.length ? [series[0], series[series.length - 1]] : [endPartition, endPartition];

        expect(await loader.loadBuildRange(timestampFormat)).toEqual(expectedRange(result));
        expect(cacheQueryResult).toHaveBeenCalledTimes(4);
        expect(invalidation.mock.calls).toEqual(boundaries.filter(Boolean).map(range => [range]));
        expect(keyQueryResult).toHaveBeenCalledTimes(boundaries.filter(Boolean).length);

        for (const [i, range] of boundaries.entries()) {
          const [query, values] = preAggregation.preAggregationStartEndQueries[i] as QueryWithParams;
          const initialCall = cacheQueryResult.mock.calls[i];
          const renewedCall = cacheQueryResult.mock.calls[i + 2];
          expect(initialCall.slice(0, 2)).toEqual([query, values]);
          expect(renewedCall.slice(0, 2)).toEqual([query, values]);
          expect(initialCall[4]).toEqual(expect.objectContaining({ renewalKey: null }));
          const utcRange = range?.map(date => PreAggregationPartitionRangeLoader.inDbTimeZone(preAggregation as PreAggregationDescription, date));
          expect(renewedCall[4]).toEqual(expect.objectContaining({ renewalKey: range ? [utcRange] : null }));
          if (range) {
            expect(keyQueryResult.mock.calls[i][0].slice(0, 2)).toEqual([
              `SELECT key FROM ${PreAggregationPartitionRangeLoader.partitionTableName('test_table', 'day', range)} WHERE ts BETWEEN ? AND ?`, utcRange,
            ]);
          }
        }
      });

      it.each([false, true])('skips renewal queries without partitioning (empty: %s)', async (empty) => {
        jest.useFakeTimers({ now: new Date(`${utcDates.now}Z`) });
        const loader = createLoader({ timezone, timestampPrecision, partitionGranularity: undefined });
        const query = jest.mocked(loader.loadRangeQuery);
        query
          .mockResolvedValueOnce(empty ? [] : [{ value: utcDates.unpartitionedStart }])
          .mockResolvedValueOnce(empty ? [] : [{ value: utcDates.unpartitionedEnd }]);
        const invalidation = jest.spyOn(loader, 'getInvalidationKeyValues');
        const result = await loader.loadBuildRange();
        const dates: DatePair = empty ? ['now', 'now'] : ['unpartitionedStart', 'unpartitionedEnd'];
        expect(result).toEqual(dates.map(name => localDates[name]));
        expect(query).toHaveBeenCalledTimes(2);
        expect(query.mock.calls.every((call: unknown[]) => call.length === 1)).toBe(true);
        expect(invalidation).not.toHaveBeenCalled();
      });
    });
  });
});

describe('PreAggregations', () => {
  let mockDriver: MockDriver | null = null;
  let mockExternalDriver: MockDriver | null = null;
  let mockDriverFactory: DriverFactory | null = null;
  let mockDriverReadOnlyFactory: DriverFactory | null = null;
  let mockExternalDriverFactory: DriverFactory | null = null;
  let queryCache: QueryCache | null = null;

  const defaultCacheKeyQuery: QueryWithParams = ['SELECT date_trunc(\'hour\', (NOW()::timestamptz AT TIME ZONE \'UTC\')) as current_hour', [], {
    renewalThreshold: 10,
    external: false,
  }];

  const createBasicQuery = (overrides: QueryBody = {}): QueryBody => ({
    query: 'SELECT "orders__created_at_week" "orders__created_at_week", sum("orders__count") "orders__count" FROM (SELECT * FROM stb_pre_aggregations.orders_number_and_count20191101) as partition_union  WHERE ("orders__created_at_week" >= ($1::timestamptz::timestamptz AT TIME ZONE \'UTC\') AND "orders__created_at_week" <= ($2::timestamptz::timestamptz AT TIME ZONE \'UTC\')) GROUP BY 1 ORDER BY 1 ASC LIMIT 10000',
    values: ['2019-11-01T00:00:00Z', '2019-11-30T23:59:59Z'],
    cacheKeyQueries: {
      renewalThreshold: 21600,
      queries: [defaultCacheKeyQuery]
    },
    preAggregations: [partialMock<PreAggregationDescription>({
      preAggregationsSchema: 'stb_pre_aggregations',
      tableName: 'stb_pre_aggregations.orders_number_and_count20191101',
      loadSql: ['CREATE TABLE stb_pre_aggregations.orders_number_and_count20191101 AS SELECT\n      date_trunc(\'week\', ("orders".created_at::timestamptz AT TIME ZONE \'UTC\')) "orders__created_at_week", count("orders".id) "orders__count", sum("orders".number) "orders__number"\n    FROM\n      public.orders AS "orders"\n  WHERE ("orders".created_at >= $1::timestamptz AND "orders".created_at <= $2::timestamptz) GROUP BY 1', ['2019-11-01T00:00:00Z', '2019-11-30T23:59:59Z']],
      invalidateKeyQueries: [defaultCacheKeyQuery],
    })],
    requestId: 'basic',
    ...overrides,
  });

  const basicQuery = createBasicQuery();
  const basicQueryExternal = createBasicQuery({ preAggregations: [{ ...basicQuery.preAggregations[0], external: true }] });
  const basicQueryWithRenew = createBasicQuery({ cacheMode: 'must-revalidate' });
  const basicQueryExternalWithRenew = createBasicQuery({ preAggregations: [{ ...basicQuery.preAggregations[0], external: true }], cacheMode: 'must-revalidate' });

  beforeEach(() => {
    mockDriver = new MockDriver();
    mockExternalDriver = new MockDriver();
    mockDriverFactory = async () => asDriver(mockDriver!);
    mockDriverReadOnlyFactory = async () => {
      const driver = mockDriver!;
      jest.spyOn(driver, 'readOnly').mockImplementation(() => true);
      return asDriver(driver);
    };
    mockExternalDriverFactory = async () => {
      const driver = mockExternalDriver!;
      driver.createTable('stb_pre_aggregations.orders_number_and_count20191101_kjypcoio_5yftl5il_1593709044209', null);
      return asDriver(driver);
    };

    queryCache = new QueryCache(
      'TEST',
      mockDriverFactory,
      // eslint-disable-next-line @typescript-eslint/no-empty-function
      () => {},
      {
        cacheAndQueueDriver: 'memory',
        queueOptions: async () => ({
          executionTimeout: 1,
          concurrency: 2,
        }),
        // Only reached by a query carrying `external: true`.
        externalDriverFactory: mockExternalDriverFactory,
      },
    );

    // Reset the shared in-memory cache store between tests
    (queryCache.getCacheDriver() as LocalCacheDriver).reset();
  });

  const createPreAggregations = (options: PreAggregationsOptions = {}) => new PreAggregations(
    'TEST',
    mockDriverFactory,
    // eslint-disable-next-line @typescript-eslint/no-empty-function
    () => {},
    queryCache!,
    {
      queueOptions: async () => ({
        executionTimeout: 1,
        concurrency: 2,
      }),
      ...options,
    },
  );

  describe('touch/used cache key cleanup', () => {
    let preAggregations: PreAggregations;

    beforeEach(() => {
      preAggregations = new PreAggregations(
        'TEST',
        mockDriverFactory,
        // eslint-disable-next-line @typescript-eslint/no-empty-function
        () => {},
        queryCache!,
        {
          queueOptions: async () => ({
            executionTimeout: 1,
            concurrency: 2,
          }),
        },
      );
    });

    test('removeTableUsed / removeTableTouched drop keys and evict the in-memory LRU', async () => {
      const table = 'stb_pre_aggregations.orders_abc_def_1';

      await preAggregations.addTableUsed(table);
      await preAggregations.updateLastTouch(table);

      expect(await preAggregations.tablesUsed()).toContain(table);
      expect(await preAggregations.tablesTouched()).toContain(table);

      await preAggregations.removeTableUsed(table);
      await preAggregations.removeTableTouched(table);

      expect(await preAggregations.tablesUsed()).not.toContain(table);
      expect(await preAggregations.tablesTouched()).not.toContain(table);

      // Re-adding must succeed. If the LRU guard weren't evicted, the has()
      // short-circuit in addTableUsed/updateLastTouch would suppress the write
      // and the keys would stay absent.
      await preAggregations.addTableUsed(table);
      await preAggregations.updateLastTouch(table);

      expect(await preAggregations.tablesUsed()).toContain(table);
      expect(await preAggregations.tablesTouched()).toContain(table);
    });

    test('failed pre-aggregation build drops its table and its touch and used keys', async () => {
      const preAggregation: Partial<PreAggregationDescription> = {
        preAggregationsSchema: 'stb_pre_aggregations',
        tableName: 'stb_pre_aggregations.orders_number_and_count',
        dataSource: 'default',
        external: false,
        loadSql: ['CREATE TABLE stb_pre_aggregations.orders_number_and_count AS SELECT 1', []],
        invalidateKeyQueries: [],
      };

      const newVersionEntry = {
        table_name: 'stb_pre_aggregations.orders_number_and_count',
        structure_version: 'aaaa1111',
        content_version: 'bbbb2222',
        last_updated_at: 1600000000000,
        naming_version: 2,
      };

      const targetTableName = PreAggregations.targetTableName(newVersionEntry);

      // Simulate a build that fails inside the datasource after creating the table.
      jest.spyOn(mockDriver!, 'loadPreAggregationIntoTable')
        .mockImplementation(async (table: string) => {
          mockDriver!.tables.push(table);
          throw new Error('build boom');
        });

      const loadCache = new PreAggregationLoadCache(
        mockDriverFactory,
        queryCache!,
        preAggregations,
        { dataSource: 'default' },
      );

      const loader = new PreAggregationLoader(
        mockDriverFactory,
        // eslint-disable-next-line @typescript-eslint/no-empty-function
        () => {},
        queryCache!,
        preAggregations,
        preAggregation as PreAggregationDescription,
        [],
        loadCache,
        { requestId: 'failed-build' },
      );

      await expect(loader.refresh(newVersionEntry, [], asDriver<RefreshClient>(mockDriver!)))
        .rejects.toThrow('build boom');

      // The failed attempt must leave no touch/used markers behind, otherwise
      // repeated failures accumulate keys in cache until TTL (CORE-646).
      expect(await preAggregations.tablesTouched()).not.toContain(targetTableName);
      expect(await preAggregations.tablesUsed()).not.toContain(targetTableName);
      // The partially built table must not be left to be served.
      expect(mockDriver!.tables).not.toContain(targetTableName);
    });
  });

  describe('cubeStorePreAggregationsSchema', () => {
    class MockSourceDriver extends MockDriver {
      public capabilities() {
        return {};
      }
    }

    class MockCubeStoreDriver extends MockDriver {
      public capabilities() {
        return {};
      }

      public async uploadTableWithIndexes(table: string, columns: TableStructure) {
        this.createTable(table, columns);
      }
    }

    test('builds the temp table in the source schema and the table in the Cube Store one', async () => {
      const source = new MockSourceDriver();
      const cubeStore = new MockCubeStoreDriver();
      const sourceFactory = async () => asDriver(source);
      const preAggregations = new PreAggregations(
        'TEST',
        sourceFactory,
        // eslint-disable-next-line @typescript-eslint/no-empty-function
        () => {},
        queryCache!,
        {
          queueOptions: async () => ({
            executionTimeout: 1,
            concurrency: 2,
          }),
          externalDriverFactory: async () => asDriver(cubeStore),
        },
      );

      // A table of a pre-aggregation kept in the data source, in the same schema
      source.tables.push('src_pre_aggs.orders_in_source_aaaa1111_bbbb2222_1600000000000');
      await preAggregations.addTableUsed('src_pre_aggs.orders_in_source_aaaa1111_bbbb2222_1600000000000');

      const preAggregation: Partial<PreAggregationDescription> = {
        preAggregationsSchema: 'cs_pre_aggs',
        sourcePreAggregationsSchema: 'src_pre_aggs',
        cubeStorePreAggregationsSchema: 'cs_pre_aggs',
        tableName: 'cs_pre_aggs.orders_external',
        dataSource: 'default',
        external: true,
        loadSql: ['CREATE TABLE cs_pre_aggs.orders_external AS SELECT 1', []],
        sql: ['SELECT 1', []],
        invalidateKeyQueries: [],
      };
      const newVersionEntry = {
        table_name: 'cs_pre_aggs.orders_external',
        structure_version: 'aaaa1111',
        content_version: 'bbbb2222',
        last_updated_at: 1600000000000,
        naming_version: 2,
      };
      const targetTableName = PreAggregations.targetTableName(newVersionEntry);
      const sourceTableName = targetTableName.replace('cs_pre_aggs.', 'src_pre_aggs.');

      const loader = new PreAggregationLoader(
        sourceFactory,
        // eslint-disable-next-line @typescript-eslint/no-empty-function
        () => {},
        queryCache!,
        preAggregations,
        preAggregation as PreAggregationDescription,
        [],
        new PreAggregationLoadCache(sourceFactory, queryCache!, preAggregations, { dataSource: 'default' }),
        { requestId: 'cube-store-schema' },
      );

      await loader.refresh(newVersionEntry, [], asDriver<RefreshClient>(source));

      expect(source.schema).toEqual('src_pre_aggs');
      expect(source.executedQueries).toContain(`CREATE TABLE ${sourceTableName} AS SELECT 1`);
      expect(source.executedQueries).toContain(`SELECT * FROM ${sourceTableName}`);
      expect(cubeStore.tables).toEqual([targetTableName]);
      // The temp table is dropped, the other pre-aggregation's stays
      expect(source.tables).toEqual(['src_pre_aggs.orders_in_source_aaaa1111_bbbb2222_1600000000000']);
    });
  });

  describe('read-only build from another pre-aggregation', () => {
    class MockReadOnlySourceDriver extends MockDriver {
      public readonly downloadedQueries: string[] = [];

      public capabilities() {
        return {};
      }

      public readOnly() {
        return true;
      }

      public async downloadQueryResults(query: string) {
        this.downloadedQueries.push(query);
        return { rows: [] as unknown[], types: [] as TableStructure };
      }
    }

    class MockCubeStoreDriver extends MockDriver {
      public capabilities() {
        return { streamImport: true };
      }

      public async uploadTableWithIndexes(table: string, columns: TableStructure) {
        this.createTable(table, columns);
      }
    }

    test('reads the original_sql pre-aggregation by its versioned table name', async () => {
      const source = new MockReadOnlySourceDriver();
      const cubeStore = new MockCubeStoreDriver();
      const sourceFactory = async () => asDriver(source);
      const preAggregations = new PreAggregations(
        'TEST',
        sourceFactory,
        // eslint-disable-next-line @typescript-eslint/no-empty-function
        () => {},
        queryCache!,
        {
          queueOptions: async () => ({
            executionTimeout: 1,
            concurrency: 2,
          }),
          externalDriverFactory: async () => asDriver(cubeStore),
        },
      );

      const preAggregation: Partial<PreAggregationDescription> = {
        preAggregationsSchema: 'stb_pre_aggregations',
        tableName: 'stb_pre_aggregations.orders_main',
        dataSource: 'default',
        external: true,
        loadSql: ['CREATE TABLE stb_pre_aggregations.orders_main AS SELECT status FROM stb_pre_aggregations.orders_base GROUP BY 1', []],
        sql: ['SELECT status FROM stb_pre_aggregations.orders_base GROUP BY 1', []],
        invalidateKeyQueries: [],
      };
      const newVersionEntry = {
        table_name: 'stb_pre_aggregations.orders_main',
        structure_version: 'aaaa1111',
        content_version: 'bbbb2222',
        last_updated_at: 1600000000000,
        naming_version: 2,
      };
      // The original_sql pre-aggregation this one is built from, as loaded before it
      const builtFrom = [
        ['stb_pre_aggregations.orders_base', { targetTableName: 'stb_pre_aggregations.orders_base_cccc3333_dddd4444_1600000000000' }],
      ] as PreAggregationTableToTempTable[];

      const loader = new PreAggregationLoader(
        sourceFactory,
        // eslint-disable-next-line @typescript-eslint/no-empty-function
        () => {},
        queryCache!,
        preAggregations,
        preAggregation as PreAggregationDescription,
        builtFrom,
        new PreAggregationLoadCache(sourceFactory, queryCache!, preAggregations, { dataSource: 'default' }),
        { requestId: 'read-only-original-sql' },
      );

      await loader.refresh(newVersionEntry, [], asDriver<RefreshClient>(source));

      expect(source.downloadedQueries).toEqual([
        'SELECT status FROM stb_pre_aggregations.orders_base_cccc3333_dddd4444_1600000000000 GROUP BY 1',
      ]);
      // Read-only: nothing is created in the data source
      expect(source.tables).toEqual([]);
      expect(cubeStore.tables).toEqual([PreAggregations.targetTableName(newVersionEntry)]);
    });
  });

  describe('a rollup built from a partitioned original_sql pre-aggregation', () => {
    const SOURCE = 'stb_pre_aggregations.payments_main';
    const ROLLUP = 'stb_pre_aggregations.payments_rollup';
    const midApril: QueryDateRange = ['2024-04-15T00:00:00.000', '2024-04-20T23:59:59.999'];
    const may: QueryDateRange = ['2024-05-06T00:00:00.000', '2024-05-08T23:59:59.999'];
    const aprilWeeks = ['20240401', '20240408', '20240415', '20240422', '20240429'];

    const description = (tableName: string, buildRange: QueryDateRange, overrides: Partial<PreAggregationDescription>) => (
      partialMock<PreAggregationDescription>({
        ...mockPreAggregation(),
        preAggregationsSchema: 'stb_pre_aggregations',
        tableName,
        invalidateKeyQueries: [],
        preAggregationStartEndQueries: [[`BUILD RANGE ${buildRange[0]}`, []], [`BUILD RANGE ${buildRange[1]}`, []]],
        matchedTimeDimensionDateRange: midApril,
        ...overrides,
      })
    );
    const originalSql = (overrides: Partial<PreAggregationDescription> = {}) => description(
      SOURCE, ['2024-01-01T00:00:00.000', '2024-05-31T00:00:00.000'], {
        type: 'originalSql',
        partitionGranularity: 'week',
        loadSql: [`CREATE TABLE ${SOURCE} AS SELECT * FROM payments WHERE paid_at >= ? AND paid_at <= ?`, [FROM_PARTITION_RANGE, TO_PARTITION_RANGE]],
        ...overrides,
      }
    );
    const rollup = (overrides: Partial<PreAggregationDescription> = {}) => description(
      ROLLUP, ['2024-01-01T00:00:00.000', '2024-04-30T00:00:00.000'], {
        type: 'rollup',
        partitionGranularity: 'month',
        loadSql: [`CREATE TABLE ${ROLLUP} AS SELECT sum(amount) FROM ${SOURCE} AS payments WHERE paid_at >= ? AND paid_at <= ?`, [FROM_PARTITION_RANGE, TO_PARTITION_RANGE]],
        ...overrides,
      }
    );

    // The partitions of the original_sql pre-aggregation in the SQL that builds the rollup, or that got built
    const partitionsIn = (sql: string) => [...sql.matchAll(/payments_main(\d{8})_/g)].map(([, date]) => date);
    const load = async (preAggregations: PreAggregationDescription[], queryBody: QueryBody = {}) => {
      await createPreAggregations().loadAllPreAggregationsIfNeeded({
        query: `SELECT * FROM ${ROLLUP}`, preAggregations, requestId: 'original-sql', ...queryBody
      });
      const builds = mockDriver!.executedQueries.filter(q => q.startsWith('CREATE TABLE'));
      return {
        built: partitionsIn(builds.filter(q => q.includes('FROM payments')).join('\n')).sort(),
        read: builds.filter(q => q.includes('sum(amount)')).map(partitionsIn),
      };
    };

    beforeEach(() => {
      const driver = mockDriver!;
      const query = driver.query.bind(driver);
      jest.spyOn(driver, 'query').mockImplementation(sql => (
        sql.startsWith('BUILD RANGE') ? Promise.resolve([{ value: sql.slice('BUILD RANGE '.length) }] as any) : query(sql)
      ));
    });

    test('reads every partition within its own one', async () => {
      expect(await load([originalSql(), rollup()])).toEqual({ built: aprilWeeks, read: [aprilWeeks] });
    });

    test('reads every partition whatever dates the query reads the rollup for', async () => {
      const usageMapping = { '': { dateRange: midApril } };
      expect(await load([originalSql({ usageMapping }), rollup({ usageMapping })])).toEqual({ built: aprilWeeks, read: [aprilWeeks] });
    });

    test('reads the partitions of its last one for a query after its build range', async () => {
      const matchedTimeDimensionDateRange = may;
      expect(await load([originalSql({ matchedTimeDimensionDateRange }), rollup({ matchedTimeDimensionDateRange })]))
        .toEqual({ built: aprilWeeks, read: [aprilWeeks] });
    });

    test('loads the dates of a query that reads the original_sql pre-aggregation too', async () => {
      const matchedTimeDimensionDateRange = may;
      const { built } = await load(
        [originalSql({ matchedTimeDimensionDateRange }), rollup({ matchedTimeDimensionDateRange })],
        { query: `SELECT * FROM ${ROLLUP} CROSS JOIN ${SOURCE}` },
      );
      expect(built).toEqual([...aprilWeeks, '20240506']);
    });

    test('reads every partition when it has none itself', async () => {
      const { read: [read] } = await load([
        originalSql(),
        rollup({ partitionGranularity: undefined, matchedTimeDimensionDateRange: undefined }),
      ]);
      expect([read[0], read[read.length - 1], read.length]).toEqual(['20240101', '20240527', 22]);
    });

    test('reads only the partition of the query when the partitions line up', async () => {
      expect(await load([originalSql({ partitionGranularity: 'month' }), rollup()])).toEqual({ built: ['20240401'], read: [['20240401']] });
    });

    test('loads no other partitions for a query that falls back to the data source', async () => {
      const matchedTimeDimensionDateRange = may;
      expect(await load(
        [originalSql({ matchedTimeDimensionDateRange }), rollup({ matchedTimeDimensionDateRange, fallbackToSourceOutsideBuildRange: true })],
        { sourceFallbackQuery: { sql: ['SELECT 1', []] } },
      )).toEqual({ built: ['20240506'], read: [] });
    });

    test('looks up no other partitions on an instance that builds none', async () => {
      const loaded: QueryDateRange[] = [];
      const loadPartitions = jest.spyOn(PreAggregationPartitionRangeLoader.prototype, 'loadPreAggregations').mockImplementation(function loadPreAggregations(this: { preAggregation: PreAggregationDescription }) {
        loaded.push(this.preAggregation.matchedTimeDimensionDateRange);
        return Promise.resolve({ targetTableName: 'loaded', refreshKeyValues: [], lastUpdatedAt: 1, buildRangeEnd: '' });
      });
      try {
        await createPreAggregations({ externalRefresh: true }).loadAllPreAggregationsIfNeeded({ preAggregations: [originalSql(), rollup()], requestId: 'external' });
        expect(loaded).toEqual([midApril, midApril]);
      } finally {
        loadPartitions.mockRestore();
      }
    });

    test('leaves the dates of a query without the rollup as they are', async () => {
      expect(await load([originalSql()], { query: `SELECT * FROM ${SOURCE}` })).toEqual({ built: ['20240415'], read: [] });
    });
  });

  describe('isPartitionExist', () => {
    test('initializes a missing data source queue before checking the job result', async () => {
      const preAggregations = new PreAggregations(
        'TEST',
        mockDriverFactory,
        // eslint-disable-next-line @typescript-eslint/no-empty-function
        () => {},
        queryCache!,
        {
          cacheAndQueueDriver: 'memory',
          queueOptions: async () => ({
            executionTimeout: 1,
            concurrency: 2,
          }),
        },
      );
      mockDriver!.tables.push('stb_pre_aggregations.orders_main');

      await expect(
        preAggregations.isPartitionExist(
          'request-id',
          false,
          'named_data_source',
          'stb_pre_aggregations',
          'stb_pre_aggregations.orders_main',
          ['job-key'],
          'job-token',
        )
      ).resolves.toEqual([true, 'done']);
    });
  });

  describe('refresh key memoization', () => {
    let preAggregations: PreAggregations;

    const preAggregation: Partial<PreAggregationDescription> = {
      preAggregationsSchema: 'stb_pre_aggregations',
      tableName: 'stb_pre_aggregations.orders_memo',
      dataSource: 'default',
      external: false,
      loadSql: ['CREATE TABLE stb_pre_aggregations.orders_memo AS SELECT 1', []],
      invalidateKeyQueries: [defaultCacheKeyQuery],
    };

    const createLoadCache = (dataSource: string = 'default') => new PreAggregationLoadCache(
      mockDriverFactory,
      queryCache!,
      preAggregations,
      { dataSource },
    );

    const createPreAggLoader = (
      loadCache: PreAggregationLoadCache,
      options: Pick<PreAggregationLoaderOptions, 'waitForRenew' | 'externalRefresh'> = {},
      preAggOverrides: Partial<PreAggregationDescription> = {},
    ) => new PreAggregationLoader(
      mockDriverFactory,
      // eslint-disable-next-line @typescript-eslint/no-empty-function
      () => {},
      queryCache!,
      preAggregations,
      { ...preAggregation, ...preAggOverrides } as PreAggregationDescription,
      [],
      loadCache,
      { requestId: 'refresh-key-memo', ...options },
    );

    beforeEach(() => {
      preAggregations = createPreAggregations();
    });

    test('refresh key identity covers sql, params and engine, but not policy', async () => {
      const loadCache = createLoadCache();
      const [sql] = defaultCacheKeyQuery;

      expect(loadCache.hasKeyQueryResult(defaultCacheKeyQuery)).toBe(false);
      await loadCache.keyQueryResult(defaultCacheKeyQuery, false, 10);

      expect(loadCache.hasKeyQueryResult(defaultCacheKeyQuery)).toBe(true);
      // Missing options element, and differing policy with `external` left absent — see
      // QueryCache.refreshKeyIdentity for why neither may move the key.
      expect(loadCache.hasKeyQueryResult(defaultCacheKeyQuery.slice(0, 2) as QueryWithParams)).toBe(true);
      expect(loadCache.hasKeyQueryResult([sql, [], { renewalThreshold: 1 }])).toBe(true);
      // The engine does change identity — same SQL run against Cube Store is a different query.
      expect(loadCache.hasKeyQueryResult([sql, [], { external: true }])).toBe(false);
      expect(loadCache.hasKeyQueryResult(['SELECT NOW() as unrelated', [], {}])).toBe(false);
    });

    test('a refresh key resolved against each engine gets its own cache entry', async () => {
      const [sql] = defaultCacheKeyQuery;
      const loadCache = createLoadCache();

      await loadCache.keyQueryResult([sql, [], { external: false }], false, 10);
      await loadCache.keyQueryResult([sql, [], { external: true }], false, 10);

      // Same SQL, different engine: conflating them would serve one engine's result for the other.
      expect(mockDriver!.executedQueries.filter(q => q === sql).length).toEqual(1);
      expect(mockExternalDriver!.executedQueries.filter(q => q === sql).length).toEqual(1);
    });

    test('a refresh key resolved against each data source gets its own cache entry', async () => {
      const [sql] = defaultCacheKeyQuery;

      await createLoadCache('default').keyQueryResult(defaultCacheKeyQuery, false, 10);
      await createLoadCache('staging').keyQueryResult(defaultCacheKeyQuery, false, 10);

      // The cache prefix only separates tenants, so without the data source in the key the second
      // load cache would serve the first one's row for a different database.
      expect(mockDriver!.executedQueries.filter(q => q === sql).length).toEqual(2);
    });

    test('an absent data source hashes as default', () => {
      // `loadRefreshKeysFromQuery` forwards `query.dataSource` untouched, so an absent one reaches
      // the same driver as `default` and must share its entry.
      expect(queryCache!.refreshKeyCacheKey(defaultCacheKeyQuery, undefined))
        .toEqual(queryCache!.refreshKeyCacheKey(defaultCacheKeyQuery, 'default'));
    });

    test('both refresh key paths store the same renewal key', async () => {
      const cacheKey = queryCache!.refreshKeyCacheKey(defaultCacheKeyQuery, 'default');
      const storedRenewalKey = async () => (await queryCache!.getCacheDriver().get(cacheKey)).renewalKey;

      await queryCache!.loadRefreshKey(defaultCacheKeyQuery, 3600, { dataSource: 'default', requestId: 'loadRefreshKey' });
      const throughLoadRefreshKey = await storedRenewalKey();

      // Each path has to write the entry itself, otherwise the second one just reads what the
      // first stored and any disagreement stays invisible.
      (queryCache!.getCacheDriver() as LocalCacheDriver).reset();
      await createLoadCache().keyQueryResult(defaultCacheKeyQuery, false, 10);
      const throughKeyQueryResult = await storedRenewalKey();

      // The same SQL can arrive as a cube cacheKeyQuery and as a pre-aggregation
      // invalidateKeyQuery, sharing this entry — disagreeing renewal keys would make each path look
      // stale to the other and re-fetch on every touch.
      expect(throughLoadRefreshKey).toEqual(throughKeyQueryResult);
    });

    test('warm invalidation keys are confirmed synchronously', async () => {
      const loadCache = createLoadCache();
      await loadCache.keyQueryResult(defaultCacheKeyQuery, false, 10);

      const result = await createPreAggLoader(loadCache, { waitForRenew: false }).loadPreAggregation(true);

      // A populated refreshKeyValues is the marker of the inline path; the deferred one reports [].
      expect(result!.refreshKeyValues.length).toEqual(1);
    });

    test('warm invalidation keys do not let externalRefresh build a pre-aggregation', async () => {
      const loadCache = createLoadCache();
      await loadCache.keyQueryResult(defaultCacheKeyQuery, false, 10);

      await expect(createPreAggLoader(loadCache, { externalRefresh: true }).loadPreAggregation(true))
        .rejects.toThrowError(/No pre-aggregation partitions were built yet/);
      expect(mockDriver!.tables).toEqual([]);
    });

    test('a pre-aggregation with no invalidation keys does not let externalRefresh build either', async () => {
      const noKeys: Partial<PreAggregationDescription> = { invalidateKeyQueries: [] };

      // The one combination whose behaviour the guard changes: an empty key list used to leave
      // `notLoadedKey` undefined, which sent even an externalRefresh instance onto the building path.
      await expect(createPreAggLoader(createLoadCache(), { externalRefresh: true }, noKeys).loadPreAggregation(true))
        .rejects.toThrowError(/No pre-aggregation partitions were built yet/);
      await expect(createPreAggLoader(createLoadCache(), { externalRefresh: true }, noKeys).loadPreAggregation(false))
        .resolves.toBeNull();

      expect(mockDriver!.tables).toEqual([]);
    });
  });

  describe('local refresh key', () => {
    const REFRESH_KEY_SQL = 'SELECT FLOOR((UNIX_TIMESTAMP()) / 600) as refresh_key';
    const descriptor = { interval: 600, utcOffset: 0, dayOffset: 0, cron: false };

    const newQueryCache = (additional: Partial<QueryCacheOptions> = {}) => new QueryCache(
      'TEST',
      mockDriverFactory,
      // eslint-disable-next-line @typescript-eslint/no-empty-function
      () => {},
      {
        cacheAndQueueDriver: 'memory',
        queueOptions: async () => ({ executionTimeout: 1, concurrency: 2 }),
        ...additional,
      },
    );

    const newLoadCache = (additional: Partial<QueryCacheOptions> = {}) => {
      const cache = newQueryCache(additional);
      (cache.getCacheDriver() as LocalCacheDriver).reset();

      const preAggregations = new PreAggregations(
        'TEST',
        mockDriverFactory,
        // eslint-disable-next-line @typescript-eslint/no-empty-function
        () => {},
        cache,
        { queueOptions: async () => ({ executionTimeout: 1, concurrency: 2 }) },
      );

      return new PreAggregationLoadCache(
        mockDriverFactory,
        cache,
        preAggregations,
        { dataSource: 'default' },
      );
    };

    test('keyQueryResult evaluates locally without querying the datasource', async () => {
      const loadCache = newLoadCache({ localRefreshKey: true });

      const result = await loadCache.keyQueryResult(
        [REFRESH_KEY_SQL, [], { external: true, renewalThreshold: 60, localRefreshKey: descriptor }],
        false,
        10,
      );

      expect(result).toEqual([{ refresh_key: String(Math.floor(Date.now() / 1000 / descriptor.interval)) }]);
      expect(mockDriver!.executedQueries).toEqual([]);
    });

    test('keyQueryResult evaluates locally under a refreshKeyRenewalThreshold', async () => {
      const day = 24 * 60 * 60;
      const loadCache = newLoadCache({ localRefreshKey: true, refreshKeyRenewalThreshold: day });
      const now = 86_400_000 + 600_000;

      const nowSpy = jest.spyOn(Date, 'now').mockReturnValue(now);
      try {
        const result = await loadCache.keyQueryResult(
          [REFRESH_KEY_SQL, [], { external: true, renewalThreshold: 60, localRefreshKey: descriptor }],
          false,
          10,
        );

        expect(result).toEqual(evaluateLocalRefreshKey(descriptor, now));
        expect(mockDriver!.executedQueries).toEqual([]);
      } finally {
        nowSpy.mockRestore();
      }
    });

    test('keyQueryResult still queries when the flag is off', async () => {
      const loadCache = newLoadCache({ localRefreshKey: false });

      await loadCache.keyQueryResult(
        [REFRESH_KEY_SQL, [], { external: false, renewalThreshold: 60, localRefreshKey: descriptor }],
        false,
        10,
      );

      expect(mockDriver!.executedQueries).toEqual([REFRESH_KEY_SQL]);
    });

    test('keyQueryResult still queries an incremental key that carries no descriptor', async () => {
      const loadCache = newLoadCache({ localRefreshKey: true });
      const incrementalSql = 'SELECT CASE WHEN NOW() < $1 THEN FLOOR((UNIX_TIMESTAMP()) / 3600) END as refresh_key';

      await loadCache.keyQueryResult(
        [incrementalSql, [], {
          external: false,
          renewalThreshold: 300,
          incremental: true,
          renewalThresholdOutsideUpdateWindow: 86400,
        }],
        false,
        10,
      );

      expect(mockDriver!.executedQueries).toEqual([incrementalSql]);
    });

    // A single load reads the invalidation keys several times (contentVersion, the returned
    // refreshKeyValues, the refresh queue key). If the clock were re-read, a load crossing an
    // interval boundary would look a table up under one content version and enqueue it under
    // another.
    test('keyQueryResult is stable across an interval boundary within one load cache', async () => {
      const loadCache = newLoadCache({ localRefreshKey: true });
      const key: QueryWithParams =
        [REFRESH_KEY_SQL, [], { external: true, renewalThreshold: 60, localRefreshKey: descriptor }];

      const nowSpy = jest.spyOn(Date, 'now').mockReturnValue(600_000);

      try {
        const first = await loadCache.keyQueryResult(key, false, 10);
        expect(first).toEqual([{ refresh_key: '1' }]);

        nowSpy.mockReturnValue(1_200_000);
        const second = await loadCache.keyQueryResult(key, false, 10);

        expect(second).toEqual(first);
      } finally {
        nowSpy.mockRestore();
      }
    });
  });

  describe('loadAllPreAggregationsIfNeeded', () => {
    let preAggregations: PreAggregations | null = null;

    beforeEach(async () => {
      preAggregations = new PreAggregations(
        'TEST',
        mockDriverFactory,
        // eslint-disable-next-line @typescript-eslint/no-empty-function
        () => {},
        queryCache!,
        {
          queueOptions: async () => ({
            executionTimeout: 1,
            concurrency: 2,
          }),
        },
      );
    });

    test('synchronously create rollup from scratch', async () => {
      mockDriver!.now = 12345000;
      const { preAggregationsTablesToTempTables: result } = await preAggregations!.loadAllPreAggregationsIfNeeded(basicQueryWithRenew);
      expect(result[0][1].targetTableName).toMatch(/stb_pre_aggregations.orders_number_and_count20191101_kjypcoio_5yftl5il/);
      expect(result[0][1].lastUpdatedAt).toEqual(12345000);
    });

    // A jobed build gets back a flat list of entries and has to tell them apart.
    // https://github.com/cube-js/cube/issues/11615
    test('each entry carries the identity of the descriptor it was built from', async () => {
      const { preAggregationsTablesToTempTables: result } = await preAggregations!.loadAllPreAggregationsIfNeeded(
        createBasicQuery({
          cacheMode: 'must-revalidate',
          preAggregations: [{
            ...basicQuery.preAggregations[0],
            preAggregationId: 'Orders.numberAndCount',
            dataSource: 'orders_ds',
            timezone: 'America/Los_Angeles',
          }],
        })
      );

      expect(result[0][1]).toMatchObject({
        preAggregationId: 'Orders.numberAndCount',
        dataSource: 'orders_ds',
        timezone: 'America/Los_Angeles',
      });
    });

    test('an entry built without a named data source falls back to the default one', async () => {
      const { preAggregationsTablesToTempTables: result } = await preAggregations!.loadAllPreAggregationsIfNeeded(basicQueryWithRenew);

      expect(result[0][1].dataSource).toEqual('default');
    });
  });

  describe('loadAllPreAggregationsIfNeeded with external rollup and writable source', () => {
    let preAggregations: PreAggregations | null = null;

    beforeEach(async () => {
      preAggregations = new PreAggregations(
        'TEST',
        mockDriverFactory,
        // eslint-disable-next-line @typescript-eslint/no-empty-function
        () => {},
        queryCache!,
        {
          queueOptions: async () => ({
            executionTimeout: 1,
            concurrency: 2,
          }),
          externalDriverFactory: mockExternalDriverFactory,
        },
      );
    });

    test('refresh external preaggregation with a writable source (refreshImplTempTableExternalStrategy)', async () => {
      const { preAggregationsTablesToTempTables: result } = await preAggregations!.loadAllPreAggregationsIfNeeded(basicQueryExternal);
      expect(result[0][1].targetTableName).toMatch(/stb_pre_aggregations.orders_number_and_count20191101_kjypcoio_5yftl5il/);
      expect(result[0][1].lastUpdatedAt).toEqual(1593709044209);
    });
  });

  describe('loadAllPreAggregationsIfNeeded with external rollup and readonly source', () => {
    let preAggregations: PreAggregations | null = null;

    beforeEach(async () => {
      preAggregations = new PreAggregations(
        'TEST',
        mockDriverReadOnlyFactory,
        // eslint-disable-next-line @typescript-eslint/no-empty-function
        () => {},
        queryCache!,
        {
          queueOptions: async () => ({
            executionTimeout: 1,
            concurrency: 2,
          }),
          externalDriverFactory: mockExternalDriverFactory,
        },
      );
    });

    test('refresh external preaggregation with a writable source (refreshImplStreamExternalStrategy)', async () => {
      const { preAggregationsTablesToTempTables: result } = await preAggregations!.loadAllPreAggregationsIfNeeded(basicQueryExternal);
      expect(result[0][1].targetTableName).toMatch(/stb_pre_aggregations.orders_number_and_count20191101_kjypcoio_5yftl5il/);
      expect(result[0][1].lastUpdatedAt).toEqual(1593709044209);
    });
  });

  describe('loadAllPreAggregationsIfNeeded with externalRefresh true', () => {
    let preAggregations: PreAggregations | null = null;

    beforeEach(async () => {
      preAggregations = new PreAggregations(
        'TEST',
        mockDriverFactory,
        // eslint-disable-next-line @typescript-eslint/no-empty-function
        () => {},
        queryCache!,
        {
          queueOptions: async () => ({
            executionTimeout: 1,
            concurrency: 2,
          }),
          externalRefresh: true,
        },
      );
    });

    test('silently degrade waitForRenew when externalRefresh is true', async () => {
      await expect(preAggregations!.loadAllPreAggregationsIfNeeded(basicQueryWithRenew))
        .rejects.toThrowError(/No pre-aggregation partitions were built yet/);
    });

    test('fail if rollup doesn\'t already exist', async () => {
      await expect(preAggregations!.loadAllPreAggregationsIfNeeded(basicQuery))
        .rejects.toThrowError(/No pre-aggregation partitions were built yet/);
    });

    test('reads the watermark the refresh worker cached instead of running its query', async () => {
      const watermarkQuery: QueryWithParams = ['SELECT max(loaded_at) FROM loads', []];
      // The refresh worker runs the watermark query and caches its result
      const worker = new PreAggregations('TEST', mockDriverFactory!, () => undefined, queryCache!, {
        queueOptions: async () => ({ executionTimeout: 1, concurrency: 2 }),
      });
      const workerResult = await new PreAggregationLoadCache(mockDriverFactory!, queryCache!, worker, { dataSource: 'default' })
        .keyQueryResult(watermarkQuery, true, 0);
      expect(mockDriver!.executedQueries).toEqual([watermarkQuery[0]]);
      mockDriver!.executedQueries = [];

      const { values } = await preAggregations!.loadAllPreAggregationsIfNeeded({
        values: ['a', watermarkParam('orders.etl')],
        watermarks: { 'orders.etl': { query: watermarkQuery, version: 'v1' } },
        requestId: 'watermark',
      });

      expect(values).toEqual(['a', watermarkValueFromResult(workerResult)]);
      expect(mockDriver!.executedQueries).toEqual([]);
    });

    test('finds a cached build range that reads WATERMARKS only with the cached watermark', async () => {
      const watermarkQuery: QueryWithParams = ['SELECT max(loaded_at) FROM loads', []];
      const description = mockPreAggregation({
        preAggregationStartEndQueries: [
          ['SELECT MIN(ts) FROM orders FOR TIMESTAMP AS OF $1', [watermarkParam('orders.etl')], {}],
          ['SELECT MAX(ts) FROM orders FOR TIMESTAMP AS OF $1', [watermarkParam('orders.etl')], {}],
        ],
        watermarks: { 'orders.etl': { query: watermarkQuery, version: 'v1' } },
      }) as PreAggregationDescription;
      const checkCached = async () => (await preAggregations!.checkPartitionsBuildRangeCache({
        preAggregations: [description],
      }))[0].isCached;

      // No cached watermark: the range can't be known to be cached
      expect(await checkCached()).toBe(false);

      const worker = new PreAggregations('TEST', mockDriverFactory!, () => undefined, queryCache!, {
        queueOptions: async () => ({ executionTimeout: 1, concurrency: 2 }),
      });
      const workerLoadCache = new PreAggregationLoadCache(mockDriverFactory!, queryCache!, worker, { dataSource: 'default' });
      const watermarkValues = { 'orders.etl': watermarkValueFromResult(await workerLoadCache.keyQueryResult(watermarkQuery, true, 0)) };
      // The watermark alone isn't enough while the range queries aren't cached
      expect(await checkCached()).toBe(false);

      // The refresh worker caches the range queries with the watermark it ran with
      const loader = new TestPartitionRangeLoader(
        mockDriverFactory!,
        () => undefined,
        queryCache!,
        worker,
        description,
        [],
        workerLoadCache,
        { watermarkValues, maxPartitions: 100, maxSourceRowLimit: 100 },
      );
      await Promise.all(description.preAggregationStartEndQueries.map(q => loader.loadRangeQuery(q)));

      expect(await checkCached()).toBe(true);
    });

    test('finds a cached build range that reads no WATERMARKS without a cached watermark', async () => {
      const description = mockPreAggregation({
        // Only the SQL reads the watermark, as for a rollup over a cube whose `sql` reads it
        loadSql: ['CREATE TABLE stb_pre_aggregations.orders AS SELECT * FROM orders FOR TIMESTAMP AS OF $1', [watermarkParam('orders.etl')]],
        preAggregationStartEndQueries: [
          ['SELECT MIN(ts) FROM orders', [], {}],
          ['SELECT MAX(ts) FROM orders', [], {}],
        ],
        watermarks: { 'orders.etl': { query: ['SELECT max(loaded_at) FROM loads', []], version: 'v1' } },
      }) as PreAggregationDescription;
      const loader = new TestPartitionRangeLoader(
        mockDriverFactory!,
        () => undefined,
        queryCache!,
        preAggregations!,
        description,
        [],
        new PreAggregationLoadCache(mockDriverFactory!, queryCache!, preAggregations!, { dataSource: 'default' }),
        { maxPartitions: 100, maxSourceRowLimit: 100 },
      );
      await Promise.all(description.preAggregationStartEndQueries.map(q => loader.loadRangeQuery(q)));

      // The watermark was never cached, and the range doesn't need it
      expect((await preAggregations!.checkPartitionsBuildRangeCache({ preAggregations: [description] }))[0].isCached).toBe(true);
    });
  });

  describe('loadAllPreAggregationsIfNeeded with external rollup and externalRefresh true', () => {
    let preAggregations: PreAggregations | null = null;

    beforeEach(async () => {
      preAggregations = new PreAggregations(
        'TEST',
        () => { throw new Error('The source database factory should never be called when externalRefresh is true, as it will trigger testConnection'); },
        // eslint-disable-next-line @typescript-eslint/no-empty-function
        () => {},
        queryCache!,
        {
          queueOptions: async () => ({
            executionTimeout: 1,
            concurrency: 2,
          }),
          externalDriverFactory: mockExternalDriverFactory,
          externalRefresh: true,
        },
      );
    });

    test('silently degrade waitForRenew when externalRefresh is true', async () => {
      const { preAggregationsTablesToTempTables: result } = await preAggregations!.loadAllPreAggregationsIfNeeded(basicQueryExternalWithRenew);
      expect(result[0][1].targetTableName).toMatch(/stb_pre_aggregations.orders_number_and_count20191101_kjypcoio_5yftl5il/);
      expect(result[0][1].lastUpdatedAt).toEqual(1593709044209);
    });

    test('load external preaggregation without communicating to the source database', async () => {
      const { preAggregationsTablesToTempTables: result } = await preAggregations!.loadAllPreAggregationsIfNeeded(basicQueryExternal);
      expect(result[0][1].targetTableName).toMatch(/stb_pre_aggregations.orders_number_and_count20191101_kjypcoio_5yftl5il/);
      expect(result[0][1].lastUpdatedAt).toEqual(1593709044209);
    });
  });

  describe('naming_version tests', () => {
    let preAggregations: PreAggregations | null = null;

    beforeEach(async () => {
      preAggregations = new PreAggregations(
        'TEST',
        mockDriverFactory,
        // eslint-disable-next-line @typescript-eslint/no-empty-function
        () => {},
        queryCache!,
        {
          queueOptions: async () => ({
            executionTimeout: 1,
            concurrency: 2,
          }),
          externalDriverFactory: async () => {
            const driver = mockExternalDriver!;
            driver.createTable('stb_pre_aggregations.orders_number_and_count20191101_kjypcoio_5yftl5il_1593709044209', null);
            driver.createTable('stb_pre_aggregations.orders_number_and_count20191101_kjypcoio_5yftl5il_1fm6652', null);
            return asDriver(driver);
          },
        },
      );
    });

    test('test for function targetTableName', () => {
      let result = PreAggregations.targetTableName({
        table_name: 'orders_number_and_count20191101',
        content_version: 'kjypcoio',
        structure_version: '5yftl5il',
        last_updated_at: 1600329890789,
      });
      expect(result).toEqual('orders_number_and_count20191101_kjypcoio_5yftl5il_1600329890789');

      result = PreAggregations.targetTableName({
        table_name: 'orders_number_and_count20191101',
        content_version: 'kjypcoio',
        structure_version: '5yftl5il',
        last_updated_at: 1600329890789,
        naming_version: 2
      });
      expect(result).toEqual('orders_number_and_count20191101_kjypcoio_5yftl5il_1fm6652');
    });

    test('naming_version and sort by last_updated_at', async () => {
      const { preAggregationsTablesToTempTables: result } = await preAggregations!.loadAllPreAggregationsIfNeeded(basicQueryExternal);
      expect(result[0][1].targetTableName).toMatch(/stb_pre_aggregations.orders_number_and_count20191101_kjypcoio_5yftl5il_1fm6652/);
      expect(result[0][1].lastUpdatedAt).toEqual(1600329890000);
    });
  });

  describe('naming_version sort tests', () => {
    let preAggregations: PreAggregations | null = null;

    beforeEach(async () => {
      preAggregations = new PreAggregations(
        'TEST',
        mockDriverFactory,
        // eslint-disable-next-line @typescript-eslint/no-empty-function
        () => {},
        queryCache!,
        {
          queueOptions: async () => ({
            executionTimeout: 1,
            concurrency: 2,
          }),
          externalDriverFactory: async () => {
            const driver = mockExternalDriver!;
            driver.createTable('stb_pre_aggregations.orders_number_and_count20191101_kjypcoio_5yftl5il_1893709044209', null);
            driver.createTable('stb_pre_aggregations.orders_number_and_count20191101_kjypcoio_5yftl5il_1fm6652', null);
            return asDriver(driver);
          },
        },
      );
    });

    test('naming_version and sort by last_updated_at', async () => {
      const { preAggregationsTablesToTempTables: result } = await preAggregations!.loadAllPreAggregationsIfNeeded(basicQueryExternal);
      expect(result[0][1].targetTableName).toMatch(/stb_pre_aggregations.orders_number_and_count20191101_kjypcoio_5yftl5il_1893709044209/);
      expect(result[0][1].lastUpdatedAt).toEqual(1893709044209);
    });
  });

  describe('intersectDateRanges', () => {
    test('6 timestamps - valid intersection', () => {
      expect(PreAggregationPartitionRangeLoader.intersectDateRanges(
        ['2024-01-05T00:00:00.000000', '2024-01-05T23:59:59.999999'],
        ['2024-01-01T00:00:00.000000', '2024-01-31T23:59:59.999999'],
      )).toEqual(
        ['2024-01-05T00:00:00.000000', '2024-01-05T23:59:59.999999']
      );

      expect(PreAggregationPartitionRangeLoader.intersectDateRanges(
        ['2024-01-20T00:00:00.000000', '2024-02-05T23:59:59.999999'],
        ['2024-01-01T00:00:00.000000', '2024-01-31T23:59:59.999999'],
      )).toEqual(
        ['2024-01-20T00:00:00.000000', '2024-01-31T23:59:59.999999']
      );
    });

    test('3 timestamps - valid intersection', () => {
      expect(PreAggregationPartitionRangeLoader.intersectDateRanges(
        ['2024-01-05T00:00:00.000', '2024-01-05T23:59:59.999'],
        ['2024-01-01T00:00:00.000', '2024-01-31T23:59:59.999'],
      )).toEqual(
        ['2024-01-05T00:00:00.000', '2024-01-05T23:59:59.999']
      );
    });

    test('returns null if ranges do not overlap', () => {
      expect(
        PreAggregationPartitionRangeLoader.intersectDateRanges(
          ['2024-01-01T00:00:00.000', '2024-01-31T23:59:59.999'],
          ['2024-02-01T00:00:00.000', '2024-02-28T23:59:59.999']
        )
      ).toBeNull();
    });

    test('returns rangeA if rangeB is null', () => {
      expect(
        PreAggregationPartitionRangeLoader.intersectDateRanges(
          ['2024-01-01T00:00:00.000', '2024-01-31T23:59:59.999'],
          null
        )
      ).toEqual(['2024-01-01T00:00:00.000', '2024-01-31T23:59:59.999']);
    });

    test('returns rangeB if rangeA is null', () => {
      expect(
        PreAggregationPartitionRangeLoader.intersectDateRanges(
          null,
          ['2024-01-01T00:00:00.000', '2024-01-31T23:59:59.999']
        )
      ).toEqual(['2024-01-01T00:00:00.000', '2024-01-31T23:59:59.999']);
    });

    test('throws error if range is not a tuple of two strings', () => {
      expect(() => PreAggregationPartitionRangeLoader.intersectDateRanges(
        // @ts-expect-error
        ['2024-01-01T00:00:00.000'],
        ['2024-01-01T00:00:00.000', '2024-01-31T23:59:59.999']
      )).toThrow('Date range expected to be an array with 2 elements');

      expect(() => PreAggregationPartitionRangeLoader.intersectDateRanges(
        // @ts-expect-error
        ['2024-01-01T00:00:00.000', '2024-01-31T23:59:59.999', '2024-01-01T00:00:00.000'],
        ['2024-01-01T00:00:00.000', '2024-01-31T23:59:59.999']
      ))
        .toThrow('Date range expected to be an array with 2 elements');

      expect(() => PreAggregationPartitionRangeLoader.intersectDateRanges(
        ['2024-01-01T00:00:00', '2024-01-31T23:59:59.999'], // incorrect format
        ['2024-01-01T00:00:00.000', '2024-01-31T23:59:59.999']
      )).toThrow('Date range expected to be in YYYY-MM-DDTHH:mm:ss.SSS format');
    });
  });

  // @link https://github.com/cube-js/cube/issues/11682
  describe('lambda source query loading', () => {
    const buildRangeEnd = '2024-01-02T23:59:59.999';

    // The PreAggregationLoader.prototype spy below would otherwise leak into later tests.
    afterEach(() => {
      jest.restoreAllMocks();
    });

    const createLambdaLoader = (
      sourceDateRange?: [string, string],
      usageMapping?: PreAggregationDescription['usageMapping'],
      preAggregationsTablesToTempTables: [string, Partial<LoadPreAggregationResult>][] = [],
    ) => {
      const loader = new TestPartitionRangeLoader(
        unusedDriverFactory,
        // eslint-disable-next-line @typescript-eslint/no-empty-function
        () => {}, // logger
        partialMock<QueryCache>({ options: {} as QueryCacheOptions }),
        partialMock<PreAggregations>({}),
        mockPreAggregation({
          preAggregationId: 'Orders.d',
          rollupLambdaId: 'Orders.d_lambda',
          lastRollupLambda: true,
          unionWithSourceData: true,
          matchedTimeDimensionDateRange: sourceDateRange,
          usageMapping,
        }) as PreAggregationDescription,
        preAggregationsTablesToTempTables as PreAggregationTableToTempTable[],
        partialMock<PreAggregationLoadCache>({ getTableColumnTypes: jest.fn().mockResolvedValue([{ name: 'ts', type: 'timestamp' }]) }),
        partialMock<RangeLoaderOptions>({
          lambdaQuery: {
            sqlAndParams: ['SELECT * FROM public.orders WHERE ts > ?', [FROM_PARTITION_RANGE]],
            cacheKeyQueries: [],
            sourceDateRange,
          },
        }),
      );

      jest.spyOn(loader, 'partitionRanges').mockResolvedValue({
        buildRange: ['2024-01-01T00:00:00.000', buildRangeEnd],
        partitionRanges: [['2024-01-02T00:00:00.000', buildRangeEnd]],
      });
      jest.spyOn(PreAggregationLoader.prototype, 'loadPreAggregation').mockResolvedValue({
        targetTableName: 'stb_pre_aggregations.orders_d20240102_abc_def',
        refreshKeyValues: [],
        lastUpdatedAt: 1,
        buildRangeEnd,
      });
      const downloadLambdaTable = jest.spyOn(loader, 'downloadLambdaTable').mockResolvedValue({
        name: 'lambda_stb_pre_aggregations_orders_d',
        columns: [],
        csvRows: '',
      });

      return { loader, downloadLambdaTable };
    };

    test('skips the source query when the requested range is inside the built range', async () => {
      const { loader, downloadLambdaTable } = createLambdaLoader(['2024-01-01T00:00:00.000', buildRangeEnd]);

      const result = await loader.loadPreAggregations();

      expect(downloadLambdaTable).not.toHaveBeenCalled();
      expect(result.lambdaTable).toBeUndefined();
      expect(result.targetTableName).toEqual('stb_pre_aggregations.orders_d20240102_abc_def');
    });

    test('runs the source query when the requested range extends past the built range', async () => {
      const { loader, downloadLambdaTable } = createLambdaLoader(['2024-01-01T00:00:00.000', '2024-01-05T23:59:59.999']);

      const result = await loader.loadPreAggregations();

      expect(downloadLambdaTable).toHaveBeenCalledWith(buildRangeEnd, [{ name: 'ts', type: 'timestamp' }]);
      expect(result.lambdaTable?.name).toEqual('lambda_stb_pre_aggregations_orders_d');
      expect(result.targetTableName).toMatch(/UNION ALL SELECT \* FROM lambda_stb_pre_aggregations_orders_d/);
    });

    // A lone usage is keyed by an empty suffix, several by `__usage_N`.
    test.each(['', '__usage_0'])('a usage keyed %j reads the lambda tail', async (suffix) => {
      const usageRange: [string, string] = ['2024-01-01T00:00:00.000', '2024-01-05T23:59:59.999'];
      const { loader } = createLambdaLoader(usageRange, { [suffix]: { dateRange: usageRange } });

      const result = await loader.loadPreAggregations();

      expect(result.usageTargetTableNames[suffix]).toMatch(/UNION ALL SELECT \* FROM lambda_stb_pre_aggregations_orders_d/);
    });

    test('a usage reads nothing from partitions an earlier rollup in the lambda already covers', async () => {
      const usageRange: [string, string] = ['2024-01-01T00:00:00.000', '2024-01-05T23:59:59.999'];
      const { loader } = createLambdaLoader(
        usageRange,
        { '': { dateRange: usageRange } },
        [['earlier', { rollupLambdaId: 'Orders.d_lambda', buildRangeEnd: '2024-01-03T00:00:00.000' }]],
      );

      const result = await loader.loadPreAggregations();

      expect(result.usageTargetTableNames['']).toEqual(result.targetTableName);
      expect(result.targetTableName).toContain('SELECT * FROM stb_pre_aggregations.orders_d20240102_abc_def WHERE 1 = 0');
    });

    test('runs the source query when no date range was requested', async () => {
      const { loader, downloadLambdaTable } = createLambdaLoader(undefined);

      await loader.loadPreAggregations();

      expect(downloadLambdaTable).toHaveBeenCalled();
    });
  });

  describe('lambdaSourceDataCovered', () => {
    const covered = (sourceDateRange: QueryDateRange | undefined, buildRangeEnd: string | undefined, matchedTimeDimensionDateRange: QueryDateRange | undefined = sourceDateRange) => (
      createLoader({ matchedTimeDimensionDateRange }, { lambdaQuery: { sourceDateRange } })
    ).lambdaSourceDataCovered(buildRangeEnd);

    test('covered when the requested range ends within the built range', () => {
      expect(covered(['2024-01-01T00:00:00.000', '2024-01-02T23:59:59.999'], '2024-01-02T23:59:59.999')).toBe(true);
      expect(covered(['2024-01-01T00:00:00.000', '2024-01-02T23:59:59.999'], '2024-01-03T23:59:59.999')).toBe(true);
    });

    test('not covered when the requested range extends past the built range', () => {
      expect(covered(['2024-01-01T00:00:00.000', '2024-01-05T23:59:59.999'], '2024-01-03T23:59:59.999')).toBe(false);
    });

    test('normalizes a buildRangeEnd read back from the DB with a Z suffix', () => {
      expect(covered(['2024-01-01T00:00:00.000', '2024-01-02T23:59:59.999'], '2024-01-02T23:59:59.999Z')).toBe(true);
    });

    test('keeps the source query when either bound is unknown', () => {
      expect(covered(undefined, '2024-01-02T23:59:59.999')).toBe(false);
      expect(covered(['2024-01-01T00:00:00.000', '2024-01-02T23:59:59.999'], undefined)).toBe(false);
    });

    test('follows the source query bound, not one usage range', () => {
      expect(covered(
        ['2024-01-01T00:00:00.000', '2024-01-05T23:59:59.999'],
        '2024-01-03T23:59:59.999',
        ['2024-01-01T00:00:00.000', '2024-01-02T23:59:59.999'],
      )).toBe(false);
    });
  });

  describe('partitionTableName', () => {
    test('should generate correct table names for different granularities', () => {
      const testDateRange: [string, string] = ['2024-01-05T12:34:56.789', '2024-01-05T23:59:59.999'];

      // Daily granularity
      expect(PreAggregationPartitionRangeLoader.partitionTableName(
        'test_table',
        'day',
        testDateRange
      )).toBe('test_table20240105');

      // Hourly granularity
      expect(PreAggregationPartitionRangeLoader.partitionTableName(
        'test_table',
        'hour',
        testDateRange
      )).toBe('test_table2024010512');

      // Minute granularity
      expect(PreAggregationPartitionRangeLoader.partitionTableName(
        'test_table',
        'minute',
        testDateRange
      )).toBe('test_table202401051234');
    });
  });

  describe('replaceQueryBuildRangeParams', () => {
    test('should replace BUILD_RANGE params with actual dates', async () => {
      const loader = createLoader();
      jest.spyOn(loader, 'loadBuildRange').mockResolvedValue([
        '2023-01-01T00:00:00.000',
        '2023-01-31T23:59:59.999',
      ]);

      const result = await loader.replaceQueryBuildRangeParams([
        'other_param_that_should_not_be_modified',
        BUILD_RANGE_START_LOCAL,
        BUILD_RANGE_END_LOCAL,
      ]);

      expect(result).toEqual([
        'other_param_that_should_not_be_modified',
        '2023-01-01T00:00:00.000',
        '2023-01-31T23:59:59.999',
      ]);
    });

    test('should return null when no BUILD_RANGE params', async () => {
      const loader = createLoader();
      const result = await loader.replaceQueryBuildRangeParams(['param1', 'param2']);
      expect(result).toBeNull();
    });
  });

  describe('PreAggregations without partitions', () => {
    test('should construct correct preAggregation without partitions', async () => {
      const loader = createLoader({
        timezone: 'UTC',
        partitionGranularity: undefined,
      });

      const results = await loader.partitionPreAggregations();
      expect(results.length).toEqual(1);

      const [preAggDesc] = results;
      expect(preAggDesc.tableName).toEqual('test_table');
      expect(preAggDesc.buildRangeStart).toBeUndefined();
      expect(preAggDesc.buildRangeEnd).toBeUndefined();
      expect(preAggDesc.loadSql[0].includes('test_table')).toBeTruthy();
      expect(preAggDesc.loadSql[1][0]).toEqual(FROM_PARTITION_RANGE);
      expect(preAggDesc.loadSql[1][1]).toEqual(TO_PARTITION_RANGE);
      expect(preAggDesc.structureVersionLoadSql).toBeUndefined();
    });
  });

  describe('partition UTC ranges', () => {
    afterEach(() => {
      jest.restoreAllMocks();
    });

    // America/New_York enters DST on 2024-03-10, so the partition start is EST and its end is EDT.
    const start = '2024-03-10T00:00:00.000';
    const noon = '2024-03-10T12:00:00.000';
    const end = '2024-03-10T23:59:59.999';
    const utcStart = '2024-03-10T05:00:00.000';
    const utcNoon = '2024-03-10T16:00:00.000';
    const utcEnd = '2024-03-11T03:59:59.999';
    // Widens the millisecond fraction of a fixture timestamp: .000 -> .000000, .999 -> .999999.
    const withPrecision = (ts: string, precision: number) => ts + ts.slice(-1).repeat(precision - 3);
    const originalParams = [FROM_PARTITION_RANGE, TO_PARTITION_RANGE, FROM_PARTITION_RANGE, 'literal'];
    const query: QueryWithParams = [
      'SELECT * FROM test_table WHERE ts >= ? AND ts <= ? AND ts >= ? AND label = ?',
      [...originalParams],
      { renewalThreshold: 60 },
    ];

    test.each([
      { name: 'unclipped', precision: 3, buildRangeEnd: end, partitionInvalidateKeyQueries: [query], loadEnd: end, utcLoadEnd: utcEnd, sharesLoadSql: true, conversions: 2 },
      { name: 'clipped', precision: 3, buildRangeEnd: noon, partitionInvalidateKeyQueries: [query], loadEnd: noon, utcLoadEnd: utcNoon, sharesLoadSql: false, conversions: 4 },
      // Real-time pre-aggregations never clip, so the build range end is ignored.
      { name: 'real-time', precision: 3, buildRangeEnd: noon, partitionInvalidateKeyQueries: [], loadEnd: end, utcLoadEnd: utcEnd, sharesLoadSql: true, conversions: 2 },
      { name: 'microsecond-precision', precision: 6, buildRangeEnd: noon, partitionInvalidateKeyQueries: [query], loadEnd: noon, utcLoadEnd: utcNoon, sharesLoadSql: false, conversions: 4 },
    ])('shares converted boundaries across SQL queries of a $name partition', async ({ precision, buildRangeEnd, partitionInvalidateKeyQueries, loadEnd, utcLoadEnd, sharesLoadSql, conversions }) => {
      const at = (ts: string) => withPrecision(ts, precision);
      const loader = createLoader({
        timezone: 'America/New_York',
        timestampFormat: `YYYY-MM-DDTHH:mm:ss.${'S'.repeat(precision)}`,
        timestampPrecision: precision,
        loadSql: query,
        sql: query,
        invalidateKeyQueries: [query],
        partitionInvalidateKeyQueries,
        indexesSql: [{ indexName: 'test_index', sql: query }],
        previewSql: query,
      });
      jest.spyOn(loader, 'loadBuildRange').mockResolvedValue([at(start), at(buildRangeEnd)]);
      const convert = jest.spyOn(PreAggregationPartitionRangeLoader, 'inDbTimeZone');

      const [partition] = await loader.partitionPreAggregations();

      const sql = query[0].replace('test_table', 'test_table20240310');
      const loadTuple = [sql, [at(utcStart), at(utcLoadEnd), at(utcStart), 'literal'], { renewalThreshold: 60 }];
      const fullTuple = [sql, [at(utcStart), at(utcEnd), at(utcStart), 'literal'], { renewalThreshold: 60 }];
      expect(partition.loadSql).toEqual(loadTuple);
      expect(partition.sql).toEqual(loadTuple);
      expect(partition.structureVersionLoadSql).toEqual(fullTuple);
      expect(partition.invalidateKeyQueries).toEqual([fullTuple]);
      expect(partition.partitionInvalidateKeyQueries).toEqual(partitionInvalidateKeyQueries.map(() => fullTuple));
      expect(partition.indexesSql[0].sql).toEqual(fullTuple);
      expect(partition.previewSql).toEqual(fullTuple);
      expect(partition.buildRangeStart).toBe(at(start));
      expect(partition.buildRangeEnd).toBe(at(loadEnd));
      if (sharesLoadSql) {
        expect(partition.loadSql).toBe(partition.structureVersionLoadSql);
      } else {
        expect(partition.loadSql).not.toBe(partition.structureVersionLoadSql);
      }
      // Conversion cost depends on ranges, not the number of SQL queries or placeholders.
      expect(convert).toHaveBeenCalledTimes(conversions);
      expect(query[1]).toEqual(originalParams);
    });

    test('shares converted boundaries across invalidation key queries', async () => {
      const keyQueryResult = jest.fn().mockResolvedValue('refresh-key');
      const loader = createLoader({ timezone: 'America/New_York', invalidateKeyQueries: [query, query] }, {}, { keyQueryResult });
      const convert = jest.spyOn(PreAggregationPartitionRangeLoader, 'inDbTimeZone');

      const result = await loader.getInvalidationKeyValues([start, end]);

      expect(result).toEqual(['refresh-key', 'refresh-key']);
      expect(keyQueryResult).toHaveBeenCalledTimes(2);

      for (const [sql] of keyQueryResult.mock.calls) {
        expect(sql[0]).toContain('test_table20240310');
        expect(sql[1]).toEqual([utcStart, utcEnd, utcStart, 'literal']);
      }
      expect(convert).toHaveBeenCalledTimes(2);
    });

    test.each([[undefined], [[]]])('skips UTC conversion when invalidation queries are %p', async (invalidateKeyQueries) => {
      const loader = createLoader({ invalidateKeyQueries });
      const convert = jest.spyOn(PreAggregationPartitionRangeLoader, 'inDbTimeZone');

      await expect(loader.getInvalidationKeyValues([start, end])).resolves.toEqual([]);

      expect(convert).not.toHaveBeenCalled();
    });
  });

  describe('partitionPreAggregations', () => {
    test('uses local load boundaries for incremental renewal and sealing', async () => {
      jest.useFakeTimers({ now: new Date('2024-03-10T17:30:00.000Z') });

      try {
        const query: QueryWithParams = ['SELECT * FROM test_table WHERE ts BETWEEN ? AND ?', [FROM_PARTITION_RANGE, TO_PARTITION_RANGE], {
          incremental: true,
          updateWindowSeconds: 3600,
          renewalThreshold: 60,
          renewalThresholdOutsideUpdateWindow: 30,
        }];
        const loader = createLoader({
          timezone: 'America/New_York',
          loadSql: query,
          partitionInvalidateKeyQueries: [query],
          updateWindowSeconds: 3600,
        });
        jest.spyOn(loader, 'loadBuildRange').mockResolvedValue(['2024-03-10T00:00:00.000', '2024-03-10T12:00:00.000']);

        const [partition] = await loader.partitionPreAggregations();

        expect(partition.loadSql[2].renewalThreshold).toBe(30);
        expect(partition.structureVersionLoadSql[2].renewalThreshold).toBe(60);
        expect(partition.partitionInvalidateKeyQueries[0][2].renewalThreshold).toBe(60);
        expect(partition.sealAt).toBe('2024-03-10T17:00:00.000Z');
      } finally {
        jest.useRealTimers();
      }
    });

    test.each([
      ['UTC', '2024-01-03T00:00:00.000', '2024-01-03T12:00:00.000', '2024-01-03T23:59:59.999'],
      ['America/New_York', '2024-01-03T05:00:00.000', '2024-01-03T17:00:00.000', '2024-01-04T04:59:59.999'],
    ])('should keep separate load and structure SQL parameters for a clipped partition in %s', async (timezone, start, loadEnd, structureEnd) => {
      const loader = createLoader({
        timezone,
        partitionInvalidateKeyQueries: [['SELECT NOW()', [], {}]],
      });
      jest.spyOn(loader, 'loadBuildRange').mockResolvedValue([
        '2024-01-01T00:00:00.000',
        '2024-01-03T12:00:00.000',
      ]);

      const results = await loader.partitionPreAggregations();
      expect(results).toHaveLength(3);

      for (const partition of results.slice(0, -1)) {
        expect(partition.loadSql).toBe(partition.structureVersionLoadSql);
      }

      const lastPartition = results[2];
      expect(lastPartition.loadSql[1]).toEqual([start, loadEnd]);
      expect(lastPartition.structureVersionLoadSql[1]).toEqual([start, structureEnd]);
      expect(lastPartition.buildRangeEnd).toEqual('2024-01-03T12:00:00.000');
    });

    test('should construct correct partitionPreAggregations for dateRange in UTC (Day partitions)', async () => {
      const loader = createLoader({
        timezone: 'UTC',
      });

      const results = await loader.partitionPreAggregations();
      expect(results.length).toEqual(3);

      let [preAggDesc] = results;
      expect(preAggDesc.tableName).toEqual('test_table20240101');
      expect(preAggDesc.buildRangeStart).toEqual('2024-01-01T00:00:00.000');
      expect(preAggDesc.buildRangeEnd).toEqual('2024-01-01T23:59:59.999');
      expect(preAggDesc.loadSql[0].includes('test_table20240101')).toBeTruthy();
      expect(preAggDesc.loadSql[1][0]).toEqual('2024-01-01T00:00:00.000');
      expect(preAggDesc.loadSql[1][1]).toEqual('2024-01-01T23:59:59.999');
      expect(preAggDesc.structureVersionLoadSql[0].includes('test_table20240101')).toBeTruthy();
      expect(preAggDesc.structureVersionLoadSql[1][0]).toEqual('2024-01-01T00:00:00.000');
      expect(preAggDesc.structureVersionLoadSql[1][1]).toEqual('2024-01-01T23:59:59.999');

      [, preAggDesc] = results;
      expect(preAggDesc.tableName).toEqual('test_table20240102');
      expect(preAggDesc.buildRangeStart).toEqual('2024-01-02T00:00:00.000');
      expect(preAggDesc.buildRangeEnd).toEqual('2024-01-02T23:59:59.999');
      expect(preAggDesc.loadSql[0].includes('test_table20240102')).toBeTruthy();
      expect(preAggDesc.loadSql[1][0]).toEqual('2024-01-02T00:00:00.000');
      expect(preAggDesc.loadSql[1][1]).toEqual('2024-01-02T23:59:59.999');
      expect(preAggDesc.structureVersionLoadSql[0].includes('test_table20240102')).toBeTruthy();
      expect(preAggDesc.structureVersionLoadSql[1][0]).toEqual('2024-01-02T00:00:00.000');
      expect(preAggDesc.structureVersionLoadSql[1][1]).toEqual('2024-01-02T23:59:59.999');

      [,, preAggDesc] = results;
      expect(preAggDesc.tableName).toEqual('test_table20240103');
      expect(preAggDesc.buildRangeStart).toEqual('2024-01-03T00:00:00.000');
      expect(preAggDesc.buildRangeEnd).toEqual('2024-01-03T23:59:59.999');
      expect(preAggDesc.loadSql[0].includes('test_table20240103')).toBeTruthy();
      expect(preAggDesc.loadSql[1][0]).toEqual('2024-01-03T00:00:00.000');
      expect(preAggDesc.loadSql[1][1]).toEqual('2024-01-03T23:59:59.999');
      expect(preAggDesc.structureVersionLoadSql[0].includes('test_table20240103')).toBeTruthy();
      expect(preAggDesc.structureVersionLoadSql[1][0]).toEqual('2024-01-03T00:00:00.000');
      expect(preAggDesc.structureVersionLoadSql[1][1]).toEqual('2024-01-03T23:59:59.999');
    });

    test('should construct correct partitionPreAggregations for dateRange in America/New_York (Day partitions)', async () => {
      const loader = createLoader({
        timezone: 'America/New_York', // UTC-5
      });

      const results = await loader.partitionPreAggregations();
      expect(results.length).toEqual(4);

      let [preAggDesc] = results;
      expect(preAggDesc.tableName).toEqual('test_table20231231');
      expect(preAggDesc.buildRangeStart).toEqual('2023-12-31T00:00:00.000');
      expect(preAggDesc.buildRangeEnd).toEqual('2023-12-31T23:59:59.999');
      expect(preAggDesc.loadSql[0].includes('test_table20231231')).toBeTruthy();
      expect(preAggDesc.loadSql[1][0]).toEqual('2023-12-31T05:00:00.000');
      expect(preAggDesc.loadSql[1][1]).toEqual('2024-01-01T04:59:59.999');
      expect(preAggDesc.structureVersionLoadSql[0].includes('test_table20231231')).toBeTruthy();
      expect(preAggDesc.structureVersionLoadSql[1][0]).toEqual('2023-12-31T05:00:00.000');
      expect(preAggDesc.structureVersionLoadSql[1][1]).toEqual('2024-01-01T04:59:59.999');

      [, preAggDesc] = results;
      expect(preAggDesc.tableName).toEqual('test_table20240101');
      expect(preAggDesc.buildRangeStart).toEqual('2024-01-01T00:00:00.000');
      expect(preAggDesc.buildRangeEnd).toEqual('2024-01-01T23:59:59.999');
      expect(preAggDesc.loadSql[0].includes('test_table20240101')).toBeTruthy();
      expect(preAggDesc.loadSql[1][0]).toEqual('2024-01-01T05:00:00.000');
      expect(preAggDesc.loadSql[1][1]).toEqual('2024-01-02T04:59:59.999');
      expect(preAggDesc.structureVersionLoadSql[0].includes('test_table20240101')).toBeTruthy();
      expect(preAggDesc.structureVersionLoadSql[1][0]).toEqual('2024-01-01T05:00:00.000');
      expect(preAggDesc.structureVersionLoadSql[1][1]).toEqual('2024-01-02T04:59:59.999');

      [,,, preAggDesc] = results;
      expect(preAggDesc.tableName).toEqual('test_table20240103');
      expect(preAggDesc.buildRangeStart).toEqual('2024-01-03T00:00:00.000');
      expect(preAggDesc.buildRangeEnd).toEqual('2024-01-03T23:59:59.999');
      expect(preAggDesc.loadSql[0].includes('test_table20240103')).toBeTruthy();
      expect(preAggDesc.loadSql[1][0]).toEqual('2024-01-03T05:00:00.000');
      expect(preAggDesc.loadSql[1][1]).toEqual('2024-01-04T04:59:59.999'); // Because DateRangeEnd Mock Query returns it
      expect(preAggDesc.structureVersionLoadSql[0].includes('test_table20240103')).toBeTruthy();
      expect(preAggDesc.structureVersionLoadSql[1][0]).toEqual('2024-01-03T05:00:00.000');
      expect(preAggDesc.structureVersionLoadSql[1][1]).toEqual('2024-01-04T04:59:59.999');
    });

    test('should construct correct partitionPreAggregations for dateRange in Asia/Tokyo (Day partitions)', async () => {
      const loader = createLoader({
        timezone: 'Asia/Tokyo', // UTC+9
      });

      const results = await loader.partitionPreAggregations();
      expect(results.length).toEqual(4);

      let [preAggDesc] = results;
      expect(preAggDesc.tableName).toEqual('test_table20240101');
      expect(preAggDesc.buildRangeStart).toEqual('2024-01-01T00:00:00.000');
      expect(preAggDesc.buildRangeEnd).toEqual('2024-01-01T23:59:59.999');
      expect(preAggDesc.loadSql[0].includes('test_table20240101')).toBeTruthy();
      expect(preAggDesc.loadSql[1][0]).toEqual('2023-12-31T15:00:00.000');
      expect(preAggDesc.loadSql[1][1]).toEqual('2024-01-01T14:59:59.999');
      expect(preAggDesc.structureVersionLoadSql[0].includes('test_table20240101')).toBeTruthy();
      expect(preAggDesc.structureVersionLoadSql[1][0]).toEqual('2023-12-31T15:00:00.000');
      expect(preAggDesc.structureVersionLoadSql[1][1]).toEqual('2024-01-01T14:59:59.999');

      [, preAggDesc] = results;
      expect(preAggDesc.tableName).toEqual('test_table20240102');
      expect(preAggDesc.buildRangeStart).toEqual('2024-01-02T00:00:00.000');
      expect(preAggDesc.buildRangeEnd).toEqual('2024-01-02T23:59:59.999');
      expect(preAggDesc.loadSql[0].includes('test_table20240102')).toBeTruthy();
      expect(preAggDesc.loadSql[1][0]).toEqual('2024-01-01T15:00:00.000');
      expect(preAggDesc.loadSql[1][1]).toEqual('2024-01-02T14:59:59.999');
      expect(preAggDesc.structureVersionLoadSql[0].includes('test_table20240102')).toBeTruthy();
      expect(preAggDesc.structureVersionLoadSql[1][0]).toEqual('2024-01-01T15:00:00.000');
      expect(preAggDesc.structureVersionLoadSql[1][1]).toEqual('2024-01-02T14:59:59.999');

      [,,, preAggDesc] = results;
      expect(preAggDesc.tableName).toEqual('test_table20240104');
      expect(preAggDesc.buildRangeStart).toEqual('2024-01-04T00:00:00.000');
      expect(preAggDesc.buildRangeEnd).toEqual('2024-01-04T23:59:59.999');
      expect(preAggDesc.loadSql[0].includes('test_table20240104')).toBeTruthy();
      expect(preAggDesc.loadSql[1][0]).toEqual('2024-01-03T15:00:00.000');
      expect(preAggDesc.loadSql[1][1]).toEqual('2024-01-04T14:59:59.999');
      expect(preAggDesc.structureVersionLoadSql[0].includes('test_table20240104')).toBeTruthy();
      expect(preAggDesc.structureVersionLoadSql[1][0]).toEqual('2024-01-03T15:00:00.000');
      expect(preAggDesc.structureVersionLoadSql[1][1]).toEqual('2024-01-04T14:59:59.999');
    });

    test('should construct correct partitionPreAggregations for dateRange in UTC (Hour partitions)', async () => {
      const loader = createLoader({
        partitionGranularity: 'hour',
        timezone: 'UTC',
      });

      const results = await loader.partitionPreAggregations();
      expect(results.length).toEqual(72);

      let [preAggDesc] = results;
      expect(preAggDesc.tableName).toEqual('test_table2024010100');
      expect(preAggDesc.buildRangeStart).toEqual('2024-01-01T00:00:00.000');
      expect(preAggDesc.buildRangeEnd).toEqual('2024-01-01T00:59:59.999');
      expect(preAggDesc.loadSql[0].includes('test_table2024010100')).toBeTruthy();
      expect(preAggDesc.loadSql[1][0]).toEqual('2024-01-01T00:00:00.000');
      expect(preAggDesc.loadSql[1][1]).toEqual('2024-01-01T00:59:59.999');
      expect(preAggDesc.structureVersionLoadSql[0].includes('test_table2024010100')).toBeTruthy();
      expect(preAggDesc.structureVersionLoadSql[1][0]).toEqual('2024-01-01T00:00:00.000');
      expect(preAggDesc.structureVersionLoadSql[1][1]).toEqual('2024-01-01T00:59:59.999');

      [, preAggDesc] = results;
      expect(preAggDesc.tableName).toEqual('test_table2024010101');
      expect(preAggDesc.buildRangeStart).toEqual('2024-01-01T01:00:00.000');
      expect(preAggDesc.buildRangeEnd).toEqual('2024-01-01T01:59:59.999');
      expect(preAggDesc.loadSql[0].includes('test_table2024010101')).toBeTruthy();
      expect(preAggDesc.loadSql[1][0]).toEqual('2024-01-01T01:00:00.000');
      expect(preAggDesc.loadSql[1][1]).toEqual('2024-01-01T01:59:59.999');
      expect(preAggDesc.structureVersionLoadSql[0].includes('test_table2024010101')).toBeTruthy();
      expect(preAggDesc.structureVersionLoadSql[1][0]).toEqual('2024-01-01T01:00:00.000');
      expect(preAggDesc.structureVersionLoadSql[1][1]).toEqual('2024-01-01T01:59:59.999');

      // eslint-disable-next-line prefer-destructuring
      preAggDesc = results[71];
      expect(preAggDesc.tableName).toEqual('test_table2024010323');
      expect(preAggDesc.buildRangeStart).toEqual('2024-01-03T23:00:00.000');
      expect(preAggDesc.buildRangeEnd).toEqual('2024-01-03T23:59:59.999');
      expect(preAggDesc.loadSql[0].includes('test_table2024010323')).toBeTruthy();
      expect(preAggDesc.loadSql[1][0]).toEqual('2024-01-03T23:00:00.000');
      expect(preAggDesc.loadSql[1][1]).toEqual('2024-01-03T23:59:59.999');
      expect(preAggDesc.structureVersionLoadSql[0].includes('test_table2024010323')).toBeTruthy();
      expect(preAggDesc.structureVersionLoadSql[1][0]).toEqual('2024-01-03T23:00:00.000');
      expect(preAggDesc.structureVersionLoadSql[1][1]).toEqual('2024-01-03T23:59:59.999');
    });

    test('should construct correct partitionPreAggregations for dateRange in America/New_York (Hour partitions)', async () => {
      const loader = createLoader({
        partitionGranularity: 'hour',
        timezone: 'America/New_York', // UTC-5
      });

      const results = await loader.partitionPreAggregations();
      expect(results.length).toEqual(72);

      let [preAggDesc] = results;
      expect(preAggDesc.tableName).toEqual('test_table2023123119');
      expect(preAggDesc.buildRangeStart).toEqual('2023-12-31T19:00:00.000');
      expect(preAggDesc.buildRangeEnd).toEqual('2023-12-31T19:59:59.999');
      expect(preAggDesc.loadSql[0].includes('test_table2023123119')).toBeTruthy();
      expect(preAggDesc.loadSql[1][0]).toEqual('2024-01-01T00:00:00.000');
      expect(preAggDesc.loadSql[1][1]).toEqual('2024-01-01T00:59:59.999');
      expect(preAggDesc.structureVersionLoadSql[0].includes('test_table2023123119')).toBeTruthy();
      expect(preAggDesc.structureVersionLoadSql[1][0]).toEqual('2024-01-01T00:00:00.000');
      expect(preAggDesc.structureVersionLoadSql[1][1]).toEqual('2024-01-01T00:59:59.999');

      [, preAggDesc] = results;
      expect(preAggDesc.tableName).toEqual('test_table2023123120');
      expect(preAggDesc.buildRangeStart).toEqual('2023-12-31T20:00:00.000');
      expect(preAggDesc.buildRangeEnd).toEqual('2023-12-31T20:59:59.999');
      expect(preAggDesc.loadSql[0].includes('test_table2023123120')).toBeTruthy();
      expect(preAggDesc.loadSql[1][0]).toEqual('2024-01-01T01:00:00.000');
      expect(preAggDesc.loadSql[1][1]).toEqual('2024-01-01T01:59:59.999');
      expect(preAggDesc.structureVersionLoadSql[0].includes('test_table2023123120')).toBeTruthy();
      expect(preAggDesc.structureVersionLoadSql[1][0]).toEqual('2024-01-01T01:00:00.000');
      expect(preAggDesc.structureVersionLoadSql[1][1]).toEqual('2024-01-01T01:59:59.999');

      // eslint-disable-next-line prefer-destructuring
      preAggDesc = results[71];
      expect(preAggDesc.tableName).toEqual('test_table2024010318');
      expect(preAggDesc.buildRangeStart).toEqual('2024-01-03T18:00:00.000');
      expect(preAggDesc.buildRangeEnd).toEqual('2024-01-03T18:59:59.999');
      expect(preAggDesc.loadSql[0].includes('test_table2024010318')).toBeTruthy();
      expect(preAggDesc.loadSql[1][0]).toEqual('2024-01-03T23:00:00.000');
      expect(preAggDesc.loadSql[1][1]).toEqual('2024-01-03T23:59:59.999');
      expect(preAggDesc.structureVersionLoadSql[0].includes('test_table2024010318')).toBeTruthy();
      expect(preAggDesc.structureVersionLoadSql[1][0]).toEqual('2024-01-03T23:00:00.000');
      expect(preAggDesc.structureVersionLoadSql[1][1]).toEqual('2024-01-03T23:59:59.999');
    });

    test('should construct correct partitionPreAggregations for dateRange in Asia/Tokyo (Hour partitions)', async () => {
      const loader = createLoader({
        partitionGranularity: 'hour',
        timezone: 'Asia/Tokyo', // UTC+9
      });

      const results = await loader.partitionPreAggregations();
      expect(results.length).toEqual(72);

      let [preAggDesc] = results;
      expect(preAggDesc.tableName).toEqual('test_table2024010109');
      expect(preAggDesc.buildRangeStart).toEqual('2024-01-01T09:00:00.000');
      expect(preAggDesc.buildRangeEnd).toEqual('2024-01-01T09:59:59.999');
      expect(preAggDesc.loadSql[0].includes('test_table2024010109')).toBeTruthy();
      expect(preAggDesc.loadSql[1][0]).toEqual('2024-01-01T00:00:00.000');
      expect(preAggDesc.loadSql[1][1]).toEqual('2024-01-01T00:59:59.999');
      expect(preAggDesc.structureVersionLoadSql[0].includes('test_table2024010109')).toBeTruthy();
      expect(preAggDesc.structureVersionLoadSql[1][0]).toEqual('2024-01-01T00:00:00.000');
      expect(preAggDesc.structureVersionLoadSql[1][1]).toEqual('2024-01-01T00:59:59.999');

      [, preAggDesc] = results;
      expect(preAggDesc.tableName).toEqual('test_table2024010110');
      expect(preAggDesc.buildRangeStart).toEqual('2024-01-01T10:00:00.000');
      expect(preAggDesc.buildRangeEnd).toEqual('2024-01-01T10:59:59.999');
      expect(preAggDesc.loadSql[0].includes('test_table2024010110')).toBeTruthy();
      expect(preAggDesc.loadSql[1][0]).toEqual('2024-01-01T01:00:00.000');
      expect(preAggDesc.loadSql[1][1]).toEqual('2024-01-01T01:59:59.999');
      expect(preAggDesc.structureVersionLoadSql[0].includes('test_table2024010110')).toBeTruthy();
      expect(preAggDesc.structureVersionLoadSql[1][0]).toEqual('2024-01-01T01:00:00.000');
      expect(preAggDesc.structureVersionLoadSql[1][1]).toEqual('2024-01-01T01:59:59.999');

      // eslint-disable-next-line prefer-destructuring
      preAggDesc = results[71];
      expect(preAggDesc.tableName).toEqual('test_table2024010408');
      expect(preAggDesc.buildRangeStart).toEqual('2024-01-04T08:00:00.000');
      expect(preAggDesc.buildRangeEnd).toEqual('2024-01-04T08:59:59.999');
      expect(preAggDesc.loadSql[0].includes('test_table2024010408')).toBeTruthy();
      expect(preAggDesc.loadSql[1][0]).toEqual('2024-01-03T23:00:00.000');
      expect(preAggDesc.loadSql[1][1]).toEqual('2024-01-03T23:59:59.999');
      expect(preAggDesc.structureVersionLoadSql[0].includes('test_table2024010408')).toBeTruthy();
      expect(preAggDesc.structureVersionLoadSql[1][0]).toEqual('2024-01-03T23:00:00.000');
      expect(preAggDesc.structureVersionLoadSql[1][1]).toEqual('2024-01-03T23:59:59.999');
    });
  });

  describe('partitionPreAggregations', () => {
    const rangeA: [string, string] = ['2024-01-01T00:00:00.000', '2024-01-02T12:00:00.000'];
    const rangeB: [string, string] = ['2024-01-01T00:00:00.000', '2024-01-02T12:00:01.000'];
    const nonRealTime: Partial<PreAggregationDescription> = { partitionInvalidateKeyQueries: [['SELECT 1', []]] };
    const cache = () => {
      const entries = new Map<string, unknown>();
      const compilerCacheFn = <T>(key: string[], fn: () => T): T => {
        const serializedKey = JSON.stringify(key);
        if (!entries.has(serializedKey)) {
          entries.set(serializedKey, fn());
        }
        return entries.get(serializedKey) as T;
      };
      return { entries, compilerCacheFn };
    };

    test('reuses the plan without generating a partition series on a hit', async () => {
      const { compilerCacheFn } = cache();
      const loader = createLoader({}, { compilerCacheFn });
      const series = jest.spyOn(PreAggregationPartitionRangeLoader, 'timeSeries');

      try {
        const first = await loader.partitionPreAggregations();
        expect(series).toHaveBeenCalledTimes(1);
        expect(await loader.partitionPreAggregations()).toBe(first);
        expect(series).toHaveBeenCalledTimes(1);
        expect(first.map(p => p.tableName)).toEqual(['test_table20240101', 'test_table20240102', 'test_table20240103']);
      } finally {
        series.mockRestore();
      }
    });

    test('replaces A → B → A, updates second-level bounds and preserves old arrays', async () => {
      const { compilerCacheFn, entries } = cache();
      const loader = createLoader(nonRealTime, { compilerCacheFn });
      const bounds = jest.spyOn(loader, 'loadBuildRange').mockResolvedValue(rangeA);
      const first = await loader.partitionPreAggregations();
      const original = JSON.stringify(first);
      bounds.mockResolvedValue(rangeB);
      const second = await loader.partitionPreAggregations();
      expect(second).not.toBe(first);
      expect(second[1].loadSql[1][1]).toBe(rangeB[1]);
      expect(second[1].buildRangeEnd).toBe(rangeB[1]);
      expect(first[1].loadSql[1][1]).toBe(rangeA[1]);
      expect(JSON.stringify(first)).toBe(original);
      bounds.mockResolvedValue(rangeA);
      const third = await loader.partitionPreAggregations();
      expect(third).not.toBe(first);
      expect(third).toEqual(first);
      expect(entries.size).toBe(1);
      expect([...entries.values()]).toEqual([{ rangeKey: JSON.stringify([rangeA, rangeA[1]]), descriptions: third }]);
    });

    test('checks the current limit on hits and keeps the previous plan after failures', async () => {
      const { compilerCacheFn } = cache();
      const loader = createLoader({}, { compilerCacheFn, maxPartitions: 2 });
      const bounds = jest.spyOn(loader, 'loadBuildRange').mockResolvedValue(rangeA);
      const first = await loader.partitionPreAggregations();
      const stricter = createLoader({}, { compilerCacheFn, maxPartitions: 1 });
      jest.spyOn(stricter, 'loadBuildRange').mockResolvedValue(rangeA);
      await expect(stricter.partitionPreAggregations()).rejects.toThrow('requested to build 2 partitions which exceeds the maximum number of partitions per pre-aggregation of 1');
      bounds.mockResolvedValue(['2024-01-01T00:00:00.000', '2024-01-03T00:00:00.000']);
      await expect(loader.partitionPreAggregations()).rejects.toThrow('requested to build 3 partitions');
      bounds.mockResolvedValue(rangeB);
      const descriptionSpy = jest.spyOn(loader, 'partitionPreAggregationDescription').mockImplementationOnce(() => { throw new Error('expansion failed'); });
      await expect(loader.partitionPreAggregations()).rejects.toThrow('expansion failed');
      descriptionSpy.mockRestore();
      bounds.mockResolvedValue(rangeA);
      expect(await loader.partitionPreAggregations()).toBe(first);
    });

    test.each([
      { preAggregationId: 'Other.byDay' },
      { tableName: 'other_table' },
      { dataSource: 'other' },
      { timezone: 'America/New_York' },
      { partitionGranularity: 'hour' },
      { timestampFormat: 'YYYY-MM-DDTHH:mm:ss.SSSSSS' },
      { timestampPrecision: 6 },
    ])('isolates identities with a shared dependency callback: %j', async (overrides) => {
      const { compilerCacheFn, entries } = cache();
      const firstLoader = createLoader({}, { compilerCacheFn });
      const otherLoader = createLoader(overrides, { compilerCacheFn });
      const first = await firstLoader.partitionPreAggregations();
      const other = await otherLoader.partitionPreAggregations();
      expect(other).not.toBe(first);
      expect(await firstLoader.partitionPreAggregations()).toBe(first);
      expect(await otherLoader.partitionPreAggregations()).toBe(other);
      expect(entries.size).toBe(2);
    });

    test('keys the plan by the effective intersection and falls back to the last partition', async () => {
      const { compilerCacheFn } = cache();
      const matchedTimeDimensionDateRange: QueryDateRange = ['2024-01-02T00:00:00.000', '2024-01-02T23:59:59.999'];
      const loader = createLoader({ matchedTimeDimensionDateRange }, { compilerCacheFn });
      const bounds = jest.spyOn(loader, 'loadBuildRange').mockResolvedValue([
        '2024-01-01T00:00:00.000', '2024-01-03T23:59:59.999',
      ]);
      const first = await loader.partitionPreAggregations();
      expect(first.map(p => p.tableName)).toEqual(['test_table20240102']);
      bounds.mockResolvedValue(['2024-01-01T01:00:00.000', '2024-01-03T23:59:59.999']);
      expect(await loader.partitionPreAggregations()).toBe(first);
      bounds.mockResolvedValue(['2024-01-04T00:00:00.000', '2024-01-05T12:00:00.000']);
      const fallback = await loader.partitionPreAggregations();
      expect(fallback.map(p => p.tableName)).toEqual(['test_table20240105']);
      // externalRefresh retries using the full build range, ignoring the unmatched query bounds.
      const full = await loader.partitionRanges(true);
      expect(full.partitionRanges).toHaveLength(2);
      expect(full.buildRange).toEqual(['2024-01-04T00:00:00.000', '2024-01-05T12:00:00.000']);
    });

    test.each([
      ['without a query date range', undefined],
      ['with a query date range', ['2024-01-01T00:00:00.000', '2024-01-10T23:59:59.999'] as QueryDateRange],
    ])('falls back to the last partition for a reversed build range %s', async (_name, matchedTimeDimensionDateRange) => {
      const loader = createLoader({ matchedTimeDimensionDateRange });
      jest.spyOn(loader, 'loadBuildRange').mockResolvedValue(['2024-01-05T00:00:00.000', '2024-01-03T12:00:00.000']);

      const { partitionRanges } = await loader.partitionRanges();
      expect(partitionRanges).toEqual([['2024-01-03T00:00:00.000', '2024-01-03T23:59:59.999']]);
      expect((await loader.partitionPreAggregations()).map(p => p.tableName)).toEqual(['test_table20240103']);
      // externalRefresh retries with the full build range.
      expect((await loader.partitionRanges(true)).partitionRanges).toHaveLength(1);
    });

    // https://github.com/cube-js/cube/issues/11317
    test('does not clip the load range of a partition to the query range', async () => {
      const matchedTimeDimensionDateRange: QueryDateRange = ['2024-01-01T00:00:00.000', '2024-01-02T11:59:59.999'];
      const loader = createLoader({ matchedTimeDimensionDateRange, ...nonRealTime });
      const { buildRange, partitionRanges } = await loader.partitionRanges();
      expect(buildRange).toEqual(['2024-01-01T00:00:00.000', '2024-01-03T23:59:59.999']);
      expect(partitionRanges).toHaveLength(2);

      const partitions = await loader.partitionPreAggregations();
      expect(partitions.map(p => p.tableName)).toEqual(['test_table20240101', 'test_table20240102']);
      expect(partitions[1].buildRangeEnd).toBe('2024-01-02T23:59:59.999');
      expect(partitions[1].loadSql).toBe(partitions[1].structureVersionLoadSql);
    });

    test('replans when the build range end moves inside the last selected partition', async () => {
      const { compilerCacheFn } = cache();
      // The query range is unchanged and ends before the build range, so only the build range end moves.
      const matchedTimeDimensionDateRange: QueryDateRange = ['2024-01-01T00:00:00.000', '2024-01-02T06:00:00.000'];
      const loader = createLoader({ matchedTimeDimensionDateRange, ...nonRealTime }, { compilerCacheFn });
      const bounds = jest.spyOn(loader, 'loadBuildRange').mockResolvedValue(['2024-01-01T00:00:00.000', '2024-01-02T12:00:00.000']);
      const first = await loader.partitionPreAggregations();
      expect(first.map(p => p.buildRangeEnd)).toEqual(['2024-01-01T23:59:59.999', '2024-01-02T12:00:00.000']);

      bounds.mockResolvedValue(['2024-01-01T00:00:00.000', '2024-01-02T18:00:00.000']);
      const second = await loader.partitionPreAggregations();
      expect(second).not.toBe(first);
      expect(second.map(p => p.buildRangeEnd)).toEqual(['2024-01-01T23:59:59.999', '2024-01-02T18:00:00.000']);
    });

    test('keeps the plan when the build range end moves past the last selected partition', async () => {
      const { compilerCacheFn } = cache();
      const matchedTimeDimensionDateRange: QueryDateRange = ['2024-01-01T00:00:00.000', '2024-01-02T06:00:00.000'];
      const loader = createLoader({ matchedTimeDimensionDateRange, ...nonRealTime }, { compilerCacheFn });
      const bounds = jest.spyOn(loader, 'loadBuildRange').mockResolvedValue(['2024-01-01T00:00:00.000', '2024-01-05T10:00:00.000']);
      const first = await loader.partitionPreAggregations();
      expect(first.map(p => p.buildRangeEnd)).toEqual(['2024-01-01T23:59:59.999', '2024-01-02T23:59:59.999']);

      bounds.mockResolvedValue(['2024-01-01T00:00:00.000', '2024-01-05T10:10:00.000']);
      expect(await loader.partitionPreAggregations()).toBe(first);
    });

    // https://github.com/cube-js/cube/issues/11317
    test('keeps the partition a query ends in for a rollupLambda member', async () => {
      // A fresh build reports the partition's own load range end.
      const loadSpy = jest.spyOn(PreAggregationLoader.prototype, 'loadPreAggregation').mockImplementation(async function loadPreAggregation(this: PreAggregationLoader) {
        return {
          targetTableName: this.preAggregation.tableName,
          refreshKeyValues: [],
          lastUpdatedAt: 1,
          buildRangeEnd: this.preAggregation.buildRangeEnd,
        };
      });

      try {
        const loader = createLoader({
          rollupLambdaId: 'orders.lambda',
          lastRollupLambda: false,
          matchedTimeDimensionDateRange: ['2024-01-01T00:00:00.000', '2024-01-02T11:59:59.999'],
          ...nonRealTime,
        });

        const result = await loader.loadPreAggregations();
        expect(result.targetTableName).toBe('(SELECT * FROM test_table20240101 UNION ALL SELECT * FROM test_table20240102)');
        expect(result.buildRangeEnd).toBe('2024-01-02T23:59:59.999');
      } finally {
        loadSpy.mockRestore();
      }
    });

    test.each([{ partitionGranularity: undefined }, { expandedPartition: true }])('passes through unpartitioned or expanded descriptions: %j', async overrides => {
      const compilerCacheFn = jest.fn((_key, fn) => fn());
      const loader = createLoader(overrides, { compilerCacheFn });
      const bounds = jest.spyOn(loader, 'loadBuildRange');
      expect((await loader.partitionPreAggregations())[0]).toBe(loader.getPreAggregation());
      expect(bounds).not.toHaveBeenCalled();
      expect(compilerCacheFn).not.toHaveBeenCalled();
    });

    test('ordinary query range generation remains uncached', async () => {
      const compilerCacheFn = jest.fn((_key, fn) => fn());
      const loader = createLoader({}, { compilerCacheFn });
      const first = await loader.partitionRanges();
      const second = await loader.partitionRanges();
      expect(second).toEqual(first);
      expect(second.partitionRanges).not.toBe(first.partitionRanges);
      expect(compilerCacheFn).not.toHaveBeenCalled();
    });

    test.each([undefined, <T>(_key: string[], fn: () => T) => fn()])('does not retain plans without persistent SQL caching (%p)', async compilerCacheFn => {
      const loader = createLoader({}, { compilerCacheFn });
      const first = await loader.partitionPreAggregations();
      expect(await loader.partitionPreAggregations()).toEqual(first);
      expect(await loader.partitionPreAggregations()).not.toBe(first);
    });
  });

  describe('version function', () => {
    test('should return a valid version string for simple input', () => {
      const result = version(['test']);
      expect(result).toBeTruthy();
      expect(typeof result).toBe('string');
      expect(result.length).toBe(8);
    });

    test('should not hang on complex cache keys with nested objects and arrays', () => {
      // This test case previously caused an infinite loop due to signed bitwise operations
      const complexCacheKey = [
        [
          "CREATE TABLE prod_pre_aggregations_mxc.m_x_c_actionable_hourly_agg_main_with_index_month120260112 AS SELECT\n      `tags`.`description` `m_x_c_actionable_hourly_agg__description`, `tags`.`deviceName` `m_x_c_actionable_hourly_agg__device_name`, `tags`.`tagName` `m_x_c_actionable_hourly_agg__tag_name`, date_trunc('hour', from_utc_timestamp(`m_x_c_actionable_hourly_agg`.timestamp, 'America/Los_Angeles')) `m_x_c_actionable_hourly_agg__timestamp_hour`, sum(`m_x_c_actionable_hourly_agg`.`avgValue`) `m_x_c_actionable_hourly_agg__avg_value`, sum(`m_x_c_actionable_hourly_agg`.`firstValue`) `m_x_c_actionable_hourly_agg__first_value`, sum(`m_x_c_actionable_hourly_agg`.`lastValue`) `m_x_c_actionable_hourly_agg__last_value`, sum(`m_x_c_actionable_hourly_agg`.`maxValue`) `m_x_c_actionable_hourly_agg__max_value`, sum(`m_x_c_actionable_hourly_agg`.`minValue`) `m_x_c_actionable_hourly_agg__min_value`, sum(`m_x_c_actionable_hourly_agg`.`modeValue`) `m_x_c_actionable_hourly_agg__mode_value`\n    FROM\n      (SELECT *,\n          LAST(lastValue) OVER(PARTITION BY DEVICETAG ORDER BY timestamp ASC RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS lastValue2 \n        FROM prodcatalog.litmus.mxc_litmus_agg_zorder_action_hour\n        ) AS `m_x_c_actionable_hourly_agg`\nLEFT JOIN prodcatalog.litmus.mxc_litmus_agg_tagt AS `tags` ON `m_x_c_actionable_hourly_agg`.`DEVICETAG` = `tags`.`DEVICETAG`  WHERE (`m_x_c_actionable_hourly_agg`.timestamp >= from_utc_timestamp(replace(replace(?, 'T', ' '), 'Z', ''), 'UTC') AND `m_x_c_actionable_hourly_agg`.timestamp <= from_utc_timestamp(replace(replace(?, 'T', ' '), 'Z', ''), 'UTC')) GROUP BY 1, 2, 3, 4",
          [
            '2026-01-12T08:00:00.000Z',
            '2026-01-19T07:59:59.999Z'
          ],
          {}
        ],
        [
          {
            indexName: 'm_x_c_actionable_hourly_agg_main_with_index_month1_device_tag_description_index',
            sql: [
              'CREATE INDEX m_x_c_actionable_hourly_agg_main_with_index_month1_device_tag_description_index ON prod_pre_aggregations_mxc.m_x_c_actionable_hourly_agg_main_with_index_month120260112 (`m_x_c_actionable_hourly_agg__device_name`, `m_x_c_actionable_hourly_agg__tag_name`, `m_x_c_actionable_hourly_agg__description`, `m_x_c_actionable_hourly_agg__timestamp_hour`)',
              [],
              {}
            ]
          },
          {
            indexName: 'm_x_c_actionable_hourly_agg_main_with_index_month1_tag_description_device_index',
            sql: [
              'CREATE INDEX m_x_c_actionable_hourly_agg_main_with_index_month1_tag_description_device_index ON prod_pre_aggregations_mxc.m_x_c_actionable_hourly_agg_main_with_index_month120260112 (`m_x_c_actionable_hourly_agg__tag_name`, `m_x_c_actionable_hourly_agg__description`, `m_x_c_actionable_hourly_agg__device_name`)',
              [],
              {}
            ]
          }
        ],
        [
          [
            {
              refresh_key: null
            }
          ]
        ]
      ];

      // The function should complete without hanging (timeout will fail the test if it hangs)
      const result = version(complexCacheKey);
      expect(result).toBeTruthy();
      expect(typeof result).toBe('string');
      expect(result.length).toBe(8);
    });

    test('should handle inputs that produce high byte values in MD5 digest', () => {
      // Test various inputs to ensure unsigned bit operations work correctly
      const testCases = [
        'test',
        { key: 'value' },
        [1, 2, 3],
        'a'.repeat(1000),
        { nested: { deep: { value: 'test' } } },
      ];

      for (const input of testCases) {
        const result = version(input);
        expect(result).toBeTruthy();
        expect(typeof result).toBe('string');
        expect(result.length).toBe(8);
        // Verify the result only contains valid charset characters
        expect(result).toMatch(/^[a-z0-5]+$/);
      }
    });

    test('should produce same results as old implementation for backward compatibility', () => {
      // Old implementation (before the unsigned shift fix)
      // This would hang on certain inputs, but for inputs that don't trigger the bug,
      // it should produce the same results as the new implementation
      function oldVersion(cacheKey: unknown): string | null {
        let result = '';

        const hashCharset = 'abcdefghijklmnopqrstuvwxyz012345';
        const digestBuffer = crypto.createHash('md5').update(JSON.stringify(cacheKey)).digest();

        let residue = 0;
        let shiftCounter = 0;

        for (let i = 0; i < 5; i++) {
          const byte = digestBuffer.readUInt8(i);
          shiftCounter += 8;
          // eslint-disable-next-line operator-assignment,no-bitwise
          residue = (byte << (shiftCounter - 8)) | residue;

          // eslint-disable-next-line no-bitwise
          while (residue >> 5) {
            result += hashCharset.charAt(residue % 32);
            shiftCounter -= 5;
            // eslint-disable-next-line operator-assignment,no-bitwise
            residue = residue >> 5;
          }
        }

        result += hashCharset.charAt(residue % 32);

        return result;
      }

      // 20 hard-coded test cases with their expected version strings
      // These are keys that work correctly with both old and new implementations
      const testCases: Array<{ key: unknown; expected: string }> = [
        { key: 'simple_string', expected: 'lyidb3bl' },
        { key: 'hello_world', expected: 'sz1y5yvi' },
        { key: 'test_key_123', expected: 'tpsualal' },
        { key: ['array', 'of', 'strings'], expected: 'sbll5p55' },
        { key: { name: 'object', value: 42 }, expected: 'sq5wacbz' },
        { key: [1, 2, 3, 4, 5], expected: 'sercayat' },
        { key: { nested: { level: 2 } }, expected: '5hdmsxe4' },
        { key: 'SELECT * FROM users', expected: 'bzasp2ee' },
        { key: ['CREATE TABLE test', ['param1', 'param2']], expected: 'ghze1maw' },
        { key: { sql: 'SELECT 1', params: [] }, expected: 'crhopprj' },
        { key: 'pre_aggregation_key_v1', expected: 'ldkocgfh' },
        { key: ['2024-01-01', '2024-12-31'], expected: 'oojrcwo3' },
        { key: { timezone: 'UTC', granularity: 'day' }, expected: 'es2subt' },
        { key: 'cube_query_cache_key', expected: 'zxeekgd0' },
        { key: [{ id: 1 }, { id: 2 }, { id: 3 }], expected: 'kxoosnjv' },
        { key: { dimensions: ['a', 'b'], measures: ['c'] }, expected: '1ppe4o4c' },
        { key: 'abcdefghijklmnopqrstuvwxyz', expected: 'aj4ij4kb' },
        { key: '0123456789', expected: 'wsidmvgj' },
        { key: { empty: {}, arr: [] }, expected: 'jvhxdtaj' },
        { key: ['mixed', 123, true, null, { x: 'y' }], expected: 'qzfgu32u' },
      ];

      for (const { key, expected } of testCases) {
        // Verify new implementation matches expected
        const newResult = version(key);
        expect(newResult).toBe(expected);

        // Verify old implementation also matches (proving backward compatibility)
        const oldResult = oldVersion(key);
        expect(oldResult).not.toBeNull(); // Should not hang
        expect(oldResult).toBe(expected);
      }
    });
  });

  describe('loadFromRefreshGroupSnapshot', () => {
    const groupOf = (preAggregation: PreAggregationDescription) => PreAggregations.refreshGroupKeyDescriptions(preAggregation)[0];

    class TestPreAggregations extends PreAggregations {
      public static partitionRange(preAggregation: PreAggregationDescription, partitionTableName: string): QueryDateRange | undefined {
        return super.partitionRange(preAggregation, partitionTableName);
      }

      public async setRefreshGroupSnapshot(preAggregation: RefreshGroupKeyDescription, groupVersion: string, snapshot: RefreshGroupSnapshot): Promise<void> {
        return super.setRefreshGroupSnapshot(preAggregation, groupVersion, snapshot);
      }

      // As the refresh worker does: the snapshot of the group's version
      public async writeRefreshGroupSnapshot(preAggregation: PreAggregationDescription, snapshot: RefreshGroupSnapshot, index = 0): Promise<void> {
        const group = PreAggregations.refreshGroupKeyDescriptions(preAggregation)[index];
        await this.setRefreshGroupSnapshot(group, group.refreshGroup.version, snapshot);
      }

      public cachedRefreshGroupTableLists(): string[] {
        return [...this.refreshGroupTablesCache.keys()];
      }

      public isBuildDependency(list: PreAggregationDescription[], index: number): boolean {
        return super.isBuildDependency(list, index);
      }

      public async loadFromRefreshGroupSnapshot(
        preAggregation: PreAggregationDescription,
        loadCache: PreAggregationLoadCache,
      ): Promise<(LoadPreAggregationResult & { partitionStarts?: string[] }) | null> {
        return super.loadFromRefreshGroupSnapshot(preAggregation, loadCache);
      }

      public async resolveWatermarks(
        queries: WatermarkQueries | undefined,
        loadCache: PreAggregationLoadCache,
        queryBody: QueryBody,
        known: WatermarkValues,
      ): Promise<WatermarkValues> {
        return super.resolveWatermarks(queries, loadCache, queryBody, known);
      }
    }

    class TestLoadCache extends PreAggregationLoadCache {
      public existingTables: string[] = [];

      public async getVersionEntries(): Promise<VersionEntriesObj> {
        return {
          // Each table's build covers its month up to the 28th, and later months were built later
          versionEntries: this.existingTables.map(t => ({
            table_name: t,
            content_version: 'c',
            structure_version: 's',
            last_updated_at: 1,
            build_range_end: t.replace(/.*(\d{4})(\d{2})01$/, '$1-$2-28T23:59:59.999'),
          })),
          byStructure: {},
          byContent: {},
          byTableName: {},
        };
      }
    }

    const months = ['2024-01', '2024-02', '2024-03'];
    const description = (overrides: Partial<PreAggregationDescription> = {}) => partialMock<PreAggregationDescription>({
      preAggregationsSchema: 'stb_pre_aggregations',
      tableName: 'stb_pre_aggregations.orders_daily',
      loadSql: ['CREATE TABLE stb_pre_aggregations.orders_daily AS SELECT 1', []],
      partitionGranularity: 'month',
      timestampPrecision: 3,
      refreshGroups: [{ id: 'orders.etl', invalidateKeyQueries: [], version: 'v1' }],
      ...overrides,
    });
    const partition = (month: string) => `stb_pre_aggregations.orders_daily${month.replace('-', '')}01`;
    const target = (month: string) => `${partition(month)}_c_s_1`;

    let preAggregations: TestPreAggregations;
    let loadCache: TestLoadCache;

    beforeEach(async () => {
      preAggregations = new TestPreAggregations('TEST', mockDriverFactory!, () => undefined, queryCache!, {});
      loadCache = new TestLoadCache(mockDriverFactory!, queryCache!, preAggregations, { dataSource: 'default' });
      loadCache.existingTables = months.map(partition);
      await preAggregations.writeRefreshGroupSnapshot(description(), {
        refreshKeyValues: [[{ refresh_key: 1 }]],
        updatedAt: 1,
        checkedAt: 1,
        preAggregations: {
          'stb_pre_aggregations.orders_daily': {
            structureVersion: getStructureVersion(description()),
            tables: months.map(target),
          },
        },
      });
    });

    test('serves a union of the partitions a date range overlaps', async () => {
      const result = await preAggregations.loadFromRefreshGroupSnapshot(
        description({ matchedTimeDimensionDateRange: ['2024-01-15T00:00:00.000', '2024-02-10T00:00:00.000'] }),
        loadCache,
      );
      expect(result).toMatchObject({
        targetTableName: `(SELECT * FROM ${target('2024-01')} UNION ALL SELECT * FROM ${target('2024-02')})`,
        isMultiTableUnion: true,
        buildRangeEnd: '2024-02-28T23:59:59.999',
      });
    });

    describe('of a pre-aggregation in two groups', () => {
      const inTwoGroups = () => description({
        refreshGroups: [{ id: 'orders.etl', invalidateKeyQueries: [], version: 'v1' }, { id: 'orders.sales', invalidateKeyQueries: [], version: 'v1' }],
      });
      const writeSales = (tables: string[]) => preAggregations.writeRefreshGroupSnapshot(inTwoGroups(), {
        refreshKeyValues: [[{ refresh_key: 5 }]],
        updatedAt: 1,
        checkedAt: 1,
        preAggregations: {
          'stb_pre_aggregations.orders_daily': { structureVersion: getStructureVersion(inTwoGroups()), tables },
        },
      }, 1);

      beforeEach(async () => {
        // The first group's snapshot, of the group's own version
        await preAggregations.writeRefreshGroupSnapshot(inTwoGroups(), {
          refreshKeyValues: [[{ refresh_key: 1 }]],
          updatedAt: 1,
          checkedAt: 1,
          preAggregations: {
            'stb_pre_aggregations.orders_daily': { structureVersion: getStructureVersion(inTwoGroups()), tables: months.map(target) },
          },
        });
      });

      test('serves the tables both groups name', async () => {
        await writeSales([...months].reverse().map(target));
        expect(await preAggregations.loadFromRefreshGroupSnapshot(inTwoGroups(), loadCache)).toMatchObject({
          targetTableName: `(${months.map(m => `SELECT * FROM ${target(m)}`).join(' UNION ALL ')})`,
        });
      });

      test('loads as usual while the groups name different tables', async () => {
        await writeSales(['stb_pre_aggregations.orders_daily20240101_c_s_2', ...months.slice(1).map(target)]);
        expect(await preAggregations.loadFromRefreshGroupSnapshot(inTwoGroups(), loadCache)).toBeNull();
      });

      test('loads as usual until each group has a snapshot', async () => {
        expect(await preAggregations.loadFromRefreshGroupSnapshot(inTwoGroups(), loadCache)).toBeNull();
      });

      describe('refreshGroupPartitionStatuses', () => {
        const status = async (structureVersion = 's') => (await preAggregations.refreshGroupPartitionStatuses([{
          refreshGroups: inTwoGroups().refreshGroups!,
          partitionTableName: partition('2024-02'),
          structureVersion,
          timezone: 'UTC',
          preAggregationsSchema: 'stb_pre_aggregations',
        }]))[0];

        test('names the table both groups serve, and each group\'s watermark', async () => {
          await writeSales(months.map(target));
          expect(await status()).toEqual({
            servedTable: target('2024-02'),
            refreshGroups: [
              { id: 'orders.etl', snapshot: { watermark: '1', updatedAt: 1, table: target('2024-02') } },
              { id: 'orders.sales', snapshot: { watermark: '5', updatedAt: 1, table: target('2024-02') } },
            ],
          });
        });

        test('serves none while the groups name different tables', async () => {
          await writeSales(['stb_pre_aggregations.orders_daily20240101_c_s_2', ...months.slice(1).map(target)]);
          expect((await status()).servedTable).toBeNull();
        });

        test('serves none until each group has a snapshot', async () => {
          expect(await status()).toEqual({
            servedTable: null,
            refreshGroups: [
              { id: 'orders.etl', snapshot: { watermark: '1', updatedAt: 1, table: target('2024-02') } },
              { id: 'orders.sales' },
            ],
          });
        });

        test('serves none once the structure changed', async () => {
          await writeSales(months.map(target));
          expect((await status('s2')).servedTable).toBeNull();
        });

        test('names the newest table of the current structure and the watermark each group recorded for it', async () => {
          const entry = (contentVersion: string, structureVersion: string, lastUpdatedAt: number) => ({
            table_name: partition('2024-02'), content_version: contentVersion, structure_version: structureVersion, last_updated_at: lastUpdatedAt,
          });
          const newest = `${partition('2024-02')}_c2_s_3`;
          await preAggregations.setRefreshGroupTableKeyValues(newest, 'orders.etl', [[{ refresh_key: 2 }]]);
          // A newer table of another structure isn't the partition's newest
          await preAggregations.setRefreshGroupTableKeyValues(`${partition('2024-02')}_c3_s2_4`, 'orders.etl', [[{ refresh_key: 3 }]]);

          const [result] = await preAggregations.refreshGroupPartitionStatuses([{
            refreshGroups: inTwoGroups().refreshGroups!,
            partitionTableName: partition('2024-02'),
            structureVersion: 's',
            versionEntries: [entry('c', 's', 1), entry('c3', 's2', 4), entry('c2', 's', 3)],
            timezone: 'UTC',
            preAggregationsSchema: 'stb_pre_aggregations',
          }]);
          expect(result.refreshGroups).toEqual([
            {
              id: 'orders.etl',
              snapshot: { watermark: '1', updatedAt: 1, table: target('2024-02') },
              newestTable: { table: newest, watermark: '2' },
            },
            // No value recorded for the table in this group
            { id: 'orders.sales', newestTable: { table: newest } },
          ]);
        });

        test('skips tables being built or whose build failed, as the snapshot check does', async () => {
          const entry = (contentVersion: string, lastUpdatedAt: number) => ({
            table_name: partition('2024-02'), content_version: contentVersion, structure_version: 's', last_updated_at: lastUpdatedAt,
          });
          const built = `${partition('2024-02')}_c1_s_1`;
          const failed = `${partition('2024-02')}_c2_s_2`;
          const building = `${partition('2024-02')}_c3_s_3`;
          // A build records the group's values as it starts
          await preAggregations.setRefreshGroupTableKeyValues(built, 'orders.etl', [[{ refresh_key: 1 }]]);
          await preAggregations.setRefreshGroupTableKeyValues(failed, 'orders.etl', [[{ refresh_key: 2 }]]);
          await preAggregations.setRefreshGroupTableKeyValues(building, 'orders.etl', [[{ refresh_key: 2 }]]);
          await preAggregations.setPreAggregationBuildStatus(failed, { status: 'failure', error: 'boom' });
          await preAggregations.setPreAggregationBuildStatus(building, { status: 'building', startedAt: Date.now() });

          const [result] = await preAggregations.refreshGroupPartitionStatuses([{
            refreshGroups: inTwoGroups().refreshGroups!,
            partitionTableName: partition('2024-02'),
            structureVersion: 's',
            versionEntries: [entry('c3', 3), entry('c1', 1), entry('c2', 2)],
            timezone: 'UTC',
            preAggregationsSchema: 'stb_pre_aggregations',
          }]);
          expect(result.refreshGroups[0].newestTable).toEqual({ table: built, watermark: '1' });
        });

        test('reads the newest tables\' records in batches', async () => {
          let inFlight = 0;
          let maxInFlight = 0;
          const read = jest.spyOn(preAggregations, 'getRefreshGroupTableKeyValues').mockImplementation(async () => {
            inFlight++;
            maxInFlight = Math.max(maxInFlight, inFlight);
            await new Promise(resolve => setTimeout(resolve, 1));
            inFlight--;
            return null;
          });
          let statusesInFlight = 0;
          let maxStatusesInFlight = 0;
          const buildStatus = jest.spyOn(preAggregations, 'getPreAggregationBuildStatus').mockImplementation(async () => {
            statusesInFlight++;
            maxStatusesInFlight = Math.max(maxStatusesInFlight, statusesInFlight);
            await new Promise(resolve => setTimeout(resolve, 1));
            statusesInFlight--;
            return null;
          });

          try {
            await preAggregations.refreshGroupPartitionStatuses(Array.from({ length: 120 }, (_, i) => ({
              refreshGroups: inTwoGroups().refreshGroups!,
              partitionTableName: `${partition('2024-02')}_${i}`,
              structureVersion: 's',
              versionEntries: [{ table_name: `${partition('2024-02')}_${i}`, content_version: 'c', structure_version: 's', last_updated_at: 1 }],
              timezone: 'UTC',
              preAggregationsSchema: 'stb_pre_aggregations',
            })));
            expect(read).toHaveBeenCalledTimes(240);
            expect(maxInFlight).toBe(50);
            expect(buildStatus).toHaveBeenCalledTimes(120);
            expect(maxStatusesInFlight).toBe(50);
          } finally {
            read.mockRestore();
            buildStatus.mockRestore();
          }
        });

        test('names no newest table for a partition with no table of its current structure', async () => {
          expect((await status()).refreshGroups.every(group => !('newestTable' in group))).toBe(true);
        });
      });
    });

    test('keeps a snapshot per watermark query, as security contexts can render it apart', async () => {
      const ofTenant = (tenant: string, overrides: Partial<PreAggregationDescription> = {}) => description({
        refreshGroups: [{ id: 'orders.etl', invalidateKeyQueries: [['SELECT MAX(loaded_at) FROM loads WHERE tenant = ?', [tenant]]], version: `v_${tenant}` }],
        ...overrides,
      });
      for (const [tenant, month] of [['a', '2024-01'], ['b', '2024-02']]) {
        await preAggregations.writeRefreshGroupSnapshot(ofTenant(tenant), {
          refreshKeyValues: [[{ loaded_at: tenant }]],
          updatedAt: 2,
          checkedAt: 2,
          preAggregations: {
            'stb_pre_aggregations.orders_daily': { structureVersion: getStructureVersion(ofTenant(tenant)), tables: [target(month)] },
          },
        });
      }

      // Tenant a's query isn't served the tables tenant b's refresh recorded last
      const range = { matchedTimeDimensionDateRange: ['2024-01-01T00:00:00.000', '2024-02-28T23:59:59.999'] as [string, string] };
      expect((await preAggregations.loadFromRefreshGroupSnapshot(ofTenant('a', range), loadCache))?.targetTableName).toEqual(target('2024-01'));
      expect((await preAggregations.loadFromRefreshGroupSnapshot(ofTenant('b', range), loadCache))?.targetTableName).toEqual(target('2024-02'));
    });

    test('keeps a snapshot per time zone, as partition bounds shift with it', async () => {
      const inNewYork = description({ timezone: 'America/New_York' });
      await preAggregations.writeRefreshGroupSnapshot(inNewYork, {
        refreshKeyValues: [[{ refresh_key: 2 }]],
        updatedAt: 2,
        checkedAt: 2,
        preAggregations: {
          'stb_pre_aggregations.orders_daily': { structureVersion: getStructureVersion(inNewYork), tables: [target('2024-03')] },
        },
      });

      const range = { matchedTimeDimensionDateRange: ['2024-01-15T00:00:00.000', '2024-01-20T00:00:00.000'] as [string, string] };
      expect((await preAggregations.loadFromRefreshGroupSnapshot(description(range), loadCache))?.targetTableName).toEqual(target('2024-01'));
      expect((await preAggregations.loadFromRefreshGroupSnapshot(description({ ...range, timezone: 'America/New_York' }), loadCache))?.targetTableName)
        .not.toEqual(target('2024-01'));
    });

    test('resolves the tables of each usage by its own date range', async () => {
      const result = await preAggregations.loadFromRefreshGroupSnapshot(
        description({
          matchedTimeDimensionDateRange: ['2024-01-01T00:00:00.000', '2024-03-28T23:59:59.999'],
          usageMapping: {
            a: { dateRange: ['2024-03-01T00:00:00.000', '2024-03-05T00:00:00.000'] },
            b: {},
          },
        }),
        loadCache,
      );
      expect(result?.usageTargetTableNames).toEqual({
        a: target('2024-03'),
        b: `(${months.map(m => `SELECT * FROM ${target(m)}`).join(' UNION ALL ')})`,
      });
    });

    test('leaves out a snapshot table that no longer exists', async () => {
      loadCache.existingTables = loadCache.existingTables.slice(1);
      const result = await preAggregations.loadFromRefreshGroupSnapshot(
        description({ matchedTimeDimensionDateRange: ['2024-01-01T00:00:00.000', '2024-02-10T00:00:00.000'] }),
        loadCache,
      );
      expect(result?.targetTableName).toEqual(target('2024-02'));
    });

    test('takes the range of a partition from the date its table name ends with', () => {
      const range = (partitionGranularity: string | undefined, suffix: string) => TestPreAggregations.partitionRange(
        description({ partitionGranularity }),
        `stb_pre_aggregations.orders_daily${suffix}`,
      );
      expect(range('month', '20240201')).toEqual(['2024-02-01T00:00:00.000', '2024-02-29T23:59:59.999']);
      expect(range('week', '20240115')).toEqual(['2024-01-15T00:00:00.000', '2024-01-21T23:59:59.999']);
      expect(range('hour', '2024011512')).toEqual(['2024-01-15T12:00:00.000', '2024-01-15T12:59:59.999']);
      expect(range('minute', '202401151230')).toEqual(['2024-01-15T12:30:00.000', '2024-01-15T12:30:59.999']);
      expect(range(undefined, '')).toBeUndefined();
    });

    test('falls back to the usual loading without any snapshot table', async () => {
      loadCache.existingTables = [];
      expect(await preAggregations.loadFromRefreshGroupSnapshot(description(), loadCache)).toBeNull();
    });

    test('serves a query from the snapshot, but not a build that reads the pre-aggregation', async () => {
      const originalSql = description({
        tableName: 'stb_pre_aggregations.orders_source',
        partitionGranularity: undefined,
        type: 'originalSql',
      });
      const rollup = partialMock<PreAggregationDescription>({
        preAggregationsSchema: 'stb_pre_aggregations',
        tableName: 'stb_pre_aggregations.orders_rollup',
        loadSql: ['CREATE TABLE stb_pre_aggregations.orders_rollup AS SELECT count(*) FROM stb_pre_aggregations.orders_source', []],
      });
      const loadFromSnapshot = jest.spyOn(preAggregations, 'loadFromRefreshGroupSnapshot').mockResolvedValue(null);
      const load = jest.spyOn(PreAggregationPartitionRangeLoader.prototype, 'loadPreAggregations').mockResolvedValue({
        targetTableName: 'loaded', refreshKeyValues: [], lastUpdatedAt: 1, buildRangeEnd: '',
      });

      try {
        await preAggregations.loadAllPreAggregationsIfNeeded({ preAggregations: [originalSql], requestId: 'read' });
        expect(loadFromSnapshot).toHaveBeenCalledTimes(1);

        loadFromSnapshot.mockClear();
        await preAggregations.loadAllPreAggregationsIfNeeded({ preAggregations: [originalSql, rollup], requestId: 'build' });
        expect(loadFromSnapshot).not.toHaveBeenCalled();
        expect(load).toHaveBeenCalledTimes(3);
      } finally {
        loadFromSnapshot.mockRestore();
        load.mockRestore();
      }
    });

    test('builds a pre-aggregation with the current watermark while another one of the group is served from the snapshot', async () => {
      const watermarks = { 'orders.etl': { query: ['SELECT max(loaded_at) FROM loads', []] as QueryWithParams, version: 'v1' } };
      const served = description({ watermarks });
      const built = description({
        tableName: 'stb_pre_aggregations.orders_total',
        partitionGranularity: undefined,
        loadSql: ['CREATE TABLE stb_pre_aggregations.orders_total AS SELECT ?', [watermarkParam('orders.etl')]],
        watermarks,
      });
      const resolve = jest.spyOn(preAggregations, 'resolveWatermarks')
        .mockImplementation(async (_queries, _loadCache, _queryBody, known) => ({ 'orders.etl': 'new', ...known }));
      const loadFromSnapshot = jest.spyOn(preAggregations, 'loadFromRefreshGroupSnapshot').mockImplementation(async p => (
        p.tableName === served.tableName
          ? { targetTableName: target(months[0]), refreshKeyValues: [], lastUpdatedAt: 1, buildRangeEnd: '' }
          : null
      ));
      const loadedSql: QueryWithParams[] = [];
      const load = jest.spyOn(PreAggregationPartitionRangeLoader.prototype, 'loadPreAggregations').mockImplementation(function loadPreAggregations(this: { preAggregation: PreAggregationDescription }) {
        loadedSql.push(this.preAggregation.loadSql);
        return Promise.resolve({ targetTableName: 'loaded', refreshKeyValues: [], lastUpdatedAt: 1, buildRangeEnd: '' });
      });

      try {
        const { values } = await preAggregations.loadAllPreAggregationsIfNeeded({
          preAggregations: [served, built],
          values: [watermarkParam('orders.etl')],
          watermarks,
          requestId: 'mixed',
        });
        // The served watermark never reaches a description that builds: its version comes from the current one
        expect(loadedSql).toEqual([['CREATE TABLE stb_pre_aggregations.orders_total AS SELECT ?', ['new']]]);
        // The query reads the watermark of the tables the snapshot serves it
        expect(values).toEqual(['1']);
      } finally {
        resolve.mockRestore();
        loadFromSnapshot.mockRestore();
        load.mockRestore();
      }
    });

    describe('of a rollup that falls back to the data source outside its build range', () => {
      // The snapshot holds 2024-01 to 2024-03, and the build range has since moved on to 2024-04
      const query = (matchedTimeDimensionDateRange: QueryDateRange) => preAggregations.loadAllPreAggregationsIfNeeded({
        preAggregations: [description({
          fallbackToSourceOutsideBuildRange: true,
          matchedTimeDimensionDateRange,
          timezone: 'UTC',
        })],
        sourceFallbackQuery: { sql: ['SELECT 1', []], external: false, preAggregations: [], cacheKeyQueries: { queries: [] } },
        requestId: 'snapshot fallback',
      });
      let loadFromSnapshot: jest.SpyInstance;
      let loadBuildRange: jest.SpyInstance;
      let load: jest.SpyInstance;

      beforeEach(() => {
        loadFromSnapshot = jest.spyOn(preAggregations, 'loadFromRefreshGroupSnapshot').mockResolvedValue({
          targetTableName: 'snapshot',
          refreshKeyValues: [],
          lastUpdatedAt: 1,
          buildRangeEnd: '',
          partitionStarts: months.map(m => `${m}-01T00:00:00.000`),
        });
        loadBuildRange = jest.spyOn(PreAggregationPartitionRangeLoader.prototype, 'loadBuildRange')
          .mockResolvedValue(['2024-01-01T00:00:00.000', '2024-04-30T23:59:59.999']);
        load = jest.spyOn(PreAggregationPartitionRangeLoader.prototype, 'loadPreAggregations');
      });

      afterEach(() => {
        loadFromSnapshot.mockRestore();
        loadBuildRange.mockRestore();
        load.mockRestore();
      });

      test('serves a date range whose partitions the snapshot holds', async () => {
        const { preAggregationsTablesToTempTables, sourceFallback } = await query(['2024-02-01T00:00:00.000', '2024-03-15T23:59:59.999']);
        expect(sourceFallback).toBeFalsy();
        expect(preAggregationsTablesToTempTables[0][1].targetTableName).toEqual('snapshot');
        expect(preAggregationsTablesToTempTables[0][1]).not.toHaveProperty('partitionStarts');
      });

      test('falls back for a date range with a partition the snapshot lacks', async () => {
        const { sourceFallback } = await query(['2024-03-15T00:00:00.000', '2024-04-10T23:59:59.999']);
        expect(sourceFallback).toBe(true);
        expect(load).not.toHaveBeenCalled();
      });

      test('falls back for a date range past the end its last partition was built to', async () => {
        // March was last built while the build range ended on the 10th
        loadFromSnapshot.mockResolvedValue({
          targetTableName: 'snapshot',
          refreshKeyValues: [],
          lastUpdatedAt: 1,
          buildRangeEnd: '2024-03-10T23:59:59.999Z',
          partitionStarts: months.map(m => `${m}-01T00:00:00.000`),
        });
        expect((await query(['2024-03-01T00:00:00.000', '2024-03-10T23:59:59.999'])).sourceFallback).toBeFalsy();
        expect((await query(['2024-03-01T00:00:00.000', '2024-03-15T23:59:59.999'])).sourceFallback).toBe(true);
        expect(load).not.toHaveBeenCalled();
      });
    });

    test('loads a rollup a query reaches through a rollup_lambda as usual', async () => {
      // The lambda unions the rollup with live source data, so it can't be served at the group's state
      const loadFromSnapshot = jest.spyOn(preAggregations, 'loadFromRefreshGroupSnapshot');
      const load = jest.spyOn(PreAggregationPartitionRangeLoader.prototype, 'loadPreAggregations').mockResolvedValue({
        targetTableName: 'loaded', refreshKeyValues: [], lastUpdatedAt: 1, buildRangeEnd: '',
      });

      try {
        const { preAggregationsTablesToTempTables } = await preAggregations.loadAllPreAggregationsIfNeeded({
          preAggregations: [description({ rollupLambdaId: 'orders.lambda' })],
          requestId: 'lambda',
        });
        expect(loadFromSnapshot).not.toHaveBeenCalled();
        expect(preAggregationsTablesToTempTables[0][1].targetTableName).toEqual('loaded');
      } finally {
        loadFromSnapshot.mockRestore();
        load.mockRestore();
      }
    });

    test('keeps the group key record of each table it serves', async () => {
      const daily = description({ refreshGroups: [{ id: 'orders.etl', invalidateKeyQueries: [['SELECT 1', []]], version: 'v1' }] });
      const loadAll = jest.spyOn(preAggregations, 'loadAllPreAggregationsIfNeeded').mockImplementation(async ({ preAggregations: list }) => ({
        preAggregationsTablesToTempTables: list.map(p => [p.tableName, {
          targetTableName: `${p.tableName}_c_s_1`,
          refreshKeyValues: [[{ refresh_key: 2 }]],
          refreshGroupKeyValues: { 'orders.etl': [[{ refresh_key: 2 }]] },
          lastUpdatedAt: 1,
          buildRangeEnd: '2024-01-28T23:59:59.999',
          versionStatus: 'done',
        }]),
        values: null,
      }));

      try {
        const snapshot = await preAggregations.updateRefreshGroupSnapshot(
          daily.refreshGroups![0],
          [{ preAggregation: daily, partitions: [daily] }],
          'check',
        );
        expect(loadAll).toHaveBeenCalledTimes(1);
        expect(loadAll.mock.calls[0][0].preAggregations).toEqual([daily]);
        expect(snapshot?.preAggregations['stb_pre_aggregations.orders_daily'].tables)
          .toEqual(['stb_pre_aggregations.orders_daily_c_s_1']);
        // A table the group serves keeps the record of its group key values
        expect(await preAggregations.getRefreshGroupTableKeyValues('stb_pre_aggregations.orders_daily_c_s_1', 'orders.etl'))
          .toEqual([[{ refresh_key: 2 }]]);
      } finally {
        loadAll.mockRestore();
      }
    });

    test('matches a group key value the driver returns as a date with the one recorded for another table', async () => {
      const daily = description({ refreshGroups: [{ id: 'orders.etl', invalidateKeyQueries: [['SELECT 1', []]], version: 'v1' }] });
      const total = description({
        tableName: 'stb_pre_aggregations.orders_total',
        partitionGranularity: undefined,
        refreshGroups: [{ id: 'orders.etl', invalidateKeyQueries: [['SELECT 1', []]], version: 'v1' }],
      });
      const groupKey = new Date('2024-01-01T00:00:00.000Z');
      // As its build records it, with the in-memory cache driver keeping what it is given
      await preAggregations.setRefreshGroupTableKeyValues('stb_pre_aggregations.orders_total_c_s_1', 'orders.etl', [[{ refresh_key: groupKey }]]);
      const loadAll = jest.spyOn(preAggregations, 'loadAllPreAggregationsIfNeeded').mockImplementation(async ({ preAggregations: list }) => ({
        preAggregationsTablesToTempTables: list.map(p => [p.tableName, p.tableName === daily.tableName ? {
          targetTableName: `${p.tableName}_c_s_1`,
          refreshKeyValues: [[{ refresh_key: groupKey }]],
          refreshGroupKeyValues: { 'orders.etl': [[{ refresh_key: groupKey }]] },
          lastUpdatedAt: 1,
          buildRangeEnd: '2024-01-28T23:59:59.999',
          versionStatus: 'done',
        } : {
          targetTableName: `${p.tableName}_c_s_2`,
          refreshKeyValues: [[{ refresh_key: groupKey }]],
          lastUpdatedAt: 2,
          buildRangeEnd: '2024-01-28T23:59:59.999',
          versionStatus: 'outdated',
          latestBuilt: { targetTableName: `${p.tableName}_c_s_1`, lastUpdatedAt: 1, buildRangeEnd: '2024-01-28T23:59:59.999' },
        }]),
        values: null,
      }));

      try {
        const snapshot = await preAggregations.updateRefreshGroupSnapshot(
          daily.refreshGroups![0],
          [{ preAggregation: daily, partitions: [daily] }, { preAggregation: total, partitions: [total] }],
          'dates',
        );
        expect(snapshot?.refreshKeyValues).toEqual([[{ refresh_key: groupKey.toISOString() }]]);
        expect(snapshot?.preAggregations['stb_pre_aggregations.orders_total'].tables)
          .toEqual(['stb_pre_aggregations.orders_total_c_s_1']);
      } finally {
        loadAll.mockRestore();
      }
    });

    test('a query no snapshot table serves reads the watermark its group last finished a refresh with', async () => {
      const watermarkQuery: QueryWithParams = ['SELECT max(loaded_at) FROM loads', []];
      // A group with no snapshot yet
      const daily = description({ refreshGroups: [{ id: 'orders.load', invalidateKeyQueries: [watermarkQuery], version: 'v1' }] });
      const finished = [{ max: '2024-02-01T00:00:00.000Z' }];
      const query = (groupVersion = 'v1') => preAggregations.loadAllPreAggregationsIfNeeded({
        values: [watermarkParam('orders.load')],
        watermarks: { 'orders.load': { query: watermarkQuery, version: groupVersion } },
        watermarkScope: { preAggregationsSchema: 'stb_pre_aggregations' },
        requestId: 'cube-sql',
      });

      // Until the group finishes a refresh, the query reads its current watermark
      const current = await query();
      expect(mockDriver!.executedQueries).toEqual([watermarkQuery[0]]);
      mockDriver!.executedQueries = [];

      const loadAll = jest.spyOn(preAggregations, 'loadAllPreAggregationsIfNeeded').mockImplementation(async ({ preAggregations: list }) => ({
        preAggregationsTablesToTempTables: list.map(p => [p.tableName, {
          targetTableName: `${p.tableName}_c_s_1`,
          refreshKeyValues: [finished],
          refreshGroupKeyValues: { 'orders.load': [finished] },
          lastUpdatedAt: 1,
          buildRangeEnd: '2024-01-28T23:59:59.999',
          versionStatus: 'done',
        }]),
        values: null,
      }));

      try {
        await preAggregations.updateRefreshGroupSnapshot(daily.refreshGroups![0], [{ preAggregation: daily, partitions: [daily] }], 'finished');
      } finally {
        loadAll.mockRestore();
      }

      // Read without the snapshot, which names every table of the group
      const gets = jest.spyOn(queryCache!.getCacheDriver(), 'get');
      let values: unknown[];

      try {
        ({ values } = await query());
        expect(gets).not.toHaveBeenCalledWith(preAggregations.refreshGroupSnapshotKey(groupOf(daily), 'v1'));
      } finally {
        gets.mockRestore();
      }
      expect(values).toEqual([watermarkValueFromResult(finished)]);
      expect(values).not.toEqual(current.values);
      expect(mockDriver!.executedQueries).toEqual([]);

      // A new version of the group, as after a model change, has finished no refresh yet
      expect((await query('changed')).values).toEqual(current.values);
    });

    test('writes an unchanged snapshot again only once half of its lifetime has passed', async () => {
      const daily = description({ refreshGroups: [{ id: 'orders.idle', invalidateKeyQueries: [['SELECT max(loaded_at) FROM loads', []]], version: 'v1' }] });
      const loaded = [{ max: '2024-02-01T00:00:00.000Z' }];
      const loadAll = jest.spyOn(preAggregations, 'loadAllPreAggregationsIfNeeded').mockImplementation(async ({ preAggregations: list }) => ({
        preAggregationsTablesToTempTables: list.map(p => [p.tableName, {
          targetTableName: `${p.tableName}_c_s_1`,
          refreshKeyValues: [loaded],
          refreshGroupKeyValues: { 'orders.idle': [loaded] },
          lastUpdatedAt: 1,
          buildRangeEnd: '2024-01-28T23:59:59.999',
          versionStatus: 'done',
        }]),
        values: null,
      }));
      const members = [{ preAggregation: daily, partitions: [daily] }];
      const snapshotKey = preAggregations.refreshGroupSnapshotKey(groupOf(daily), daily.refreshGroups![0].version);
      const sets = jest.spyOn(queryCache!.getCacheDriver(), 'set');
      const now = jest.spyOn(Date.prototype, 'getTime');
      const snapshotWrites = () => sets.mock.calls.filter(([key]) => key === snapshotKey).length;

      try {
        const first = await preAggregations.updateRefreshGroupSnapshot(daily.refreshGroups![0], members, 'idle');
        expect(snapshotWrites()).toBe(1);

        // A pass that changes nothing keeps it as written
        expect(await preAggregations.updateRefreshGroupSnapshot(daily.refreshGroups![0], members, 'idle')).toEqual(first);
        expect(snapshotWrites()).toBe(1);

        // Half of its lifetime later, a pass renews it
        now.mockReturnValue(first!.updatedAt + getEnv('touchPreAggregationTimeout') * 1000 / 2);
        await preAggregations.updateRefreshGroupSnapshot(daily.refreshGroups![0], members, 'idle');
        expect(snapshotWrites()).toBe(2);
      } finally {
        now.mockRestore();
        sets.mockRestore();
        loadAll.mockRestore();
      }
    });

    test('keeps the tables of each snapshot, read again only once they change', async () => {
      const cacheDriver = queryCache!.getCacheDriver();
      expect(await preAggregations.refreshGroupSnapshotTables()).toEqual(months.map(target));
      const gets = jest.spyOn(cacheDriver, 'get');

      try {
        expect(await preAggregations.refreshGroupSnapshotTables()).toEqual(months.map(target));
        expect(gets).not.toHaveBeenCalled();
      } finally {
        gets.mockRestore();
      }

      // Of the snapshot's version, so the update replaces it
      const daily = description();
      const loadAll = jest.spyOn(preAggregations, 'loadAllPreAggregationsIfNeeded').mockImplementation(async ({ preAggregations: list }) => ({
        preAggregationsTablesToTempTables: list.map(p => [p.tableName, {
          targetTableName: `${p.tableName}_c_s_2`,
          refreshKeyValues: [[{ refresh_key: 2 }]],
          lastUpdatedAt: 2,
          buildRangeEnd: '2024-01-28T23:59:59.999',
          versionStatus: 'done',
        }]),
        values: null,
      }));

      const sets = jest.spyOn(cacheDriver, 'set');

      try {
        await preAggregations.updateRefreshGroupSnapshot(daily.refreshGroups![0], [{ preAggregation: daily, partitions: [daily] }], 'tables');
        // The replaced snapshot's tables are kept only as long as a query that read it can use them
        expect(sets).toHaveBeenCalledWith(expect.any(String), months.map(target), getEnv('dbQueryTimeout'));
      } finally {
        loadAll.mockRestore();
        sets.mockRestore();
      }
      expect(await preAggregations.refreshGroupSnapshotTables())
        .toEqual(expect.arrayContaining([...months.map(target), 'stb_pre_aggregations.orders_daily_c_s_2']));
    });

    test('waits for a worker holding the group\'s lock only when asked', async () => {
      const daily = description();
      const members = [{ preAggregation: daily, partitions: [daily] }];
      const loadAll = jest.spyOn(preAggregations, 'loadAllPreAggregationsIfNeeded').mockImplementation(async ({ preAggregations: list }) => ({
        preAggregationsTablesToTempTables: list.map(p => [p.tableName, {
          targetTableName: `${p.tableName}_c_s_2`,
          refreshKeyValues: [[{ refresh_key: 2 }]],
          lastUpdatedAt: 2,
          buildRangeEnd: '2024-01-28T23:59:59.999',
          versionStatus: 'done',
        }]),
        values: null,
      }));
      const withLock = jest.spyOn(queryCache!, 'withLock').mockResolvedValueOnce(false);

      try {
        expect(await preAggregations.updateRefreshGroupSnapshot(daily.refreshGroups![0], members, 'skips')).toBeNull();

        withLock.mockResolvedValueOnce(false);
        const snapshot = await preAggregations.updateRefreshGroupSnapshot(daily.refreshGroups![0], members, 'waits', undefined, true);
        expect(withLock).toHaveBeenCalledTimes(3);
        expect(snapshot!.preAggregations[daily.tableName].tables).toContain('stb_pre_aggregations.orders_daily_c_s_2');
      } finally {
        withLock.mockRestore();
        loadAll.mockRestore();
      }
    });

    test('forgets the tables of a snapshot once the store no longer lists it', async () => {
      await preAggregations.refreshGroupSnapshotTables();
      expect(preAggregations.cachedRefreshGroupTableLists()).toHaveLength(1);
      const keys = jest.spyOn(queryCache!.getCacheDriver(), 'keysStartingWith').mockResolvedValueOnce([]);

      try {
        expect(await preAggregations.refreshGroupSnapshotTables()).toEqual([]);
      } finally {
        keys.mockRestore();
      }
      expect(preAggregations.cachedRefreshGroupTableLists()).toEqual([]);
    });

    test('reads a snapshot\'s tables again when they expired as they were listed', async () => {
      const gets = jest.spyOn(queryCache!.getCacheDriver(), 'get').mockResolvedValueOnce(null);
      const tablesCache = jest.spyOn(LRUCache.prototype, 'get').mockReturnValue(undefined);

      try {
        expect(await preAggregations.refreshGroupSnapshotTables()).toEqual([]);
      } finally {
        tablesCache.mockRestore();
        gets.mockRestore();
      }
      expect(await preAggregations.refreshGroupSnapshotTables()).toEqual(months.map(target));
    });

    // Another worker writes a snapshot while this update checks the partitions
    const updateWithSnapshotWrittenMeanwhile = async (written: RefreshGroupSnapshot) => {
      const daily = description({ refreshGroups: [{ id: 'orders.etl', invalidateKeyQueries: [['SELECT 1', []]], version: 'v1' }] });
      const groupVersion = daily.refreshGroups![0].version;
      const loadAll = jest.spyOn(preAggregations, 'loadAllPreAggregationsIfNeeded').mockImplementation(async ({ preAggregations: list }) => {
        await preAggregations.setRefreshGroupSnapshot(groupOf(daily), groupVersion, written);
        return {
          preAggregationsTablesToTempTables: list.map(p => [p.tableName, {
            targetTableName: `${p.tableName}_c_s_1`,
            refreshKeyValues: [[{ refresh_key: 2 }]],
            lastUpdatedAt: 1,
            buildRangeEnd: '2024-01-28T23:59:59.999',
            versionStatus: 'done',
          }]),
          values: null,
        };
      });

      try {
        return {
          result: await preAggregations.updateRefreshGroupSnapshot(daily.refreshGroups![0], [{ preAggregation: daily, partitions: [daily] }], 'stale'),
          stored: await preAggregations.getRefreshGroupSnapshot(groupOf(daily)),
        };
      } finally {
        loadAll.mockRestore();
      }
    };

    test('keeps a snapshot another worker wrote from checks that started later', async () => {
      const newer: RefreshGroupSnapshot = {
        refreshKeyValues: [[{ refresh_key: 3 }]], updatedAt: 0, checkedAt: new Date().getTime() + 1000, preAggregations: {},
      };
      const { result, stored } = await updateWithSnapshotWrittenMeanwhile(newer);
      expect(result).toEqual(newer);
      expect(stored).toEqual(newer);
    });

    test('replaces a snapshot another worker wrote last from checks that started earlier', async () => {
      // Written after this update started, from checks that started before it
      const older: RefreshGroupSnapshot = {
        refreshKeyValues: [[{ refresh_key: 1 }]], updatedAt: new Date().getTime() + 1000, checkedAt: 0, preAggregations: {},
      };
      const { result, stored } = await updateWithSnapshotWrittenMeanwhile(older);
      expect(result).not.toEqual(older);
      expect(Object.keys(result!.preAggregations)).toHaveLength(1);
      expect(stored).toEqual(result);
    });

    test('keys a group\'s snapshot by the version the compiler gave the group', () => {
      const daily = description();
      const key = (preAggregation: PreAggregationDescription) => preAggregations.refreshGroupSnapshotKey(
        groupOf(preAggregation),
        preAggregation.refreshGroups![0].version,
      );
      expect(key(description({ refreshGroups: [{ id: 'orders.etl', invalidateKeyQueries: [], version: 'v2' }] }))).not.toEqual(key(daily));

      // A new watermark value keeps the group's snapshot key: it changes only the tables
      const readsWatermark = description({ loadSql: ['CREATE TABLE stb_pre_aggregations.orders_daily AS SELECT $1', [watermarkParam('orders.etl')]] });
      const withValue = (value: string) => replaceWatermarksInDescription(readsWatermark, { 'orders.etl': value });
      expect(key(withValue('w2'))).toEqual(key(withValue('w1')));
      expect(key(withValue('w1'))).toEqual(key(readsWatermark));
    });

    test('tells a pre-aggregation a later one is built from', () => {
      const withLoadSql = (tableName: string, sql = '') => partialMock<PreAggregationDescription>({ tableName, loadSql: [sql, []] });
      const list = [
        withLoadSql('s.orders'),
        withLoadSql('s.orders_by_day'),
        withLoadSql('s.rollup', 'SELECT * FROM s.orders_by_day'),
      ];
      expect([0, 1, 2].map(i => preAggregations.isBuildDependency(list, i))).toEqual([false, true, false]);
    });

    test('falls back to the usual loading after a structure change', async () => {
      expect(await preAggregations.loadFromRefreshGroupSnapshot(
        description({ loadSql: ['CREATE TABLE stb_pre_aggregations.orders_daily AS SELECT 2', []] }),
        loadCache,
      )).toBeNull();
    });
  });
});

describe('outsideBuildRange', () => {
  // The build range starts mid-January, and its first partition holds all of January
  const outside = (matchedTimeDimensionDateRange: QueryDateRange) => {
    const loader = createLoader(
      { partitionGranularity: 'month', fallbackToSourceOutsideBuildRange: true, matchedTimeDimensionDateRange },
      { sourceFallback: true },
    );
    jest.spyOn(loader, 'loadBuildRange').mockResolvedValue(['2024-01-15T00:00:00.000', '2024-03-31T23:59:59.999']);
    return loader.outsideBuildRange();
  };

  it('reads the pre-aggregation from the start of the first partition', async () => {
    expect(await outside(['2024-01-01T00:00:00.000', '2024-02-10T23:59:59.999'])).toBe(false);
  });

  it('falls back for a date range that starts before the first partition', async () => {
    expect(await outside(['2023-12-31T00:00:00.000', '2024-02-10T23:59:59.999'])).toBe(true);
  });

  it('falls back for a date range that ends after the build range', async () => {
    expect(await outside(['2024-03-01T00:00:00.000', '2024-04-01T23:59:59.999'])).toBe(true);
  });
});
