import { FROM_PARTITION_RANGE, MAX_SOURCE_ROW_LIMIT, TO_PARTITION_RANGE, type QueryDateRange } from '@cubejs-backend/shared';
import type { TableStructure } from '@cubejs-backend/base-driver';

import {
  PreAggregationLoadCache,
  PreAggregationLoader,
  PreAggregationPartitionRangeLoader,
  PreAggregations,
  QueryCache,
  QueryCacheOptions,
  type PreAggregationDescription,
  type PreAggsPartitionRangeLoaderOpts,
  type QueryWithParams,
} from '../../src';
import { partialMock, unusedDriverFactory } from './mocks';

// https://github.com/cube-js/cube/issues/9638
//
// Rollup lambda over a partitioned rollup, query (and CUBEJS_SCHEDULED_REFRESH_TIMEZONES) in
// Europe/Madrid, Postgres source whose `createdAt` column holds UTC timestamps. The latest row is
// 2025-05-30T23:59:59Z, i.e. 2025-05-31T01:59:59 in Madrid (UTC+2 in May).
//
// Reproduced end to end on v1.8.37 (Postgres + Cube Store, both planners): the batch layer is built
// up to the real max, but the lambda source query runs with
//   WHERE "createdAt" > '2025-05-31T03:59:59.000'::timestamptz
// so source rows in between (e.g. one inserted at 2025-05-31T01:00Z after the build) are never
// returned: count is 11 instead of 12.
//
// Two things combine:
// 1. The MAX build range query is generated with `AT TIME ZONE 'Europe/Madrid'`, so Postgres returns
//    the already-localized `2025-05-31T01:59:59.000` (timestamp without tz), but extractDate treats
//    it as UTC and localizes it again -> `2025-05-31T03:59:59.000`.
// 2. The lambda source query compares the raw UTC column with FROM_PARTITION_RANGE, but receives
//    the partition's buildRangeEnd as a local (Madrid) timestamp, without converting it to UTC.

const TIMEZONE = 'Europe/Madrid';
const TIMESTAMP_FORMAT = 'YYYY-MM-DDTHH:mm:ss.SSS';

class TestPartitionRangeLoader extends PreAggregationPartitionRangeLoader {
  public loadRangeQuery(rangeQuery: QueryWithParams, partitionRange?: QueryDateRange) {
    return super.loadRangeQuery(rangeQuery, partitionRange);
  }

  public partitionRanges(ignoreMatchedDateRange?: boolean) {
    return super.partitionRanges(ignoreMatchedDateRange);
  }

  public downloadLambdaTable(fromDate: string, lambdaTypes: TableStructure) {
    return super.downloadLambdaTable(fromDate, lambdaTypes);
  }
}

const description = (overrides: Partial<PreAggregationDescription> = {}): PreAggregationDescription => ({
  preAggregationId: 'Test.main',
  tableName: 'dev_pre_aggregations.test_main',
  timezone: TIMEZONE,
  timestampFormat: TIMESTAMP_FORMAT,
  timestampPrecision: 3,
  dataSource: 'default',
  partitionInvalidateKeyQueries: [],
  invalidateKeyQueries: [],
  preAggregationStartEndQueries: [
    ['select min(("test"."createdAt"::timestamptz AT TIME ZONE \'Europe/Madrid\')) from test AS "test"', [], {}],
    ['select max(("test"."createdAt"::timestamptz AT TIME ZONE \'Europe/Madrid\')) from test AS "test"', [], {}],
  ],
  loadSql: ['CREATE TABLE test_main AS SELECT * FROM test WHERE "createdAt" >= $1::timestamptz AND "createdAt" <= $2::timestamptz', [FROM_PARTITION_RANGE, TO_PARTITION_RANGE]],
  sql: ['SELECT * FROM test WHERE "createdAt" >= $1::timestamptz AND "createdAt" <= $2::timestamptz', [FROM_PARTITION_RANGE, TO_PARTITION_RANGE]],
  ...overrides,
} as unknown as PreAggregationDescription);

describe('Issue 9638: rollup lambda with a non-UTC timezone', () => {
  afterEach(() => {
    jest.restoreAllMocks();
  });

  test('build range from Postgres min/max (already AT TIME ZONE) is not localized twice', async () => {
    const loader = new TestPartitionRangeLoader(
      unusedDriverFactory,
      () => undefined,
      partialMock<QueryCache>({ options: {} as QueryCacheOptions }),
      partialMock<PreAggregations>({}),
      description({ partitionGranularity: undefined }),
      [],
      partialMock<PreAggregationLoadCache>({}),
      partialMock<PreAggsPartitionRangeLoaderOpts>({ maxPartitions: 10000, maxSourceRowLimit: 10000 }),
    );

    // What @cubejs-backend/postgres-driver returns for the generated min/max queries over the issue's
    // data: `timestamptz AT TIME ZONE 'Europe/Madrid'` yields a timestamp without time zone in Madrid
    // local time, formatted by timestampTypeParser without a `Z` suffix.
    jest.spyOn(loader, 'loadRangeQuery').mockImplementation(async (query: QueryWithParams) => (
      query[0].startsWith('select min')
        ? [{ min: '2025-01-15T11:23:45.000' }] // 2025-01-15T10:23:45Z, UTC+1 in January
        : [{ max: '2025-05-31T01:59:59.000' }] // 2025-05-30T23:59:59Z, UTC+2 in May
    ));

    expect(await loader.loadBuildRange()).toEqual(['2025-01-15T11:23:45.000', '2025-05-31T01:59:59.000']);
  });

  test('lambda source query starts at the UTC instant where the batch layer ends', async () => {
    // Local (Madrid) end of the last built partition == local max of the data.
    const buildRangeEnd = '2025-05-31T01:59:59.000';
    const renewQuery = jest.fn().mockResolvedValue({ data: { rowCount: 0, types: [], csvRows: '' } });

    const loader = new TestPartitionRangeLoader(
      unusedDriverFactory,
      () => undefined,
      partialMock<QueryCache>({ options: {} as QueryCacheOptions, renewQuery }),
      partialMock<PreAggregations>({}),
      description({
        partitionGranularity: 'month',
        rollupLambdaId: 'Test.lambda',
        lastRollupLambda: true,
        unionWithSourceData: true,
      }),
      [],
      partialMock<PreAggregationLoadCache>({ getTableColumnTypes: jest.fn().mockResolvedValue([{ name: 'test__created_at', type: 'timestamp' }]) }),
      partialMock<PreAggsPartitionRangeLoaderOpts>({
        maxPartitions: 10000,
        maxSourceRowLimit: 200000,
        lambdaQuery: {
          // As generated for the issue: the raw UTC column compared with FROM_PARTITION_RANGE.
          sqlAndParams: ['SELECT * FROM test WHERE ("test"."createdAt" > $1::timestamptz) GROUP BY 1, 2, 3 LIMIT $2', [FROM_PARTITION_RANGE, MAX_SOURCE_ROW_LIMIT]],
          cacheKeyQueries: [],
        },
      }),
    );

    jest.spyOn(loader, 'partitionRanges').mockResolvedValue({
      buildRange: ['2025-01-01T00:00:00.000', buildRangeEnd],
      partitionRanges: [['2025-05-01T00:00:00.000', buildRangeEnd]],
    });
    jest.spyOn(PreAggregationLoader.prototype, 'loadPreAggregation').mockResolvedValue({
      targetTableName: 'dev_pre_aggregations.test_main20250501_abc_def',
      refreshKeyValues: [],
      lastUpdatedAt: 1,
      buildRangeEnd,
    });

    await loader.loadPreAggregations();

    expect(renewQuery).toHaveBeenCalledTimes(1);
    const values = renewQuery.mock.calls[0][1];
    // 2025-05-31T01:59:59 in Madrid is 2025-05-30T23:59:59 UTC; passing the local value as-is
    // skips every source row between 23:59:59Z and 01:59:59Z.
    expect(values[0]).toEqual('2025-05-30T23:59:59.000');
  });
});
