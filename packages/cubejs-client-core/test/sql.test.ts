/**
 * @license MIT License
 * @copyright Cube Dev, Inc.
 * @fileoverview CubeApi.sql() result types for regular and multi-queries
 */

import { expectTypeOf, vi } from 'vitest';

import { CubeApi, DateRange, DeeplyReadonly, Query, SqlQuery, SqlQueryResult, TimeDimensionComparison } from '../src/index.js';
import HttpTransport from '../src/HttpTransport.js';
import { SqlQueryWrapper } from '../src/SqlQuery.js';

const sqlBody = (sql: string): SqlQueryWrapper => ({
  sql: {
    sql: [sql, []],
    aliasNameToMember: {},
    cacheKeyQueries: [],
    dataSource: 'default',
    external: false,
    preAggregations: [],
    rollupMatchResults: [],
  },
});

// Responds the way the API gateway does: one object for a regular query, an
// array for a blending or a compare date range query
const mockSqlResponse = (body: unknown) => vi
  .spyOn(HttpTransport.prototype, 'request')
  .mockImplementation(() => ({
    subscribe: (cb) => Promise.resolve(cb({
      status: 200,
      text: () => Promise.resolve(JSON.stringify(body)),
      json: () => Promise.resolve(body),
    } as any, async () => undefined as any)),
  }));

const plainQuery = { measures: ['orders.count'] };
const compareQuery = {
  measures: ['orders.count'],
  timeDimensions: [{
    dimension: 'orders.created_at',
    granularity: 'month',
    compareDateRange: ['last month', 'this month'],
  }],
};

describe('CubeApi.sql', () => {
  const cubeApi = new CubeApi('token', { apiUrl: 'http://localhost:4000/cubejs-api/v1' });

  afterEach(() => {
    vi.restoreAllMocks();
  });

  test('resolves with a SqlQuery for a regular query', async () => {
    mockSqlResponse(sqlBody('SELECT 1'));

    const result = await cubeApi.sql(plainQuery);

    expectTypeOf(result).toEqualTypeOf<SqlQuery>();
    expect(result).toBeInstanceOf(SqlQuery);
    expect(result.sql()).toBe('SELECT 1');
  });

  test('resolves with SqlQuery[] for an array of queries', async () => {
    mockSqlResponse([sqlBody('SELECT 1')]);

    const result = await cubeApi.sql([plainQuery]);

    expectTypeOf(result).toEqualTypeOf<SqlQuery[]>();
    // @ts-expect-error an array has no sql()
    expect(() => result.sql()).toThrow(TypeError);
    expect(result.map((q) => q.sql())).toEqual(['SELECT 1']);
  });

  test('resolves with SqlQuery[] for a compareDateRange query', async () => {
    mockSqlResponse([sqlBody('SELECT 1'), sqlBody('SELECT 2')]);

    const result = await cubeApi.sql(compareQuery);

    expectTypeOf(result).toEqualTypeOf<SqlQuery[]>();
    expect(result.map((q) => q.sql())).toEqual(['SELECT 1', 'SELECT 2']);
  });

  test('passes SqlQuery[] to the callback for an array of queries', async () => {
    mockSqlResponse([sqlBody('SELECT 1')]);

    const result = await new Promise<SqlQuery[]>((resolve, reject) => {
      cubeApi.sql([plainQuery], {}, (error, sqlQuery) => {
        expectTypeOf(sqlQuery).toEqualTypeOf<SqlQuery[]>();
        if (error) {
          reject(error);
        } else {
          resolve(sqlQuery);
        }
      });
    });

    expect(result.map((q) => q.sql())).toEqual(['SELECT 1']);
  });
});

describe('SqlQueryResult', () => {
  const cubeApi = new CubeApi('token', { apiUrl: 'http://localhost:4000/cubejs-api/v1' });

  test('follows the shape of the query', () => {
    expectTypeOf<SqlQueryResult<Query[]>>().toEqualTypeOf<SqlQuery[]>();
    expectTypeOf<SqlQueryResult<Query | Query[]>>().toEqualTypeOf<SqlQuery | SqlQuery[]>();

    const readonlyCompareQuery = {
      measures: ['orders.count'],
      timeDimensions: [{ dimension: 'orders.created_at', compareDateRange: [['2024-01-01', '2024-01-31']] }],
    } as const;
    expectTypeOf<SqlQueryResult<typeof readonlyCompareQuery>>().toEqualTypeOf<SqlQuery[]>();

    const dateRangeQuery = {
      measures: ['orders.count'],
      timeDimensions: [{ dimension: 'orders.created_at', dateRange: 'last month' }],
    };
    expectTypeOf<SqlQueryResult<typeof dateRangeQuery>>().toEqualTypeOf<SqlQuery>();
  });

  test('resolves with SqlQuery[] for a time dimension typed as a comparison', () => {
    const timeDimension: TimeDimensionComparison = {
      dimension: 'orders.created_at',
      compareDateRange: ['last month', 'this month'],
    };
    const typedCompareQuery = { measures: ['orders.count'], timeDimensions: [timeDimension] };
    expectTypeOf<SqlQueryResult<typeof typedCompareQuery>>().toEqualTypeOf<SqlQuery[]>();

    const mixedQuery = {
      measures: ['orders.count'],
      timeDimensions: [
        { dimension: 'orders.created_at', compareDateRange: ['last month', 'this month'] },
        { dimension: 'orders.updated_at', dateRange: 'last month' },
      ],
    };
    expectTypeOf<SqlQueryResult<typeof mixedQuery>>().toEqualTypeOf<SqlQuery[]>();

    const mixedBareQuery = {
      measures: ['orders.count'],
      timeDimensions: [
        { dimension: 'orders.created_at', compareDateRange: ['last month', 'this month'] },
        { dimension: 'orders.updated_at' },
      ],
    };
    expectTypeOf<SqlQueryResult<typeof mixedBareQuery>>().toEqualTypeOf<SqlQuery[]>();

    const mixedRangesQuery = {
      measures: ['orders.count'],
      timeDimensions: [{ dimension: 'orders.created_at', compareDateRange: ['last month', ['2024-01-01', '2024-01-31']] }],
    };
    expectTypeOf<SqlQueryResult<typeof mixedRangesQuery>>().toEqualTypeOf<SqlQuery[]>();

    const ranges: DateRange[] = ['last month', 'this month'];
    const rangesQuery = { measures: ['orders.count'], timeDimensions: [{ dimension: 'orders.created_at', compareDateRange: ranges }] };
    expectTypeOf<SqlQueryResult<typeof rangesQuery>>().toEqualTypeOf<SqlQuery[]>();
  });

  test('resolves with SqlQuery[] for an inline compareDateRange literal', () => {
    // Never called: only the inferred return types are checked
    const compare = () => cubeApi.sql({
      measures: ['orders.count'],
      timeDimensions: [{ dimension: 'orders.created_at', compareDateRange: ['last month', 'this month'] }],
    });
    const blending = () => cubeApi.sql([{ measures: ['orders.count'] }]);
    const plain = () => cubeApi.sql({ measures: ['orders.count'] });

    expectTypeOf(compare).returns.resolves.toEqualTypeOf<SqlQuery[]>();
    expectTypeOf(blending).returns.resolves.toEqualTypeOf<SqlQuery[]>();
    expectTypeOf(plain).returns.resolves.toEqualTypeOf<SqlQuery>();
  });

  test('keeps SqlQuery when compareDateRange is undefined', () => {
    const undefinedQuery = {
      measures: ['orders.count'],
      timeDimensions: [{ dimension: 'orders.created_at', dateRange: 'last month', compareDateRange: undefined }],
    };
    expectTypeOf<SqlQueryResult<typeof undefinedQuery>>().toEqualTypeOf<SqlQuery>();
  });

  test('keeps SqlQuery for an any query', () => {
    expectTypeOf<SqlQueryResult<any>>().toEqualTypeOf<SqlQuery>();
  });

  test('keeps SqlQuery for a value typed as Query', () => {
    expectTypeOf<SqlQueryResult<Query>>().toEqualTypeOf<SqlQuery>();
    expectTypeOf<SqlQueryResult<DeeplyReadonly<Query>>>().toEqualTypeOf<SqlQuery>();
  });
});
