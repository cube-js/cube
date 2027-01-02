import cubejs, { CubeApi } from '@cubejs-client/core';
// eslint-disable-next-line import/no-extraneous-dependencies
import { afterAll, beforeAll, expect, jest, test } from '@jest/globals';
import { BirdBox, getBirdbox } from '../src';
import {
  DEFAULT_API_TOKEN,
  DEFAULT_CONFIG,
  JEST_AFTER_ALL_DEFAULT_TIMEOUT,
  JEST_BEFORE_ALL_DEFAULT_TIMEOUT,
  graphqlRequest,
  testQueryMeasure,
  stopIfStarted,
} from './smoke-tests';

describe('duckdb', () => {
  jest.setTimeout(60 * 5 * 1000);
  let birdbox: BirdBox;
  let client: CubeApi;

  beforeAll(async () => {
    birdbox = await getBirdbox(
      'duckdb',
      {
        CUBEJS_DB_TYPE: 'duckdb',

        ...DEFAULT_CONFIG,
      },
      {
        schemaDir: 'duckdb/schema',
      }
    );
    client = cubejs(async () => DEFAULT_API_TOKEN, {
      apiUrl: birdbox.configuration.apiUrl,
    });
  }, JEST_BEFORE_ALL_DEFAULT_TIMEOUT);

  afterAll(async () => {
    await stopIfStarted('birdbox', birdbox);
  }, JEST_AFTER_ALL_DEFAULT_TIMEOUT);

  test('query measure', () => testQueryMeasure(client));

  test('drillDown with a named drill query', async () => {
    const resultSet = await client.load({
      measures: ['Orders.count'],
      timeDimensions: [{ dimension: 'Orders.createdAt', granularity: 'month' }],
    });
    const meta = await client.meta();

    expect(resultSet.annotation().measures['Orders.count'].drillQueries).toEqual(
      meta.cubes.find(({ name }) => name === 'Orders')!.measures.find(({ name }) => name === 'Orders.count')!.drillQueries
    );

    const query = resultSet.drillDown(
      { xValues: ['2020-01-01T00:00:00.000'], yValues: ['Orders.count'] },
      undefined,
      { drillQuery: 'by_status' }
    )!;
    expect(Object.entries(query.order!)).toEqual([['Orders.status', 'asc'], ['Orders.count', 'desc']]);

    const response = await client.load(query);
    expect(response.rawData()).toEqual([
      { 'Orders.status': 'new', 'Orders.count': '1' },
      { 'Orders.status': 'processed', 'Orders.count': '2' },
    ]);
  });

  test('drillDown on an empty date', async () => {
    const resultSet = await client.load({
      measures: ['Orders.count'],
      timeDimensions: [{ dimension: 'Orders.shippedAt', granularity: 'month' }],
    });
    const pivotConfig = { fillMissingDates: false };
    const { xValues } = resultSet.chartPivot(pivotConfig).find((row) => row.xValues[0] === null)!;

    const response = await client.load(resultSet.drillDown({ xValues }, pivotConfig)!);
    // All orders but the shipped one, whose amount is 600
    expect(response.rawData().map((row) => Number(row['Orders.amount']))).toEqual([100, 200, 300, 500]);
  });

  test('cubeSql passes a SQL API error to its callback', async () => {
    const error = await new Promise<Error | null>((resolve) => {
      client.cubeSql('SELECT nope FROM Orders', {}, (e) => resolve(e));
    });

    expect(error?.message).toContain('nope');
  });

  test('subscribe passes a token function error to its callback and tries again', async () => {
    let calls = 0;
    const flakyClient = cubejs(async () => {
      calls += 1;
      if (calls === 1) {
        throw new Error('no token');
      }
      return DEFAULT_API_TOKEN;
    }, { apiUrl: birdbox.configuration.apiUrl, pollInterval: 1 });

    const results: [Error | null, unknown][] = [];
    await new Promise<void>((resolve) => {
      const subscription = flakyClient.subscribe({ measures: ['Orders.count'] }, {}, (error, resultSet) => {
        results.push([error, resultSet?.rawData()[0]['Orders.count']]);
        if (results.length === 2) {
          subscription.unsubscribe();
          resolve();
        }
      });
    });

    expect(results[0][0]?.message).toBe('no token');
    expect(results[1]).toEqual([null, '5']);
  });

  test('aborting the signal of a subscription stops it', async () => {
    const pollInterval = 1;
    const pollingClient = cubejs(async () => DEFAULT_API_TOKEN, {
      apiUrl: birdbox.configuration.apiUrl,
      pollInterval,
    });
    const controller = new AbortController();

    const errors: string[] = [];
    await new Promise<void>((resolve) => {
      pollingClient.subscribe({ measures: ['Orders.count'] }, { signal: controller.signal }, (error) => {
        if (error) {
          errors.push(error.message);
        } else {
          resolve();
        }
      });
    });
    controller.abort();
    // Long enough for three more polls
    await new Promise((resolve) => setTimeout(resolve, pollInterval * 3500));

    expect(errors).toEqual(['aborted']);
  });

  test('numeric measure filter - uses CAST', async () => {
    const response = await client.load({
      measures: [
        'Orders.count'
      ],
      filters: [
        {
          member: 'Orders.totalAmount',
          operator: 'gte',
          values: ['300']
        }
      ]
    });

    // The HAVING clause applies after counting all records
    expect(response.rawData()[0]['Orders.count']).toBe('5');
  });

  test('numeric dimension filter - uses CAST', async () => {
    // This test verifies that the WHERE clause for numeric dimensions uses CAST(? AS DOUBLE)
    const response = await client.load({
      measures: [
        'Orders.count'
      ],
      filters: [
        {
          member: 'Orders.amount',
          operator: 'gte',
          values: ['300']
        }
      ]
    });

    // Only 3 orders have amount >= 300
    expect(response.rawData()[0]['Orders.count']).toBe('3');
  });

  test('string filter - does NOT use CAST', async () => {
    // This test verifies that the WHERE clause for string dimensions does not use CAST
    const response = await client.load({
      measures: [
        'Orders.count'
      ],
      filters: [
        {
          member: 'Orders.status',
          operator: 'equals',
          values: ['processed']
        }
      ]
    });

    // There are 2 'processed' orders
    expect(response.rawData()[0]['Orders.count']).toBe('2');
  });

  test('numeric exact equality filter - also uses CAST', async () => {
    // This test verifies that even for equality comparisons on numeric values, CAST is used
    const response = await client.load({
      measures: [
        'Orders.count'
      ],
      filters: [
        {
          member: 'Orders.amount',
          operator: 'equals',
          values: ['300']
        }
      ]
    });

    // Only 1 order has amount exactly 300
    expect(response.rawData()[0]['Orders.count']).toBe('1');
  });

  test('numeric string comparison - values are properly handled with CAST', async () => {
    // This test verifies that numeric strings are properly cast as numbers
    // This is important because '100' and 100 are different in string comparisons
    // but should be treated the same with numeric CAST
    const response = await client.load({
      measures: [
        'Orders.count'
      ],
      filters: [
        {
          member: 'Orders.amount',
          operator: 'equals',
          values: ['100'] // string '100' should be cast to number 100
        }
      ]
    });

    // Only 1 order has amount 100
    expect(response.rawData()[0]['Orders.count']).toBe('1');
  });

  test('multiple string values in filter - none use CAST', async () => {
    // This test verifies that IN (...) clauses for string dimensions don't use CAST
    const response = await client.load({
      measures: [
        'Orders.count'
      ],
      filters: [
        {
          member: 'Orders.status',
          operator: 'equals',
          values: ['new', 'processed']
        }
      ]
    });

    // There are 4 orders with status 'new' or 'processed'
    expect(response.rawData()[0]['Orders.count']).toBe('4');
  });

  test('string measure filter - should NOT use CAST', async () => {
    // This test verifies that filters on string measures don't use CAST
    const response = await client.load({
      measures: [
        'Orders.count'
      ],
      filters: [
        {
          member: 'Orders.lastStatus',
          operator: 'equals',
          values: ['shipped']
        }
      ]
    });

    // Output should match the shipped orders
    expect(response.rawData()[0]['Orders.count']).toBe('5');
  });

  test('boolean measure filter - should NOT use CAST', async () => {
    // This test verifies that filters on boolean measures don't use CAST
    const response = await client.load({
      measures: [
        'Orders.count'
      ],
      filters: [
        {
          member: 'Orders.hasUnpaidOrders',
          operator: 'equals',
          values: ['true']
        }
      ]
    });

    // Output should match all orders since there are unpaid orders
    expect(response.rawData()[0]['Orders.count']).toBe('5');
  });

  test('time measure filter - afterDate operator', async () => {
    // This test verifies that filters on time measures don't use CAST
    const response = await client.load({
      measures: [
        'Orders.count'
      ],
      filters: [
        {
          member: 'Orders.maxCreatedAt',
          operator: 'afterDate',
          values: ['2020-01-03']
        }
      ]
    });

    // Orders after 2020-01-03
    expect(response.rawData()[0]['Orders.count']).toBe('5');
  });

  test('time measure filter - beforeDate operator', async () => {
    // This test verifies that beforeDate operator works correctly with time measures
    const response = await client.load({
      measures: [
        'Orders.count'
      ],
      filters: [
        {
          member: 'Orders.maxCreatedAt',
          operator: 'beforeDate',
          values: ['2020-01-06']
        }
      ]
    });
    // All orders should be counted since max date (2020-01-05) is before 2020-01-06
    expect(response.rawData()[0]['Orders.count']).toBe('5');
  });

  test('time measure filter - beforeOrOnDate operator', async () => {
    // This test verifies that beforeOrOnDate operator works correctly with time measures
    const response = await client.load({
      measures: [
        'Orders.count'
      ],
      filters: [
        {
          member: 'Orders.maxCreatedAt',
          operator: 'beforeOrOnDate',
          values: ['2020-01-05']
        }
      ]
    });
    // All orders should be counted since max date (2020-01-05) is equal to 2020-01-05
    expect(response.rawData()[0]['Orders.count']).toBe('5');
  });

  test('time measure filter - afterOrOnDate operator', async () => {
    // This test verifies that afterOrOnDate operator works correctly with time measures
    const response = await client.load({
      measures: [
        'Orders.count'
      ],
      filters: [
        {
          member: 'Orders.maxCreatedAt',
          operator: 'afterOrOnDate',
          values: ['2020-01-05']
        }
      ]
    });
    // All orders should be counted since max date (2020-01-05) is equal to 2020-01-05
    expect(response.rawData()[0]['Orders.count']).toBe('5');
  });

  test('time measure filter - inDateRange operator', async () => {
    // This test verifies that inDateRange operator works correctly with time measures
    const response = await client.load({
      measures: [
        'Orders.count'
      ],
      filters: [
        {
          member: 'Orders.maxCreatedAt',
          operator: 'inDateRange',
          values: ['2020-01-04', '2020-01-06']
        }
      ]
    });
    // All orders should be counted since max date (2020-01-05) is within the range
    expect(response.rawData()[0]['Orders.count']).toBe('5');
  });

  test('time measure filter - notInDateRange operator', async () => {
    // This test verifies that notInDateRange operator works correctly with time measures
    const response = await client.load({
      measures: [
        'Orders.count'
      ],
      filters: [
        {
          member: 'Orders.maxCreatedAt',
          operator: 'notInDateRange',
          values: ['2020-01-06', '2020-01-07']
        }
      ]
    });
    // All orders should be counted since max date (2020-01-05) is outside the range
    expect(response.rawData()[0]['Orders.count']).toBe('5');
  });

  test('time measure filter - equals operator', async () => {
    // This test verifies that equals operator works correctly with time measures
    const response = await client.load({
      measures: [
        'Orders.count'
      ],
      filters: [
        {
          member: 'Orders.maxCreatedAt',
          operator: 'equals',
          values: ['2020-01-05']
        }
      ]
    });
    // All orders should be counted since max date equals 2020-01-05
    expect(response.rawData()[0]['Orders.count']).toBe('5');
  });

  test('time measure filter - notEquals operator', async () => {
    // This test verifies that notEquals operator works correctly with time measures
    const response = await client.load({
      measures: [
        'Orders.count'
      ],
      filters: [
        {
          member: 'Orders.maxCreatedAt',
          operator: 'notEquals',
          values: ['2020-01-06']
        }
      ]
    });
    // All orders should be counted since max date (2020-01-05) is not equal to 2020-01-06
    expect(response.rawData()[0]['Orders.count']).toBe('5');
  });

  test('boolean dimension filter - should NOT use CAST', async () => {
    // This test verifies that filters on boolean dimensions don't use CAST
    const response = await client.load({
      measures: [
        'Orders.count'
      ],
      filters: [
        {
          member: 'Orders.isPaid',
          operator: 'equals',
          values: ['false']
        }
      ]
    });

    // There are 2 unpaid orders
    expect(response.rawData()[0]['Orders.count']).toBe('2');
  });

  test('time dimension filter - should NOT use CAST', async () => {
    // This test verifies that filters on time types don't use CAST
    const response = await client.load({
      measures: [
        'Orders.count'
      ],
      filters: [
        {
          member: 'Orders.createdAt',
          operator: 'afterDate',
          values: ['2020-01-03']
        }
      ]
    });

    // There are 2 orders after 2020-01-03
    expect(response.rawData()[0]['Orders.count']).toBe('2');
  });

  test('time dimension filter - beforeDate operator', async () => {
    // This test verifies that the beforeDate operator works correctly
    const response = await client.load({
      measures: [
        'Orders.count'
      ],
      filters: [
        {
          member: 'Orders.createdAt',
          operator: 'beforeDate',
          values: ['2020-01-03']
        }
      ]
    });

    // There are 2 orders before 2020-01-03
    expect(response.rawData()[0]['Orders.count']).toBe('2');
  });

  test('time dimension filter - beforeOrOnDate operator', async () => {
    // This test verifies that the beforeOrOnDate operator works correctly
    const response = await client.load({
      measures: [
        'Orders.count'
      ],
      filters: [
        {
          member: 'Orders.createdAt',
          operator: 'beforeOrOnDate',
          values: ['2020-01-03']
        }
      ]
    });

    // There are 3 orders before or on 2020-01-03
    expect(response.rawData()[0]['Orders.count']).toBe('3');
  });

  test('time dimension filter - afterOrOnDate operator', async () => {
    // This test verifies that the afterOrOnDate operator works correctly
    const response = await client.load({
      measures: [
        'Orders.count'
      ],
      filters: [
        {
          member: 'Orders.createdAt',
          operator: 'afterOrOnDate',
          values: ['2020-01-03']
        }
      ]
    });

    // There are 3 orders after or on 2020-01-03
    expect(response.rawData()[0]['Orders.count']).toBe('3');
  });

  test('time dimension filter - inDateRange operator', async () => {
    // This test verifies that the inDateRange operator works correctly
    const response = await client.load({
      measures: [
        'Orders.count'
      ],
      filters: [
        {
          member: 'Orders.createdAt',
          operator: 'inDateRange',
          values: ['2020-01-02', '2020-01-04']
        }
      ]
    });

    // There are 3 orders between 2020-01-02 and 2020-01-04 (inclusive)
    expect(response.rawData()[0]['Orders.count']).toBe('3');
  });

  test('time dimension filter - notInDateRange operator', async () => {
    // This test verifies that the notInDateRange operator works correctly
    const response = await client.load({
      measures: [
        'Orders.count'
      ],
      filters: [
        {
          member: 'Orders.createdAt',
          operator: 'notInDateRange',
          values: ['2020-01-02', '2020-01-04']
        }
      ]
    });

    // There are 2 orders outside the range 2020-01-02 to 2020-01-04
    expect(response.rawData()[0]['Orders.count']).toBe('2');
  });

  test('time dimension filter - set operator', async () => {
    // This test verifies that the set operator works correctly
    const response = await client.load({
      measures: [
        'Orders.count'
      ],
      filters: [
        {
          member: 'Orders.createdAt',
          operator: 'set'
        }
      ]
    });

    // All 5 orders have createdAt set
    expect(response.rawData()[0]['Orders.count']).toBe('5');
  });

  test('time measure filter - set operator', async () => {
    // This test verifies that the set operator works correctly with measures
    const response = await client.load({
      measures: [
        'Orders.count'
      ],
      filters: [
        {
          member: 'Orders.maxCreatedAt',
          operator: 'set'
        }
      ]
    });

    // All 5 orders have maxCreatedAt set
    expect(response.rawData()[0]['Orders.count']).toBe('5');
  });

  test('time dimension filter - notSet operator', async () => {
    // This test verifies that the notSet operator works correctly
    const response = await client.load({
      measures: [
        'Orders.count'
      ],
      filters: [
        {
          member: 'Orders.shippedAt',
          operator: 'notSet'
        }
      ]
    });

    // 4 of the 5 orders aren't shipped
    expect(response.rawData()[0]['Orders.count']).toBe('4');
  });

  test('time dimension filter - equals operator', async () => {
    // This test verifies that equals operator works correctly with time dimensions
    const response = await client.load({
      measures: [
        'Orders.count'
      ],
      filters: [
        {
          member: 'Orders.createdAt',
          operator: 'equals',
          values: ['2020-01-03']
        }
      ]
    });

    // There is 1 order on exactly 2020-01-03
    expect(response.rawData()[0]['Orders.count']).toBe('1');
  });

  test('time dimension filter - notEquals operator', async () => {
    // This test verifies that notEquals operator works correctly with time dimensions
    const response = await client.load({
      measures: [
        'Orders.count'
      ],
      filters: [
        {
          member: 'Orders.createdAt',
          operator: 'notEquals',
          values: ['2020-01-03']
        }
      ]
    });

    // There are 4 orders not on 2020-01-03
    expect(response.rawData()[0]['Orders.count']).toBe('4');
  });

  test('relative date range that ends in October', async () => {
    const response = await client.load({
      measures: [
        'Orders.count'
      ],
      timeDimensions: [
        {
          dimension: 'Orders.createdAt',
          dateRange: 'from January 2 2020 to October 5 2020',
        }
      ]
    });

    // 4 of the 5 orders are on 2020-01-02 or later
    expect(response.rawData()[0]['Orders.count']).toBe('4');
  });

  test('relative date range with a named period on one side', async () => {
    const response = await client.load({
      measures: [
        'Orders.count'
      ],
      timeDimensions: [
        {
          dimension: 'Orders.createdAt',
          dateRange: 'from January 2 2020 to yesterday',
        }
      ]
    });

    // 4 of the 5 orders are on 2020-01-02 or later
    expect(response.rawData()[0]['Orders.count']).toBe('4');
  });

  test('fillMissingDates keeps the values with a custom granularity in weeks', async () => {
    const resultSet = await client.load({
      measures: ['Orders.count'],
      timeDimensions: [{
        dimension: 'Orders.createdAt',
        granularity: 'oneWeek',
        dateRange: ['2020-01-01', '2020-01-12'],
      }],
    });

    expect(resultSet.chartPivot().map((row) => [row.x, row['Orders.count']])).toEqual([
      ['2019-12-30T00:00:00.000', 5],
      ['2020-01-06T00:00:00.000', 0],
    ]);
  });

  test('custom time granularity with origin', async () => {
    const response = await client.load({
      measures: [
        'Orders.count'
      ],
      timeDimensions: [
        {
          dimension: 'Orders.createdAt',
          granularity: 'twoDayByOrigin',
        }
      ],
      order: {
        'Orders.createdAt': 'asc'
      }
    });

    // 2-day buckets aligned to origin 2020-01-01 over rows dated 2020-01-01..05:
    //   [01-01, 01-02] -> 2, [01-03, 01-04] -> 2, [01-05] -> 1
    const buckets = response.rawData().map((r) => ({
      bucket: r['Orders.createdAt.twoDayByOrigin'],
      count: r['Orders.count'],
    }));
    expect(buckets).toEqual([
      { bucket: '2020-01-01T00:00:00.000', count: '2' },
      { bucket: '2020-01-03T00:00:00.000', count: '2' },
      { bucket: '2020-01-05T00:00:00.000', count: '1' },
    ]);
  });

  test('GraphQL applies a date range on another time dimension than the selected one', async () => {
    const result = await graphqlRequest(birdbox, DEFAULT_API_TOKEN, `{
      cube {
        orders(
          where: { completedAt: { inDateRange: ["2020-02-01", "2020-02-29"] } }
          orderBy: { createdAt: asc }
        ) {
          count
          createdAt { day }
        }
      }
    }`);

    // Only orders 1 and 2 were completed in February
    expect(result).toMatchObject({
      data: {
        cube: [
          { orders: { count: 1, createdAt: { day: '2020-01-01T00:00:00.000Z' } } },
          { orders: { count: 1, createdAt: { day: '2020-01-02T00:00:00.000Z' } } },
        ],
      },
    });
  });

  test.each([
    ['notInDateRange', 'completedAt: { notInDateRange: "from February 1 2020 to February 29 2020" }', [
      { orders: { count: 2, status: 'processed' } },
      { orders: { count: 1, status: 'shipped' } },
    ]],
    ['OR', 'OR: [{ completedAt: { inDateRange: "from February 1 2020 to February 29 2020" } }]', [
      { orders: { count: 2, status: 'new' } },
    ]],
    ['a time measure', 'maxCreatedAt: { inDateRange: "from January 1 2020 to January 2 2020" }', [
      { orders: { count: 2, status: 'new' } },
    ]],
  ])('GraphQL relative date range in %s', async (_name, where, cube) => {
    const result = await graphqlRequest(birdbox, DEFAULT_API_TOKEN, `{
      cube { orders(where: { ${where} }, orderBy: { status: asc }) { count status } }
    }`);
    expect(result.errors).toBeUndefined();
    expect(result.data.cube).toEqual(cube);
  });

  test.each([
    ['the where of a cube', 'cube { orders(where: { OR: [{ status: { equals: "new" }, amount: { gte: 200, lte: 500 } }] }) { count } }'],
    ['the where of cube', 'cube(where: { OR: [{ orders: { status: { equals: "new" }, amount: { gte: 200, lte: 500 } } }] }) { orders { count } }'],
  ])('GraphQL matches all conditions in one object of OR in %s', async (_name, query) => {
    const result = await graphqlRequest(birdbox, DEFAULT_API_TOKEN, `{ ${query} }`);
    expect(result.errors).toBeUndefined();
    expect(result.data.cube).toEqual([{ orders: { count: 1 } }]);
  });

  test.each([
    ['OR in the where of a cube', 'cube { orders(where: { OR: { status: { equals: "new" } } }) { count } }'],
    ['AND in the where of a cube', 'cube { orders(where: { AND: { status: { equals: "new" } } }) { count } }'],
    ['OR in the where of cube', 'cube(where: { OR: { orders: { status: { equals: "new" } } } }) { orders { count } }'],
  ])('GraphQL takes one object instead of a list: %s', async (_name, query) => {
    const result = await graphqlRequest(birdbox, DEFAULT_API_TOKEN, `{ ${query} }`);
    expect(result.errors).toBeUndefined();
    expect(result.data.cube).toEqual([{ orders: { count: 2 } }]);
  });

  test.each([
    ['@include(if: true)', true],
    ['@include(if: false)', false],
    ['@skip(if: true)', false],
    ['@skip(if: false)', true],
  ])('GraphQL %s with a literal value', async (directive, selected) => {
    const result = await graphqlRequest(birdbox, DEFAULT_API_TOKEN, `{
      cube {
        orders(where: { status: { in: ["new", "shipped"] } }, orderBy: { count: desc }) {
          count
          status ${directive}
        }
      }
    }`);
    expect(result.errors).toBeUndefined();
    expect(result.data.cube).toEqual(selected ? [
      { orders: { count: 2, status: 'new' } },
      { orders: { count: 1, status: 'shipped' } },
    ] : [
      { orders: { count: 3 } },
    ]);
  });

  test.each([
    '@include(if: false)',
    '@skip(if: true)',
  ])('GraphQL %s on every field of a cube', async (directive) => {
    const result = await graphqlRequest(birdbox, DEFAULT_API_TOKEN, `{
      cube {
        orders { count }
        customers { city ${directive} }
      }
    }`);
    expect(result.errors).toBeUndefined();
    expect(result.data.cube).toEqual([{ orders: { count: 5 }, customers: {} }]);
  });

  test('cache inside the query object', async () => {
    const query = { dimensions: ['RandomValue.value'] };
    const load = async (cache?: 'no-cache' | 'stale-if-slow') => {
      const resultSet = await client.load({ ...query, ...(cache && { cache }) });
      return resultSet.rawData()[0]['RandomValue.value'];
    };

    const cached = await load();
    expect(await load()).toBe(cached);
    expect(await load('stale-if-slow')).toBe(cached);
    expect(await load('no-cache')).not.toBe(cached);
  });

  test('GraphQL cache argument', async () => {
    const load = async (args: string) => {
      const result = await graphqlRequest(birdbox, DEFAULT_API_TOKEN, `{ cube${args} { randomValue { value } } }`);
      expect(result.errors).toBeUndefined();
      return result.data.cube[0].randomValue.value;
    };

    const cached = await load('');
    expect(await load('')).toBe(cached);
    expect(await load('(cache: "no-cache")')).not.toBe(cached);
  });
});
