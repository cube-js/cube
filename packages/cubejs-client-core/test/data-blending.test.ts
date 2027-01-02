import ResultSet from '../src/ResultSet.js';
import loadResponses from './fixtures/datablending/load-responses.json' with { type: 'json' };

const { loadResponse, loadResponseWithoutDateRange } = loadResponses;

describe('data blending', () => {
  const resultSet1 = new ResultSet(loadResponse as any);

  describe('with different dimensions', () => {
    test('normalized pivotConfig', () => {
      expect(resultSet1.normalizePivotConfig()).toStrictEqual({
        x: ['time.day'],
        y: ['Users.country', 'measures'],
        fillMissingDates: true,
        joinDateRange: false,
      });
    });

    test('pivot', () => {
      expect(resultSet1.pivot()).toStrictEqual([
        {
          xValues: ['2020-08-01T00:00:00.000'],
          yValuesArray: [
            [[null, 'Orders.count'], 1],
            [['Australia', 'Users.count'], 20],
            [['Spain', 'Users.count'], 0],
            [['Italy', 'Users.count'], 0],
          ],
        },
        {
          xValues: ['2020-08-02T00:00:00.000'],
          yValuesArray: [
            [[null, 'Orders.count'], 2],
            [['Australia', 'Users.count'], 0],
            [['Spain', 'Users.count'], 0],
            [['Italy', 'Users.count'], 0],
          ],
        },
        {
          xValues: ['2020-08-03T00:00:00.000'],
          yValuesArray: [
            [[null, 'Orders.count'], 0],
            [['Australia', 'Users.count'], 0],
            [['Spain', 'Users.count'], 0],
            [['Italy', 'Users.count'], 0],
          ],
        },
        {
          xValues: ['2020-08-04T00:00:00.000'],
          yValuesArray: [
            [[null, 'Orders.count'], 0],
            [['Australia', 'Users.count'], 0],
            [['Spain', 'Users.count'], 0],
            [['Italy', 'Users.count'], 0],
          ],
        },
        {
          xValues: ['2020-08-05T00:00:00.000'],
          yValuesArray: [
            [[null, 'Orders.count'], 0],
            [['Australia', 'Users.count'], 0],
            [['Spain', 'Users.count'], 34],
            [['Italy', 'Users.count'], 18],
          ],
        },
        {
          xValues: ['2020-08-06T00:00:00.000'],
          yValuesArray: [
            [[null, 'Orders.count'], 0],
            [['Australia', 'Users.count'], 0],
            [['Spain', 'Users.count'], 0],
            [['Italy', 'Users.count'], 0],
          ],
        },
        {
          xValues: ['2020-08-07T00:00:00.000'],
          yValuesArray: [
            [[null, 'Orders.count'], 0],
            [['Australia', 'Users.count'], 0],
            [['Spain', 'Users.count'], 0],
            [['Italy', 'Users.count'], 0],
          ],
        },
      ]);
    });
  });

  test('query with a single measure', () => {
    const resultSet = new ResultSet({
      queryType: 'blendingQuery',
      results: [
        {
          query: {
            measures: ['Users.count'],
            timeDimensions: [
              {
                dimension: 'Users.ts',
                granularity: 'month',
                dateRange: ['2020-07-01T00:00:00.000', '2020-11-01T00:00:00.000'],
              },
            ],
            filters: [],
            order: [],
            dimensions: [],
          },
          data: [
            {
              'Users.ts.month': '2020-08-01T00:00:00.000',
              'Users.ts': '2020-08-01T00:00:00.000',
              'Users.count': 14,
              'time.month': '2020-08-01T00:00:00.000',
            },
            {
              'Users.ts.month': '2020-09-01T00:00:00.000',
              'Users.ts': '2020-09-01T00:00:00.000',
              'Users.count': 23,
              'time.month': '2020-09-01T00:00:00.000',
            },
          ],
          annotation: {
            measures: {
              'Users.count': {
                title: 'Users Count',
                shortTitle: 'Count',
                type: 'number',
                drillMembers: ['Users.id', 'Users.name'],
                drillMembersGrouped: {
                  measures: [],
                  dimensions: ['Users.id', 'Users.name'],
                },
              },
            },
            dimensions: {},
            segments: {},
            timeDimensions: {
              'Users.ts.month': { title: 'Users Ts', shortTitle: 'Ts', type: 'time' },
              'Users.ts': { title: 'Users Ts', shortTitle: 'Ts', type: 'time' },
            },
          },
        },
        {
          query: {
            measures: ['Users.count'],
            timeDimensions: [
              {
                dimension: 'Users.ts',
                granularity: 'month',
                dateRange: ['2020-07-01T00:00:00.000', '2020-11-01T00:00:00.000'],
              },
            ],
            filters: [
              {
                member: 'Users.country',
                operator: 'equals',
                value: ['USA'],
              },
            ],
            order: [],
          },
          data: [
            {
              'Users.ts.month': '2020-08-01T00:00:00.000',
              'Users.ts': '2020-08-01T00:00:00.000',
              'Users.count': 2,
              'time.month': '2020-08-01T00:00:00.000',
            },
            {
              'Users.ts.month': '2020-09-01T00:00:00.000',
              'Users.ts': '2020-09-05T00:00:00.000',
              'Users.count': 4,
              'time.month': '2020-09-01T00:00:00.000',
            },
            {
              'Users.ts.month': '2020-10-01T00:00:00.000',
              'Users.ts': '2020-10-05T00:00:00.000',
              'Users.count': 7,
              'time.month': '2020-10-01T00:00:00.000',
            },
          ],
          annotation: {
            measures: {
              'Users.count': {
                title: 'Users Count',
                shortTitle: 'Count',
                type: 'number',
                drillMembers: [],
                drillMembersGrouped: {
                  measures: [],
                  dimensions: [],
                },
              },
            },
            dimensions: {},
            segments: {},
            timeDimensions: {
              'Users.ts.month': { title: 'Users Ts', shortTitle: 'Ts', type: 'time' },
              'Users.ts': { title: 'Users Ts', shortTitle: 'Ts', type: 'time' },
            },
          },
        },
      ],
      pivotQuery: {
        measures: ['Users.count', 'Users.count'],
        timeDimensions: [
          {
            dimension: 'time',
            granularity: 'month',
            dateRange: ['2020-07-01T00:00:00.000', '2020-11-01T00:00:00.000'],
          },
        ],
        dimensions: [],
      },
    } as any);

    expect(resultSet.chartPivot()).toEqual([
      {
        x: '2020-07-01T00:00:00.000',
        '0,Users.count': 0,
        '1,Users.count': 0,
        xValues: ['2020-07-01T00:00:00.000'],
      },
      {
        x: '2020-08-01T00:00:00.000',
        '0,Users.count': 14,
        '1,Users.count': 2,
        xValues: ['2020-08-01T00:00:00.000'],
      },
      {
        x: '2020-09-01T00:00:00.000',
        '0,Users.count': 23,
        '1,Users.count': 4,
        xValues: ['2020-09-01T00:00:00.000'],
      },
      {
        x: '2020-10-01T00:00:00.000',
        '0,Users.count': 0,
        '1,Users.count': 7,
        xValues: ['2020-10-01T00:00:00.000'],
      },
      {
        x: '2020-11-01T00:00:00.000',
        '0,Users.count': 0,
        '1,Users.count': 0,
        xValues: ['2020-11-01T00:00:00.000'],
      },
    ]);
  });

  test('query without date range', () => {
    const resultSet = new ResultSet(loadResponseWithoutDateRange as any);

    expect(resultSet.chartPivot()).toEqual([
      {
        x: '2020-08-01T00:00:00.000',
        xValues: ['2020-08-01T00:00:00.000'],
        'Orders.count': 1,
        'Australia,Users.count': 20,
        'Italy,Users.count': 0,
        'Spain,Users.count': 0
      },
      {
        x: '2020-08-02T00:00:00.000',
        xValues: ['2020-08-02T00:00:00.000'],
        'Orders.count': 2,
        'Australia,Users.count': 0,
        'Spain,Users.count': 0,
        'Italy,Users.count': 0,
      },
      {
        x: '2020-08-03T00:00:00.000',
        xValues: ['2020-08-03T00:00:00.000'],
        'Orders.count': 0,
        'Australia,Users.count': 0,
        'Spain,Users.count': 0,
        'Italy,Users.count': 0,
      },
      {
        x: '2020-08-04T00:00:00.000',
        xValues: ['2020-08-04T00:00:00.000'],
        'Orders.count': 0,
        'Australia,Users.count': 0,
        'Spain,Users.count': 0,
        'Italy,Users.count': 0,
      },
      {
        x: '2020-08-05T00:00:00.000',
        xValues: ['2020-08-05T00:00:00.000'],
        'Orders.count': 0,
        'Australia,Users.count': 0,
        'Spain,Users.count': 34,
        'Italy,Users.count': 18,
      },
    ]);
  });

  test('query with a single measure and a custom series alias', () => {
    const resultSet = new ResultSet({
      queryType: 'blendingQuery',
      results: [
        {
          query: {
            measures: ['Users.count'],
            timeDimensions: [
              {
                dimension: 'Users.ts',
                granularity: 'month',
                dateRange: ['2020-07-01T00:00:00.000', '2020-11-01T00:00:00.000'],
              },
            ],
            filters: [],
            order: [],
            dimensions: [],
          },
          data: [
            {
              'Users.ts.month': '2020-08-01T00:00:00.000',
              'Users.ts': '2020-08-01T00:00:00.000',
              'Users.count': 14,
              'time.month': '2020-08-01T00:00:00.000',
            },
            {
              'Users.ts.month': '2020-09-01T00:00:00.000',
              'Users.ts': '2020-09-01T00:00:00.000',
              'Users.count': 23,
              'time.month': '2020-09-01T00:00:00.000',
            },
          ],
          annotation: {
            measures: {
              'Users.count': {
                title: 'Users Count',
                shortTitle: 'Count',
                type: 'number',
                drillMembers: ['Users.id', 'Users.name'],
                drillMembersGrouped: {
                  measures: [],
                  dimensions: ['Users.id', 'Users.name'],
                },
              },
            },
            dimensions: {},
            segments: {},
            timeDimensions: {
              'Users.ts.month': { title: 'Users Ts', shortTitle: 'Ts', type: 'time' },
              'Users.ts': { title: 'Users Ts', shortTitle: 'Ts', type: 'time' },
            },
          },
        },
        {
          query: {
            measures: ['Users.count'],
            timeDimensions: [
              {
                dimension: 'Users.ts',
                granularity: 'month',
                dateRange: ['2020-07-01T00:00:00.000', '2020-11-01T00:00:00.000'],
              },
            ],
            filters: [
              {
                member: 'Users.country',
                operator: 'equals',
                value: ['USA'],
              },
            ],
            order: [],
          },
          data: [
            {
              'Users.ts.month': '2020-08-01T00:00:00.000',
              'Users.ts': '2020-08-01T00:00:00.000',
              'Users.count': 2,
              'time.month': '2020-08-01T00:00:00.000',
            },
            {
              'Users.ts.month': '2020-09-01T00:00:00.000',
              'Users.ts': '2020-09-05T00:00:00.000',
              'Users.count': 4,
              'time.month': '2020-09-01T00:00:00.000',
            },
            {
              'Users.ts.month': '2020-10-01T00:00:00.000',
              'Users.ts': '2020-10-05T00:00:00.000',
              'Users.count': 7,
              'time.month': '2020-10-01T00:00:00.000',
            },
          ],
          annotation: {
            measures: {
              'Users.count': {
                title: 'Users Count',
                shortTitle: 'Count',
                type: 'number',
                drillMembers: [],
                drillMembersGrouped: {
                  measures: [],
                  dimensions: [],
                },
              },
            },
            dimensions: {},
            segments: {},
            timeDimensions: {
              'Users.ts.month': { title: 'Users Ts', shortTitle: 'Ts', type: 'time' },
              'Users.ts': { title: 'Users Ts', shortTitle: 'Ts', type: 'time' },
            },
          },
        },
      ],
      pivotQuery: {
        measures: ['Users.count', 'Users.count'],
        timeDimensions: [
          {
            dimension: 'time',
            granularity: 'month',
            dateRange: ['2020-07-01T00:00:00.000', '2020-11-01T00:00:00.000'],
          },
        ],
        dimensions: [],
      },
    } as any);

    expect(resultSet.chartPivot({ aliasSeries: ['one', 'two'] })).toEqual([
      {
        x: '2020-07-01T00:00:00.000',
        'one,Users.count': 0,
        'two,Users.count': 0,
        xValues: ['2020-07-01T00:00:00.000'],
      },
      {
        x: '2020-08-01T00:00:00.000',
        'one,Users.count': 14,
        'two,Users.count': 2,
        xValues: ['2020-08-01T00:00:00.000'],
      },
      {
        x: '2020-09-01T00:00:00.000',
        'one,Users.count': 23,
        'two,Users.count': 4,
        xValues: ['2020-09-01T00:00:00.000'],
      },
      {
        x: '2020-10-01T00:00:00.000',
        'one,Users.count': 0,
        'two,Users.count': 7,
        xValues: ['2020-10-01T00:00:00.000'],
      },
      {
        x: '2020-11-01T00:00:00.000',
        'one,Users.count': 0,
        'two,Users.count': 0,
        xValues: ['2020-11-01T00:00:00.000'],
      },
    ]);
  });
});

describe('data blending of queries with different rows', () => {
  const day = (date: string) => `${date}T00:00:00.000`;

  const blend = (queries: { measure: string, rows: [string, number][] }[], dateRange?: string[]) => new ResultSet({
    queryType: 'blendingQuery',
    results: queries.map(({ measure, rows }) => {
      const dimension = `${measure.split('.')[0]}.createdAt`;

      return {
        query: {
          measures: [measure],
          dimensions: [],
          timeDimensions: [{ dimension, granularity: 'month', ...(dateRange ? { dateRange } : {}) }],
        },
        annotation: {
          measures: { [measure]: { title: measure, shortTitle: measure, type: 'number' } },
          dimensions: {},
          segments: {},
          timeDimensions: {},
        },
        data: rows.map(([date, value]) => ({
          [`${dimension}.month`]: day(date),
          [dimension]: day(date),
          'time.month': day(date),
          [measure]: value,
        })),
      };
    }),
    pivotQuery: {
      measures: queries.map(({ measure }) => measure),
      dimensions: [],
      timeDimensions: [{ dimension: 'time', granularity: 'month' }],
      queryType: 'blendingQuery',
    },
  } as any);

  const spend = {
    measure: 'Spend.cost',
    rows: [['2026-03-01', 3], ['2026-04-01', 4]] as [string, number][],
  };
  const orders = {
    measure: 'Orders.amount',
    rows: [['2026-01-01', 10], ['2026-02-01', 20], ['2026-03-01', 30]] as [string, number][],
  };

  test('puts each value on its own month, in time order', () => {
    expect(blend([spend, orders]).chartPivot()).toStrictEqual([
      { x: day('2026-01-01'), xValues: [day('2026-01-01')], 'Spend.cost': 0, 'Orders.amount': 10 },
      { x: day('2026-02-01'), xValues: [day('2026-02-01')], 'Spend.cost': 0, 'Orders.amount': 20 },
      { x: day('2026-03-01'), xValues: [day('2026-03-01')], 'Spend.cost': 3, 'Orders.amount': 30 },
      { x: day('2026-04-01'), xValues: [day('2026-04-01')], 'Spend.cost': 4, 'Orders.amount': 0 },
    ]);
  });

  test('keeps the months of every query without `fillMissingDates`', () => {
    const gappyOrders = { ...orders, rows: [['2026-01-01', 10], ['2026-04-01', 40]] as [string, number][] };
    const range = [day('2026-01-01'), '2026-04-30T23:59:59.999'];

    expect(blend([gappyOrders, spend], range).tablePivot({ fillMissingDates: false })).toStrictEqual([
      { 'time.month': day('2026-01-01'), 'Orders.amount': 10, 'Spend.cost': 0 },
      { 'time.month': day('2026-03-01'), 'Orders.amount': 0, 'Spend.cost': 3 },
      { 'time.month': day('2026-04-01'), 'Orders.amount': 40, 'Spend.cost': 4 },
    ]);
  });

  test('gives each measure its own row when `measures` is on `x`', () => {
    expect(blend([orders, spend]).tablePivot({ x: ['measures'], y: ['time.month'] })).toStrictEqual([
      {
        measures: 'Orders.amount',
        [day('2026-01-01')]: 10,
        [day('2026-02-01')]: 20,
        [day('2026-03-01')]: 30,
        [day('2026-04-01')]: 0,
      },
      {
        measures: 'Spend.cost',
        [day('2026-01-01')]: 0,
        [day('2026-02-01')]: 0,
        [day('2026-03-01')]: 3,
        [day('2026-04-01')]: 4,
      },
    ]);
  });
});
