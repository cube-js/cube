import dayjs from 'dayjs';
import ko from 'dayjs/locale/ko';
import ResultSet from '../src/ResultSet.js';
import type { Granularity } from '../src/time.js';

describe('ResultSet Granularity', () => {
  describe('chartPivot', () => {
    test('week granularity', () => {
      const result = new ResultSet({
        queryType: 'regularQuery',
        results: [
          {
            query: {
              measures: ['LineItems.count'],
              timeDimensions: [
                {
                  dimension: 'LineItems.createdAt',
                  granularity: 'week',
                  dateRange: ['2019-01-08T00:00:00.000', '2019-01-18T00:00:00.000'],
                },
              ],
              filters: [
                {
                  operator: 'equals',
                  values: ['us-ut'],
                  member: 'Users.state',
                },
              ],
              limit: 2,
              rowLimit: 2,
              timezone: 'UTC',
              order: [],
              dimensions: [],
            },
            data: [
              {
                'LineItems.createdAt.week': '2019-01-07T00:00:00.000',
                'LineItems.createdAt': '2019-01-07T00:00:00.000',
                'LineItems.count': '2',
              },
            ],
            lastRefreshTime: '2021-07-07T14:31:30.458Z',
            annotation: {
              measures: {
                'LineItems.count': {
                  title: 'Line Items Count',
                  shortTitle: 'Count',
                  type: 'number',
                  drillMembers: ['LineItems.id', 'LineItems.createdAt'],
                  drillMembersGrouped: {
                    measures: [],
                    dimensions: ['LineItems.id', 'LineItems.createdAt'],
                  },
                },
              },
              dimensions: {},
              segments: {},
              timeDimensions: {
                'LineItems.createdAt.week': {
                  title: 'Line Items Created at',
                  shortTitle: 'Created at',
                  type: 'time',
                },
                'LineItems.createdAt': {
                  title: 'Line Items Created at',
                  shortTitle: 'Created at',
                  type: 'time',
                },
              },
            },
            slowQuery: false,
          },
        ],
        pivotQuery: {
          measures: ['LineItems.count'],
          timeDimensions: [
            {
              dimension: 'LineItems.createdAt',
              granularity: 'week',
              dateRange: ['2019-01-08T00:00:00.000', '2019-01-18T00:00:00.000'],
            },
          ],
          filters: [
            {
              operator: 'equals',
              values: ['us-ut'],
              member: 'Users.state',
            },
          ],
          limit: 2,
          rowLimit: 2,
          timezone: 'UTC',
          order: [],
          dimensions: [],
          queryType: 'regularQuery',
        },
        slowQuery: false,
      } as any);

      expect(result.chartPivot()).toStrictEqual([
        {
          x: '2019-01-07T00:00:00.000',
          xValues: ['2019-01-07T00:00:00.000'],
          'LineItems.count': 2,
        },
        {
          x: '2019-01-14T00:00:00.000',
          xValues: ['2019-01-14T00:00:00.000'],
          'LineItems.count': 0,
        },
      ]);
    });

    test('week granularity in other locale', () => {
      dayjs.locale(ko);
      const result = new ResultSet({
        queryType: 'regularQuery',
        results: [
          {
            query: {
              measures: ['LineItems.count'],
              timeDimensions: [
                {
                  dimension: 'LineItems.createdAt',
                  granularity: 'week',
                  dateRange: ['2019-01-08T00:00:00.000', '2019-01-18T00:00:00.000'],
                },
              ],
              filters: [
                {
                  operator: 'equals',
                  values: ['us-ut'],
                  member: 'Users.state',
                },
              ],
              limit: 2,
              rowLimit: 2,
              timezone: 'UTC',
              order: [],
              dimensions: [],
            },
            data: [
              {
                'LineItems.createdAt.week': '2019-01-07T00:00:00.000',
                'LineItems.createdAt': '2019-01-07T00:00:00.000',
                'LineItems.count': '2',
              },
            ],
            lastRefreshTime: '2021-07-07T14:31:30.458Z',
            annotation: {
              measures: {
                'LineItems.count': {
                  title: 'Line Items Count',
                  shortTitle: 'Count',
                  type: 'number',
                  drillMembers: ['LineItems.id', 'LineItems.createdAt'],
                  drillMembersGrouped: {
                    measures: [],
                    dimensions: ['LineItems.id', 'LineItems.createdAt'],
                  },
                },
              },
              dimensions: {},
              segments: {},
              timeDimensions: {
                'LineItems.createdAt.week': {
                  title: 'Line Items Created at',
                  shortTitle: 'Created at',
                  type: 'time',
                },
                'LineItems.createdAt': {
                  title: 'Line Items Created at',
                  shortTitle: 'Created at',
                  type: 'time',
                },
              },
            },
            slowQuery: false,
          },
        ],
        pivotQuery: {
          measures: ['LineItems.count'],
          timeDimensions: [
            {
              dimension: 'LineItems.createdAt',
              granularity: 'week',
              dateRange: ['2019-01-08T00:00:00.000', '2019-01-18T00:00:00.000'],
            },
          ],
          filters: [
            {
              operator: 'equals',
              values: ['us-ut'],
              member: 'Users.state',
            },
          ],
          limit: 2,
          rowLimit: 2,
          timezone: 'UTC',
          order: [],
          dimensions: [],
          queryType: 'regularQuery',
        },
        slowQuery: false,
      } as any);

      expect(result.chartPivot()).toStrictEqual([
        {
          x: '2019-01-07T00:00:00.000',
          xValues: ['2019-01-07T00:00:00.000'],
          'LineItems.count': 2,
        },
        {
          x: '2019-01-14T00:00:00.000',
          xValues: ['2019-01-14T00:00:00.000'],
          'LineItems.count': 0,
        },
      ]);
    });

    test('hour granularity (end minutes > start minutes)', () => {
      const result = new ResultSet({
        queryType: 'regularQuery',
        results: [
          {
            query: {
              measures: ['LineItems.count'],
              timeDimensions: [
                {
                  dimension: 'LineItems.createdAt',
                  granularity: 'hour',
                  dateRange: ['2019-01-08T01:45:25.342', '2019-01-08T07:45:58.399'],
                },
              ],
              filters: [],
              timezone: 'UTC',
              order: [],
              dimensions: [],
            },
            data: [
              {
                'LineItems.createdAt.hour': '2019-01-08T01:00:00.000',
                'LineItems.createdAt': '2019-01-08T01:00:00.000',
                'LineItems.count': '2',
              },
              {
                'LineItems.createdAt.hour': '2019-01-08T02:00:00.000',
                'LineItems.createdAt': '2019-01-08T02:00:00.000',
                'LineItems.count': '3',
              },
              {
                'LineItems.createdAt.hour': '2019-01-08T03:00:00.000',
                'LineItems.createdAt': '2019-01-08T03:00:00.000',
                'LineItems.count': '4',
              },
              {
                'LineItems.createdAt.hour': '2019-01-08T04:00:00.000',
                'LineItems.createdAt': '2019-01-08T04:00:00.000',
                'LineItems.count': '5',
              },
              {
                'LineItems.createdAt.hour': '2019-01-08T05:00:00.000',
                'LineItems.createdAt': '2019-01-08T05:00:00.000',
                'LineItems.count': '6',
              },
              {
                'LineItems.createdAt.hour': '2019-01-08T06:00:00.000',
                'LineItems.createdAt': '2019-01-08T06:00:00.000',
                'LineItems.count': '7',
              },
            ],
            lastRefreshTime: '2021-07-07T14:31:30.458Z',
            annotation: {
              measures: {
                'LineItems.count': {
                  title: 'Line Items Count',
                  shortTitle: 'Count',
                  type: 'number',
                  drillMembers: ['LineItems.id', 'LineItems.createdAt'],
                  drillMembersGrouped: {
                    measures: [],
                    dimensions: ['LineItems.id', 'LineItems.createdAt'],
                  },
                },
              },
              dimensions: {},
              segments: {},
              timeDimensions: {
                'LineItems.createdAt.week': {
                  title: 'Line Items Created at',
                  shortTitle: 'Created at',
                  type: 'time',
                },
                'LineItems.createdAt': {
                  title: 'Line Items Created at',
                  shortTitle: 'Created at',
                  type: 'time',
                },
              },
            },
            slowQuery: false,
          },
        ],
        pivotQuery: {
          measures: ['LineItems.count'],
          timeDimensions: [
            {
              dimension: 'LineItems.createdAt',
              granularity: 'hour',
              dateRange: ['2019-01-08T01:45:25.342', '2019-01-08T07:45:58.399'],
            },
          ],
          filters: [],
          timezone: 'UTC',
          order: [],
          dimensions: [],
          queryType: 'regularQuery',
        },
        slowQuery: false,
      } as any);

      expect(result.chartPivot()).toStrictEqual([
        {
          x: '2019-01-08T01:00:00.000',
          xValues: ['2019-01-08T01:00:00.000'],
          'LineItems.count': 2,
        },
        {
          x: '2019-01-08T02:00:00.000',
          xValues: ['2019-01-08T02:00:00.000'],
          'LineItems.count': 3,
        },
        {
          x: '2019-01-08T03:00:00.000',
          xValues: ['2019-01-08T03:00:00.000'],
          'LineItems.count': 4,
        },
        {
          x: '2019-01-08T04:00:00.000',
          xValues: ['2019-01-08T04:00:00.000'],
          'LineItems.count': 5,
        },
        {
          x: '2019-01-08T05:00:00.000',
          xValues: ['2019-01-08T05:00:00.000'],
          'LineItems.count': 6,
        },
        {
          x: '2019-01-08T06:00:00.000',
          xValues: ['2019-01-08T06:00:00.000'],
          'LineItems.count': 7,
        },
        {
          x: '2019-01-08T07:00:00.000',
          xValues: ['2019-01-08T07:00:00.000'],
          'LineItems.count': 0,
        },
      ]);
    });

    test('hour granularity (end minutes < start minutes)', () => {
      const result = new ResultSet({
        queryType: 'regularQuery',
        results: [
          {
            query: {
              measures: ['LineItems.count'],
              timeDimensions: [
                {
                  dimension: 'LineItems.createdAt',
                  granularity: 'hour',
                  dateRange: ['2019-01-08T01:45:25.342', '2019-01-08T07:35:58.399'],
                },
              ],
              filters: [],
              timezone: 'UTC',
              order: [],
              dimensions: [],
            },
            data: [
              {
                'LineItems.createdAt.hour': '2019-01-08T01:00:00.000',
                'LineItems.createdAt': '2019-01-08T01:00:00.000',
                'LineItems.count': '2',
              },
              {
                'LineItems.createdAt.hour': '2019-01-08T02:00:00.000',
                'LineItems.createdAt': '2019-01-08T02:00:00.000',
                'LineItems.count': '3',
              },
              {
                'LineItems.createdAt.hour': '2019-01-08T03:00:00.000',
                'LineItems.createdAt': '2019-01-08T03:00:00.000',
                'LineItems.count': '4',
              },
              {
                'LineItems.createdAt.hour': '2019-01-08T04:00:00.000',
                'LineItems.createdAt': '2019-01-08T04:00:00.000',
                'LineItems.count': '5',
              },
              {
                'LineItems.createdAt.hour': '2019-01-08T05:00:00.000',
                'LineItems.createdAt': '2019-01-08T05:00:00.000',
                'LineItems.count': '6',
              },
              {
                'LineItems.createdAt.hour': '2019-01-08T06:00:00.000',
                'LineItems.createdAt': '2019-01-08T06:00:00.000',
                'LineItems.count': '7',
              },
            ],
            lastRefreshTime: '2021-07-07T14:31:30.458Z',
            annotation: {
              measures: {
                'LineItems.count': {
                  title: 'Line Items Count',
                  shortTitle: 'Count',
                  type: 'number',
                  drillMembers: ['LineItems.id', 'LineItems.createdAt'],
                  drillMembersGrouped: {
                    measures: [],
                    dimensions: ['LineItems.id', 'LineItems.createdAt'],
                  },
                },
              },
              dimensions: {},
              segments: {},
              timeDimensions: {
                'LineItems.createdAt.week': {
                  title: 'Line Items Created at',
                  shortTitle: 'Created at',
                  type: 'time',
                },
                'LineItems.createdAt': {
                  title: 'Line Items Created at',
                  shortTitle: 'Created at',
                  type: 'time',
                },
              },
            },
            slowQuery: false,
          },
        ],
        pivotQuery: {
          measures: ['LineItems.count'],
          timeDimensions: [
            {
              dimension: 'LineItems.createdAt',
              granularity: 'hour',
              dateRange: ['2019-01-08T01:45:25.342', '2019-01-08T07:35:58.399'],
            },
          ],
          filters: [],
          timezone: 'UTC',
          order: [],
          dimensions: [],
          queryType: 'regularQuery',
        },
        slowQuery: false,
      } as any);

      expect(result.chartPivot()).toStrictEqual([
        {
          x: '2019-01-08T01:00:00.000',
          xValues: ['2019-01-08T01:00:00.000'],
          'LineItems.count': 2,
        },
        {
          x: '2019-01-08T02:00:00.000',
          xValues: ['2019-01-08T02:00:00.000'],
          'LineItems.count': 3,
        },
        {
          x: '2019-01-08T03:00:00.000',
          xValues: ['2019-01-08T03:00:00.000'],
          'LineItems.count': 4,
        },
        {
          x: '2019-01-08T04:00:00.000',
          xValues: ['2019-01-08T04:00:00.000'],
          'LineItems.count': 5,
        },
        {
          x: '2019-01-08T05:00:00.000',
          xValues: ['2019-01-08T05:00:00.000'],
          'LineItems.count': 6,
        },
        {
          x: '2019-01-08T06:00:00.000',
          xValues: ['2019-01-08T06:00:00.000'],
          'LineItems.count': 7,
        },
        {
          x: '2019-01-08T07:00:00.000',
          xValues: ['2019-01-08T07:00:00.000'],
          'LineItems.count': 0,
        },
      ]);
    });
  });
});

describe('ResultSet with a custom granularity in weeks', () => {
  // The default origin is the start of the current year. January 1, 2026 is a Thursday.
  beforeEach(() => {
    vi.useFakeTimers({ toFake: ['Date'], now: new Date(2026, 6, 1) });
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  const query = {
    measures: ['Orders.count'],
    timeDimensions: [{
      dimension: 'Orders.createdAt',
      granularity: 'custom',
      dateRange: ['2026-06-01T00:00:00.000', '2026-06-28T23:59:59.999'],
    }],
    timezone: 'UTC',
  };

  const resultSet = (granularity: Granularity, dates: string[]) => new ResultSet({
    queryType: 'regularQuery',
    pivotQuery: query,
    results: [{
      query,
      data: dates.map((date, i) => ({
        'Orders.createdAt.custom': date,
        'Orders.createdAt': date,
        'Orders.count': i + 1,
      })),
      annotation: {
        measures: {
          'Orders.count': {
            title: 'Orders Count', shortTitle: 'Count', type: 'number', drillMembers: ['Orders.id'],
          },
        },
        dimensions: {},
        segments: {},
        timeDimensions: {
          'Orders.createdAt.custom': {
            title: 'Orders Created at', shortTitle: 'Created at', type: 'time', granularity,
          },
        },
      },
    }],
  } as any);

  // The dates are those that the schema compiler makes for the same granularity
  const cases: [string, Granularity, string[]][] = [
    ['1 week', { interval: '1 week' }, ['2026-06-01', '2026-06-08', '2026-06-15', '2026-06-22']],
    ['2 weeks', { interval: '2 weeks' }, ['2026-06-01', '2026-06-15']],
    [
      '1 week with an offset',
      { interval: '1 week', offset: '2 days' },
      ['2026-05-27', '2026-06-03', '2026-06-10', '2026-06-17', '2026-06-24'],
    ],
    [
      '1 week with an origin',
      { interval: '1 week', origin: '2026-01-01' },
      ['2026-05-28', '2026-06-04', '2026-06-11', '2026-06-18', '2026-06-25'],
    ],
    [
      'weeks mixed with another unit',
      { interval: '1 week 2 days' },
      ['2026-05-25', '2026-06-03', '2026-06-12', '2026-06-21'],
    ],
  ];

  test.each(cases)('fillMissingDates keeps the values: %s', (_name, granularity, days) => {
    const dates = days.map((day) => `${day}T00:00:00.000`);

    expect(resultSet(granularity, dates).tablePivot()).toEqual(dates.map((date, i) => ({
      'Orders.createdAt.custom': date,
      'Orders.count': i + 1,
    })));
  });

  test('drillDown covers the clicked week when the granularity has an offset', () => {
    const granularity = { interval: '1 week', offset: '2 days' };

    expect(
      resultSet(granularity, ['2026-06-10T00:00:00.000']).drillDown({ xValues: ['2026-06-10T00:00:00.000'] })?.timeDimensions
    ).toEqual([{
      dimension: 'Orders.createdAt',
      dateRange: ['2026-06-10T00:00:00.000', '2026-06-16T23:59:59.999'],
    }]);
  });
});
