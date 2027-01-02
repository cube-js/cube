import ResultSet from '../src/ResultSet.js';

const loadResponses = [
  {
    queryType: 'compareDateRangeQuery',
    results: [
      {
        query: {
          measures: ['Orders.count'],
          timeDimensions: [
            {
              dimension: 'Orders.ts',
              granularity: 'day',
              dateRange: ['2020-08-10T00:00:00.000', '2020-08-16T23:59:59.999'],
            },
          ],
          filters: [],
          timezone: 'UTC',
          order: [],
          dimensions: [],
        },
        data: [
          {
            'Orders.ts.day': '2020-08-10T00:00:00.000',
            'Orders.ts': '2020-08-10T00:00:00.000',
            'Orders.count': 1,
            compareDateRange: '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999',
          },
          {
            'Orders.ts.day': '2020-08-12T00:00:00.000',
            'Orders.ts': '2020-08-12T00:00:00.000',
            'Orders.count': 1,
            compareDateRange: '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999',
          },
        ],
        annotation: {
          measures: {
            'Orders.count': {
              title: 'Orders Count',
              shortTitle: 'Count',
              type: 'number',
              drillMembers: ['Orders.id', 'Orders.title'],
              drillMembersGrouped: { measures: [], dimensions: ['Orders.id', 'Orders.title'] },
            },
          },
          dimensions: {},
          segments: {},
          timeDimensions: {
            'Orders.ts.day': { title: 'Orders Ts', shortTitle: 'Ts', type: 'time' },
            'Orders.ts': { title: 'Orders Ts', shortTitle: 'Ts', type: 'time' },
          },
        },
      },
      {
        query: {
          measures: ['Orders.count'],
          timeDimensions: [
            {
              dimension: 'Orders.ts',
              granularity: 'day',
              dateRange: ['2020-08-03T00:00:00.000', '2020-08-09T23:59:59.999'],
            },
          ],
          filters: [],
          timezone: 'UTC',
          order: [],
          dimensions: [],
        },
        data: [
          {
            'Orders.ts.day': '2020-08-03T00:00:00.000',
            'Orders.ts': '2020-08-03T00:00:00.000',
            'Orders.count': 2,
            compareDateRange: '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999',
          },
          {
            'Orders.ts.day': '2020-08-04T00:00:00.000',
            'Orders.ts': '2020-08-04T00:00:00.000',
            'Orders.count': 1,
            compareDateRange: '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999',
          },
          {
            'Orders.ts.day': '2020-08-06T00:00:00.000',
            'Orders.ts': '2020-08-06T00:00:00.000',
            'Orders.count': 1,
            compareDateRange: '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999',
          },
          {
            'Orders.ts.day': '2020-08-08T00:00:00.000',
            'Orders.ts': '2020-08-08T00:00:00.000',
            'Orders.count': 1,
            compareDateRange: '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999',
          },
        ],
        annotation: {
          measures: {
            'Orders.count': {
              title: 'Orders Count',
              shortTitle: 'Count',
              type: 'number',
              drillMembers: ['Orders.id', 'Orders.title'],
              drillMembersGrouped: { measures: [], dimensions: ['Orders.id', 'Orders.title'] },
            },
          },
          dimensions: {},
          segments: {},
          timeDimensions: {
            'Orders.ts.day': { title: 'Orders Ts', shortTitle: 'Ts', type: 'time' },
            'Orders.ts': { title: 'Orders Ts', shortTitle: 'Ts', type: 'time' },
          },
        },
      },
    ],
    pivotQuery: {
      measures: ['Orders.count'],
      timeDimensions: [
        {
          dimension: 'Orders.ts',
          granularity: 'day',
          dateRange: ['2020-08-10T00:00:00.000', '2020-08-16T23:59:59.999'],
        },
      ],
      filters: [],
      timezone: 'UTC',
      order: [],
      dimensions: ['compareDateRange'],
      queryType: 'compareDateRangeQuery',
    },
  },
  {
    queryType: 'compareDateRangeQuery',
    results: [
      {
        query: {
          measures: ['Orders.count'],
          dimensions: ['Users.country'],
          timeDimensions: [
            {
              dimension: 'Orders.ts',
              granularity: 'day',
              dateRange: ['2020-08-10T00:00:00.000', '2020-08-16T23:59:59.999'],
            },
          ],
          filters: [],
          timezone: 'UTC',
          order: [],
        },
        data: [
          {
            'Users.country': 'US',
            'Orders.ts.day': '2020-08-10T00:00:00.000',
            'Orders.ts': '2020-08-10T00:00:00.000',
            'Orders.count': 1,
            compareDateRange: '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999',
          },
          {
            'Users.country': 'France',
            'Orders.ts.day': '2020-08-12T00:00:00.000',
            'Orders.ts': '2020-08-12T00:00:00.000',
            'Orders.count': 1,
            compareDateRange: '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999',
          },
        ],
        annotation: {
          measures: {
            'Orders.count': {
              title: 'Orders Count',
              shortTitle: 'Count',
              type: 'number',
              drillMembers: ['Orders.id', 'Orders.title'],
              drillMembersGrouped: {
                measures: [],
                dimensions: ['Orders.id', 'Orders.title'],
              },
            },
          },
          dimensions: {
            'Users.country': {
              title: 'Users Country',
              shortTitle: 'Country',
              type: 'string',
            },
          },
          segments: {},
          timeDimensions: {
            'Orders.ts.day': {
              title: 'Orders Ts',
              shortTitle: 'Ts',
              type: 'time',
            },
            'Orders.ts': { title: 'Orders Ts', shortTitle: 'Ts', type: 'time' },
          },
        },
      },
      {
        query: {
          measures: ['Orders.count'],
          dimensions: ['Users.country'],
          timeDimensions: [
            {
              dimension: 'Orders.ts',
              granularity: 'day',
              dateRange: ['2020-08-03T00:00:00.000', '2020-08-09T23:59:59.999'],
            },
          ],
          filters: [],
          timezone: 'UTC',
          order: [],
        },
        data: [
          {
            'Users.country': 'Australia',
            'Orders.ts.day': '2020-08-03T00:00:00.000',
            'Orders.ts': '2020-08-03T00:00:00.000',
            'Orders.count': 2,
            compareDateRange: '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999',
          },
          {
            'Users.country': 'France',
            'Orders.ts.day': '2020-08-04T00:00:00.000',
            'Orders.ts': '2020-08-04T00:00:00.000',
            'Orders.count': 1,
            compareDateRange: '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999',
          },
          {
            'Users.country': 'US',
            'Orders.ts.day': '2020-08-06T00:00:00.000',
            'Orders.ts': '2020-08-06T00:00:00.000',
            'Orders.count': 1,
            compareDateRange: '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999',
          },
          {
            'Users.country': 'France',
            'Orders.ts.day': '2020-08-08T00:00:00.000',
            'Orders.ts': '2020-08-08T00:00:00.000',
            'Orders.count': 1,
            compareDateRange: '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999',
          },
        ],
        annotation: {
          measures: {
            'Orders.count': {
              title: 'Orders Count',
              shortTitle: 'Count',
              type: 'number',
              drillMembers: ['Orders.id', 'Orders.title'],
              drillMembersGrouped: {
                measures: [],
                dimensions: ['Orders.id', 'Orders.title'],
              },
            },
          },
          dimensions: {
            'Users.country': {
              title: 'Users Country',
              shortTitle: 'Country',
              type: 'string',
            },
          },
          segments: {},
          timeDimensions: {
            'Orders.ts.day': {
              title: 'Orders Ts',
              shortTitle: 'Ts',
              type: 'time',
            },
            'Orders.ts': { title: 'Orders Ts', shortTitle: 'Ts', type: 'time' },
          },
        },
      },
    ],
    pivotQuery: {
      measures: ['Orders.count'],
      dimensions: ['compareDateRange', 'Users.country'],
      timeDimensions: [
        {
          dimension: 'Orders.ts',
          granularity: 'day',
          dateRange: ['2020-08-03T00:00:00.000', '2020-08-09T23:59:59.999'],
        },
      ],
      filters: [],
      timezone: 'UTC',
      order: [],
      queryType: 'compareDateRangeQuery',
    },
  },
];

describe('compare date range', () => {
  const resultSet1 = new ResultSet(loadResponses[0] as any);
  const resultSet2 = new ResultSet(loadResponses[1] as any);

  describe('series and seriesNames', () => {
    test('with a single time dimension', () => {
      expect(resultSet1.seriesNames()).toStrictEqual([
        {
          key: '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,Orders.count',
          title: '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999, Orders Count',
          shortTitle: '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999, Count',
          yValues: ['2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999', 'Orders.count'],
        },
        {
          key: '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,Orders.count',
          title: '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999, Orders Count',
          shortTitle: '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999, Count',
          yValues: ['2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999', 'Orders.count'],
        },
      ]);

      expect(resultSet1.series()).toStrictEqual([
        {
          key: '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,Orders.count',
          series: [
            {
              value: 1,
              x: '2020-08-10T00:00:00.000',
            },
            {
              value: 0,
              x: '2020-08-11T00:00:00.000',
            },
            {
              value: 1,
              x: '2020-08-12T00:00:00.000',
            },
            {
              value: 0,
              x: '2020-08-13T00:00:00.000',
            },
            {
              value: 0,
              x: '2020-08-14T00:00:00.000',
            },
            {
              value: 0,
              x: '2020-08-15T00:00:00.000',
            },
            {
              value: 0,
              x: '2020-08-16T00:00:00.000',
            },
          ],
          shortTitle: '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999, Count',
          title: '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999, Orders Count',
        },
        {
          key: '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,Orders.count',
          series: [
            {
              value: 2,
              x: '2020-08-10T00:00:00.000',
            },
            {
              value: 1,
              x: '2020-08-11T00:00:00.000',
            },
            {
              value: 0,
              x: '2020-08-12T00:00:00.000',
            },
            {
              value: 1,
              x: '2020-08-13T00:00:00.000',
            },
            {
              value: 0,
              x: '2020-08-14T00:00:00.000',
            },
            {
              value: 1,
              x: '2020-08-15T00:00:00.000',
            },
            {
              value: 0,
              x: '2020-08-16T00:00:00.000',
            },
          ],
          shortTitle: '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999, Count',
          title: '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999, Orders Count',
        },
      ]);
    });
  });

  describe('chartPivot', () => {
    test('with a single time dimension', () => {
      expect(resultSet1.chartPivot()).toStrictEqual([
        {
          x: '2020-08-10T00:00:00.000',
          xValues: ['2020-08-10T00:00:00.000'],
          '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,Orders.count': 1,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,Orders.count': 2,
        },
        {
          x: '2020-08-11T00:00:00.000',
          xValues: ['2020-08-11T00:00:00.000'],
          '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,Orders.count': 0,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,Orders.count': 1,
        },
        {
          x: '2020-08-12T00:00:00.000',
          xValues: ['2020-08-12T00:00:00.000'],
          '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,Orders.count': 1,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,Orders.count': 0,
        },
        {
          x: '2020-08-13T00:00:00.000',
          xValues: ['2020-08-13T00:00:00.000'],
          '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,Orders.count': 0,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,Orders.count': 1,
        },
        {
          x: '2020-08-14T00:00:00.000',
          xValues: ['2020-08-14T00:00:00.000'],
          '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,Orders.count': 0,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,Orders.count': 0,
        },
        {
          x: '2020-08-15T00:00:00.000',
          xValues: ['2020-08-15T00:00:00.000'],
          '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,Orders.count': 0,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,Orders.count': 1,
        },
        {
          x: '2020-08-16T00:00:00.000',
          xValues: ['2020-08-16T00:00:00.000'],
          '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,Orders.count': 0,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,Orders.count': 0,
        },
      ]);
    });

    test('with two dimensions', () => {
      expect(resultSet2.chartPivot()).toStrictEqual([
        {
          x: '2020-08-10T00:00:00.000',
          xValues: ['2020-08-10T00:00:00.000'],
          '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,US,Orders.count': 1,
          '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,France,Orders.count': 0,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,Australia,Orders.count': 2,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,France,Orders.count': 0,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,US,Orders.count': 0,
        },
        {
          x: '2020-08-11T00:00:00.000',
          xValues: ['2020-08-11T00:00:00.000'],
          '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,US,Orders.count': 0,
          '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,France,Orders.count': 0,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,Australia,Orders.count': 0,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,France,Orders.count': 1,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,US,Orders.count': 0,
        },
        {
          x: '2020-08-12T00:00:00.000',
          xValues: ['2020-08-12T00:00:00.000'],
          '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,US,Orders.count': 0,
          '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,France,Orders.count': 1,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,Australia,Orders.count': 0,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,France,Orders.count': 0,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,US,Orders.count': 0,
        },
        {
          x: '2020-08-13T00:00:00.000',
          xValues: ['2020-08-13T00:00:00.000'],
          '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,US,Orders.count': 0,
          '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,France,Orders.count': 0,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,Australia,Orders.count': 0,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,France,Orders.count': 0,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,US,Orders.count': 1,
        },
        {
          x: '2020-08-14T00:00:00.000',
          xValues: ['2020-08-14T00:00:00.000'],
          '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,US,Orders.count': 0,
          '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,France,Orders.count': 0,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,Australia,Orders.count': 0,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,France,Orders.count': 0,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,US,Orders.count': 0,
        },
        {
          x: '2020-08-15T00:00:00.000',
          xValues: ['2020-08-15T00:00:00.000'],
          '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,US,Orders.count': 0,
          '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,France,Orders.count': 0,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,Australia,Orders.count': 0,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,France,Orders.count': 1,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,US,Orders.count': 0,
        },
        {
          x: '2020-08-16T00:00:00.000',
          xValues: ['2020-08-16T00:00:00.000'],
          '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,US,Orders.count': 0,
          '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,France,Orders.count': 0,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,Australia,Orders.count': 0,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,France,Orders.count': 0,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,US,Orders.count': 0,
        },
      ]);
    });
  });

  describe('tablePivot and tableColumns', () => {
    test('with a single time dimension', () => {
      const pivotConfig = {
        x: ['Orders.ts.day'],
        y: ['compareDateRange', 'measures'],
      };

      expect(resultSet1.tableColumns(pivotConfig)).toMatchObject([
        {
          key: 'Orders.ts.day',
          title: 'Orders Ts',
          shortTitle: 'Ts',
          type: 'time',
          dataIndex: 'Orders.ts.day',
        },
        {
          key: '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999',
          title: '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999',
          shortTitle: '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999',
          children: [
            {
              key: 'Orders.count',
              type: 'number',
              dataIndex: '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,Orders.count',
              title: 'Orders Count',
              shortTitle: 'Count',
            },
          ],
        },
        {
          key: '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999',
          title: '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999',
          shortTitle: '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999',
          children: [
            {
              key: 'Orders.count',
              type: 'number',
              dataIndex: '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,Orders.count',
              title: 'Orders Count',
              shortTitle: 'Count',
            },
          ],
        },
      ]);

      expect(resultSet1.tablePivot(pivotConfig)).toStrictEqual([
        {
          'Orders.ts.day': '2020-08-10T00:00:00.000',
          '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,Orders.count': 1,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,Orders.count': 2,
        },
        {
          'Orders.ts.day': '2020-08-11T00:00:00.000',
          '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,Orders.count': 0,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,Orders.count': 1,
        },
        {
          'Orders.ts.day': '2020-08-12T00:00:00.000',
          '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,Orders.count': 1,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,Orders.count': 0,
        },
        {
          'Orders.ts.day': '2020-08-13T00:00:00.000',
          '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,Orders.count': 0,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,Orders.count': 1,
        },
        {
          'Orders.ts.day': '2020-08-14T00:00:00.000',
          '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,Orders.count': 0,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,Orders.count': 0,
        },
        {
          'Orders.ts.day': '2020-08-15T00:00:00.000',
          '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,Orders.count': 0,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,Orders.count': 1,
        },
        {
          'Orders.ts.day': '2020-08-16T00:00:00.000',
          '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,Orders.count': 0,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,Orders.count': 0,
        },
      ]);
    });

    test('with two dimensions', () => {
      const pivotConfig = {
        x: ['Orders.ts.day'],
        y: ['compareDateRange', 'Users.country', 'measures'],
      };

      expect(resultSet2.tableColumns(pivotConfig)).toMatchObject([
        {
          key: 'Orders.ts.day',
          title: 'Orders Ts',
          shortTitle: 'Ts',
          type: 'time',
          dataIndex: 'Orders.ts.day',
        },
        {
          key: '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999',
          title: '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999',
          shortTitle: '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999',
          children: [
            {
              key: 'US',
              type: 'string',
              title: 'Users Country US',
              shortTitle: 'US',
              children: [
                {
                  key: 'Orders.count',
                  type: 'number',
                  dataIndex: '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,US,Orders.count',
                  title: 'Orders Count',
                  shortTitle: 'Count',
                },
              ],
            },
            {
              key: 'France',
              type: 'string',
              title: 'Users Country France',
              shortTitle: 'France',
              children: [
                {
                  key: 'Orders.count',
                  type: 'number',
                  dataIndex: '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,France,Orders.count',
                  title: 'Orders Count',
                  shortTitle: 'Count',
                },
              ],
            },
          ],
        },
        {
          key: '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999',
          title: '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999',
          shortTitle: '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999',
          children: [
            {
              key: 'Australia',
              type: 'string',
              title: 'Users Country Australia',
              shortTitle: 'Australia',
              children: [
                {
                  key: 'Orders.count',
                  type: 'number',
                  dataIndex: '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,Australia,Orders.count',
                  title: 'Orders Count',
                  shortTitle: 'Count',
                },
              ],
            },
            {
              key: 'France',
              type: 'string',
              title: 'Users Country France',
              shortTitle: 'France',
              children: [
                {
                  key: 'Orders.count',
                  type: 'number',
                  dataIndex: '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,France,Orders.count',
                  title: 'Orders Count',
                  shortTitle: 'Count',
                },
              ],
            },
            {
              key: 'US',
              type: 'string',
              title: 'Users Country US',
              shortTitle: 'US',
              children: [
                {
                  key: 'Orders.count',
                  type: 'number',
                  dataIndex: '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,US,Orders.count',
                  title: 'Orders Count',
                  shortTitle: 'Count',
                },
              ],
            },
          ],
        },
      ]);

      expect(resultSet2.tablePivot(pivotConfig)).toStrictEqual([
        {
          'Orders.ts.day': '2020-08-10T00:00:00.000',
          '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,US,Orders.count': 1,
          '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,France,Orders.count': 0,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,Australia,Orders.count': 2,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,France,Orders.count': 0,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,US,Orders.count': 0,
        },
        {
          'Orders.ts.day': '2020-08-11T00:00:00.000',
          '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,US,Orders.count': 0,
          '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,France,Orders.count': 0,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,Australia,Orders.count': 0,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,France,Orders.count': 1,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,US,Orders.count': 0,
        },
        {
          'Orders.ts.day': '2020-08-12T00:00:00.000',
          '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,US,Orders.count': 0,
          '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,France,Orders.count': 1,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,Australia,Orders.count': 0,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,France,Orders.count': 0,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,US,Orders.count': 0,
        },
        {
          'Orders.ts.day': '2020-08-13T00:00:00.000',
          '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,US,Orders.count': 0,
          '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,France,Orders.count': 0,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,Australia,Orders.count': 0,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,France,Orders.count': 0,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,US,Orders.count': 1,
        },
        {
          'Orders.ts.day': '2020-08-14T00:00:00.000',
          '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,US,Orders.count': 0,
          '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,France,Orders.count': 0,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,Australia,Orders.count': 0,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,France,Orders.count': 0,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,US,Orders.count': 0,
        },
        {
          'Orders.ts.day': '2020-08-15T00:00:00.000',
          '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,US,Orders.count': 0,
          '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,France,Orders.count': 0,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,Australia,Orders.count': 0,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,France,Orders.count': 1,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,US,Orders.count': 0,
        },
        {
          'Orders.ts.day': '2020-08-16T00:00:00.000',
          '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,US,Orders.count': 0,
          '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,France,Orders.count': 0,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,Australia,Orders.count': 0,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,France,Orders.count': 0,
          '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999,US,Orders.count': 0,
        },
      ]);
    });
  });

  describe('a date range with no rows', () => {
    const emptyPeriod = structuredClone(loadResponses[0]);
    emptyPeriod.results[1].data = [];
    const resultSet = new ResultSet(emptyPeriod as any);
    const empty = '2020-08-03T00:00:00.000 - 2020-08-09T23:59:59.999';

    test('keeps its series, filled with zeros', () => {
      expect(resultSet.seriesNames().map(({ key }) => key)).toStrictEqual([
        '2020-08-10T00:00:00.000 - 2020-08-16T23:59:59.999,Orders.count',
        `${empty},Orders.count`,
      ]);
      const series = resultSet.series().find(({ key }) => key === `${empty},Orders.count`);
      expect(series?.series).toHaveLength(7);
      expect(series?.series.every(({ value }) => value === 0)).toBe(true);
    });

    test('keeps its table column', () => {
      expect(resultSet.tableColumns().map(({ key }) => key)).toContain(empty);
      expect(resultSet.tablePivot()[0][`${empty},Orders.count`]).toBe(0);
    });
  });
});

describe('compare date range with dimensions on `x`', () => {
  const november = ['2026-11-01T00:00:00.000', '2026-11-30T23:59:59.999'];
  const october = ['2026-10-01T00:00:00.000', '2026-10-31T23:59:59.999'];
  const september = ['2026-09-01T00:00:00.000', '2026-09-30T23:59:59.999'];
  const [nov, oct, sep] = [november, october, september].map(range => range.join(' - '));

  const member = (title: string, type: string) => ({ title, shortTitle: title, type });

  type Period = [dateRange: string[], rows: Record<string, unknown>[]];

  const compare = (periods: Period[], query: Record<string, any> = {}, timeDimensions = {}) => {
    const queries = periods.map(([dateRange]) => ({
      measures: ['Orders.amount'],
      dimensions: ['Orders.region'],
      timezone: 'UTC',
      ...query,
      timeDimensions: [
        { dimension: 'Orders.createdAt', dateRange, ...query.timeDimension },
        ...(query.timeDimensions || []),
      ],
    }));

    return new ResultSet({
      queryType: 'compareDateRangeQuery',
      results: periods.map(([dateRange, rows], index) => ({
        query: queries[index],
        annotation: {
          measures: {
            'Orders.amount': member('Amount', 'number'),
            'Orders.count': member('Count', 'number'),
          },
          dimensions: {
            'Orders.region': member('Region', 'string'),
            'Orders.plan': member('Plan', 'string'),
          },
          segments: {},
          timeDimensions,
        },
        data: rows.map(row => ({ ...row, compareDateRange: dateRange.join(' - ') })),
      })),
      pivotQuery: {
        ...queries[0],
        dimensions: ['compareDateRange', ...queries[0].dimensions],
        queryType: 'compareDateRangeQuery',
      },
    } as any);
  };

  const byRegion = (amounts: [unknown, number][]) => amounts.map(([region, amount]) => ({
    'Orders.region': region,
    'Orders.amount': amount,
  }));

  const novemberRows = byRegion([['EMEA', 500], ['US', 400], ['APAC', 100]]);
  const octoberRows = byRegion([['US', 450], ['EMEA', 300], ['LATAM', 50]]);

  test('keeps each value on the row of its dimension', () => {
    const resultSet = compare([[november, novemberRows], [october, octoberRows]]);

    expect(resultSet.tablePivot()).toStrictEqual([
      { 'Orders.region': 'EMEA', [`${nov},Orders.amount`]: 500, [`${oct},Orders.amount`]: 300 },
      { 'Orders.region': 'US', [`${nov},Orders.amount`]: 400, [`${oct},Orders.amount`]: 450 },
      { 'Orders.region': 'APAC', [`${nov},Orders.amount`]: 100, [`${oct},Orders.amount`]: 0 },
      { 'Orders.region': 'LATAM', [`${nov},Orders.amount`]: 0, [`${oct},Orders.amount`]: 50 },
    ]);
  });

  test('fills the missing cells with `fillWithValue`', () => {
    const resultSet = compare([[november, novemberRows], [october, octoberRows]]);
    const pivotConfig = { x: ['Orders.region'], y: ['compareDateRange', 'measures'], fillWithValue: '-' };

    expect(resultSet.chartPivot(pivotConfig).slice(2)).toStrictEqual([
      { x: 'APAC', xValues: ['APAC'], [`${nov},Orders.amount`]: 100, [`${oct},Orders.amount`]: '-' },
      { x: 'LATAM', xValues: ['LATAM'], [`${nov},Orders.amount`]: '-', [`${oct},Orders.amount`]: 50 },
    ]);
  });

  test('keeps the rows when another range is empty', () => {
    expect(compare([[november, novemberRows], [october, []]]).tablePivot()).toStrictEqual([
      { 'Orders.region': 'EMEA', [`${nov},Orders.amount`]: 500 },
      { 'Orders.region': 'US', [`${nov},Orders.amount`]: 400 },
      { 'Orders.region': 'APAC', [`${nov},Orders.amount`]: 100 },
    ]);
  });

  test('matches three ranges and several measures', () => {
    const row = (region: string, amount: number, count: number) => ({
      'Orders.region': region, 'Orders.amount': amount, 'Orders.count': count
    });
    const resultSet = compare([
      [november, [row('US', 1, 2)]],
      [october, [row('EMEA', 3, 4), row('US', 5, 6)]],
      [september, [row('APAC', 7, 8), row('EMEA', 9, 10)]],
    ], { measures: ['Orders.amount', 'Orders.count'] });
    const values = resultSet.tablePivot().map(({ 'Orders.region': region, ...cells }) => [
      region,
      ...[nov, oct, sep].flatMap(range => [cells[`${range},Orders.amount`], cells[`${range},Orders.count`]]),
    ]);

    expect(values).toStrictEqual([
      ['US', 1, 2, 5, 6, 0, 0],
      ['EMEA', 0, 0, 3, 4, 9, 10],
      ['APAC', 0, 0, 0, 0, 7, 8],
    ]);
  });

  test('tells `null` from the text "null" and matches a number with its text', () => {
    const resultSet = compare([
      [november, byRegion([[null, 1], ['null', 2], [7, 3]])],
      [october, byRegion([['null', 20], ['7', 30], [null, 10]])],
    ]);

    expect(resultSet.pivot({ x: ['Orders.region'], y: ['compareDateRange', 'measures'] })
      .map(({ xValues, yValuesArray }) => [...xValues, ...yValuesArray.map(([, value]) => value)])).toStrictEqual([
      [null, 1, 10],
      ['null', 2, 20],
      [7, 3, 30],
    ]);
  });

  test('matches several dimensions, whatever characters they hold', () => {
    const row = (region: string, plan: string, amount: number) => ({
      'Orders.region': region, 'Orders.plan': plan, 'Orders.amount': amount
    });
    const resultSet = compare([
      [november, [row('a, b', 'c', 1), row('US', 'Pro', 2)]],
      [october, [row('US', 'Free', 30), row('a', 'b, c', 10), row('US', 'Pro', 20)]],
    ], { dimensions: ['Orders.region', 'Orders.plan'] });

    expect(resultSet.tablePivot().map(cells => Object.values(cells))).toStrictEqual([
      ['a, b', 'c', 1, 0],
      ['US', 'Pro', 2, 20],
      ['US', 'Free', 0, 30],
      ['a', 'b, c', 0, 10],
    ]);
  });

  test('matches the compared date by its place in the range next to a dimension', () => {
    const row = (day: string, region: string, amount: number) => ({
      'Orders.createdAt.day': `${day}T00:00:00.000`,
      'Orders.createdAt': `${day}T00:00:00.000`,
      'Orders.region': region,
      'Orders.amount': amount,
    });
    const resultSet = compare([
      [november, [row('2026-11-01', 'US', 1), row('2026-11-03', 'EMEA', 2)]],
      [october, [
        row('2026-10-01', 'EMEA', 10), row('2026-10-01', 'US', 20), row('2026-10-02', 'US', 30),
        row('2026-10-03', 'EMEA', 40), row('2026-10-31', 'US', 50),
      ]],
    ], { timeDimension: { granularity: 'day' } });

    expect(resultSet.tablePivot().map(cells => Object.values(cells))).toStrictEqual([
      ['2026-11-01T00:00:00.000', 'US', 1, 20],
      ['2026-11-01T00:00:00.000', 'EMEA', 0, 10],
      ['2026-11-02T00:00:00.000', 'US', 0, 30],
      ['2026-11-03T00:00:00.000', 'EMEA', 2, 40],
      ['2026-10-31T00:00:00.000', 'US', 0, 50],
    ]);
  });

  test.each([
    ['hour', ['2026-03-08T00:00:00.000', '2026-03-08T23:59:59.999'], '2026-03-08T05:00:00.000',
      ['2026-03-01T00:00:00.000', '2026-03-01T23:59:59.999'], '2026-03-01T05:00:00.000'],
    ['week', ['2026-11-04T00:00:00.000', '2026-11-20T23:59:59.999'], '2026-11-09T00:00:00.000',
      ['2026-10-01T00:00:00.000', '2026-10-17T23:59:59.999'], '2026-10-05T00:00:00.000'],
    ['month', ['2026-01-01T00:00:00.000', '2026-12-31T23:59:59.999'], '2026-02-01T00:00:00.000',
      ['2025-01-01T00:00:00.000', '2025-12-31T23:59:59.999'], '2025-02-01T00:00:00.000'],
    ['quarter', ['2026-04-01T00:00:00.000', '2026-12-31T23:59:59.999'], '2026-10-01T00:00:00.000',
      ['2025-01-01T00:00:00.000', '2025-09-30T23:59:59.999'], '2025-07-01T00:00:00.000'],
    ['year', ['2024-01-01T00:00:00.000', '2025-12-31T23:59:59.999'], '2025-01-01T00:00:00.000',
      ['2022-01-01T00:00:00.000', '2023-12-31T23:59:59.999'], '2023-01-01T00:00:00.000'],
  ])('matches the same %s of each range', (granularity, range, date, previousRange, previousDate) => {
    const row = (value: string, region: string, amount: number) => ({
      [`Orders.createdAt.${granularity}`]: value, 'Orders.region': region, 'Orders.amount': amount
    });

    expect(compare([
      [range, [row(date, 'US', 1)]],
      [previousRange, [row(previousDate, 'EMEA', 20), row(previousDate, 'US', 10)]],
    ], { timeDimension: { granularity } }).tablePivot().map(cells => Object.values(cells))).toStrictEqual([
      [date, 'US', 1, 10],
      [date, 'EMEA', 0, 20],
    ]);
  });

  test('matches the same bucket of a custom granularity of each range', () => {
    const row = (date: string, region: string, amount: number) => ({
      'Orders.createdAt.sprint': `${date}T00:00:00.000`, 'Orders.region': region, 'Orders.amount': amount
    });

    // Sprints start on 2026-10-05, 10-19, 11-02 and 11-16
    expect(compare([
      [['2026-11-02T00:00:00.000', '2026-11-29T23:59:59.999'], [row('2026-11-16', 'US', 1)]],
      [['2026-10-05T00:00:00.000', '2026-11-01T23:59:59.999'], [
        row('2026-10-05', 'US', 10), row('2026-10-19', 'EMEA', 20), row('2026-10-19', 'US', 30)
      ]],
    ], { timeDimension: { granularity: 'sprint' } }, {
      'Orders.createdAt.sprint': {
        ...member('Created At', 'time'),
        granularity: { name: 'sprint', interval: '2 weeks', origin: '2026-10-05T00:00:00.000' },
      },
    }).tablePivot().map(cells => Object.values(cells))).toStrictEqual([
      ['2026-11-02T00:00:00.000', 'US', 0, 10],
      ['2026-11-16T00:00:00.000', 'US', 1, 30],
      ['2026-11-16T00:00:00.000', 'EMEA', 0, 20],
    ]);
  });

  test('matches a time dimension that is not compared by its date', () => {
    const row = (month: string, amount: number) => ({
      'Orders.closedAt.month': `${month}T00:00:00.000`,
      'Orders.closedAt': `${month}T00:00:00.000`,
      'Orders.amount': amount,
    });
    const query = { dimensions: [], timeDimensions: [{ dimension: 'Orders.closedAt', granularity: 'month' }] };
    const pivotConfig = { x: ['Orders.closedAt.month'], y: ['compareDateRange', 'measures'] };

    expect(compare([
      [november, [row('2026-11-01', 1), row('2027-01-01', 2)]],
      [october, [row('2026-10-01', 10), row('2026-12-01', 20), row('2027-01-01', 30)]],
    ], query).tablePivot(pivotConfig).map(cells => Object.values(cells))).toStrictEqual([
      ['2026-10-01T00:00:00.000', 0, 10],
      ['2026-11-01T00:00:00.000', 1, 0],
      ['2026-12-01T00:00:00.000', 0, 20],
      ['2027-01-01T00:00:00.000', 2, 30],
    ]);

    expect(compare([
      [november, [row('2027-01-01', 2), row('2026-11-01', 1)]],
      [october, [row('2026-12-01', 20), row('2026-10-01', 10)]],
    ], query).tablePivot(pivotConfig).map(cells => Object.values(cells)[0])).toStrictEqual([
      '2027-01-01T00:00:00.000',
      '2026-12-01T00:00:00.000',
      '2026-11-01T00:00:00.000',
      '2026-10-01T00:00:00.000',
    ]);
  });

  test('gives each range its own rows when `compareDateRange` is on `x`', () => {
    const resultSet = compare([[november, novemberRows], [october, octoberRows]]);

    expect(resultSet.tablePivot({ x: ['compareDateRange', 'Orders.region'], y: ['measures'] })
      .map(cells => Object.values(cells))).toStrictEqual([
      [nov, 'EMEA', 500],
      [nov, 'US', 400],
      [nov, 'APAC', 100],
      [oct, 'US', 450],
      [oct, 'EMEA', 300],
      [oct, 'LATAM', 50],
    ]);

    expect(resultSet.tablePivot({ x: ['compareDateRange'], y: ['Orders.region', 'measures'] })).toStrictEqual([
      {
        compareDateRange: nov,
        'EMEA,Orders.amount': 500,
        'US,Orders.amount': 400,
        'APAC,Orders.amount': 100,
        'LATAM,Orders.amount': 0,
      },
      {
        compareDateRange: oct,
        'EMEA,Orders.amount': 300,
        'US,Orders.amount': 450,
        'APAC,Orders.amount': 0,
        'LATAM,Orders.amount': 50,
      },
    ]);
  });
});
