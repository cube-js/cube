import ResultSet from '../src/ResultSet.js';
import { PivotConfig } from '../src/types.js';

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

  describe('joinDateRange', () => {
    const xValues = (joinDateRange: PivotConfig['joinDateRange']) => (
      resultSet1.pivot({ x: ['Orders.ts'], y: ['compareDateRange', 'measures'], joinDateRange })[0].xValues
    );
    const joined = ['2020-08-10T00:00:00.000, 2020-08-03T00:00:00.000'];

    test('true joins the dates of the periods into one label', () => {
      expect(xValues(true)).toStrictEqual(joined);
    });

    test('false keeps the dates of one period', () => {
      expect(xValues(false)).toStrictEqual(['2020-08-10T00:00:00.000']);
    });

    test('a function works as true and is not called', () => {
      const join = vi.fn(() => []);

      expect(xValues(join)).toStrictEqual(joined);
      expect(join).not.toHaveBeenCalled();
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
