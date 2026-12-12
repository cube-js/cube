import ResultSet from '../src/ResultSet.js';
import { PivotConfig } from '../src/types.js';
import blendingLoadResponses from './fixtures/datablending/load-responses.json' with { type: 'json' };

describe('resultSet tablePivot and tableColumns', () => {
  describe('it works with one measure', () => {
    const resultSet = new ResultSet({
      query: {
        measures: ['Orders.count'],
        dimensions: ['Users.country', 'Users.gender'],
      },
      data: [
        {
          'Users.country': 'Germany',
          'Users.gender': 'male',
          'Orders.count': 10,
          'Orders.amount': 11,
        },
        {
          'Users.country': 'Germany',
          'Users.gender': 'female',
          'Orders.count': 12,
          'Orders.amount': 13,
        },
        {
          'Users.country': 'US',
          'Users.gender': 'male',
          'Orders.count': 5,
          'Orders.amount': 6,
        },
        {
          'Users.country': 'US',
          'Users.gender': 'female',
          'Orders.count': 7,
          'Orders.amount': 8,
        },
      ],
      annotation: {
        measures: {
          'Orders.count': {
            title: 'Orders Count',
            shortTitle: 'Count',
            type: 'number',
          },
          'Orders.amount': {
            title: 'Orders Amount',
            shortTitle: 'Amount',
            type: 'number',
          },
        },
        dimensions: {
          'Users.country': {
            title: 'Users Country',
            shortTitle: 'Country',
            type: 'string',
          },
          'Users.gender': {
            title: 'Users Gender',
            shortTitle: 'Gender',
            type: 'string',
          },
        },
        segments: {},
        timeDimensions: {},
      },
    } as any);

    describe('all dimensions on `x` axis', () => {
      const pivotConfig: PivotConfig = {
        x: ['Users.country', 'Users.gender'],
        y: ['measures'],
      };

      test('tablePivot', () => {
        expect(resultSet.tablePivot(pivotConfig)).toEqual([
          {
            'Users.country': 'Germany',
            'Users.gender': 'male',
            'Orders.count': 10,
          },
          {
            'Users.country': 'Germany',
            'Users.gender': 'female',
            'Orders.count': 12,
          },
          {
            'Users.country': 'US',
            'Users.gender': 'male',
            'Orders.count': 5,
          },
          {
            'Users.country': 'US',
            'Users.gender': 'female',
            'Orders.count': 7,
          },
        ]);
      });

      test('tableColumns', () => {
        expect(resultSet.tableColumns(pivotConfig)).toEqual([
          {
            key: 'Users.country',
            dataIndex: 'Users.country',
            title: 'Users Country',
            shortTitle: 'Country',
            type: 'string',
            format: undefined,
            meta: undefined,
          },
          {
            key: 'Users.gender',
            dataIndex: 'Users.gender',
            title: 'Users Gender',
            shortTitle: 'Gender',
            type: 'string',
            format: undefined,
            meta: undefined,
          },
          {
            key: 'Orders.count',
            dataIndex: 'Orders.count',
            title: 'Orders Count',
            shortTitle: 'Count',
            type: 'number',
            format: undefined,
            meta: undefined,
          },
        ]);
      });
    });

    describe('one dimension on `x` and one one `y` axis', () => {
      const pivotConfig: PivotConfig = {
        x: ['Users.country'],
        y: ['Users.gender', 'measures'],
      };

      test('tablePivot', () => {
        expect(resultSet.tablePivot(pivotConfig)).toEqual([
          {
            'Users.country': 'Germany',
            'male,Orders.count': 10,
            'female,Orders.count': 12,
          },
          {
            'Users.country': 'US',
            'male,Orders.count': 5,
            'female,Orders.count': 7,
          },
        ]);
      });

      test('tableColumns', () => {
        expect(resultSet.tableColumns(pivotConfig)).toEqual([
          {
            key: 'Users.country',
            title: 'Users Country',
            shortTitle: 'Country',
            type: 'string',
            dataIndex: 'Users.country',
            format: undefined,
            meta: undefined,
          },
          {
            key: 'male',
            type: 'string',
            title: 'Users Gender male',
            shortTitle: 'male',
            format: undefined,
            meta: undefined,
            children: [
              {
                key: 'Orders.count',
                type: 'number',
                dataIndex: 'male,Orders.count',
                title: 'Orders Count',
                shortTitle: 'Count',
                format: undefined,
                meta: undefined,
              },
            ],
          },
          {
            key: 'female',
            type: 'string',
            title: 'Users Gender female',
            shortTitle: 'female',
            format: undefined,
            meta: undefined,
            children: [
              {
                key: 'Orders.count',
                type: 'number',
                dataIndex: 'female,Orders.count',
                title: 'Orders Count',
                shortTitle: 'Count',
                format: undefined,
                meta: undefined,
              },
            ],
          },
        ]);
      });
    });

    describe('all dimensions and measures on `y` axis', () => {
      const pivotConfig = {
        x: [],
        y: ['Users.country', 'Users.gender', 'measures'],
      };

      test('tablePivot', () => {
        expect(resultSet.tablePivot(pivotConfig)).toEqual([
          {
            'Germany,male,Orders.count': 10,
            'Germany,female,Orders.count': 12,
            'US,male,Orders.count': 5,
            'US,female,Orders.count': 7,
          },
        ]);
      });

      test('tableColumns', () => {
        expect(resultSet.tableColumns(pivotConfig)).toEqual([
          {
            key: 'Germany',
            type: 'string',
            title: 'Users Country Germany',
            shortTitle: 'Germany',
            meta: undefined,
            format: undefined,
            children: [
              {
                key: 'male',
                type: 'string',
                title: 'Users Gender male',
                shortTitle: 'male',
                meta: undefined,
                format: undefined,
                children: [
                  {
                    key: 'Orders.count',
                    type: 'number',
                    dataIndex: 'Germany,male,Orders.count',
                    title: 'Orders Count',
                    shortTitle: 'Count',
                    meta: undefined,
                    format: undefined,
                  },
                ],
              },
              {
                key: 'female',
                type: 'string',
                title: 'Users Gender female',
                shortTitle: 'female',
                meta: undefined,
                format: undefined,
                children: [
                  {
                    key: 'Orders.count',
                    type: 'number',
                    dataIndex: 'Germany,female,Orders.count',
                    title: 'Orders Count',
                    shortTitle: 'Count',
                    meta: undefined,
                    format: undefined,
                  },
                ],
              },
            ],
          },
          {
            key: 'US',
            type: 'string',
            title: 'Users Country US',
            shortTitle: 'US',
            meta: undefined,
            format: undefined,
            children: [
              {
                key: 'male',
                type: 'string',
                title: 'Users Gender male',
                shortTitle: 'male',
                meta: undefined,
                format: undefined,
                children: [
                  {
                    key: 'Orders.count',
                    type: 'number',
                    dataIndex: 'US,male,Orders.count',
                    title: 'Orders Count',
                    shortTitle: 'Count',
                    meta: undefined,
                    format: undefined,
                  },
                ],
              },
              {
                key: 'female',
                type: 'string',
                title: 'Users Gender female',
                shortTitle: 'female',
                meta: undefined,
                format: undefined,
                children: [
                  {
                    key: 'Orders.count',
                    type: 'number',
                    dataIndex: 'US,female,Orders.count',
                    title: 'Orders Count',
                    shortTitle: 'Count',
                    meta: undefined,
                    format: undefined,
                  },
                ],
              },
            ],
          },
        ]);
      });
    });

    describe('all dimensions and measures on `x` axis', () => {
      const pivotConfig = {
        x: ['Users.country', 'Users.gender', 'measures'],
        y: [],
      };

      test('tablePivot', () => {
        expect(resultSet.tablePivot(pivotConfig)).toEqual([
          {
            'Users.country': 'Germany',
            'Users.gender': 'male',
            measures: 'Orders.count',
            value: 10,
          },
          {
            'Users.country': 'Germany',
            'Users.gender': 'female',
            measures: 'Orders.count',
            value: 12,
          },
          {
            'Users.country': 'US',
            'Users.gender': 'male',
            measures: 'Orders.count',
            value: 5,
          },
          {
            'Users.country': 'US',
            'Users.gender': 'female',
            measures: 'Orders.count',
            value: 7,
          },
        ]);
      });

      test('tableColumns', () => {
        expect(resultSet.tableColumns(pivotConfig)).toEqual([
          {
            key: 'Users.country',
            title: 'Users Country',
            shortTitle: 'Country',
            type: 'string',
            dataIndex: 'Users.country',
            format: undefined,
            meta: undefined,
          },
          {
            key: 'Users.gender',
            title: 'Users Gender',
            shortTitle: 'Gender',
            type: 'string',
            dataIndex: 'Users.gender',
            format: undefined,
            meta: undefined,
          },
          {
            key: 'measures',
            dataIndex: 'measures',
            title: 'Measures',
            shortTitle: 'Measures',
            type: 'string',
          },
          {
            key: 'value',
            dataIndex: 'value',
            title: 'Value',
            shortTitle: 'Value',
            type: 'string',
          },
        ]);
      });
    });

    test('measures on `x` axis', () => {
      const pivotConfig = {
        x: ['Users.gender', 'measures'],
        y: ['Users.country'],
      };

      expect(resultSet.tablePivot(pivotConfig)).toEqual([
        {
          'Users.gender': 'male',
          measures: 'Orders.count',
          US: 5,
          Germany: 10,
        },
        {
          'Users.gender': 'female',
          measures: 'Orders.count',
          US: 7,
          Germany: 12,
        },
      ]);
    });
  });

  describe('it works with more than one measure', () => {
    const resultSet = new ResultSet({
      query: {
        measures: ['Orders.count', 'Orders.amount'],
        dimensions: ['Users.country', 'Users.gender'],
      },
      data: [
        {
          'Users.country': 'Germany',
          'Users.gender': 'male',
          'Orders.count': 10,
          'Orders.amount': 11,
        },
        {
          'Users.country': 'Germany',
          'Users.gender': 'female',
          'Orders.count': 12,
          'Orders.amount': 13,
        },
        {
          'Users.country': 'US',
          'Users.gender': 'male',
          'Orders.count': 5,
          'Orders.amount': 6,
        },
        {
          'Users.country': 'US',
          'Users.gender': 'female',
          'Orders.count': 7,
          'Orders.amount': 8,
        },
      ],
      annotation: {
        measures: {
          'Orders.count': {
            title: 'Orders Count',
            shortTitle: 'Count',
            type: 'number',
          },
          'Orders.amount': {
            title: 'Orders Amount',
            shortTitle: 'Amount',
            type: 'number',
          },
        },
        dimensions: {
          'Users.country': {
            title: 'Users Country',
            shortTitle: 'Country',
            type: 'string',
          },
          'Users.gender': {
            title: 'Users Gender',
            shortTitle: 'Gender',
            type: 'string',
          },
        },
        segments: {},
        timeDimensions: {},
      },
    } as any);

    test('all dimensions on `x` axis', () => {
      const pivotConfig = {
        x: ['Users.country', 'Users.gender'],
        y: ['measures'],
      };

      expect(resultSet.tablePivot(pivotConfig)).toEqual([
        {
          'Users.country': 'Germany',
          'Users.gender': 'male',
          'Orders.count': 10,
          'Orders.amount': 11,
        },
        {
          'Users.country': 'Germany',
          'Users.gender': 'female',
          'Orders.count': 12,
          'Orders.amount': 13,
        },
        {
          'Users.country': 'US',
          'Users.gender': 'male',
          'Orders.count': 5,
          'Orders.amount': 6,
        },
        {
          'Users.country': 'US',
          'Users.gender': 'female',
          'Orders.count': 7,
          'Orders.amount': 8,
        },
      ]);
    });

    test('one dimension on `x` and one one `y` axis', () => {
      const pivotConfig = {
        x: ['Users.country'],
        y: ['Users.gender', 'measures'],
      };

      expect(resultSet.tablePivot(pivotConfig)).toEqual([
        {
          'Users.country': 'Germany',
          'male,Orders.count': 10,
          'female,Orders.count': 12,
          'male,Orders.amount': 11,
          'female,Orders.amount': 13,
        },
        {
          'Users.country': 'US',
          'male,Orders.count': 5,
          'female,Orders.count': 7,
          'male,Orders.amount': 6,
          'female,Orders.amount': 8,
        },
      ]);
    });

    test('all dimensions and measures on `y` axis', () => {
      const pivotConfig = {
        x: [],
        y: ['Users.country', 'Users.gender', 'measures'],
      };

      expect(resultSet.tablePivot(pivotConfig)).toEqual([
        {
          'Germany,male,Orders.count': 10,
          'Germany,male,Orders.amount': 11,
          'Germany,female,Orders.count': 12,
          'Germany,female,Orders.amount': 13,
          'US,male,Orders.count': 5,
          'US,male,Orders.amount': 6,
          'US,female,Orders.count': 7,
          'US,female,Orders.amount': 8,
        },
      ]);
    });

    test('measures on `x` axis', () => {
      const pivotConfig = {
        x: ['Users.gender', 'measures'],
        y: ['Users.country'],
      };

      expect(resultSet.tablePivot(pivotConfig)).toEqual([
        {
          'Users.gender': 'male',
          measures: 'Orders.count',
          US: 5,
          Germany: 10,
        },
        {
          'Users.gender': 'male',
          measures: 'Orders.amount',
          US: 6,
          Germany: 11,
        },
        {
          'Users.gender': 'female',
          measures: 'Orders.count',
          US: 7,
          Germany: 12,
        },
        {
          'Users.gender': 'female',
          measures: 'Orders.amount',
          US: 8,
          Germany: 13,
        },
      ]);
    });

    describe('`measures` before other members on an axis', () => {
      test('a dimension missing from the config is added before `measures`', () => {
        const pivotConfig = {
          x: ['Users.gender', 'measures'],
          y: [],
        };

        expect(resultSet.normalizePivotConfig(pivotConfig)).toMatchObject({
          x: ['Users.gender', 'Users.country', 'measures'],
          y: [],
        });

        const rows = resultSet.tablePivot(pivotConfig);

        expect(rows).toHaveLength(8);
        expect(rows.slice(0, 2)).toEqual([
          {
            'Users.gender': 'male',
            'Users.country': 'Germany',
            measures: 'Orders.count',
            value: 10,
          },
          {
            'Users.gender': 'male',
            'Users.country': 'Germany',
            measures: 'Orders.amount',
            value: 11,
          },
        ]);
      });

      test('normalizePivotConfig moves `measures` to the end of its axis', () => {
        expect(resultSet.normalizePivotConfig({
          x: ['measures', 'Users.gender'],
          y: ['Users.country'],
        })).toMatchObject({
          x: ['Users.gender', 'measures'],
          y: ['Users.country'],
        });

        expect(resultSet.normalizePivotConfig({
          x: [],
          y: ['Users.country', 'measures', 'Users.gender'],
        })).toMatchObject({
          x: [],
          y: ['Users.country', 'Users.gender', 'measures'],
        });
      });

      test('on `x`, tablePivot keeps dimension values under their dimension', () => {
        const pivotConfig = {
          x: ['measures', 'Users.gender'],
          y: ['Users.country'],
        };

        expect(resultSet.tablePivot(pivotConfig)).toEqual([
          {
            'Users.gender': 'male',
            measures: 'Orders.count',
            US: 5,
            Germany: 10,
          },
          {
            'Users.gender': 'male',
            measures: 'Orders.amount',
            US: 6,
            Germany: 11,
          },
          {
            'Users.gender': 'female',
            measures: 'Orders.count',
            US: 7,
            Germany: 12,
          },
          {
            'Users.gender': 'female',
            measures: 'Orders.amount',
            US: 8,
            Germany: 13,
          },
        ]);
      });

      test('on `x`, tableColumns matches `measures` placed last', () => {
        const columns = resultSet.tableColumns({
          x: ['measures', 'Users.gender'],
          y: ['Users.country'],
        });

        expect(columns.map(({ key }) => key)).toEqual(['Users.gender', 'measures', 'Germany', 'US']);
        expect(columns).toEqual(resultSet.tableColumns({
          x: ['Users.gender', 'measures'],
          y: ['Users.country'],
        }));
      });

      test('on `y`, tablePivot keys match the tableColumns data indexes', () => {
        const pivotConfig = {
          x: ['Users.country'],
          y: ['measures', 'Users.gender'],
        };

        const rows = resultSet.tablePivot(pivotConfig);

        expect(rows).toEqual([
          {
            'Users.country': 'Germany',
            'male,Orders.count': 10,
            'male,Orders.amount': 11,
            'female,Orders.count': 12,
            'female,Orders.amount': 13,
          },
          {
            'Users.country': 'US',
            'male,Orders.count': 5,
            'male,Orders.amount': 6,
            'female,Orders.count': 7,
            'female,Orders.amount': 8,
          },
        ]);

        const leafDataIndexes = resultSet.tableColumns(pivotConfig)
          .flatMap((column) => (column.children ? column.children : [column]))
          .map(({ dataIndex }) => dataIndex);

        expect(leafDataIndexes).toEqual(['Users.country', ...Object.keys(rows[0]).slice(1)]);
      });

      test('on `y`, tableColumns titles each level with its own member', () => {
        const columns = resultSet.tableColumns({
          x: ['Users.country'],
          y: ['measures', 'Users.gender'],
        });

        expect(columns[1]).toMatchObject({
          key: 'male',
          title: 'Users Gender male',
          shortTitle: 'male',
          children: [
            { key: 'Orders.count', title: 'Orders Count', shortTitle: 'Count', dataIndex: 'male,Orders.count' },
            { key: 'Orders.amount', title: 'Orders Amount', shortTitle: 'Amount', dataIndex: 'male,Orders.amount' },
          ],
        });
        expect(columns).toEqual(resultSet.tableColumns({
          x: ['Users.country'],
          y: ['Users.gender', 'measures'],
        }));
      });

      test('chartPivot and seriesNames are the same as with `measures` placed last', () => {
        const first = { x: ['Users.country'], y: ['measures', 'Users.gender'] };
        const last = { x: ['Users.country'], y: ['Users.gender', 'measures'] };

        expect(resultSet.chartPivot(first)).toEqual(resultSet.chartPivot(last));
        expect(resultSet.seriesNames(first)).toEqual(resultSet.seriesNames(last));
      });
    });
  });

  describe('it works with no data', () => {
    const resultSet = new ResultSet({
      query: {
        measures: ['Orders.count'],
        dimensions: ['Users.country', 'Users.gender'],
      },
      data: [],
      annotation: {
        measures: {
          'Orders.count': {
            title: 'Orders Count',
            shortTitle: 'Count',
            type: 'number',
          },
        },
        dimensions: {
          'Users.country': {
            title: 'Users Country',
            shortTitle: 'Country',
            type: 'string',
          },
          'Users.gender': {
            title: 'Users Gender',
            shortTitle: 'Gender',
            type: 'string',
          },
        },
        segments: {},
        timeDimensions: {},
      },
    } as any);

    test('all dimensions on `x` axis', () => {
      const pivotConfig = {
        x: ['Users.country', 'Users.gender'],
        y: ['measures'],
      };

      expect(resultSet.tablePivot(pivotConfig)).toEqual([]);

      expect(resultSet.tableColumns(pivotConfig)).toEqual([
        {
          dataIndex: 'Users.country',
          format: undefined,
          key: 'Users.country',
          meta: undefined,
          shortTitle: 'Country',
          title: 'Users Country',
          type: 'string',
        },
        {
          dataIndex: 'Users.gender',
          format: undefined,
          key: 'Users.gender',
          meta: undefined,
          shortTitle: 'Gender',
          title: 'Users Gender',
          type: 'string',
        },
        {
          dataIndex: 'Orders.count',
          format: undefined,
          key: 'Orders.count',
          meta: undefined,
          shortTitle: 'Count',
          title: 'Orders Count',
          type: 'number',
        },
      ]);
    });

    test('one dimension on `y` axis', () => {
      const pivotConfig = {
        x: ['Users.gender'],
        y: ['Users.country', 'measures'],
      };

      expect(resultSet.tablePivot(pivotConfig)).toEqual([]);

      expect(resultSet.tableColumns(pivotConfig)).toEqual([
        {
          dataIndex: 'Users.gender',
          format: undefined,
          key: 'Users.gender',
          meta: undefined,
          shortTitle: 'Gender',
          title: 'Users Gender',
          type: 'string',
        },
        {
          dataIndex: 'Orders.count',
          format: undefined,
          key: 'Orders.count',
          meta: undefined,
          shortTitle: 'Count',
          title: 'Orders Count',
          type: 'number',
        },
      ]);
    });
  });

  test('order of values is preserved', () => {
    const resultSet = new ResultSet({
      query: {
        measures: [
          'Branch.count'
        ],
        dimensions: [
          'Tenant.number'
        ],
        order: [
          {
            id: 'Tenant.number',
            desc: true
          }
        ],
        filters: [],
        timezone: 'UTC'
      },
      data: [
        {
          'Tenant.number': '6',
          'Branch.count': '2'
        },
        {
          'Tenant.number': '1',
          'Branch.count': '2'
        },
      ],
      annotation: {
        measures: {
          'Branch.count': {
            type: 'number'
          }
        },
        dimensions: {
          'Tenant.number': {
            title: 'Tenant Number',
            shortTitle: 'Number',
            type: 'string'
          }
        },
        segments: {},
        timeDimensions: {}
      }
    } as any);

    expect(resultSet.tableColumns({
      x: [],
      y: [
        'Tenant.number'
      ]
    })).toEqual(
      [
        {
          key: '6',
          type: 'string',
          title: 'Tenant Number 6',
          shortTitle: '6',
          format: undefined,
          meta: undefined,
          children: [
            {
              key: 'Branch.count',
              type: 'number',
              dataIndex: '6,Branch.count',
              title: 'Branch.count',
              shortTitle: 'Branch.count',
              format: undefined,
              meta: undefined,
            }
          ]
        },
        {
          key: '1',
          type: 'string',
          title: 'Tenant Number 1',
          shortTitle: '1',
          format: undefined,
          meta: undefined,
          children: [
            {
              key: 'Branch.count',
              type: 'number',
              dataIndex: '1,Branch.count',
              title: 'Branch.count',
              shortTitle: 'Branch.count',
              format: undefined,
              meta: undefined,
            }
          ]
        }
      ]
    );
  });

  describe('it keeps annotation type and format on columns', () => {
    const resultSet = new ResultSet({
      query: {
        measures: ['Orders.amount'],
        dimensions: ['Orders.website'],
      },
      data: [
        {
          'Orders.website': 'https://example.com',
          'Orders.amount': 10,
        },
      ],
      annotation: {
        measures: {
          'Orders.amount': {
            title: 'Orders Amount',
            shortTitle: 'Amount',
            type: 'number',
            format: 'currency',
            currency: 'EUR',
          },
        },
        dimensions: {
          'Orders.website': {
            title: 'Orders Website',
            shortTitle: 'Website',
            type: 'string',
            format: { type: 'link', label: 'Open' },
          },
        },
        segments: {},
        timeDimensions: {},
      },
    } as any);

    test('tableColumns', () => {
      const columns = resultSet.tableColumns({
        x: ['Orders.website'],
        y: ['measures'],
      });

      expect(columns).toMatchObject([
        {
          key: 'Orders.website',
          type: 'string',
          format: { type: 'link', label: 'Open' },
        },
        {
          key: 'Orders.amount',
          type: 'number',
          format: 'currency',
          currency: 'EUR',
        },
      ]);
    });
  });

  describe('members the API does not annotate', () => {
    const annotation = {
      measures: { 'Orders.count': { title: 'Orders Count', shortTitle: 'Count', type: 'number' } },
      dimensions: {},
      segments: {},
      timeDimensions: { 'Orders.createdAt.day': { title: 'Orders Created at', shortTitle: 'Created at', type: 'time' } },
    };
    const query = (dateRange: [string, string]) => ({
      measures: ['Orders.count'],
      timeDimensions: [{ dimension: 'Orders.createdAt', granularity: 'day', dateRange }],
      dimensions: [],
      filters: [],
      timezone: 'UTC',
      order: [],
    });
    const result = (dateRange: [string, string]) => ({
      query: query(dateRange),
      data: [{
        'Orders.createdAt.day': `${dateRange[0]}T00:00:00.000`,
        'Orders.createdAt': `${dateRange[0]}T00:00:00.000`,
        'Orders.count': 1,
      }],
      annotation,
    });
    const january: [string, string] = ['2020-01-01', '2020-01-02'];
    const february: [string, string] = ['2020-02-01', '2020-02-02'];

    test('compareDateRange is a string column', () => {
      const resultSet = new ResultSet({
        queryType: 'compareDateRangeQuery',
        results: [result(january), result(february)],
        pivotQuery: { ...query(january), dimensions: ['compareDateRange'], queryType: 'compareDateRangeQuery' },
      } as any);

      expect(resultSet.tableColumns({ x: ['compareDateRange', 'Orders.createdAt.day'], y: ['measures'] })).toMatchObject([
        { key: 'compareDateRange', dataIndex: 'compareDateRange', type: 'string' },
        { key: 'Orders.createdAt.day', type: 'time' },
        { key: 'Orders.count', type: 'number' },
      ]);
    });

    test('blending time axis is a time column', () => {
      const resultSet = new ResultSet(blendingLoadResponses.loadResponse as any);

      expect(resultSet.tableColumns()[0]).toMatchObject({
        key: 'time.day',
        dataIndex: 'time.day',
        type: 'time',
        granularity: 'day',
      });
    });
  });
});
