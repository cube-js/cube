import ResultSet from '../src/ResultSet.js';
import blendingLoadResponses from './fixtures/datablending/load-responses.json' with { type: 'json' };

const emptyResultSet = (measures: string[], dimensions: string[] = []) => new ResultSet({
  query: {
    measures,
    timeDimensions: [{
      dimension: 'Orders.createdAt',
      granularity: 'day',
      dateRange: ['2020-01-01T00:00:00.000', '2020-01-02T23:59:59.999'],
    }],
    dimensions,
    filters: [],
    timezone: 'UTC',
  },
  data: [],
  lastRefreshTime: '2020-01-03T00:00:00.000Z',
  external: null,
  dbType: 'postgres',
  extDbType: 'cubestore',
  annotation: {
    measures: {
      'Orders.count': { title: 'Orders Count', shortTitle: 'Count', type: 'number' },
      'Orders.amount': { title: 'Orders Amount', shortTitle: 'Amount', type: 'number' },
    },
    dimensions: {},
    segments: {},
    timeDimensions: {
      'Orders.createdAt.day': { title: 'Orders Created at', shortTitle: 'Created at', type: 'time' },
      'Orders.createdAt': { title: 'Orders Created at', shortTitle: 'Created at', type: 'time' },
    },
  },
});

describe('fillMissingDates on a result with no rows', () => {
  test('tablePivot fills the measures with 0', () => {
    expect(emptyResultSet(['Orders.count']).tablePivot()).toEqual([
      { 'Orders.createdAt.day': '2020-01-01T00:00:00.000', 'Orders.count': 0 },
      { 'Orders.createdAt.day': '2020-01-02T00:00:00.000', 'Orders.count': 0 },
    ]);
  });

  test('tablePivot uses fillWithValue', () => {
    expect(emptyResultSet(['Orders.count']).tablePivot({ fillWithValue: 'n/a' })).toEqual([
      { 'Orders.createdAt.day': '2020-01-01T00:00:00.000', 'Orders.count': 'n/a' },
      { 'Orders.createdAt.day': '2020-01-02T00:00:00.000', 'Orders.count': 'n/a' },
    ]);
  });

  test('tableColumns has the measures', () => {
    expect(emptyResultSet(['Orders.count', 'Orders.amount']).tableColumns().map(c => c.key)).toEqual([
      'Orders.createdAt.day',
      'Orders.count',
      'Orders.amount',
    ]);
  });

  test('series has one series of zeros per measure', () => {
    expect(emptyResultSet(['Orders.count', 'Orders.amount']).series()).toEqual([
      {
        key: 'Orders.count',
        title: 'Orders Count',
        shortTitle: 'Count',
        series: [
          { x: '2020-01-01T00:00:00.000', value: 0 },
          { x: '2020-01-02T00:00:00.000', value: 0 },
        ],
      },
      {
        key: 'Orders.amount',
        title: 'Orders Amount',
        shortTitle: 'Amount',
        series: [
          { x: '2020-01-01T00:00:00.000', value: 0 },
          { x: '2020-01-02T00:00:00.000', value: 0 },
        ],
      },
    ]);
  });

  test('chartPivot has the measures', () => {
    expect(emptyResultSet(['Orders.count']).chartPivot()).toEqual([
      expect.objectContaining({ x: '2020-01-01T00:00:00.000', 'Orders.count': 0 }),
      expect.objectContaining({ x: '2020-01-02T00:00:00.000', 'Orders.count': 0 }),
    ]);
  });

  test('without fillMissingDates there are no rows and no series', () => {
    const resultSet = emptyResultSet(['Orders.count']);
    expect(resultSet.tablePivot({ fillMissingDates: false })).toEqual([]);
    expect(resultSet.series({ fillMissingDates: false })).toEqual([]);
  });
});

describe('fillMissingDates on a result with no rows and a dimension on y', () => {
  const resultSet = emptyResultSet(['Orders.count'], ['Users.country']);

  test('has no series, as there is no value of the dimension', () => {
    expect(resultSet.series()).toEqual([]);
  });

  test('tablePivot rows hold only the date', () => {
    expect(resultSet.tablePivot({ x: ['Orders.createdAt.day'], y: ['Users.country', 'measures'] })).toEqual([
      { 'Orders.createdAt.day': '2020-01-01T00:00:00.000' },
      { 'Orders.createdAt.day': '2020-01-02T00:00:00.000' },
    ]);
  });
});

describe('fillMissingDates on a data blending query whose first query has no rows', () => {
  const { results: [orders, users], pivotQuery, ...rest } = blendingLoadResponses.loadResponse;
  // Only measures on y, so the empty query has series to fill
  const blending = {
    ...rest,
    results: [
      { ...orders, data: [] },
      {
        ...users,
        query: { ...users.query, dimensions: [] },
        data: users.data.map(row => Object.fromEntries(Object.entries(row).filter(([key]) => key !== 'Users.country'))),
      },
    ],
    pivotQuery: { ...pivotQuery, dimensions: [] },
  };
  const resultSet = new ResultSet(blending as any);

  test('series keys match chartPivot keys, with the aliases by position', () => {
    const series = resultSet.series({ aliasSeries: ['one', 'two'] });
    expect(series.map(({ key }) => key)).toEqual(['one,Orders.count', 'two,Users.count']);
    expect(series[0].series).toHaveLength(7);
    expect(series[0].series.every(({ value }) => value === 0)).toBe(true);
    expect(series[1].series.every(({ value }) => typeof value === 'number')).toBe(true);
    expect(series[1].series.some(({ value }) => value > 0)).toBe(true);
  });
});
