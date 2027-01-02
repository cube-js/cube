import ResultSet from '../src/ResultSet.js';
import { LoadResponse, LoadResponseResult, Query } from '../src/types.js';

type Order = { id: string, desc: boolean }[];
// The API returns the order as `{ id, desc }` items, which `Query` doesn't model
type ResultQuery = Omit<Query, 'order'> & { order?: Order | Query['order'] };
type Row = [day: number, count: number, country?: string];

const DATE_DESC: Order = [{ id: 'Orders.createdAt', desc: true }];
const COUNT_DESC: Order = [{ id: 'Orders.count', desc: true }];

const date = (day: number, month = 1) => `2024-0${month}-0${day}T00:00:00.000`;

const result = (rows: Row[], query: ResultQuery, { month = 1, total }: { month?: number, total?: number } = {}) => ({
  query: {
    measures: ['Orders.count'],
    dimensions: [],
    timeDimensions: [{
      dimension: 'Orders.createdAt',
      granularity: 'day',
      dateRange: [date(1, month), `2024-0${month}-06T23:59:59.999`],
    }],
    filters: [],
    timezone: 'UTC',
    ...query,
  } as Query,
  data: rows.map(([day, count, country]) => ({
    'Orders.createdAt.day': date(day, month),
    'Orders.createdAt': date(day, month),
    'Orders.count': count,
    ...(country ? { 'Users.country': country } : {}),
  })),
  ...(total === undefined ? {} : { total }),
  lastRefreshTime: '2024-01-07T00:00:00.000Z',
  external: null,
  dbType: 'postgres',
  extDbType: 'cubestore',
  annotation: {
    measures: { 'Orders.count': { title: 'Orders Count', shortTitle: 'Count', type: 'number' } },
    dimensions: {},
    segments: {},
    timeDimensions: {
      'Orders.createdAt.day': { title: 'Orders Created at', shortTitle: 'Created at', type: 'time' },
    },
  },
}) as LoadResponseResult<Record<string, string | number>>;

/** The day and the count of each point */
const points = (resultSet: ResultSet) => resultSet.chartPivot().map(
  row => [Number(row.x.slice(8, 10)), row['Orders.count']]
);
const pivot = (...args: Parameters<typeof result>) => points(new ResultSet(result(...args)));

describe('fillMissingDates on a result cut off by the limit', () => {
  test('ascending dates: fills the dates up to the last returned one', () => {
    expect(pivot([[2, 5], [4, 7]], { limit: 2 })).toEqual([[1, 0], [2, 5], [3, 0], [4, 7]]);
  });

  test('descending dates: fills the dates from the first returned one', () => {
    expect(pivot([[5, 7], [3, 5]], { limit: 2, order: DATE_DESC })).toEqual([[3, 5], [4, 0], [5, 7], [6, 0]]);
  });

  test.each<[string, ResultQuery['order']]>([
    ['an object', { 'Orders.createdAt': 'desc' }],
    ['an array', [['Orders.createdAt', 'desc']]],
    ['the name with the granularity', [{ id: 'Orders.createdAt.day', desc: true }]],
  ])('reads the order from %s', (_name, order) => {
    expect(pivot([[5, 7], [3, 5]], { limit: 2, order })).toEqual([[3, 5], [4, 0], [5, 7], [6, 0]]);
  });

  test.each<[string, Order]>([
    ['a measure first', COUNT_DESC],
    ['a dimension before the date', [{ id: 'Users.country', desc: false }, ...DATE_DESC]],
    ['no order', []],
  ])('%s: adds no dates, as any of them may be cut off', (_name, order) => {
    expect(pivot([[5, 7], [3, 5]], { limit: 2, order })).toEqual([[3, 5], [5, 7]]);
  });

  test('several rows per date: counts the rows, not the dates', () => {
    const query = { limit: 3, dimensions: ['Users.country'] };
    const rows: Row[] = [[1, 1, 'US'], [1, 2, 'FR'], [3, 3, 'US']];

    expect(new ResultSet(result(rows, query)).chartPivot().map(({ x }) => x)).toEqual([date(1), date(2), date(3)]);
  });

  test('the default limit of the API applies too', () => {
    expect(pivot([[1, 5], [2, 7]], { limit: null, rowLimit: 2 })).toEqual([[1, 5], [2, 7]]);
  });

  test('tablePivot and series leave the same dates out', () => {
    const resultSet = new ResultSet(result([[1, 5], [2, 7]], { limit: 2 }));

    expect(resultSet.tablePivot()).toEqual([
      { 'Orders.createdAt.day': date(1), 'Orders.count': 5 },
      { 'Orders.createdAt.day': date(2), 'Orders.count': 7 },
    ]);
    expect(resultSet.series()[0].series).toEqual([{ x: date(1), value: 5 }, { x: date(2), value: 7 }]);
  });

  test('fewer rows than the limit: fills every date, whatever the order', () => {
    expect(pivot([[4, 7], [2, 5]], { limit: 3, order: COUNT_DESC })).toEqual(
      [[1, 0], [2, 5], [3, 0], [4, 7], [5, 0], [6, 0]]
    );
  });

  test('as many rows as the limit: total tells whether the result is complete', () => {
    const filled = [[1, 0], [2, 5], [3, 0], [4, 7], [5, 0], [6, 0]];

    expect(pivot([[2, 5], [4, 7]], { limit: 2, total: true }, { total: 2 })).toEqual(filled);
    expect(pivot([[2, 5], [4, 7]], { limit: 2, total: true }, { total: 3 })).toEqual(filled.slice(0, 4));
  });
});

describe('fillMissingDates on a result with an offset', () => {
  test('ascending dates: fills the dates from the first returned one', () => {
    expect(pivot([[3, 5], [5, 7]], { limit: 10, offset: 2 })).toEqual([[3, 5], [4, 0], [5, 7], [6, 0]]);
  });

  test('descending dates: fills the dates up to the last returned one', () => {
    expect(pivot([[4, 7], [2, 5]], { limit: 10, offset: 2, order: DATE_DESC })).toEqual(
      [[1, 0], [2, 5], [3, 0], [4, 7]]
    );
  });

  test('a page in the middle: fills only between the returned dates', () => {
    expect(pivot([[3, 5], [5, 7]], { limit: 2, offset: 1 })).toEqual([[3, 5], [4, 0], [5, 7]]);
  });

  test('a page after the last row: adds no dates', () => {
    expect(pivot([], { limit: 10, offset: 10 })).toEqual([]);
  });
});

describe('fillMissingDates on several results cut off by the limit', () => {
  const load = (queryType: string, results: ReturnType<typeof result>[], dimensions: string[] = []) => {
    const [{ query }] = results;
    const pivotQuery = queryType === 'blendingQuery'
      ? { ...query, timeDimensions: [{ dimension: 'time', granularity: 'day' }] }
      : { ...query, dimensions: ['compareDateRange', ...dimensions] };

    return new ResultSet({
      queryType,
      results: results.map(r => ({
        ...r,
        data: r.data.map(row => ({
          ...row,
          'time.day': row['Orders.createdAt.day'],
          compareDateRange: r.query.timeDimensions![0].dateRange![0],
        })),
      })),
      pivotQuery: { ...pivotQuery, queryType },
    } as LoadResponse<Record<string, string | number>>);
  };
  const values = (resultSet: ResultSet) => resultSet.pivot().map(
    ({ xValues, yValuesArray }) => [xValues[0], ...yValuesArray.map(([, value]) => value)]
  );

  test('compare date range: leaves out the days with no rows that one period may have lost', () => {
    const query = { limit: 3, order: DATE_DESC };
    const resultSet = load('compareDateRangeQuery', [
      result([[6, 6], [5, 5], [4, 4]], query),
      result([[6, 60], [4, 40], [3, 30]], query, { month: 2 }),
    ]);

    // January 3 may be cut off, so it has no value instead of 0
    expect(values(resultSet)).toEqual([[date(3), null, 30], [date(4), 4, 40], [date(5), 5, 0], [date(6), 6, 60]]);
  });

  test('compare date range by a measure: keeps every returned row, even when no day is in both periods', () => {
    const query = { limit: 2, order: COUNT_DESC };
    const resultSet = load('compareDateRangeQuery', [
      result([[5, 9], [3, 8]], query),
      result([[4, 90], [2, 80]], query, { month: 2 }),
    ]);

    expect(values(resultSet)).toEqual([[date(2), null, 80], [date(3), 8, null], [date(4), null, 90], [date(5), 9, null]]);
    expect(resultSet.series().map(({ series }) => series.map(({ value }) => value))).toEqual(
      [[null, 8, null, 9], [80, null, 90, null]]
    );
  });

  test('data blending: a complete result keeps all its rows next to a cut off one', () => {
    const resultSet = load('blendingQuery', [
      result([[1, 1], [2, 2]], { limit: 2 }),
      result([[1, 10], [3, 30]], { limit: 10 }),
    ]);

    expect(values(resultSet)).toEqual([[date(1), 1, 10], [date(2), 2, 0], [date(3), null, 30]]);
  });

  test('a dimension on y: series and pivot have the same series', () => {
    const dimensions = ['Users.country'];
    const resultSet = load('compareDateRangeQuery', [
      result([[1, 1, 'US'], [2, 2, 'US']], { limit: 2, dimensions }),
      result([[1, 10, 'US'], [5, 50, 'FR']], { limit: 10, dimensions }, { month: 2 }),
    ], dimensions);

    expect(resultSet.series().map(({ series }) => series.map(({ value }) => value))).toEqual(
      [[1, 2, null], [10, 0, 0], [0, 0, 50]]
    );
  });

  test('periods of different length: keeps the days side by side', () => {
    const query = { limit: 2, order: DATE_DESC };
    const february = result([[3, 30], [2, 20]], query, { month: 2 });
    february.query.timeDimensions![0].dateRange = [date(1, 2), '2024-02-03T23:59:59.999'];

    expect(values(load('compareDateRangeQuery', [result([[6, 6], [5, 5]], query), february]))).toEqual(
      [[date(2, 2), null, 20], [date(3, 2), null, 30]]
    );
  });

  describe('a page after the last row: tableColumns are the same as on a page with rows', () => {
    const columns = (...args: Parameters<typeof load>) => load(...args).tableColumns();
    const query = { limit: 2, offset: 2 };

    test('compare date range', () => {
      // The API labels the rows with the whole date range
      const dateRange = (r: ReturnType<typeof result>) => r.query.timeDimensions![0].dateRange as string[];
      const empty = [result([], query), result([], query, { month: 2 })];

      expect(columns('compareDateRangeQuery', empty).slice(1)).toEqual(
        empty.map(r => expect.objectContaining({
          key: dateRange(r).join(' - '),
          children: [expect.objectContaining({ key: 'Orders.count' })],
        }))
      );
    });

    test('data blending', () => {
      const users = (rows: Row[]) => {
        const { query: usersQuery, annotation, data, ...rest } = result(rows, query);
        return {
          ...rest,
          query: { ...usersQuery, measures: ['Users.count'] },
          data: data.map(({ 'Orders.count': count, ...row }) => ({ ...row, 'Users.count': count })),
          annotation: {
            ...annotation,
            measures: { 'Users.count': { title: 'Users Count', shortTitle: 'Count', type: 'number' } },
          },
        } as ReturnType<typeof result>;
      };
      const empty = columns('blendingQuery', [result([], query), users([])]);

      expect(empty.map(({ key }) => key)).toEqual(['time.day', 'Orders.count', 'Users.count']);
      expect(empty).toEqual(columns('blendingQuery', [result([[3, 1]], query), users([[3, 2]])]));
    });
  });
});
