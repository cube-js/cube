import { FROM_PARTITION_RANGE, TO_PARTITION_RANGE } from '@cubejs-backend/shared';
import { PostgresQuery } from '../../../src/adapter/PostgresQuery';
import { prepareJsCompiler, prepareYamlCompiler } from '../../unit/PrepareCompiler';
import { dbRunner } from './PostgresDBRunner';

// Business dates stored as DATE read the same for every viewer when the dimension
// is `local_time`, while the same column without it is converted from UTC and,
// west of UTC, lands a day earlier.
describe('local_time dimensions', () => {
  jest.setTimeout(200000);

  const compilers = prepareYamlCompiler(`
cubes:
  - name: sales
    sql: >
      SELECT * FROM (VALUES
        (1, '2025-01-01'::date, '2025-01-01 03:00:00'::timestamp, -28800, 10),
        (2, '2025-01-02'::date, '2025-01-02 03:00:00'::timestamp, -28800, 20),
        (3, '2025-01-03'::date, '2025-01-03 03:00:00'::timestamp, 3600, 30)
      ) AS t(id, sale_date, sold_at, tz_offset_seconds, amount)
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: sale_date
        sql: sale_date
        type: time
        local_time: true
      - name: sale_date_converted
        sql: sale_date
        type: time
      - name: local_sold_at
        sql: "{CUBE}.sold_at + {CUBE}.tz_offset_seconds * INTERVAL '1 second'"
        type: time
        local_time: true
      - name: sold_at_in_query_zone
        sql: "{SQL_UTILS.convertTz('sold_at')}"
        type: time
        local_time: true
    measures:
      - name: total
        sql: amount
        type: sum
      - name: running_total
        sql: amount
        type: sum
        rolling_window:
          trailing: unbounded
      - name: month_to_date
        sql: amount
        type: sum
        rolling_window:
          type: to_date
          granularity: month

  - name: sales_pushed_down
    sql: >
      SELECT * FROM (VALUES
        (1, '2025-01-01'::date, 10),
        (2, '2025-01-02'::date, 20),
        (3, '2025-01-03'::date, 30)
      ) AS t(id, sale_date, amount)
      WHERE {FILTER_PARAMS.sales_pushed_down.sale_date.filter('sale_date')}
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: sale_date
        sql: sale_date
        type: time
        local_time: true
    measures:
      - name: total
        sql: amount
        type: sum

views:
  - name: sales_view
    cubes:
      - join_path: sales
        includes:
          - sale_date
          - total
`);

  const timezone = 'America/Los_Angeles';

  const byDay = [
    { sales__sale_date_day: '2025-01-01T00:00:00.000Z', sales__total: '10' },
    { sales__sale_date_day: '2025-01-02T00:00:00.000Z', sales__total: '20' },
    { sales__sale_date_day: '2025-01-03T00:00:00.000Z', sales__total: '30' },
  ];

  it('groups by the stored dates', async () => dbRunner.runQueryTest({
    measures: ['sales.total'],
    timeDimensions: [{ dimension: 'sales.sale_date', granularity: 'day' }],
    order: [{ id: 'sales.sale_date' }],
    timezone,
  }, byDay, compilers));

  it('still converts the column without local_time', async () => dbRunner.runQueryTest({
    measures: ['sales.total'],
    timeDimensions: [{ dimension: 'sales.sale_date_converted', granularity: 'day' }],
    order: [{ id: 'sales.sale_date_converted' }],
    timezone,
  }, [
    { sales__sale_date_converted_day: '2024-12-31T00:00:00.000Z', sales__total: '10' },
    { sales__sale_date_converted_day: '2025-01-01T00:00:00.000Z', sales__total: '20' },
    { sales__sale_date_converted_day: '2025-01-02T00:00:00.000Z', sales__total: '30' },
  ], compilers));

  it('takes date range bounds as the dates asked for', async () => dbRunner.runQueryTest({
    measures: ['sales.total'],
    timeDimensions: [{ dimension: 'sales.sale_date', granularity: 'day', dateRange: ['2025-01-02', '2025-01-02'] }],
    timezone,
  }, [byDay[1]], compilers));

  // The bound keeps the dialect's timestamp format; only the shift to UTC is skipped.
  it('renders local bounds in the dialect timestamp format', async () => {
    await compilers.compile();
    const query = new PostgresQuery(compilers, {
      measures: ['sales.total'],
      timeDimensions: [{ dimension: 'sales.sale_date', dateRange: ['2025-01-02', '2025-01-02'] }],
      timezone,
    });
    const [, params] = query.buildSqlAndParams();

    expect(params).toEqual(['2025-01-02T00:00:00.000Z', '2025-01-02T23:59:59.999Z']);
  });

  it('reads the raw dimension and its filter without conversion', async () => dbRunner.runQueryTest({
    measures: ['sales.total'],
    dimensions: ['sales.sale_date'],
    filters: [{ member: 'sales.sale_date', operator: 'inDateRange', values: ['2025-01-02', '2025-01-02'] }],
    timezone,
    convertTzForRawTimeDimension: true,
  }, [
    { sales__sale_date: '2025-01-02T00:00:00.000Z', sales__total: '20' },
  ], compilers));

  it('takes a single-date bound as the date asked for', async () => dbRunner.runQueryTest({
    measures: ['sales.total'],
    filters: [{ member: 'sales.sale_date', operator: 'afterOrOnDate', values: ['2025-01-02'] }],
    timezone,
  }, [{ sales__total: '50' }], compilers));

  it('keeps the stored dates through a view', async () => dbRunner.runQueryTest({
    measures: ['sales_view.total'],
    timeDimensions: [{ dimension: 'sales_view.sale_date', granularity: 'day', dateRange: ['2025-01-02', '2025-01-03'] }],
    order: [{ id: 'sales_view.sale_date' }],
    timezone,
  }, [
    { sales_view__sale_date_day: '2025-01-02T00:00:00.000Z', sales_view__total: '20' },
    { sales_view__sale_date_day: '2025-01-03T00:00:00.000Z', sales_view__total: '30' },
  ], compilers));

  it('compares rolling windows in local time', async () => dbRunner.runQueryTest({
    measures: ['sales.running_total', 'sales.month_to_date'],
    timeDimensions: [{ dimension: 'sales.sale_date', granularity: 'day', dateRange: ['2025-01-01', '2025-01-03'] }],
    order: [{ id: 'sales.sale_date' }],
    timezone,
  }, [
    { sales__sale_date_day: '2025-01-01T00:00:00.000Z', sales__running_total: '10', sales__month_to_date: '10' },
    { sales__sale_date_day: '2025-01-02T00:00:00.000Z', sales__running_total: '30', sales__month_to_date: '30' },
    { sales__sale_date_day: '2025-01-03T00:00:00.000Z', sales__running_total: '60', sales__month_to_date: '60' },
  ], compilers));

  it('compares rolling windows without a granularity in local time', async () => dbRunner.runQueryTest({
    measures: ['sales.running_total', 'sales.month_to_date'],
    timeDimensions: [{ dimension: 'sales.local_sold_at', dateRange: ['2025-01-01', '2025-01-01'] }],
    timezone,
  }, [{ sales__running_total: '30', sales__month_to_date: '20' }], compilers));

  it('passes local bounds to FILTER_PARAMS', async () => dbRunner.runQueryTest({
    measures: ['sales_pushed_down.total'],
    timeDimensions: [{ dimension: 'sales_pushed_down.sale_date', dateRange: ['2025-01-02', '2025-01-02'] }],
    timezone,
  }, [{ sales_pushed_down__total: '20' }], compilers));

  // The orchestrator binds a partition's bounds converted to UTC, whatever the column holds.
  it('builds a partition from its local day', async () => {
    await compilers.compile();
    const query = new PostgresQuery(compilers, {
      measures: ['sales.total'],
      timeDimensions: [{
        dimension: 'sales.sale_date',
        granularity: 'day',
        dateRange: [FROM_PARTITION_RANGE, TO_PARTITION_RANGE],
      }],
      timezone,
      preAggregationQuery: true,
    });
    const [sql, params] = query.buildSqlAndParams();
    const partitionBounds: Record<string, string> = {
      [FROM_PARTITION_RANGE]: '2025-01-02T08:00:00.000Z',
      [TO_PARTITION_RANGE]: '2025-01-03T07:59:59.999Z',
    };
    const utcBounds = params.map((p: unknown) => (typeof p === 'string' && partitionBounds[p]) || p);

    expect(await dbRunner.testQuery([sql, utcBounds])).toEqual([byDay[1]]);
  });

  // The callback form of FILTER_PARAMS gets the same local bounds as the column form.
  it('builds a partition through a FILTER_PARAMS callback from its local day', async () => {
    const callbackCompilers = prepareJsCompiler(`
      cube('sales_callback', {
        sql: \`
          SELECT * FROM (VALUES
            (1, '2025-01-01 03:00:00'::timestamp, 10),
            (2, '2025-01-02 03:00:00'::timestamp, 20),
            (3, '2025-01-03 03:00:00'::timestamp, 30)
          ) AS t(id, sold_at, amount)
          WHERE \${FILTER_PARAMS.sales_callback.soldAt.filter((from, to) => \`sold_at >= \${from} AND sold_at <= \${to}\`)}
        \`,
        dimensions: {
          id: { sql: 'id', type: 'number', primaryKey: true },
          soldAt: { sql: 'sold_at', type: 'time', localTime: true },
        },
        measures: {
          total: { sql: 'amount', type: 'sum' },
        },
      })
    `);
    await callbackCompilers.compile();
    const query = new PostgresQuery(callbackCompilers, {
      measures: ['sales_callback.total'],
      timeDimensions: [{
        dimension: 'sales_callback.soldAt',
        granularity: 'day',
        dateRange: [FROM_PARTITION_RANGE, TO_PARTITION_RANGE],
      }],
      timezone,
      preAggregationQuery: true,
    });
    const [sql, params] = query.buildSqlAndParams();
    const partitionBounds: Record<string, string> = {
      [FROM_PARTITION_RANGE]: '2025-01-02T08:00:00.000Z',
      [TO_PARTITION_RANGE]: '2025-01-03T07:59:59.999Z',
    };
    const utcBounds = params.map((p: unknown) => (typeof p === 'string' && partitionBounds[p]) || p);

    expect(await dbRunner.testQuery([sql, utcBounds])).toEqual([
      { sales_callback__sold_at_day: '2025-01-02T00:00:00.000Z', sales_callback__total: '20' },
    ]);
  });

  it('reads the build range as stored', async () => {
    await compilers.compile();
    const query = new PostgresQuery(compilers, { measures: ['sales.total'], timezone });
    const timeDimension = query.newTimeDimension({ dimension: 'sales.sale_date' });

    expect(await dbRunner.testQuery([query.aggSelectForDimension('sales', timeDimension, 'min'), []]))
      .toEqual([{ min: '2025-01-01T00:00:00.000Z' }]);
  });

  it('converts a convertTz dimension once, in timeDimensions too', async () => dbRunner.runQueryTest({
    measures: ['sales.total'],
    timeDimensions: [{
      dimension: 'sales.sold_at_in_query_zone',
      granularity: 'hour',
      dateRange: ['2024-12-31', '2024-12-31'],
    }],
    timezone,
  }, [
    { sales__sold_at_in_query_zone_hour: '2024-12-31T19:00:00.000Z', sales__total: '10' },
  ], compilers));

  it('does not shift a per-row local time again', async () => dbRunner.runQueryTest({
    measures: ['sales.total'],
    timeDimensions: [{ dimension: 'sales.local_sold_at', granularity: 'hour' }],
    order: [{ id: 'sales.local_sold_at' }],
    timezone,
  }, [
    { sales__local_sold_at_hour: '2024-12-31T19:00:00.000Z', sales__total: '10' },
    { sales__local_sold_at_hour: '2025-01-01T19:00:00.000Z', sales__total: '20' },
    { sales__local_sold_at_hour: '2025-01-03T04:00:00.000Z', sales__total: '30' },
  ], compilers));
});
