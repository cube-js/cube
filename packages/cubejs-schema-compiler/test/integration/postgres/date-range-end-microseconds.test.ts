import { PostgresQuery } from '../../../src/adapter/PostgresQuery';
import { prepareYamlCompiler } from '../../unit/PrepareCompiler';
import { dbRunner } from './PostgresDBRunner';

// Postgres timestamps have microseconds, so a range end of `23:59:59.999` has rows after it that
// still belong to the range. Row 2 is such a row, and row 3 is the first one past the range.
describe('Date range end and timestamps with microseconds', () => {
  jest.setTimeout(200000);

  const compilers = prepareYamlCompiler(`
cubes:
  - name: payments
    sql: >
      SELECT 1 AS id, '2024-03-31T12:00:00Z'::timestamptz AS paid_at, 1 AS amount
      UNION ALL
      SELECT 2 AS id, '2024-03-31T23:59:59.9995Z'::timestamptz AS paid_at, 100 AS amount
      UNION ALL
      SELECT 3 AS id, '2024-04-01T00:00:00Z'::timestamptz AS paid_at, 20 AS amount
      UNION ALL
      SELECT 4 AS id, '2024-04-30T12:00:00.123456Z'::timestamptz AS paid_at, 7 AS amount
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: paid_at
        sql: paid_at
        type: time
    measures:
      - name: total
        sql: amount
        type: sum

  - name: payments_filter_params
    sql: >
      SELECT * FROM (
        SELECT 1 AS id, '2024-03-31T12:00:00Z'::timestamptz AS paid_at, 1 AS amount
        UNION ALL
        SELECT 2 AS id, '2024-03-31T23:59:59.9995Z'::timestamptz AS paid_at, 100 AS amount
        UNION ALL
        SELECT 3 AS id, '2024-04-01T00:00:00Z'::timestamptz AS paid_at, 20 AS amount
      ) t
      WHERE {FILTER_PARAMS.payments_filter_params.paid_at.filter('paid_at')}
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: paid_at
        sql: paid_at
        type: time
    measures:
      - name: total
        sql: amount
        type: sum
`);

  const idsByFilter = async (operator: string, values: string[], timezone = 'UTC') => {
    const query = new PostgresQuery(compilers, {
      dimensions: ['payments.id'],
      filters: [{ member: 'payments.paid_at', operator, values }],
      order: [{ id: 'payments.id' }],
      timezone,
    });
    const rows = await dbRunner.testQuery(query.buildSqlAndParams());
    return rows.map((r: any) => r.payments__id);
  };

  beforeAll(async () => {
    await compilers.compiler.compile();
  });

  it('time dimension with a date range', async () => dbRunner.runQueryTest({
    measures: ['payments.total'],
    timeDimensions: [{
      dimension: 'payments.paid_at',
      granularity: 'day',
      dateRange: ['2024-03-01', '2024-03-31'],
    }],
    timezone: 'UTC',
  }, [
    { payments__paid_at_day: '2024-03-31T00:00:00.000Z', payments__total: '101' },
  ], compilers));

  it('FILTER_PARAMS with a column', async () => dbRunner.runQueryTest({
    measures: ['payments_filter_params.total'],
    timeDimensions: [{
      dimension: 'payments_filter_params.paid_at',
      dateRange: ['2024-03-01', '2024-03-31'],
    }],
    timezone: 'UTC',
  }, [
    { payments_filter_params__total: '101' },
  ], compilers));

  it('inDateRange and notInDateRange', async () => {
    expect(await idsByFilter('inDateRange', ['2024-03-01', '2024-03-31'])).toEqual([1, 2]);
    expect(await idsByFilter('inDateRange', ['2024-03-01T00:00:00.000', '2024-03-31T23:59:59.999'])).toEqual([1, 2]);
    expect(await idsByFilter('notInDateRange', ['2024-03-01', '2024-03-31'])).toEqual([3, 4]);
  });

  it('beforeOrOnDate and afterDate', async () => {
    expect(await idsByFilter('beforeOrOnDate', ['2024-03-31T23:59:59.999'])).toEqual([1, 2]);
    expect(await idsByFilter('afterDate', ['2024-03-31T23:59:59.999'])).toEqual([3, 4]);
  });

  it('an end in a time zone with an offset', async () => {
    // The end is 2024-04-01T00:00:00Z in UTC
    expect(await idsByFilter('inDateRange', ['2024-03-01T00:00:00.000', '2024-03-31T19:59:59.999'], 'America/New_York'))
      .toEqual([1, 2]);
  });

  it('an end that is not the last millisecond of a second is compared as is', async () => {
    expect(await idsByFilter('inDateRange', ['2024-04-02T00:00:00.000', '2024-04-30T12:00:00.123'])).toEqual([]);
    expect(await idsByFilter('inDateRange', ['2024-04-02T00:00:00.000', '2024-04-30T12:00:00.124'])).toEqual([4]);
  });
});
