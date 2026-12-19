import { PostgresQuery } from '../../src/adapter/PostgresQuery';
import { prepareYamlCompiler } from './PrepareCompiler';

describe('Rolling window over a granularity the queried time dimension lacks', () => {
  // language=YAML
  const model = `
cubes:
  - name: fiscal_calendar
    calendar: true
    sql: >
      SELECT '2024-01-01'::DATE AS cal_date
    dimensions:
      - name: date_key
        sql: cal_date
        type: time
        primary_key: true
      - name: date
        sql: cal_date
        type: time
        granularities:
          - name: fiscal_year
            interval: 1 year
            origin: "2024-02-01"

  - name: orders
    sql: >
      SELECT 1 AS id, '2024-03-01'::TIMESTAMP AS created_at, 100 AS amount
    joins:
      - name: fiscal_calendar
        sql: "{CUBE}.created_at::DATE = {fiscal_calendar.date_key}"
        relationship: many_to_one
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: created_at
        sql: created_at
        type: time
    measures:
      - name: amount_fiscal_ytd
        sql: amount
        type: sum
        rolling_window:
          type: to_date
          granularity: fiscal_year
`;

  it('names the missing granularity and the time dimension', async () => {
    const compilers = prepareYamlCompiler(model);
    await compilers.compile();
    const query = compilers.createQuery(PostgresQuery, {
      measures: ['orders.amount_fiscal_ytd'],
      timeDimensions: [{
        dimension: 'orders.created_at',
        granularity: 'month',
        dateRange: ['2024-01-01', '2024-12-31'],
      }],
      timezone: 'UTC',
      useNativeSqlPlanner: true,
    });

    expect(() => query.buildSqlAndParams()).toThrow(
      /Granularity 'fiscal_year' is not defined for time dimension 'orders\.created_at'/
    );
  });
});
