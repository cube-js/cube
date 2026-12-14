import { getEnv } from '@cubejs-backend/shared';
import { PostgresQuery } from '../../../src/adapter';
import { prepareYamlCompiler } from '../../unit/PrepareCompiler';
import { dbRunner } from './PostgresDBRunner';

// https://github.com/cube-js/cube/issues/13874
// A cube that `extends` a calendar cube inherits `calendar: true` only through its
// prototype. Named time shifts declared on its time dimension must still apply.
describe('Calendar cube inherited via extends', () => {
  jest.setTimeout(200000);

  const salesCube = (name: string, calendar: string) => `
  - name: ${name}
    sql: >
      SELECT 1 AS id, TIMESTAMP '2024-01-01 10:00:00' AS sale_at, 5 AS amount
      UNION ALL SELECT 2, TIMESTAMP '2024-01-02 10:00:00', 10
      UNION ALL SELECT 3, TIMESTAMP '2024-01-03 10:00:00', 20
    joins:
      - name: ${calendar}
        relationship: many_to_one
        sql: "date_trunc('day', {CUBE}.sale_at) = date_trunc('day', {${calendar}.date})"
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
    measures:
      - name: total
        sql: amount
        type: sum
      - name: total_previous_period
        multi_stage: true
        type: number
        sql: "{total}"
        time_shift:
          - name: previous_period
`;

  // language=YAML
  const compilers = prepareYamlCompiler(`
cubes:
  - name: calendar_base
    calendar: true
    public: false
    sql: SELECT CURRENT_DATE AS date, CURRENT_DATE AS prior_date
    dimensions:
      - name: date
        sql: "{CUBE}.date::timestamp"
        type: time
        primary_key: true
        time_shift:
          - name: previous_period
            sql: "{CUBE}.prior_date::timestamp"

  # Each day mapped two days back; inherits calendar: true from calendar_base.
  - name: calendar_inherited
    extends: calendar_base
    sql: >
      SELECT d::date AS date, (d - INTERVAL '2 day')::date AS prior_date
      FROM generate_series(DATE '2024-01-01', DATE '2024-01-14', INTERVAL '1 day') AS d

  # Same, but re-declares calendar: true (workaround from the issue).
  - name: calendar_explicit
    extends: calendar_base
    calendar: true
    sql: >
      SELECT d::date AS date, (d - INTERVAL '2 day')::date AS prior_date
      FROM generate_series(DATE '2024-01-01', DATE '2024-01-14', INTERVAL '1 day') AS d
${salesCube('sales_inherited', 'calendar_inherited')}
${salesCube('sales_explicit', 'calendar_explicit')}
`);

  async function run(sales: string, calendar: string) {
    await compilers.compile();
    const query = compilers.createQuery(PostgresQuery, {
      measures: [`${sales}.total`, `${sales}.total_previous_period`],
      timeDimensions: [{
        dimension: `${calendar}.date`,
        granularity: 'day',
        dateRange: ['2024-01-02', '2024-01-05'],
      }],
      order: [{ id: `${calendar}.date` }],
      timezone: 'UTC',
      preAggregationsSchema: '',
    });
    const [sql, params] = query.buildSqlAndParams();
    const rows = await dbRunner.testQuery([sql, params]);
    return { rows: rows.map((r: any) => [r[`${calendar}__date_day`].slice(0, 10), r[`${sales}__total`], r[`${sales}__total_previous_period`]]) };
  }

  const expected = [
    ['2024-01-02', '10', null],
    ['2024-01-03', '20', '5'],
    ['2024-01-04', null, '10'],
    ['2024-01-05', null, '20'],
  ];

  it('applies the named shift when the calendar re-declares calendar: true', async () => {
    if (!getEnv('nativeSqlPlanner')) {
      return;
    }
    const { rows } = await run('sales_explicit', 'calendar_explicit');
    expect(rows).toEqual(expected);
  });

  it('applies the named shift when calendar: true is inherited via extends', async () => {
    if (!getEnv('nativeSqlPlanner')) {
      return;
    }
    const { rows } = await run('sales_inherited', 'calendar_inherited');
    expect(rows).toEqual(expected);
  });
});
