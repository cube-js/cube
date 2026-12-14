import { getEnv } from '@cubejs-backend/shared';
import { PostgresQuery } from '../../../src/adapter';
import { prepareYamlCompiler } from '../../unit/PrepareCompiler';
import { dbRunner } from './PostgresDBRunner';

// https://github.com/cube-js/cube/issues/13875
describe('Calendar time shift with a granularity-referencing join', () => {
  jest.setTimeout(200000);

  const model = (joinSql: string) => `
cubes:
  - name: calendar
    calendar: true
    sql: >
      SELECT d::timestamp AS date, (d - interval '2 day')::timestamp AS prior_date
      FROM generate_series('2024-01-01'::timestamp, '2024-01-14'::timestamp, interval '1 day') AS gs(d)
    dimensions:
      - name: date
        sql: "{CUBE}.date"
        type: time
        primary_key: true
        time_shift:
          - name: previous_period
            sql: "{CUBE}.prior_date"

  - name: sales
    sql: >
      SELECT 1 AS id, '2024-01-01 10:00:00'::timestamp AS sale_at, 5 AS amount
      UNION ALL SELECT 2, '2024-01-02 10:00:00'::timestamp, 10
      UNION ALL SELECT 3, '2024-01-03 10:00:00'::timestamp, 20
    joins:
      - name: calendar
        relationship: many_to_one
        sql: "${joinSql}"
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: sale_at
        sql: sale_at
        type: time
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

  const query = {
    measures: ['sales.total', 'sales.total_previous_period'],
    timeDimensions: [{ dimension: 'calendar.date', granularity: 'day', dateRange: ['2024-01-02', '2024-01-14'] }],
    order: [{ id: 'calendar.date' }],
  };

  const expected = [
    { calendar__date_day: '2024-01-02T00:00:00.000Z', sales__total: '10', sales__total_previous_period: null },
    { calendar__date_day: '2024-01-03T00:00:00.000Z', sales__total: '20', sales__total_previous_period: '5' },
    { calendar__date_day: '2024-01-04T00:00:00.000Z', sales__total: null, sales__total_previous_period: '10' },
    { calendar__date_day: '2024-01-05T00:00:00.000Z', sales__total: null, sales__total_previous_period: '20' },
  ];

  async function run(joinSql: string) {
    // Calendars are working only with Tesseract SQL planner
    if (!getEnv('nativeSqlPlanner')) {
      return;
    }
    const compilers = prepareYamlCompiler(model(joinSql));
    await compilers.compiler.compile();
    const q = compilers.createQuery(PostgresQuery, { ...query, timezone: 'UTC', preAggregationsSchema: '' });
    const qp = q.buildSqlAndParams();
    console.log(qp[0]);
    const res = await dbRunner.testQuery(qp);
    expect(res).toEqual(expected);
  }

  it('join on bare members', () => run(
    "date_trunc('day', {CUBE.sale_at}) = date_trunc('day', {calendar.date})"
  ));

  it('join on members at day granularity', () => run(
    '{CUBE.sale_at.day} = {calendar.date.day}'
  ));
});
