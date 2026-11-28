import { PostgresQuery } from '../../../src/adapter/PostgresQuery';
import { CubeStoreQuery } from '../../../src/adapter/CubeStoreQuery';
import { prepareYamlCompiler } from '../../unit/PrepareCompiler';
import { dbRunner } from './PostgresDBRunner';

const { GenericContainer, Wait } = require('testcontainers');
const mysql = require('mysql');

// https://github.com/cube-js/cube/issues/8580
// A rolling window measure with `offset: start` returns different values when
// served from a Cube Store rollup. The SQL Cube generates is correct (it joins
// on `month < date_from`), and it gives the right answer in Postgres, but Cube
// Store's rolling window optimizer (rust/cubestore/.../rolling_optimizer.rs)
// rewrites the join and drops the strictness of `<`, so every window also
// includes its own period: the result equals `offset: end`.
describe('Issue 8580: rolling window offset start over a pre-aggregation', () => {
  jest.setTimeout(300000);

  const compilers = prepareYamlCompiler(`
cubes:
  - name: order_rolling
    sql: >
      SELECT 10 AS value, '2023-11-01'::TIMESTAMP AS date UNION ALL
      SELECT 10 AS value, '2023-12-01'::TIMESTAMP AS date UNION ALL
      SELECT 10 AS value, '2024-01-01'::TIMESTAMP AS date UNION ALL
      SELECT 30 AS value, '2024-02-01'::TIMESTAMP AS date UNION ALL
      SELECT 50 AS value, '2024-03-01'::TIMESTAMP AS date UNION ALL
      SELECT 80 AS value, '2024-04-01'::TIMESTAMP AS date
    dimensions:
      - name: date
        sql: date
        type: time
    measures:
      - name: current_month_sum
        sql: value
        type: sum
        rolling_window:
          trailing: 3 month
          offset: start
      # Same measure, not in any rollup: served from the source.
      - name: current_month_sum_src
        sql: value
        type: sum
        rolling_window:
          trailing: 3 month
          offset: start
    pre_aggregations:
      - name: main
        external: true
        measures:
          - current_month_sum
        time_dimension: date
        granularity: day
`);

  // Window is [month start - 3 months, month start).
  const expected = [
    ['2023-11', null],
    ['2023-12', '10'],
    ['2024-01', '20'],
    ['2024-02', '30'],
    ['2024-03', '50'],
    ['2024-04', '90'],
    ['2024-05', '160'],
    ['2024-06', '130'],
    ['2024-07', '80'],
  ];

  const createQuery = (measure: string, extra: any = {}) => compilers.createQuery(PostgresQuery, {
    measures: [`order_rolling.${measure}`],
    timeDimensions: [{
      dimension: 'order_rolling.date',
      granularity: 'month',
      dateRange: ['2023-11-01', '2024-07-01'],
    }],
    order: [{ id: 'order_rolling.date' }],
    timezone: 'UTC',
    ...extra,
  });

  const toPairs = (rows: any[], measure: string) => rows.map(r => {
    const v = r[`order_rolling__${measure}`];
    return [
      new Date(r.order_rolling__date_month).toISOString().slice(0, 7),
      v === null || v === undefined ? null : String(v),
    ];
  });

  let cubeStore: any;
  let conn: any;
  const csQuery = (sql: string, params: any[] = []): Promise<any[]> => new Promise((resolve, reject) => {
    conn.query(sql, params, (err: any, rows: any[]) => (err ? reject(err) : resolve(rows)));
  });

  beforeAll(async () => {
    await compilers.compile();
    cubeStore = await new GenericContainer('cubejs/cubestore:latest')
      .withExposedPorts(3306)
      .withWaitStrategy(Wait.forLogMessage(/MySQL port open/))
      .withStartupTimeout(60 * 1000)
      .start();
    conn = mysql.createConnection({
      host: cubeStore.getHost(),
      port: cubeStore.getMappedPort(3306),
      user: 'root',
      timezone: 'Z',
    });
    await csQuery('CREATE SCHEMA s');
    await csQuery(
      'CREATE TABLE s.order_rolling_main (order_rolling__date_day timestamp, order_rolling__current_month_sum int)'
    );
    // Rollup rows exactly as Cube builds them for this model (one row per day).
    await csQuery(
      'INSERT INTO s.order_rolling_main (order_rolling__date_day, order_rolling__current_month_sum) VALUES ' +
      "('2023-11-01T00:00:00.000Z', 10), ('2023-12-01T00:00:00.000Z', 10), ('2024-01-01T00:00:00.000Z', 10), " +
      "('2024-02-01T00:00:00.000Z', 30), ('2024-03-01T00:00:00.000Z', 50), ('2024-04-01T00:00:00.000Z', 80)"
    );
  });

  afterAll(async () => {
    if (conn) conn.end();
    if (cubeStore) await cubeStore.stop();
  });

  it('source query honours offset: start', async () => {
    const query = createQuery('current_month_sum_src');
    const rows = await dbRunner.testQuery(query.buildSqlAndParams());
    expect(toPairs(rows, 'current_month_sum_src')).toEqual(expected);
  });

  it('Cube Store rollup honours offset: start', async () => {
    const query = createQuery('current_month_sum', {
      preAggregationsSchema: 's',
      externalQueryClass: CubeStoreQuery,
    });
    const used = query.preAggregations?.preAggregationsDescription() || [];
    expect(used.map((p: any) => p.preAggregationId)).toEqual(['order_rolling.main']);
    const [sql, params] = query.buildSqlAndParams();
    expect(sql).toContain('FROM s.order_rolling_main');
    const rows = await csQuery(sql, params);
    expect(toPairs(rows, 'current_month_sum')).toEqual(expected);
  });
});
