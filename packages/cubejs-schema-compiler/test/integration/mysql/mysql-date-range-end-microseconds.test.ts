import { MysqlQuery } from '../../../src/adapter/MysqlQuery';
import { prepareYamlCompiler } from '../../unit/PrepareCompiler';
import { MySqlDbRunner } from './MySqlDbRunner';

// A range ends at `23:59:59.999`, and a timestamp with microseconds can be after it and still
// belong to the range.
describe('MySQL date range end and timestamps with microseconds', () => {
  jest.setTimeout(200000);

  const dbRunner = new MySqlDbRunner();

  afterAll(async () => {
    await dbRunner.tearDown();
  });

  const compilers = prepareYamlCompiler(`
cubes:
  - name: payments
    sql: >
      SELECT 1 AS id, CAST('2024-03-31 23:59:59.999500' AS DATETIME(6)) AS paid_at, 100 AS amount
      UNION ALL
      SELECT 2 AS id, CAST('2024-04-01 00:00:00.000000' AS DATETIME(6)) AS paid_at, 20 AS amount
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

  it('keeps the rows within the last millisecond of a date range', async () => {
    await compilers.compiler.compile();
    const query = new MysqlQuery(compilers, {
      measures: ['payments.total'],
      timeDimensions: [{
        dimension: 'payments.paid_at',
        dateRange: ['2024-03-01', '2024-03-31'],
      }],
      timezone: 'UTC',
    });

    const [row] = await dbRunner.testQuery(query.buildSqlAndParams());

    expect(Number(row.payments__total)).toEqual(100);
  });
});
