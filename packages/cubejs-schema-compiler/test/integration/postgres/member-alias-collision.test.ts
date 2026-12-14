import { PostgresQuery } from '../../../src/adapter';
import { prepareYamlCompiler } from '../../unit/PrepareCompiler';
import { dbRunner } from './PostgresDBRunner';

// https://github.com/cube-js/cube/issues/13924
// `fooBar` and `foo_bar` are different member names, but both get the SQL
// alias `orders__foo_bar`. When both are in one query, one value is lost or
// returned under the other member's alias.
describe('Members whose names collide after snake-casing', () => {
  jest.setTimeout(200000);

  const compilers = prepareYamlCompiler(`
cubes:
  - name: orders
    sql: SELECT 1 AS id, 10 AS x, 320 AS y

    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true

      - name: dimFooBar
        sql: x
        type: number

    measures:
      - name: fooBar
        sql: x
        type: sum

      - name: foo_bar
        sql: y
        type: sum

      - name: dim_foo_bar
        sql: y
        type: sum
  `);

  async function runQuery(q: any) {
    await compilers.compile();
    const query = compilers.createQuery(PostgresQuery, {
      ...q,
      timezone: 'UTC',
      preAggregationsSchema: '',
    });
    const [sql, params] = query.buildSqlAndParams();
    const rows = await dbRunner.testQuery([sql, params]);
    return { query, rows };
  }

  it('returns both measures fooBar and foo_bar', async () => {
    const { query, rows } = await runQuery({
      measures: ['orders.fooBar', 'orders.foo_bar'],
    });

    expect(query.newMeasure('orders.fooBar').aliasName())
      .not.toEqual(query.newMeasure('orders.foo_bar').aliasName());
    expect(rows).toHaveLength(1);
    expect(Object.values(rows[0]).map(String).sort()).toEqual(['10', '320']);
  });

  it('returns both dimension dimFooBar and measure dim_foo_bar', async () => {
    const { query, rows } = await runQuery({
      dimensions: ['orders.dimFooBar'],
      measures: ['orders.dim_foo_bar'],
    });

    expect(query.newDimension('orders.dimFooBar').aliasName())
      .not.toEqual(query.newMeasure('orders.dim_foo_bar').aliasName());
    expect(rows).toHaveLength(1);
    expect(Object.values(rows[0]).map(String).sort()).toEqual(['10', '320']);
  });
});
