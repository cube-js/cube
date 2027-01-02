import { PostgresQuery } from '../../../src/adapter';
import { prepareYamlCompiler } from '../../unit/PrepareCompiler';
import { dbRunner } from './PostgresDBRunner';

// https://github.com/cube-js/cube/issues/10371
// A view join_path `test.test2` fails to compile when cube `test` has a
// dimension with the same name (`test2`) as the joined cube.
describe('Issue 10371: join_path segment collides with a dimension name', () => {
  jest.setTimeout(200000);

  const compilers = prepareYamlCompiler(`
cubes:
  - name: test
    sql: >
      SELECT * FROM (VALUES ('a', 'x'), ('b', 'y')) AS t(id, test2)
    dimensions:
      - name: id
        type: string
        sql: id
        primary_key: true
      - name: test2
        type: string
        sql: test2
    joins:
      - name: test2
        relationship: many_to_one
        sql: "{CUBE.test2} = {test2.id}"

  - name: test2
    sql: >
      SELECT * FROM (VALUES ('x', 'X1')) AS t(id, name)
    dimensions:
      - name: id
        type: string
        sql: id
        primary_key: true
      - name: name
        type: string
        sql: name

views:
  - name: v_test
    cubes:
      - join_path: test
        prefix: true
        includes:
          - id
      - join_path: test.test2
        prefix: true
        includes:
          - name
  `);

  it('compiles the view and queries the joined cube member', async () => {
    await compilers.compile();
    const query = compilers.createQuery(PostgresQuery, {
      dimensions: ['v_test.test_id', 'v_test.test2_name'],
      order: [{ id: 'v_test.test_id' }],
      timezone: 'UTC',
      preAggregationsSchema: '',
    });
    const res = await dbRunner.testQuery(query.buildSqlAndParams());
    expect(res).toEqual([
      { v_test__test_id: 'a', v_test__test2_name: 'X1' },
      { v_test__test_id: 'b', v_test__test2_name: null },
    ]);
  });
});
