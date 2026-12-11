// https://github.com/cube-js/cube/issues/10371
//
// A view `join_path: test.test2` fails to compile when cube `test` also has a
// dimension named `test2` (the same name as the joined cube):
//   "test.test2.name cannot be resolved. There's no such member or cube."
// The path segment `test2` is resolved as the member `test.test2` instead of
// the joined cube `test2`.
import { prepareYamlCompiler } from '../../unit/PrepareCompiler';
import { dbRunner } from './PostgresDBRunner';

describe('Issue #10371: cube name in join_path collides with a dimension name', () => {
  jest.setTimeout(200000);

  const compilers = prepareYamlCompiler(`
cubes:
  - name: test
    sql: >
      SELECT 'a' AS id, 'b' AS test2
      UNION ALL
      SELECT 'c' AS id, 'd' AS test2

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
      SELECT 'b' AS id, 'B name' AS name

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

  it('compiles the view', async () => {
    await compilers.compiler.compile();
    compilers.compiler.throwIfAnyErrors();
  });

  it('queries the view through the join', async () => dbRunner.runQueryTest({
    dimensions: ['v_test.test_id', 'v_test.test2_name'],
    order: [{ id: 'v_test.test_id' }],
  }, [
    { v_test__test_id: 'a', v_test__test2_name: 'B name' },
    { v_test__test_id: 'c', v_test__test2_name: null },
  ], compilers));
});
