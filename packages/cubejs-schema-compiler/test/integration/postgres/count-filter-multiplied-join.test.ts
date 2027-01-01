import { getEnv } from '@cubejs-backend/shared';
import { PostgresQuery } from '../../../src/adapter';
import { prepareYamlCompiler } from '../../unit/PrepareCompiler';
import { dbRunner } from './PostgresDBRunner';

// https://github.com/cube-js/cube/issues/15010
// A `count` measure whose rows a one_to_many join multiplies is selected as
// COUNT(DISTINCT pk), but a filter on it is rendered as count(pk) in HAVING, so
// the filter compares the multiplied count and keeps/drops the wrong groups.

// The legacy planner is frozen and already renders count(distinct ...) here.
const tesseract = getEnv('nativeSqlPlanner');

(tesseract ? describe : describe.skip)('Filter on count measure over multiplied join', () => {
  jest.setTimeout(200000);

  const compilers = prepareYamlCompiler(`
cubes:
  - name: a
    sql: SELECT 1 AS id UNION ALL SELECT 2 UNION ALL SELECT 3
    joins:
      - name: b
        sql: "{CUBE}.id = {b}.a_id"
        relationship: one_to_many
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
    measures:
      - name: count
        type: count

  - name: b
    sql: >-
      SELECT 1 AS id, 1 AS a_id, 'k1' AS kind
      UNION ALL SELECT 2, 1, 'k1'
      UNION ALL SELECT 3, 2, 'k2'
      UNION ALL SELECT 4, 3, 'k2'
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: kind
        sql: kind
        type: string
  `);

  async function expectRows(q: any, expected: any[]) {
    await compilers.compile();
    const query = compilers.createQuery(PostgresQuery, {
      ...q,
      timezone: 'UTC',
      preAggregationsSchema: '',
    });
    const res = await dbRunner.testQuery(query.buildSqlAndParams());
    expect(res).toEqual(expected);
  }

  const byKind = (operator: string) => ({
    measures: ['a.count'],
    dimensions: ['b.kind'],
    filters: [{ member: 'a.count', operator, values: ['1'] }],
    order: [{ id: 'b.kind' }],
  });

  it('gt keeps only groups whose deduplicated count is above the value', async () => {
    await expectRows(byKind('gt'), [{ b__kind: 'k2', a__count: '2' }]);
  });

  it('equals keeps groups whose deduplicated count equals the value', async () => {
    await expectRows(byKind('equals'), [{ b__kind: 'k1', a__count: '1' }]);
  });
});
