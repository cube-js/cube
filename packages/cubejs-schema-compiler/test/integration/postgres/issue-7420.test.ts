import { PostgresQuery } from '../../../src/adapter';
import { prepareYamlCompiler } from '../../unit/PrepareCompiler';
import { dbRunner } from './PostgresDBRunner';

// https://github.com/cube-js/cube/issues/7420
// An index on an `original_sql` pre-aggregation references the member alias
// (`base_positions__position_id`), but the table built from `original_sql`
// only has the raw SQL columns (`position_id`), so CREATE INDEX fails.
describe('Issue 7420: index on original_sql pre-aggregation', () => {
  jest.setTimeout(200000);

  const compilers = prepareYamlCompiler(`
cubes:
  - name: base_positions
    sql: SELECT 'id_1' AS position_id, 'test' AS position_name
    dimensions:
      - name: position_id
        sql: position_id
        type: string
        primary_key: true
      - name: position_name
        sql: position_name
        type: string
    measures:
      - name: count
        type: count
    pre_aggregations:
      - name: main
        type: original_sql
        external: false
        indexes:
          - name: position_id_index
            columns:
              - position_id
  `);

  it('index references a column that exists in the original_sql table', async () => {
    await compilers.compile();
    const query = compilers.createQuery(PostgresQuery, {
      measures: ['base_positions.count'],
      dimensions: ['base_positions.position_id'],
      timezone: 'UTC',
      preAggregationsSchema: '',
    });

    const [desc]: any = query.preAggregations?.preAggregationsDescription();
    expect(desc.type).toEqual('originalSql');
    expect(desc.createTableIndexes[0].columns).toEqual(['"position_id"']);
    expect(desc.indexesSql[0].sql[0]).toContain('("position_id")');

    const res = await dbRunner.evaluateQueryWithPreAggregations(query);
    expect(res).toEqual([{ base_positions__position_id: 'id_1', base_positions__count: '1' }]);
  });
});
