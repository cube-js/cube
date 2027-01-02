import { PostgresQuery } from '../../../src/adapter/PostgresQuery';
import { prepareYamlCompiler } from '../../unit/PrepareCompiler';
import { dbRunner } from './PostgresDBRunner';

// https://github.com/cube-js/cube/issues/7420
//
// An `original_sql` pre-aggregation materializes the cube's SQL as-is, so its
// table keeps the raw column names (`position_id`). When an index column names
// a cube member, the index SQL still uses the member alias
// (`"base_positions__position_id"`), which only exists in rollup tables, so
// `CREATE INDEX` fails with `column "base_positions__position_id" does not exist`.
describe('Issue 7420: index on an original_sql pre-aggregation', () => {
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

    pre_aggregations:
      - name: main
        type: original_sql
        external: false
        indexes:
          - name: position_id_index
            columns:
              - position_id
`);

  function buildQuery() {
    return compilers.createQuery(PostgresQuery, {
      dimensions: ['base_positions.position_id', 'base_positions.position_name'],
      timezone: 'UTC',
      preAggregationsSchema: '',
    });
  }

  beforeAll(async () => {
    await compilers.compile();
  });

  it('indexes the raw column of the original_sql table', () => {
    const query = buildQuery();
    const descriptions: any[] = query.preAggregations?.preAggregationsDescription() || [];
    const main = descriptions.find(d => d.preAggregationId === 'base_positions.main');

    expect(main).toBeDefined();
    expect(main.createTableIndexes[0].columns).toEqual(['"position_id"']);
    expect(main.indexesSql[0].sql[0]).toContain('("position_id")');
  });

  it('builds the pre-aggregation with its index and queries it', async () => {
    const query = buildQuery();
    const res = await dbRunner.evaluateQueryWithPreAggregations(query);

    expect(res).toEqual([
      { base_positions__position_id: 'id_1', base_positions__position_name: 'test' },
    ]);
  });
});
