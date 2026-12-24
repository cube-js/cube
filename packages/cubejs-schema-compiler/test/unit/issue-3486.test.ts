import { prepareYamlCompiler } from './PrepareCompiler';

// https://github.com/cube-js/cube/issues/3486
// A rollup that lists the same member twice compiles today, and the duplicate
// column only fails later, when Cube Store creates the table ("Duplicate
// column 'orders__status' in CSV header"). The data model compiler should
// reject it instead.
describe('Issue 3486: pre-aggregation with duplicate member references', () => {
  const model = (dimensions: string[], measures: string[]) => `
cubes:
  - name: orders
    sql: SELECT 1 AS id, 'a' AS status, '2024-01-01'::timestamp AS created_at
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: status
        sql: status
        type: string
      - name: created_at
        sql: created_at
        type: time
    measures:
      - name: count
        type: count
    pre_aggregations:
      - name: main
        measures: [${measures.join(', ')}]
        dimensions: [${dimensions.join(', ')}]
        time_dimension: created_at
        granularity: day
`;

  it('rejects a dimension referenced twice', async () => {
    const { compiler } = prepareYamlCompiler(model(['status', 'status'], ['count']));
    await expect(compiler.compile()).rejects.toThrow(/orders\.main/);
  });

  it('rejects a measure referenced twice', async () => {
    const { compiler } = prepareYamlCompiler(model(['status'], ['count', 'count']));
    await expect(compiler.compile()).rejects.toThrow(/orders\.main/);
  });
});
