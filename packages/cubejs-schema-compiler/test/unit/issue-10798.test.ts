import { prepareYamlCompiler } from './PrepareCompiler';

// https://github.com/cube-js/cube/issues/10798
// An invalid measure type in a YAML model must be reported with the snake_case
// names users write in YAML, not the internal camelCase ones.
describe('Issue #10798: invalid measure type error message', () => {
  it('lists valid measure types in snake_case', async () => {
    const compilers = prepareYamlCompiler(`
cubes:
  - name: orders
    sql_table: orders
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
    measures:
      - name: amount
        sql: amount
        type: number_aggr
      `);

    let message = '';

    try {
      await compilers.compile();
    } catch (e: any) {
      message = e.message;
    }

    expect(message).toContain('must be one of');
    expect(message).toContain('count_distinct');
    expect(message).toContain('count_distinct_approx');
    expect(message).toContain('= number_aggr)');
    expect(message).not.toContain('countDistinct');
    expect(message).not.toContain('numberAggr');
  });
});
