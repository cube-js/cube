// https://github.com/cube-js/cube/issues/3486
//
// Cube accepts a rollup pre-aggregation that references the same member more than once
// (e.g. `dimensions: [CUBE.status, CUBE.status]`). The data model compiles, and the failure
// only surfaces at build time in Cube Store, which rejects the table because of a duplicate
// column (`Create table failed: Duplicate column 'orders__status' in CSV header`; older
// versions failed at query time with `Schema contains duplicate qualified field name`).
// Expected: compilation fails with an error pointing at the duplicated member reference.
import { prepareJsCompiler } from './PrepareCompiler';

function ordersCube(preAggregation: string): string {
  return `
    cube('orders', {
      sql: 'SELECT 1 AS id, \\'a\\' AS status, now() AS created_at',
      measures: {
        count: { type: 'count' },
      },
      dimensions: {
        id: { sql: 'id', type: 'number', primaryKey: true },
        status: { sql: 'status', type: 'string' },
        createdAt: { sql: 'created_at', type: 'time' },
      },
      preAggregations: {
        main: ${preAggregation},
      },
    });
  `;
}

describe('Issue #3486: pre-aggregation with non-unique member references', () => {
  it('sanity: a pre-aggregation with unique member references compiles', async () => {
    const { compiler } = prepareJsCompiler(ordersCube(`{
      measures: [CUBE.count],
      dimensions: [CUBE.status],
    }`));

    await expect(compiler.compile()).resolves.not.toThrow();
  });

  it('rejects a rollup that references the same dimension twice', async () => {
    const { compiler } = prepareJsCompiler(ordersCube(`{
      measures: [CUBE.count],
      dimensions: [CUBE.status, CUBE.status],
    }`));

    await expect(compiler.compile()).rejects.toThrow(/status/);
  });

  it('rejects a rollup that references the same measure twice', async () => {
    const { compiler } = prepareJsCompiler(ordersCube(`{
      measures: [CUBE.count, CUBE.count],
      dimensions: [CUBE.status],
    }`));

    await expect(compiler.compile()).rejects.toThrow(/count/);
  });
});
