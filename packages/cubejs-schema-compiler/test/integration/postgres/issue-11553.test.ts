import { PostgresQuery } from '../../../src/adapter/PostgresQuery';
import { prepareYamlCompiler } from '../../unit/PrepareCompiler';
import { dbRunner } from './PostgresDBRunner';

// https://github.com/cube-js/cube/issues/11553
// A time dimension with granularity gets the alias
// `<cube>__<dimension>_<granularity>`. For
// `sales_marketing_sales_volume_test_lod.commercial_received_date` + `month`
// that is 69 chars; Postgres truncates identifiers to 63 chars, so the column
// comes back as `sales_marketing_sales_volume_test_lod__commercial_received_date`
// and result transformation fails with
// "Member name not found for alias: 'sales_marketing_sales_volume_test_lod__commercial_received_date'"
// (REST API and SQL API DATE_TRUNC('month', ...) alike).
describe('Issue 11553: time dimension alias longer than Postgres 63-char identifier limit', () => {
  jest.setTimeout(200000);

  const compilers = prepareYamlCompiler(`
cubes:
  - name: sales_marketing_sales_volume_test_lod
    sql: >
      SELECT 1 AS id, '2024-01-15 10:00:00'::timestamp AS commercial_received_date
      UNION ALL SELECT 2, '2024-02-20 00:00:00'::timestamp
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: commercial_received_date
        sql: commercial_received_date
        type: time
    measures:
      - name: count
        type: count
`);

  it('generated aliases survive the round trip through Postgres', async () => {
    await compilers.compile();
    const query = compilers.createQuery(PostgresQuery, {
      measures: ['sales_marketing_sales_volume_test_lod.count'],
      timeDimensions: [{
        dimension: 'sales_marketing_sales_volume_test_lod.commercial_received_date',
        granularity: 'month',
      }],
      order: [{ id: 'sales_marketing_sales_volume_test_lod.commercial_received_date' }],
      timezone: 'UTC',
    });

    const res = await dbRunner.testQuery(query.buildSqlAndParams());
    // The column key returned by the database must be the alias Cube expects
    // when mapping results back to members.
    const expectedKeys = Object.keys(query.aliasNameToMember).sort();
    expect(Object.keys(res[0]).sort()).toEqual(expectedKeys);
  });
});
