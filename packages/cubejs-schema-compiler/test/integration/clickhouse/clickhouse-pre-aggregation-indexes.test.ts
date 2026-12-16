import { prepareYamlCompiler } from '../../unit/PrepareCompiler';
import { ClickHouseQuery } from '../../../src/adapter/ClickHouseQuery';
import { ClickHouseDbRunner } from './ClickHouseDbRunner';

describe('ClickHouse pre-aggregation indexes', () => {
  jest.setTimeout(200000);

  const dbRunner = new ClickHouseDbRunner();

  afterAll(async () => {
    await dbRunner.tearDown();
  });

  const cube = (name: string, external: boolean, indexes: string[][] = []) => `
  - name: ${name}
    sql: "SELECT 1 AS id, 'a' AS brand, toDateTime('2025-04-01 10:00:00') AS created_at UNION ALL SELECT 2, 'b', toDateTime('2025-04-02 10:00:00')"
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: brand
        sql: brand
        type: string
      - name: created_at
        sql: created_at
        type: time
    measures:
      - name: count
        type: count
    pre_aggregations:
      - name: main
        measures: [count]
        dimensions: [brand]
        time_dimension: created_at
        granularity: day
        external: ${external}
${indexes.length ? '        indexes:' : ''}
${indexes.map((columns, i) => `          - name: index_${i}
            columns: [${columns.join(', ')}]`).join('\n')}`;

  const compilers = prepareYamlCompiler(`
cubes:
${cube('in_cube_store', true)}
${cube('in_cube_store_indexed', true, [['count'], ['brand']])}
${cube('in_clickhouse', false)}
`);

  beforeAll(async () => {
    await compilers.compile();
  });

  const query = (cubeName: string) => compilers.createQuery(ClickHouseQuery, {
    measures: [`${cubeName}.count`],
    dimensions: [`${cubeName}.brand`],
    timeDimensions: [{
      dimension: `${cubeName}.created_at`,
      granularity: 'day',
      dateRange: ['2025-04-01', '2025-04-30'],
    }],
    order: [{ id: `${cubeName}.created_at` }],
    timezone: 'UTC',
    preAggregationsSchema: '',
  });

  it('builds and serves a pre-aggregation stored in Cube Store without indexes', async () => {
    const q = query('in_cube_store');
    expect(q.buildSqlAndParams()[0]).toContain('in_cube_store_main');

    const results = await dbRunner.evaluateQueryWithPreAggregations(q);

    expect(results[results.length - 1]).toEqual([
      { in_cube_store__brand: 'a', in_cube_store__created_at_day: '2025-04-01T00:00:00.000', in_cube_store__count: '1' },
      { in_cube_store__brand: 'b', in_cube_store__created_at_day: '2025-04-02T00:00:00.000', in_cube_store__count: '1' },
    ]);
  });

  // The load SQL versions the table, so a change to it rebuilds every existing pre-aggregation
  it('keeps the load SQL of a pre-aggregation with indexes, sorted by its first index', () => {
    const q = query('in_cube_store_indexed');
    q.buildSqlAndParams();
    const { tableName, sql: [sql, params], loadSql } = q.preAggregations!.preAggregationsDescription()[0];

    expect(loadSql).toEqual([
      `CREATE TABLE ${tableName} ENGINE = MergeTree() ORDER BY (\`in_cube_store_indexed__count\`) AS ${sql}`,
      params,
    ]);
  });

  it('requires an index for a pre-aggregation stored in ClickHouse', () => {
    const q = query('in_clickhouse');
    q.buildSqlAndParams();

    expect(() => q.preAggregations!.preAggregationsDescription())
      .toThrow('ClickHouse doesn\'t support pre-aggregations without indexes');
  });
});
