import { CompilerApi } from '../../src/core/CompilerApi';

// Fails like a query only rollups can serve, such as one a rollup_join takes across data sources
class NoSourceQueryCompilerApi extends CompilerApi {
  protected buildSourceFallbackQuery(): never {
    throw new Error('Can\'t join cubes from different data sources');
  }
}

const model = (fallback: boolean) => `
cubes:
  - name: orders
    sql_table: orders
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
      - name: monthly
        measures:
          - count
        dimensions:
          - status
        time_dimension: created_at
        granularity: month
        partition_granularity: month
        fallback_to_source_outside_build_range: ${fallback}
`;

// The SQL the orchestrator runs instead when the query reads outside the rollup's build range
describe('CompilerApi.getSql sourceFallbackQuery', () => {
  let compilerApi: CompilerApi;

  const createCompilerApi = (fallback: boolean) => new CompilerApi(
    {
      localPath: () => '/mock/path',
      dataSchemaFiles: () => Promise.resolve([{ fileName: 'orders.yml', content: model(fallback) }]),
    },
    async () => 'postgres',
    {
      logger: () => {}, // eslint-disable-line @typescript-eslint/no-empty-function
    }
  );

  afterEach(() => compilerApi.dispose());

  const query = {
    measures: ['orders.count'],
    dimensions: ['orders.status'],
    timeDimensions: [{
      dimension: 'orders.created_at',
      granularity: 'month',
      dateRange: ['2024-01-01', '2024-03-31'],
    }],
    timezone: 'UTC',
    filters: [],
  } as any;

  test('a rollup that sets the option comes with the query without rollups', async () => {
    compilerApi = createCompilerApi(true);

    const sql = await compilerApi.getSql(query);

    expect(sql.sql[0]).toContain('orders_monthly');
    expect(sql.preAggregations.map((p: { fallbackToSourceOutsideBuildRange?: boolean }) => p.fallbackToSourceOutsideBuildRange)).toEqual([true]);
    const { sourceFallbackQuery } = sql;
    expect(sourceFallbackQuery).toBeDefined();
    expect(sourceFallbackQuery!.sql[0]).not.toContain('orders_monthly');
    expect(sourceFallbackQuery!.sql[0]).toMatch(/FROM\s+orders/);
    expect(sourceFallbackQuery!.sql[1]).toEqual(['2024-01-01T00:00:00.000Z', '2024-03-31T23:59:59.999Z']);
    expect(sourceFallbackQuery!.external).toBe(false);
    expect(sourceFallbackQuery!.preAggregations).toEqual([]);
  });

  test('a query that can\'t run without rollups still reads them, with the reason it can\'t', async () => {
    compilerApi = new NoSourceQueryCompilerApi(
      {
        localPath: () => '/mock/path',
        dataSchemaFiles: () => Promise.resolve([{ fileName: 'orders.yml', content: model(true) }]),
      },
      async () => 'postgres',
      {
        logger: () => {}, // eslint-disable-line @typescript-eslint/no-empty-function
      }
    );

    const sql = await compilerApi.getSql(query);

    expect(sql.sql[0]).toContain('orders_monthly');
    expect(sql.sourceFallbackQuery).toBeUndefined();
    expect(sql.sourceFallbackError).toBe('Can\'t join cubes from different data sources');
  });

  test('a rollup that doesn\'t set the option comes alone', async () => {
    compilerApi = createCompilerApi(false);

    const sql = await compilerApi.getSql(query);

    expect(sql.sql[0]).toContain('orders_monthly');
    expect(sql.sourceFallbackQuery).toBeUndefined();
  });

  test('refresh only asks for the descriptions', async () => {
    compilerApi = createCompilerApi(true);

    const sql = await compilerApi.getSql(query, { preAggregationsOnly: true });

    expect(sql.sourceFallbackQuery).toBeUndefined();
  });
});
