import { CompilerApi } from '../../src/core/CompilerApi';

const model = `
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
      - name: count_distinct_status
        sql: status
        type: count_distinct
`;

// The Rollup Designer's request to /v1/pre-aggregations/can-use
describe('CompilerApi.canUsePreAggregationForTransformedQuery', () => {
  let compilerApi: CompilerApi;

  beforeEach(() => {
    compilerApi = new CompilerApi(
      {
        localPath: () => '/mock/path',
        dataSchemaFiles: () => Promise.resolve([{ fileName: 'orders.yml', content: model }]),
      },
      async () => 'postgres',
      {
        logger: () => {}, // eslint-disable-line @typescript-eslint/no-empty-function
      }
    );
  });

  afterEach(() => compilerApi.dispose());

  // The Playground gets the transformed query from /v1/dry-run, as JSON
  const transformedQuery = async (query: Record<string, unknown>) => {
    const { canUseTransformedQuery } = await compilerApi.getSql(
      { timezone: 'UTC', filters: [], timeDimensions: [], ...query } as any,
      { includeTransformedQuery: true }
    );
    return JSON.parse(JSON.stringify(canUseTransformedQuery));
  };

  // References as the Playground sends them: no `rollups` or `rollupsReferences`
  const canUse = async (query: Record<string, unknown>, references: { measures: string[]; dimensions: string[] }) => compilerApi
    .canUsePreAggregationForTransformedQuery(await transformedQuery(query), { ...references, timeDimensions: [] });

  test.each([
    ['an additive query', ['orders.count']],
    ['a non-additive query', ['orders.count_distinct_status']],
  ])('returns true for a rollup that serves %s', async (_, measures) => {
    await expect(canUse(
      { measures, dimensions: ['orders.status'] },
      { measures, dimensions: ['orders.status'] },
    )).resolves.toBe(true);
  });

  test.each([
    ['an additive query', ['orders.count']],
    ['a non-additive query', ['orders.count_distinct_status']],
  ])('returns false for a rollup that lacks a dimension of %s', async (_, measures) => {
    await expect(canUse(
      { measures, dimensions: ['orders.status'] },
      { measures, dimensions: [] },
    )).resolves.toBe(false);
  });

  // Needs `filterDimensionsSingleValueEqual` to survive JSON
  test.each([
    ['one value', true, ['completed']],
    ['two values', false, ['completed', 'shipped']],
  ])('for a rollup by a dimension a non-additive query filters to %s, returns %s', async (_, expected, values) => {
    await expect(canUse(
      {
        measures: ['orders.count_distinct_status'],
        filters: [{ member: 'orders.status', operator: 'equals', values }],
      },
      { measures: ['orders.count_distinct_status'], dimensions: ['orders.status'] },
    )).resolves.toBe(expected);
  });
});
