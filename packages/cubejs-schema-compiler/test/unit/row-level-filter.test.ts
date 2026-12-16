import { CubeStoreQuery } from '../../src/adapter/CubeStoreQuery';
import { PostgresQuery } from '../../src/adapter/PostgresQuery';
import { prepareYamlCompiler } from './PrepareCompiler';

class TestCubeStoreQuery extends CubeStoreQuery {
  public nativeFilters() {
    return super.nativeFilters();
  }
}

describe('rowLevelFilter', () => {
  const compilers = prepareYamlCompiler(`
cubes:
  - name: orders
    sql_table: public.orders
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: status
        sql: status
        type: string
    measures:
      - name: count
        type: count
`);

  const rowLevelFilter = { member: 'orders.status', operator: 'equals', values: ['completed'] };
  const query = (useNativeSqlPlanner: boolean) => compilers.createQuery(PostgresQuery, {
    measures: ['orders.count'],
    filters: [{ member: 'orders.id', operator: 'set' }],
    rowLevelFilter,
    useNativeSqlPlanner,
  });

  beforeAll(() => compilers.compile());

  it('is a filter of the legacy planner', () => {
    const [sql, params] = query(false).buildSqlAndParams();

    expect(sql).toMatch(/"orders".status = \$1/);
    expect(params).toEqual(['completed']);
  });

  it('is left to Tesseract', () => {
    expect(query(true).options.filters).toEqual([{ member: 'orders.id', operator: 'set' }]);
  });

  it('is a filter of a query Tesseract hands to the legacy planner', () => {
    const [sql, params] = query(true).newQueryWithoutNative().buildSqlAndParams();

    expect(sql).toMatch(/"orders".status = \$1/);
    expect(params).toEqual(['completed']);
  });

  // JS matches its pre-aggregations, so they must see the row filter the SQL applies
  it('is a filter of a query whose pre-aggregations JS matches', () => {
    const cubeStoreQuery = compilers.createQuery(TestCubeStoreQuery, {
      measures: ['orders.count'],
      filters: [{ member: 'orders.id', operator: 'set' }],
      rowLevelFilter,
      useNativeSqlPlanner: true,
    }) as TestCubeStoreQuery;

    expect(cubeStoreQuery.options.filters).toEqual([{ member: 'orders.id', operator: 'set' }, rowLevelFilter]);
    expect(cubeStoreQuery.nativeFilters()).toEqual([{ member: 'orders.id', operator: 'set' }]);
    expect(cubeStoreQuery.newQueryWithoutNative().buildSqlAndParams()[1]).toEqual(['completed']);
  });

  describe('of a query served by a rollup lambda', () => {
    const lambdaCompilers = prepareYamlCompiler(`
cubes:
  - name: events
    sql_table: public.events
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: status
        sql: status
        type: string
      - name: ts
        sql: ts
        type: time
    measures:
      - name: count
        type: count
    pre_aggregations:
      - name: lambda
        type: rollup_lambda
        union_with_source_data: true
        rollups:
          - events.by_day
      - name: by_day
        measures:
          - count
        dimensions:
          - status
        time_dimension: ts
        granularity: day
        partition_granularity: month
    access_policy:
      - group: completed
        row_level:
          filters:
            - member: status
              operator: equals
              values: ["completed"]
`);

    beforeAll(() => lambdaCompilers.compile());

    it.each([true, false])('filters the source rows (Tesseract: %s)', (useNativeSqlPlanner) => {
      const lambdaServedQuery = lambdaCompilers.createQuery(PostgresQuery, {
        measures: ['events.count'],
        timeDimensions: [{ dimension: 'events.ts', granularity: 'day', dateRange: ['2024-02-01', '2024-02-29'] }],
        userGroups: ['completed'],
        rowLevelFilter: { member: 'events.status', operator: 'equals', values: ['completed'] },
        useNativeSqlPlanner,
      });

      const [lambdaQuery] = Object.values<any>(lambdaServedQuery.buildLambdaQuery());
      expect(lambdaQuery.sqlAndParams[1]).toContain('completed');
    });
  });
});
