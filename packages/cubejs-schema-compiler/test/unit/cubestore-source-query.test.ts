import { createQuery, CubeStoreQuery, CubeStoreSourceQuery, PostgresQuery } from '../../src';
import { prepareYamlCompiler } from './PrepareCompiler';

const compilers = prepareYamlCompiler(`
cubes:
  - name: orders
    sql_table: lake.shop.orders
    dimensions:
      - { name: id, sql: id, type: number, primary_key: true }
      - { name: status, sql: status, type: string }
      - { name: created_at, sql: created_at, type: time }
    measures:
      - { name: count, type: count }
      - { name: rolling_count, type: count, rolling_window: { trailing: 7 day } }
      - { name: users, sql: user_id, type: count_distinct_approx }
`);

describe('Cube Store dialect', () => {
  const query = (options: Record<string, unknown>): any => createQuery(
    compilers,
    'cubestore',
    { externalDbType: 'cubestore', timezone: 'America/Los_Angeles', ...options }
  );

  beforeAll(() => compilers.compiler.compile());

  it('differs for the data source and for pre-aggregations', () => {
    const source = query({ measures: ['orders.count'] });

    expect(source).toBeInstanceOf(CubeStoreSourceQuery);
    expect(source).toBeInstanceOf(PostgresQuery);

    const external = source.externalQuery();

    expect(external).toBeInstanceOf(CubeStoreQuery);
    expect(external).not.toBeInstanceOf(PostgresQuery);
  });

  it.each([true, false])('is Postgres SQL in the data source, with useNativeSqlPlanner: %s', (useNativeSqlPlanner) => {
    const [sql, params] = query({
      useNativeSqlPlanner,
      measures: ['orders.count', 'orders.rolling_count'],
      dimensions: ['orders.status'],
      timeDimensions: [{ dimension: 'orders.created_at', granularity: 'day', dateRange: ['2024-01-01', '2024-01-31'] }],
      filters: [{ member: 'orders.status', operator: 'contains', values: ['new'] }],
    }).buildSqlAndParams();

    expect(sql).toContain('"orders__count"');
    expect(sql).not.toContain('`');
    expect(sql).toMatch(/ILIKE '%' \|\| \$\d+ ?\|\| '%'/);
    expect(sql).toMatch(/\$\d+::timestamp(?!tz)/);
    expect(sql).not.toContain('?');
    expect(params).toContain('new');
  });

  it('converts time zones by name in the data source', () => {
    const [sql] = query({
      measures: ['orders.count', 'orders.users'],
      timeDimensions: [{ dimension: 'orders.created_at', granularity: 'day', dateRange: ['2024-01-01', '2024-01-31'] }],
    }).buildSqlAndParams();

    expect(sql).toContain('Some("America/Los_Angeles")');
    expect(sql).not.toContain('CONVERT_TZ');
    expect(sql).toMatch(/APPROX_DISTINCT\(CAST\(.*user_id AS VARCHAR\)\)/);
  });

  it('folds quarters into months', () => {
    const external = query({}).externalQuery();

    expect(external.intervalString('1 quarter')).toEqual('\'3 month\'');
    expect(external.intervalString('1 month 1 quarter')).toEqual('\'4 month\'');
    expect(external.addInterval('x', '2 quarters')).toEqual('x + interval \'6 month\'');
  });

  it('keeps functions that older Cube Store versions lack to the data source', () => {
    const external = query({}).externalQuery().sqlTemplates();
    const source = query({}).sqlTemplates();

    for (const name of ['DATE_ADD', 'DATEDIFF', 'DATEPART', 'NOW', 'LEAST', 'GREATEST', 'APPROXDISTINCT']) {
      expect(source.functions).toHaveProperty(name);
      expect(external.functions).not.toHaveProperty(name);
    }
    expect(source.expressions).toHaveProperty('interval');
    expect(external.expressions).not.toHaveProperty('interval');
  });

  it('has no templates for what Cube Store does not support', () => {
    for (const templates of [query({}).sqlTemplates(), query({}).externalQuery().sqlTemplates()]) {
      expect(templates.functions).not.toHaveProperty('TO_CHAR');
      expect(templates.functions).not.toHaveProperty('WIDTH_BUCKET');
    }
  });
});
