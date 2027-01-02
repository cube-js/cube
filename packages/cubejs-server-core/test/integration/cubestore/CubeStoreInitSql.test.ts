// Cubes on tables that `initSql` of a Cube Store data source loads from CSV files. Runs against the
// Cube Store at CUBEJS_CUBESTORE_HOST and CUBEJS_CUBESTORE_PORT, 127.0.0.1:3030 by default.
import { mkdtemp, remove, writeFile } from 'fs-extra';
import { tmpdir } from 'os';
import { join } from 'path';
import { CubeStoreDriver } from '@cubejs-backend/cubestore-driver';
import { CubejsServerCore } from '../../../src';

const files = {
  customers: 'id,city,credit\n1,Berlin,100\n2,Paris,50\n3,Berlin,7.5\n',
  products: 'id,Product Name\n1,"Chair; ""oak"""\n2,Table\n',
  orders: `id,customer_id,created_at
1,1,2024-01-01T03:00:00.000
2,1,2024-01-15T12:00:00.000
3,2,2024-02-01T07:30:00.000
`,
  items: 'id,order_id,product_id,price\n1,1,1,10\n2,1,2,20\n3,2,1,10\n4,3,2,\n',
};

const definitions: Record<keyof typeof files, { columns: string, indexes?: string }> = {
  customers: { columns: 'id bigint, city text, credit double' },
  products: { columns: 'id bigint, "Product Name" text' },
  orders: { columns: 'id bigint, customer_id bigint, created_at timestamp', indexes: 'INDEX by_customer (customer_id)' },
  items: {
    columns: 'id bigint, order_id bigint, product_id bigint, price double',
    indexes: 'INDEX by_order (order_id) INDEX by_product (product_id)',
  },
};

const modelOf = (schema: string) => `
cubes:
  - name: customers
    sql_table: ${schema}.customers
    dimensions:
      - { name: id, sql: id, type: number, primary_key: true }
      - { name: city, sql: city, type: string }
    measures:
      - { name: credit, sql: credit, type: sum }

  - name: products
    sql_table: ${schema}.products
    dimensions:
      - { name: id, sql: id, type: number, primary_key: true }
      - { name: name, sql: '{CUBE}."Product Name"', type: string }

  - name: orders
    sql_table: ${schema}.orders
    joins:
      - { name: customers, sql: "{CUBE}.customer_id = {customers.id}", relationship: many_to_one }
    dimensions:
      - { name: id, sql: id, type: number, primary_key: true }
      - { name: created_at, sql: created_at, type: time }
    measures:
      - { name: count, type: count }

  - name: items
    sql_table: ${schema}.items
    joins:
      - { name: orders, sql: "{CUBE}.order_id = {orders.id}", relationship: many_to_one }
      - { name: products, sql: "{CUBE}.product_id = {products.id}", relationship: many_to_one }
    dimensions:
      - { name: id, sql: id, type: number, primary_key: true }
    measures:
      - { name: price, sql: price, type: sum }

  - name: items_rollup
    sql_table: ${schema}.items
    dimensions:
      - { name: order_id, sql: order_id, type: number, primary_key: true }
    measures:
      - { name: price, sql: price, type: sum }
    pre_aggregations:
      - { name: main, measures: [price], dimensions: [order_id] }
`;

describe('Cube Store data source with initSql', () => {
  jest.setTimeout(60 * 1000);

  const cores: CubejsServerCore[] = [];
  let dir: string;
  let schema: string;

  beforeEach(async () => {
    dir = await mkdtemp(join(tmpdir(), 'init-sql-'));
    schema = `files_${process.pid}_${Date.now()}`;
    await Promise.all(Object.entries(files).map(([name, csv]) => writeFile(join(dir, `${name}.csv`), csv)));
  });

  afterEach(async () => {
    await Promise.all(cores.splice(0).map(core => core.releaseConnections()));
    await remove(dir);
  });

  const createCore = () => {
    const initSql = [
      `CREATE SCHEMA IF NOT EXISTS ${schema}`,
      ...Object.entries(definitions).map(([name, { columns, indexes = '' }]) => `
        CREATE TABLE IF NOT EXISTS ${schema}.${name} (${columns}) WITH (input_format = 'csv') ${indexes}
        LOCATION 'file://${join(dir, `${name}.csv`)}'`),
    ].join(';\n');
    const core = new CubejsServerCore({
      apiSecret: 'secret',
      telemetry: false,
      scheduledRefreshTimer: false,
      driverFactory: () => (<any>{ type: 'cubestore', initSql }),
      externalDbType: 'cubestore',
      externalDriverFactory: () => new CubeStoreDriver({}),
      cacheAndQueueDriver: 'memory',
      preAggregationsSchema: `pre_${schema}`,
      orchestratorOptions: { preAggregationsOptions: { externalRefresh: false } },
      repositoryFactory: () => ({
        localPath: () => '',
        dataSchemaFiles: async () => [{ fileName: 'orders.yml', content: modelOf(schema) }],
      }),
    });
    cores.push(core);
    return core;
  };

  const load = async (core: CubejsServerCore, query: Record<string, unknown>): Promise<unknown[][]> => {
    const context: any = { requestId: 'test', securityContext: {}, authInfo: {} };
    const sql: any = await (await core.getCompilerApi(context)).getSql(<any>{ timezone: 'UTC', ...query }, {});
    const orchestrator = await core.getOrchestratorApi(context);

    for (;;) {
      try {
        const { data } = await orchestrator.executeQuery({
          ...sql, query: sql.sql[0], values: sql.sql[1], requestId: 'test', preAggregations: sql.preAggregations,
        });
        return [...data].map(row => Object.values(row));
      } catch (e: any) {
        if (e.error !== 'Continue wait') {
          throw e;
        }
      }
    }
  };

  const cities = { measures: ['customers.credit', 'orders.count', 'items.price'], dimensions: ['customers.city'], order: [{ id: 'customers.city', desc: false }] };
  const byCity = [['Berlin', '107.5', '2', '40'], ['Paris', '50', '1', null]];

  test('joins files, also where one row matches many', async () => {
    const core = createCore();

    expect(await load(core, cities)).toEqual(byCity);
    expect(await load(core, {
      measures: ['items.price'],
      dimensions: ['products.name', 'customers.city'],
      timeDimensions: [{ dimension: 'orders.created_at', dateRange: ['2024-01-01', '2024-01-31'] }],
      order: [{ id: 'products.name', desc: false }],
    })).toEqual([['Chair; "oak"', 'Berlin', '20'], ['Table', 'Berlin', '20']]);
  });

  test('two instances that start together load files once', async () => {
    const results = await Promise.all([load(createCore(), cities), load(createCore(), cities)]);
    expect(results).toEqual([byCity, byCity]);

    // Another one doesn't need the files anymore
    await remove(dir);
    expect(await load(createCore(), cities)).toEqual(byCity);
  });

  test('a pre-aggregation can be the first to use the files', async () => {
    expect(await load(createCore(), {
      measures: ['items_rollup.price'],
      dimensions: ['items_rollup.order_id'],
      order: [{ id: 'items_rollup.order_id', desc: false }],
    })).toEqual([['1', '30'], ['2', '10'], ['3', null]]);
  });

  test('a file that was missing is loaded once it is there', async () => {
    const path = join(dir, 'products.csv');
    await remove(path);
    const core = createCore();
    await expect(load(core, cities)).rejects.toMatchObject({ error: expect.stringMatching(/Statement 3 of initSql failed: Can't read the file .*products\.csv/) });

    await writeFile(path, files.products);
    expect(await load(core, cities)).toEqual(byCity);
  });
});
