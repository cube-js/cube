import { SchemaFileRepository } from '@cubejs-backend/shared';
import { CompilerApi } from '../../src/core/CompilerApi';
import { DbTypeInternalFn } from '../../src/core/types';

const model = `
cubes:
  - name: orders
    sql_table: orders
    joins:
      - name: products
        sql: "{CUBE}.product_id = {products}.id"
        relationship: many_to_one
      - name: stores
        sql: "{CUBE}.store_id = {stores}.id"
        relationship: many_to_one
      - name: shops
        sql: "{CUBE}.shop_id = {shops.id}"
        relationship: many_to_one
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: brand_name
        sql: "{products.brands.name}"
        type: string
    measures:
      - name: count
        type: count

  - name: products
    sql_table: products
    joins:
      - name: brands
        sql: "{CUBE}.brand_id = {brands}.id"
        relationship: many_to_one
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: name
        sql: name
        type: string

  - name: stores
    sql_table: stores
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: name
        sql: name
        type: string

  - name: brands
    sql_table: brands
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: name
        sql: name
        type: string
    access_policy:
      - group: "*"
        row_level:
          filters:
            - member: "{CUBE}.name"
              operator: equals
              values: ["Acme"]

  - name: shops
    sql_table: shops
    joins:
      - name: regions
        sql: "{CUBE}.region_id = {regions}.id"
        relationship: many_to_one
      - name: products
        sql: "{CUBE}.product_id = {products}.id"
        relationship: many_to_one
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: brand_name
        sql: "{products.brands.name}"
        type: string
    access_policy:
      - group: "*"
        row_level:
          filters:
            - member: "{CUBE}.id"
              operator: equals
              values: ["1"]

  - name: regions
    sql_table: regions
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: name
        sql: name
        type: string
    access_policy:
      - group: "*"
        row_level:
          allow_all: true

views:
  - name: brands_view
    cubes:
      - join_path: orders
        includes:
          - count
      - join_path: orders.products.brands
        prefix: true
        includes:
          - name

  - name: regions_view
    cubes:
      - join_path: orders
        includes:
          - count
      - join_path: orders.shops.regions
        prefix: true
        includes:
          - name

  - name: stores_view
    cubes:
      - join_path: orders
        includes:
          - count
      - join_path: orders.stores
        prefix: true
        includes:
          - name
`;

describe('CompilerApi row level security with join path instances', () => {
  let compilerApi: CompilerApi;

  const repository: SchemaFileRepository = {
    localPath: () => '/mock/path',
    dataSchemaFiles: () => Promise.resolve([{ fileName: 'model.yml', content: model }]),
  };
  const dbType: DbTypeInternalFn = async () => 'postgres';
  const context: any = { securityContext: {}, requestId: 'test' };

  beforeEach(() => {
    compilerApi = new CompilerApi(repository, dbType, {
      logger: () => {}, // eslint-disable-line @typescript-eslint/no-empty-function
      contextToGroups: async () => [],
    });
  });

  afterEach(() => {
    delete process.env.CUBEJS_TESSERACT_JOIN_PATH_INSTANCES;
    delete process.env.CUBEJS_TESSERACT_SQL_PLANNER;
    compilerApi.dispose();
  });

  const applyRls = async (query: any) => {
    const normalized = { timezone: 'UTC', filters: [], ...query };
    return compilerApi.applyRowLevelSecurity(normalized, normalized, context);
  };

  test('denies a view member reaching a cube with a policy through a path instance', async () => {
    process.env.CUBEJS_TESSERACT_JOIN_PATH_INSTANCES = 'true';
    const { denied } = await applyRls({
      measures: ['brands_view.count'],
      dimensions: ['brands_view.brands_name'],
    });
    expect(denied).toBe(true);
  });

  test('applies the row filter as before with the flag off', async () => {
    const { query, denied } = await applyRls({
      measures: ['brands_view.count'],
      dimensions: ['brands_view.brands_name'],
    });
    expect(denied).toBe(false);
    expect(JSON.stringify(query.filters)).toContain('"values":["Acme"]');
  });

  test('allows a path instance of a cube without policies', async () => {
    process.env.CUBEJS_TESSERACT_JOIN_PATH_INSTANCES = 'true';
    const { denied } = await applyRls({
      measures: ['stores_view.count'],
      dimensions: ['stores_view.stores_name'],
    });
    expect(denied).toBe(false);
  });

  test('denies a cube member reading a cube with a policy through its sql', async () => {
    process.env.CUBEJS_TESSERACT_JOIN_PATH_INSTANCES = 'true';
    const { denied } = await applyRls({
      measures: ['orders.count'],
      dimensions: ['orders.brand_name'],
    });
    expect(denied).toBe(true);
  });

  test('denies a path dependency next to a member of the cube with a policy', async () => {
    process.env.CUBEJS_TESSERACT_JOIN_PATH_INSTANCES = 'true';
    const { denied } = await applyRls({
      dimensions: ['orders.brand_name', 'brands.id'],
    });
    expect(denied).toBe(true);
  });

  test('denies a filter on a member reading the cube with a policy through its sql', async () => {
    process.env.CUBEJS_TESSERACT_JOIN_PATH_INSTANCES = 'true';
    const { denied } = await applyRls({
      dimensions: ['brands.id'],
      filters: [{ member: 'orders.brand_name', operator: 'equals', values: ['Acme'] }],
    });
    expect(denied).toBe(true);
  });

  test('allows a cube with a policy read only by a join condition', async () => {
    process.env.CUBEJS_TESSERACT_JOIN_PATH_INSTANCES = 'true';
    const { denied } = await applyRls({
      measures: ['orders.count'],
      dimensions: ['regions.name'],
    });
    expect(denied).toBe(false);
  });

  test('applies the row filter as before under the legacy planner', async () => {
    process.env.CUBEJS_TESSERACT_JOIN_PATH_INSTANCES = 'true';
    process.env.CUBEJS_TESSERACT_SQL_PLANNER = 'false';
    const { query, denied } = await applyRls({
      measures: ['brands_view.count'],
      dimensions: ['brands_view.brands_name'],
    });
    expect(denied).toBe(false);
    expect(JSON.stringify(query.filters)).toContain('"values":["Acme"]');
  });

  test('allows a query that names the cube with a policy itself', async () => {
    process.env.CUBEJS_TESSERACT_JOIN_PATH_INSTANCES = 'true';
    const { query, denied } = await applyRls({
      measures: ['orders.count'],
      dimensions: ['brands.name'],
    });
    expect(denied).toBe(false);
    expect(JSON.stringify(query.filters)).toContain('"values":["Acme"]');
  });

  test('allows a query that filters by the cube with a policy', async () => {
    process.env.CUBEJS_TESSERACT_JOIN_PATH_INSTANCES = 'true';
    const { denied } = await applyRls({
      measures: ['orders.count'],
      filters: [{ or: [{ member: 'brands.name', operator: 'equals', values: ['Acme'] }] }],
    });
    expect(denied).toBe(false);
  });

  test('allows a member expression on the cube with a policy', async () => {
    process.env.CUBEJS_TESSERACT_JOIN_PATH_INSTANCES = 'true';
    const { denied } = await applyRls({
      dimensions: [{
        cubeName: 'brands',
        name: 'upper_name',
        expressionName: 'upper_name',
        definition: 'UPPER(brands.name)',
        expression: (brands: any) => `UPPER(${brands.name})`,
      }],
    });
    expect(denied).toBe(false);
  });

  test('denies a member expression on the cube with a policy reading it through a path', async () => {
    process.env.CUBEJS_TESSERACT_JOIN_PATH_INSTANCES = 'true';
    const { denied } = await applyRls({
      dimensions: [{
        cubeName: 'brands',
        name: 'names',
        expressionName: 'names',
        definition: 'CONCAT(brands.name, orders.brand_name)',
        expression: (brands: any, orders: any) => `CONCAT(${brands.name}, ${orders.brand_name})`,
      }],
    });
    expect(denied).toBe(true);
  });

  test('denies a member of a cube with a policy reading another one through a path', async () => {
    process.env.CUBEJS_TESSERACT_JOIN_PATH_INSTANCES = 'true';
    const { denied } = await applyRls({
      dimensions: ['shops.brand_name'],
    });
    expect(denied).toBe(true);
  });

  test('allows a view member next to a direct read of the cube with a policy', async () => {
    process.env.CUBEJS_TESSERACT_JOIN_PATH_INSTANCES = 'true';
    const { query, denied } = await applyRls({
      measures: ['brands_view.count'],
      dimensions: ['brands.name'],
    });
    expect(denied).toBe(false);
    expect(JSON.stringify(query.filters)).toContain('"values":["Acme"]');
  });

  test('allows a path instance of a cube whose policy neither filters rows nor masks', async () => {
    process.env.CUBEJS_TESSERACT_JOIN_PATH_INSTANCES = 'true';
    const { denied } = await applyRls({
      measures: ['regions_view.count'],
      dimensions: ['regions_view.regions_name'],
    });
    expect(denied).toBe(false);
  });

  test('applies the row filter to the cube queried directly', async () => {
    process.env.CUBEJS_TESSERACT_JOIN_PATH_INSTANCES = 'true';
    const { query, denied } = await applyRls({
      dimensions: ['brands.name'],
    });
    expect(denied).toBe(false);
    expect(JSON.stringify(query.filters)).toContain('"values":["Acme"]');
  });
});
