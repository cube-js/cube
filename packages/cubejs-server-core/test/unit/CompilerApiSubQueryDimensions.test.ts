import { SchemaFileRepository } from '@cubejs-backend/shared';
import { CompilerApi } from '../../src/core/CompilerApi';
import { DbTypeInternalFn } from '../../src/core/types';

const model = `
cubes:
  - name: orders
    sql_table: orders
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: product_id
        sql: product_id
        type: number
      - name: tenant_id
        sql: tenant_id
        type: string
    measures:
      - name: count
        type: count
      - name: total_amount
        sql: amount
        type: sum
      - name: last_secret_code
        sql: secret_code
        type: max
    access_policy:
      - group: admin
        row_level:
          allow_all: true
      - group: tenant_user
        member_level:
          excludes:
            - last_secret_code
        row_level:
          filters:
            - member: tenant_id
              operator: equals
              values: ["{ securityContext.tenant_id }"]
      - group: masked_user
        member_level:
          excludes:
            - total_amount
            - last_secret_code
        member_masking:
          includes:
            - total_amount

  - name: products
    sql_table: products
    joins:
      - name: orders
        sql: "{CUBE}.id = {orders.product_id}"
        relationship: one_to_many
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
        public: true
      - name: category_id
        sql: category_id
        type: number
      - name: name
        sql: name
        type: string
      - name: total_sales
        sql: "{orders.total_amount}"
        type: number
        sub_query: true
      - name: last_secret_code
        sql: "{orders.last_secret_code}"
        type: string
        sub_query: true
    measures:
      - name: sales_of_products
        sql: "{total_sales}"
        type: sum

  - name: categories
    sql_table: categories
    joins:
      - name: products
        sql: "{CUBE}.id = {products.category_id}"
        relationship: one_to_many
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
        public: true
      - name: name
        sql: name
        type: string
      - name: total_sales
        sql: "{products.sales_of_products}"
        type: number
        sub_query: true

  - name: guarded_products
    sql_table: products
    joins:
      - name: orders
        sql: "{CUBE}.id = {orders.product_id}"
        relationship: one_to_many
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
        public: true
      - name: name
        sql: name
        type: string
      - name: total_sales
        sql: "{orders.total_amount}"
        type: number
        sub_query: true
    access_policy:
      - group: admin
        row_level:
          allow_all: true
      - group: tenant_user
        row_level:
          filters:
            - member: total_sales
              operator: gt
              values: ["100"]

  - name: self_guarded_products
    sql_table: products
    joins:
      - name: orders
        sql: "{CUBE.sku} = {orders.product_id}"
        relationship: one_to_many
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
        public: true
      - name: sku
        sql: sku
        type: string
      - name: name
        sql: name
        type: string
      - name: total_sales
        sql: "{orders.total_amount}"
        type: number
        sub_query: true
    access_policy:
      - group: admin
        row_level:
          allow_all: true
      - group: tenant_user
        row_level:
          filters:
            - member: total_sales
              operator: gt
              values: ["100"]

  - name: mask_guarded_products
    sql_table: products
    joins:
      - name: orders
        sql: "{CUBE}.id = {orders.product_id}"
        relationship: one_to_many
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
        public: true
      - name: name
        sql: name
        type: string
      - name: total_sales
        sql: "{orders.total_amount}"
        type: number
        sub_query: true
    access_policy:
      - group: masked_user
        member_level:
          excludes:
            - name
        member_masking:
          includes:
            - name
      - group: masked_user
        row_level:
          filters:
            - member: total_sales
              operator: gt
              values: ["100"]

  - name: shipments
    sql_table: shipments
    joins:
      - name: products
        alias: item
        sql: "{CUBE}.product_id = {products}.id"
        relationship: many_to_one
      - name: guarded_products
        alias: guarded_item
        sql: "{CUBE}.product_id = {guarded_products}.id"
        relationship: many_to_one
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true

views:
  - name: products_view
    cubes:
      - join_path: products
        includes:
          - name
          - total_sales
          - last_secret_code
`;

describe.each([true, false])('CompilerApi access policies inside sub-query dimensions (useNativeSqlPlanner: %s)', (useNativeSqlPlanner) => {
  const repository: SchemaFileRepository = {
    localPath: () => '/mock/path',
    dataSchemaFiles: () => Promise.resolve([{ fileName: 'model.yml', content: model }]),
  };
  const dbType: DbTypeInternalFn = async () => 'postgres';
  const tenantFilter = { member: 'orders.tenant_id', operator: 'equals', values: ['A'] };

  let compilerApi: CompilerApi;

  beforeEach(() => {
    compilerApi = new CompilerApi(repository, dbType, {
      logger: () => {}, // eslint-disable-line @typescript-eslint/no-empty-function
      contextToGroups: async ({ securityContext }: any) => securityContext.groups,
    });
  });

  afterEach(() => compilerApi.dispose());

  const applyRls = async (query: any, groups = ['tenant_user']) => {
    const normalized = { timezone: 'UTC', measures: [], dimensions: [], filters: [], ...query, useNativeSqlPlanner };
    return compilerApi.applyRowLevelSecurity(
      normalized,
      normalized,
      { securityContext: { groups, tenant_id: 'A' }, requestId: 'test' } as any
    );
  };

  // The text between the sub-query's opening parenthesis and its alias
  const subQuerySql = (sql: string, alias: string) => {
    const end = sql.indexOf(`) AS "${alias}"`);
    expect(end).toBeGreaterThan(-1);
    let depth = 0;

    for (let i = end; i >= 0; i--) {
      if (sql[i] === ')') {
        depth++;
      } else if (sql[i] === '(') {
        depth--;
        if (depth === 0) {
          return sql.slice(i, end);
        }
      }
    }
    throw new Error(`Unbalanced sub-query ${alias}`);
  };

  test('filters the sub-query by the row-level policy of the cube it reads', async () => {
    const { query, denied } = await applyRls({ dimensions: ['products.name', 'products.total_sales'] });
    expect(denied).toBe(false);
    expect(query.filters).toEqual([]);
    expect((query as any).subQueryFilters).toEqual([{ dimension: 'products.total_sales', filter: tenantFilter }]);

    const { sql } = await compilerApi.getSql(query);
    expect(subQuerySql(sql[0], 'products_total_sales_subquery')).toMatch(/tenant_id\s*=\s*\$1/);
    expect(sql[1]).toEqual(['A']);
  });

  test('filters the sub-query next to the same policy applied to the query', async () => {
    const { query, denied } = await applyRls({
      measures: ['orders.count'],
      dimensions: ['products.name', 'products.total_sales'],
    });
    expect(denied).toBe(false);
    expect(query.filters).toEqual([tenantFilter]);
    expect((query as any).subQueryFilters).toEqual([{ dimension: 'products.total_sales', filter: tenantFilter }]);

    const { sql } = await compilerApi.getSql(query);
    expect(subQuerySql(sql[0], 'products_total_sales_subquery')).toMatch(/tenant_id\s*=\s*\$\d/);
  });

  test('filters the sub-query of a dimension only a sub-query join condition reads', async () => {
    const { query, denied } = await applyRls({
      dimensions: ['products.name'],
      subqueryJoins: [{
        sql: 'SELECT 1 AS v',
        on: {
          cubeName: 'products',
          // eslint-disable-next-line @typescript-eslint/no-shadow
          expression: (products: any) => `${products.total_sales} = "d"."v"`,
        },
        joinType: 'INNER',
        alias: 'd',
      }],
    });
    expect(denied).toBe(false);
    expect((query as any).subQueryFilters).toEqual([{ dimension: 'products.total_sales', filter: tenantFilter }]);

    // Tesseract does not join the sub-query of a dimension read only in the join condition
    if (!useNativeSqlPlanner) {
      const { sql } = await compilerApi.getSql(query);
      expect(subQuerySql(sql[0], 'products_total_sales_subquery')).toMatch(/tenant_id\s*=\s*\$\d/);
      expect(sql[1]).toEqual(['A']);
    }
  });

  test('filters the sub-query of a dimension the query only filters by', async () => {
    const { query, denied } = await applyRls({
      dimensions: ['products.name'],
      filters: [{ member: 'products.total_sales', operator: 'gt', values: ['0'] }],
    });
    expect(denied).toBe(false);
    expect((query as any).subQueryFilters).toEqual([{ dimension: 'products.total_sales', filter: tenantFilter }]);
  });

  test('rejects a restricted sub-query dimension read through a join alias', async () => {
    const aliased = { dimensions: ['shipments.id', 'shipments.item.total_sales'] };

    // The legacy planner rejects every join alias on its own
    if (!useNativeSqlPlanner) {
      await expect(applyRls(aliased)).rejects.toThrow();
      return;
    }

    await expect(applyRls(aliased)).rejects.toThrow(
      "'shipments.item.total_sales' reads a sub-query dimension through a join alias, which access policies of the cubes it reads don't support yet"
    );

    const { query, denied } = await applyRls(aliased, ['admin']);
    expect(denied).toBe(false);
    expect((query as any).subQueryFilters).toBeUndefined();
  });

  test('returns no rows for a denied sub-query dimension read through a join alias', async () => {
    // The legacy planner rejects every join alias on its own
    if (!useNativeSqlPlanner) {
      return;
    }

    const { query, denied } = await applyRls({ dimensions: ['shipments.id', 'shipments.item.last_secret_code'] });
    expect(denied).toBe(true);

    const { sql } = await compilerApi.getSql(query);
    expect(sql[0]).toMatch(/WHERE \(1 = 0\)/);
  });

  test('filters a sub-query dimension that only a row-level filter of a policy reads', async () => {
    const { query, denied } = await applyRls({ dimensions: ['guarded_products.name'] });
    expect(denied).toBe(false);
    expect(query.filters).toEqual([{ member: 'guarded_products.total_sales', operator: 'gt', values: ['100'] }]);
    expect((query as any).subQueryFilters).toEqual([{ dimension: 'guarded_products.total_sales', filter: tenantFilter }]);

    const { sql } = await compilerApi.getSql(query);
    expect(subQuerySql(sql[0], 'guarded_products_total_sales_subquery')).toMatch(/tenant_id\s*=\s*\$\d/);
  });

  test('leaves the sub-query unfiltered for a policy that allows all rows', async () => {
    const { query, denied } = await applyRls({ dimensions: ['products.name', 'products.total_sales'] }, ['admin']);
    expect(denied).toBe(false);
    expect((query as any).subQueryFilters).toBeUndefined();
  });

  test('denies a sub-query dimension over a member the policy excludes', async () => {
    const { denied } = await applyRls({ dimensions: ['products.name', 'products.last_secret_code'] });
    expect(denied).toBe(true);
  });

  test('denies a sub-query dimension over a cube no policy grants', async () => {
    const { denied } = await applyRls({ dimensions: ['products.name', 'products.total_sales'] }, ['nobody']);
    expect(denied).toBe(true);
  });

  test('a view grants the excluded member and keeps the row-level filter', async () => {
    const { query, denied } = await applyRls({
      dimensions: ['products_view.name', 'products_view.last_secret_code'],
    });
    expect(denied).toBe(false);
    expect((query as any).subQueryFilters).toEqual([{ dimension: 'products.last_secret_code', filter: tenantFilter }]);

    const { sql } = await compilerApi.getSql(query);
    expect(subQuerySql(sql[0], 'products_last_secret_code_subquery')).toMatch(/tenant_id\s*=\s*\$1/);
  });

  test('masks a sub-query dimension over a masked member', async () => {
    const { query, denied } = await applyRls({ dimensions: ['products.name', 'products.total_sales'] }, ['masked_user']);
    expect(denied).toBe(false);
    expect(query.maskedMembers).toEqual([{ member: 'products.total_sales', filter: undefined }]);

    const { sql } = await compilerApi.getSql(query);
    expect(sql[0]).toMatch(/\(?NULL\)? "products__total_sales"/);
  });

  test('filters a sub-query nested in another sub-query dimension', async () => {
    const { query, denied } = await applyRls({ dimensions: ['categories.name', 'categories.total_sales'] });
    expect(denied).toBe(false);
    expect((query as any).subQueryFilters).toEqual([{ dimension: 'products.total_sales', filter: tenantFilter }]);

    // Tesseract doesn't plan a sub-query dimension over a measure of another one
    if (!useNativeSqlPlanner) {
      const { sql } = await compilerApi.getSql(query);
      expect(subQuerySql(sql[0], 'products_total_sales_subquery')).toMatch(/tenant_id\s*=\s*\$1/);
      expect(sql[1]).toEqual(['A']);
    }
  });

  test('a rollup storing the dimension over all rows serves only the unfiltered query', async () => {
    const withRollup = model.replace(`    measures:
      - name: sales_of_products`, `    pre_aggregations:
      - name: by_sales
        dimensions:
          - name
          - total_sales
    measures:
      - name: sales_of_products`);
    expect(withRollup).not.toEqual(model);
    await compilerApi.dispose();
    compilerApi = new CompilerApi({
      localPath: () => '/mock/path',
      dataSchemaFiles: () => Promise.resolve([{ fileName: 'model.yml', content: withRollup }]),
    }, dbType, {
      logger: () => {}, // eslint-disable-line @typescript-eslint/no-empty-function
      contextToGroups: async ({ securityContext }: any) => securityContext.groups,
    });
    const members = { dimensions: ['products.name', 'products.total_sales'] };

    const admin = await applyRls(members, ['admin']);
    expect((await compilerApi.getSql(admin.query)).sql[0]).toContain('products_by_sales');

    const tenant = await applyRls(members);
    const { sql } = await compilerApi.getSql(tenant.query);
    expect(sql[0]).not.toContain('products_by_sales');
    expect(subQuerySql(sql[0], 'products_total_sales_subquery')).toMatch(/tenant_id\s*=\s*\$1/);
  });

  test('masks a sub-query dimension over a masked nested sub-query', async () => {
    const { query, denied } = await applyRls({ dimensions: ['categories.name', 'categories.total_sales'] }, ['masked_user']);
    expect(denied).toBe(false);
    expect((query.maskedMembers || []).map(m => m.member).sort())
      .toEqual(['categories.total_sales', 'products.total_sales']);

    if (!useNativeSqlPlanner) {
      const { sql } = await compilerApi.getSql(query);
      expect(sql[0]).toMatch(/NULL "categories__total_sales"/);
    }
  });

  test('a rollup storing a dimension over a filtered nested sub-query is not used', async () => {
    const withRollup = model.replace(`      - name: total_sales
        sql: "{products.sales_of_products}"
        type: number
        sub_query: true
`, `      - name: total_sales
        sql: "{products.sales_of_products}"
        type: number
        sub_query: true
    pre_aggregations:
      - name: by_sales
        dimensions:
          - name
          - total_sales
`);
    expect(withRollup).not.toEqual(model);
    await compilerApi.dispose();
    compilerApi = new CompilerApi({
      localPath: () => '/mock/path',
      dataSchemaFiles: () => Promise.resolve([{ fileName: 'model.yml', content: withRollup }]),
    }, dbType, {
      logger: () => {}, // eslint-disable-line @typescript-eslint/no-empty-function
      contextToGroups: async ({ securityContext }: any) => securityContext.groups,
    });
    const members = { dimensions: ['categories.name', 'categories.total_sales'] };

    // Tesseract doesn't plan a sub-query dimension over a measure of another one
    if (!useNativeSqlPlanner) {
      const admin = await applyRls(members, ['admin']);
      expect((await compilerApi.getSql(admin.query)).sql[0]).toContain('categories_by_sales');

      const tenant = await applyRls(members);
      const { sql } = await compilerApi.getSql(tenant.query);
      expect(sql[0]).not.toContain('categories_by_sales');
      expect(subQuerySql(sql[0], 'products_total_sales_subquery')).toMatch(/tenant_id\s*=\s*\$1/);
    }
  });

  test('denies a nested sub-query over a cube no policy grants', async () => {
    const { denied } = await applyRls({ dimensions: ['categories.name', 'categories.total_sales'] }, ['nobody']);
    expect(denied).toBe(true);
  });

  test('a masked read of a sub-query dimension leaves it joined for the next user', async () => {
    const members = { dimensions: ['products.name', 'products.total_sales'] };
    const masked = await applyRls(members, ['masked_user']);
    await compilerApi.getSql(masked.query);

    const admin = await applyRls(members, ['admin']);
    const { sql } = await compilerApi.getSql(admin.query);
    expect(sql[0]).toContain('products_total_sales_subquery');
  });

  test('joins a masked sub-query dimension that a mask filter reads', async () => {
    const { query, denied } = await applyRls({ dimensions: ['mask_guarded_products.name'] }, ['masked_user']);
    expect(denied).toBe(false);
    expect(query.maskedMembers).toEqual(expect.arrayContaining([
      { member: 'mask_guarded_products.name', filter: { member: 'mask_guarded_products.total_sales', operator: 'gt', values: ['100'] } },
      { member: 'mask_guarded_products.total_sales', filter: undefined },
    ]));

    const { sql } = await compilerApi.getSql(query);
    expect(sql[0]).toMatch(/CASE\s+WHEN/);
    expect(sql[0]).toContain(') AS "mask_guarded_products_total_sales_subquery"');
  });

  test('rejects a policy filter that reads the sub-query dimension it restricts', async () => {
    const { query, denied } = await applyRls({ dimensions: ['self_guarded_products.name'] });
    expect(denied).toBe(false);

    await expect(compilerApi.getSql(query)).rejects.toThrow(/self_guarded_products\.total_sales/);
  });

  test('rejects a restricted sub-query dimension a policy filter reads through a join alias', async () => {
    const aliased = { dimensions: ['shipments.id', 'shipments.guarded_item.name'] };

    // The legacy planner rejects every join alias on its own
    if (!useNativeSqlPlanner) {
      await expect(applyRls(aliased)).rejects.toThrow();
      return;
    }

    await expect(applyRls(aliased)).rejects.toThrow(
      "'shipments.guarded_item.total_sales' reads a sub-query dimension through a join alias, which access policies of the cubes it reads don't support yet"
    );
  });
});

describe('CompilerApi access policies of a model without sub-query dimensions', () => {
  class CountingCompilerApi extends CompilerApi {
    public subQueryLookups = 0;

    protected async subQueryAccessesOfMember(member: string, requestId: string | undefined, cubeEvaluator: any) {
      this.subQueryLookups++;
      return super.subQueryAccessesOfMember(member, requestId, cubeEvaluator);
    }
  }

  const createCompilerApi = (content: string) => new CountingCompilerApi(
    { localPath: () => '/mock/path', dataSchemaFiles: () => Promise.resolve([{ fileName: 'model.yml', content }]) },
    async () => 'postgres',
    {
      logger: () => {}, // eslint-disable-line @typescript-eslint/no-empty-function
      contextToGroups: async ({ securityContext }: any) => securityContext.groups,
    }
  );

  const applyRls = async (compilerApi: CompilerApi) => {
    const query: any = { timezone: 'UTC', measures: ['orders.count'], dimensions: [], filters: [] };
    return compilerApi.applyRowLevelSecurity(
      query,
      query,
      { securityContext: { groups: ['tenant_user'], tenant_id: 'A' }, requestId: 'test' } as any
    );
  };

  test('applies the row-level filter without looking up sub-query dimensions', async () => {
    const compilerApi = createCompilerApi(`
cubes:
  - name: orders
    sql_table: orders
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: tenant_id
        sql: tenant_id
        type: string
    measures:
      - name: count
        type: count
    access_policy:
      - group: tenant_user
        row_level:
          filters:
            - member: tenant_id
              operator: equals
              values: ["{ securityContext.tenant_id }"]
`);

    try {
      const { query, denied } = await applyRls(compilerApi);
      expect(denied).toBe(false);
      expect(query.filters).toEqual([{ member: 'orders.tenant_id', operator: 'equals', values: ['A'] }]);
      expect((query as any).subQueryFilters).toBeUndefined();
      expect(compilerApi.subQueryLookups).toBe(0);
    } finally {
      compilerApi.dispose();
    }
  });

  test('looks them up once the model has one', async () => {
    const compilerApi = createCompilerApi(model);

    try {
      await applyRls(compilerApi);
      expect(compilerApi.subQueryLookups).toBe(1);
    } finally {
      compilerApi.dispose();
    }
  });
});
