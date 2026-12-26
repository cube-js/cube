import { SchemaFileRepository } from '@cubejs-backend/shared';
import { CompilerApi } from '../../src/core/CompilerApi';
import { DbTypeInternalFn } from '../../src/core/types';

const model = `
cubes:
  - name: orders
    sql_table: orders
    joins:
      - name: customers
        sql: "{CUBE}.customer_id = {customers.id}"
        relationship: many_to_one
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
    access_policy:
      - group: "*"
        member_level:
          includes:
            - id
            - count

  - name: customers
    sql_table: customers
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: name
        sql: name
        type: string
      - name: email
        sql: email
        type: string
      - name: city
        sql: city
        type: string
    access_policy:
      - group: "*"
        member_level:
          includes:
            - name
        row_level:
          filters:
            - member: "{CUBE}.city"
              operator: equals
              values: ["Berlin"]

  - name: accounts
    sql_table: accounts
    joins:
      - name: customers
        sql: "{CUBE}.customer_id = {customers.id}"
        relationship: many_to_one
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
    measures:
      - name: count
        type: count

views:
  - name: orders_view
    cubes:
      - join_path: orders
        includes:
          - count
          - status
      - join_path: orders.customers
        prefix: true
        includes:
          - name
          - email
`;

describe('CompilerApi member level access through views', () => {
  const repository: SchemaFileRepository = {
    localPath: () => '/mock/path',
    dataSchemaFiles: () => Promise.resolve([{ fileName: 'model.yml', content: model }]),
  };
  const dbType: DbTypeInternalFn = async () => 'postgres';
  const context: any = { securityContext: {}, requestId: 'test' };
  const customersRowFilter = '"member":"customers.city","operator":"equals","values":["Berlin"]';

  let compilerApi: CompilerApi;

  const createCompilerApi = (sqlCache = false) => new CompilerApi(repository, dbType, {
    logger: () => {}, // eslint-disable-line @typescript-eslint/no-empty-function
    contextToGroups: async () => [],
    sqlCache,
  });

  beforeEach(() => {
    compilerApi = createCompilerApi();
  });

  afterEach(() => compilerApi.dispose());

  const applyRls = async (query: any) => {
    const normalized = { timezone: 'UTC', filters: [], ...query };
    return compilerApi.applyRowLevelSecurity(normalized, normalized, context);
  };

  test('exposes hidden members and join keys of a cube read only through a view', async () => {
    const { query, denied } = await applyRls({
      measures: ['orders_view.count'],
      dimensions: ['orders_view.status', 'orders_view.customers_email'],
    });
    expect(denied).toBe(false);
    expect(JSON.stringify(query.filters)).toContain(customersRowFilter);
  });

  test('denies a hidden member read directly', async () => {
    const { denied } = await applyRls({ dimensions: ['customers.email'] });
    expect(denied).toBe(true);
  });

  test('denies a hidden member read directly next to a view over its cube', async () => {
    const { denied } = await applyRls({
      measures: ['orders_view.count'],
      dimensions: ['customers.email'],
    });
    expect(denied).toBe(true);
  });

  test('denies a hidden member read directly in a filter next to a view over its cube', async () => {
    const { denied } = await applyRls({
      measures: ['orders_view.count'],
      filters: [{ member: 'customers.email', operator: 'equals', values: ['a@example.com'] }],
    });
    expect(denied).toBe(true);
  });

  test('denies a hidden member read both directly and through a view', async () => {
    const { denied } = await applyRls({
      dimensions: ['customers.email', 'orders_view.customers_email'],
    });
    expect(denied).toBe(true);
  });

  test('denies a hidden member of the other cube of a view', async () => {
    const { denied } = await applyRls({
      dimensions: ['orders.status', 'orders_view.customers_name'],
    });
    expect(denied).toBe(true);
  });

  test('allows a granted member read directly next to a hidden one read through a view', async () => {
    const { denied } = await applyRls({
      measures: ['orders.count'],
      dimensions: ['orders_view.status'],
    });
    expect(denied).toBe(false);
  });

  test('requires a grant on the join key of a cube read directly', async () => {
    const direct = await applyRls({
      measures: ['accounts.count'],
      dimensions: ['customers.name'],
    });
    expect(direct.denied).toBe(true);

    const mixed = await applyRls({
      dimensions: ['customers.name', 'orders_view.status'],
    });
    expect(mixed.denied).toBe(true);
  });

  test('exposes the join key of a cube read through a view next to another cube read directly', async () => {
    const { query, denied } = await applyRls({
      measures: ['orders.count'],
      dimensions: ['orders_view.customers_email'],
    });
    expect(denied).toBe(false);
    expect(JSON.stringify(query.filters)).toContain(customersRowFilter);
  });

  test('a cached view-only query does not expose members to a later mixed query', async () => {
    compilerApi.dispose();
    compilerApi = createCompilerApi(true);

    const viewOnly = await applyRls({ dimensions: ['orders_view.customers_email'] });
    expect(viewOnly.denied).toBe(false);

    const mixed = await applyRls({ dimensions: ['customers.email', 'orders_view.customers_email'] });
    expect(mixed.denied).toBe(true);

    const viewOnlyAgain = await applyRls({ dimensions: ['orders_view.customers_email'] });
    expect(viewOnlyAgain.denied).toBe(false);
  });
});

const cubesWithoutMembersModel = `
cubes:
  - name: vessels
    sql_table: vessels
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
        public: true
      - name: name
        sql: name
        type: string
    measures:
      - name: count
        type: count

  - name: docs
    sql_table: docs
    joins:
      - name: vessels
        relationship: many_to_one
        sql: "{CUBE}.vessel_id = {vessels.id}"
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: vessel_id
        sql: vessel_id
        type: number
    measures:
      - name: n_docs
        type: count
    access_policy:
      - group: admin
        row_level:
          allow_all: true
      - group: restricted
        row_level:
          filters:
            - member: vessel_id
              operator: equals
              values: ["1"]
      - group: no_members
        member_level:
          includes: []
      - group: second_vessel
        row_level:
          filters:
            - member: vessel_id
              operator: equals
              values: ["2"]

  - name: crews
    sql_table: crews
    joins:
      - name: docs
        relationship: one_to_many
        sql: "{CUBE}.doc_ref = {docs}.crew_ref"
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: name
        sql: name
        type: string
      - name: vessel_count
        sql: "{vessels.count}"
        type: number
        sub_query: true
    measures:
      - name: count
        type: count

  - name: fleets
    sql_table: fleets
    joins:
      - name: vessels
        relationship: many_to_one
        sql: "{CUBE}.vessel_id = {vessels.id}"
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
    measures:
      - name: count
        type: count

views:
  - name: docs_view
    cubes:
      - join_path: docs
        includes:
          - vessel_id
      - join_path: docs.vessels
        includes:
          - name

  - name: docs_only
    cubes:
      - join_path: docs
        includes:
          - vessel_id

  - name: crews_and_docs
    cubes:
      - join_path: crews
        prefix: true
        includes:
          - name
      - join_path: docs.vessels
        prefix: true
        includes:
          - name
`;

const docsFilter = (value: string) => `"member":"docs.vessel_id","operator":"equals","values":["${value}"]`;

describe('CompilerApi row level access to cubes read without naming their members', () => {
  let compilerApi: CompilerApi;

  const repository: SchemaFileRepository = {
    localPath: () => '/mock/path',
    dataSchemaFiles: () => Promise.resolve([{ fileName: 'model.yml', content: cubesWithoutMembersModel }]),
  };
  const dbType: DbTypeInternalFn = async () => 'postgres';

  beforeEach(() => {
    compilerApi = new CompilerApi(repository, dbType, {
      logger: () => {}, // eslint-disable-line @typescript-eslint/no-empty-function
      contextToGroups: async ({ securityContext }: any) => securityContext.groups || [],
    });
  });

  afterEach(() => compilerApi.dispose());

  const applyRls = async (query: any, groups: string[] = ['restricted']) => {
    const normalized = { timezone: 'UTC', filters: [], ...query };
    const context: any = { securityContext: { groups }, requestId: 'test' };
    return compilerApi.applyRowLevelSecurity(normalized, normalized, context);
  };

  // What the SQL API sends for an expression that names no member, like COUNT(*)
  const expression = (cubeName: string, sql: (...cubes: any[]) => string) => ({
    cubeName,
    name: 'expr',
    expressionName: 'expr',
    expression: sql,
    // Marks a member expression of the SQL API: the legacy planner builds one that names no member
    definition: JSON.stringify({ cubeName, alias: 'expr', expr: { type: 'SqlFunction', cubeParams: [], sql: '' } }),
  });

  const queries: [string, any][] = [
    ['a measure expression without members', {
      measures: [expression('docs', () => 'COUNT(*)')],
    }],
    ['a dimension expression without members', {
      dimensions: [expression('docs', () => '1')],
    }],
    ['a segment expression without members', {
      measures: [expression('docs', () => 'COUNT(*)')],
      segments: [expression('docs', () => '1 = 1')],
    }],
    ['an expression without members next to a joined cube', {
      measures: [expression('docs', () => 'COUNT(*)')],
      dimensions: ['vessels.name'],
      joinHints: [['docs', 'vessels']],
    }],
    ['an expression that reads only the joined cube', {
      measures: [expression('vessels', (vessels: any) => `COUNT(${vessels.id})`)],
      joinHints: [['docs', 'vessels']],
    }],
    ['members of the joined cube only', {
      dimensions: ['vessels.name'],
      joinHints: [['docs', 'vessels']],
    }],
    ['a join whose condition names no member of the cube', {
      dimensions: ['crews.name'],
      joinHints: [['crews', 'docs']],
    }],
    ['an expression without members on a view', {
      measures: [expression('docs_view', () => 'COUNT(*)')],
    }],
    ['an expression without members on a view of a single cube', {
      measures: [expression('docs_only', () => 'COUNT(*)')],
    }],
  ];

  queries.forEach(([kind, query]) => {
    test(`applies the row filter of the cube to ${kind}`, async () => {
      const { query: result, denied } = await applyRls(query);
      expect(denied).toBe(false);
      expect(JSON.stringify(result.filters)).toContain(docsFilter('1'));
    });

    test(`denies ${kind} when no policy of the cube matches`, async () => {
      const { denied } = await applyRls(query, []);
      expect(denied).toBe(true);
    });

    test(`adds no row filter to ${kind} under an allow-all policy`, async () => {
      const { query: result, denied } = await applyRls(query, ['admin', 'restricted']);
      expect(denied).toBe(false);
      expect(result.filters).toEqual([]);
    });
  });

  test('leaves a view member alone when the cube under policy is on a join path it does not read', async () => {
    const { query, denied } = await applyRls({ dimensions: ['crews_and_docs.crews_name'] }, []);
    expect(denied).toBe(false);
    expect(query.filters).toEqual([]);
  });

  test('reads an expression without members from the cubes the other view members read', async () => {
    const { query, denied } = await applyRls({
      measures: [expression('crews_and_docs', () => 'COUNT(*)')],
      dimensions: ['crews_and_docs.crews_name'],
    }, []);
    expect(denied).toBe(false);
    expect(query.filters).toEqual([]);
  });

  test('ignores a policy that grants no member when the query names none', async () => {
    const count = { measures: [expression('docs', () => 'COUNT(*)')] };
    expect((await applyRls(count, ['no_members'])).denied).toBe(true);

    const { query, denied } = await applyRls(count, ['no_members', 'restricted']);
    expect(denied).toBe(false);
    expect(query.filters).toEqual([{ member: 'docs.vessel_id', operator: 'equals', values: ['1'] }]);
  });

  test('applies the row filter inside a sub-query that joins through the cube', async () => {
    const subQuery = { dimensions: ['crews.vessel_count'] };
    expect((await applyRls(subQuery, [])).denied).toBe(true);

    const { query, denied } = await applyRls(subQuery);
    expect(denied).toBe(false);
    expect(query.filters).toEqual([]);
    expect((query as any).subQueryFilters).toEqual([{
      dimension: 'crews.vessel_count',
      filter: { member: 'docs.vessel_id', operator: 'equals', values: ['1'] },
    }]);
  });

  test('applies the row filter to a cube one fact of a multi-fact query joins through', async () => {
    const multiFact = { measures: ['crews.count', 'fleets.count'], dimensions: ['vessels.name'] };
    expect((await applyRls(multiFact, [])).denied).toBe(true);

    const { query, denied } = await applyRls(multiFact);
    expect(denied).toBe(false);
    expect(JSON.stringify(query.filters)).toContain(docsFilter('1'));
  });

  [true, false].forEach((useNativeSqlPlanner) => {
    const rendered: [string, any, string][] = [
      ['an expression without members', { measures: [expression('docs', () => 'COUNT(*)')] }, '"docs".vessel_id = $1'],
      ['an expression without members next to a joined cube', {
        measures: [expression('docs', () => 'COUNT(*)')],
        dimensions: ['vessels.name'],
        joinHints: [['docs', 'vessels']],
      }, '"docs".vessel_id = $1'],
      ['an expression without members on a view of a single cube', {
        measures: [expression('docs_only', () => 'COUNT(*)')],
      }, '"docs".vessel_id = $1'],
      ['a sub-query that joins through the cube', { dimensions: ['crews.vessel_count'] }, 'docs".vessel_id = $1'],
    ];

    rendered.forEach(([kind, query, filter]) => {
      test(`renders the row filter for ${kind} (useNativeSqlPlanner: ${useNativeSqlPlanner})`, async () => {
        const { query: result } = await applyRls({ ...query, useNativeSqlPlanner });
        const { sql } = await compilerApi.getSql(result);
        expect(sql[0]).toContain(filter);
        expect(sql[1]).toEqual(['1']);
      });
    });
  });

  test('renders the row filter of a cube only a join hint brings in', async () => {
    const { query } = await applyRls({ dimensions: ['vessels.name'], joinHints: [['docs', 'vessels']] });
    const { sql } = await compilerApi.getSql(query);
    expect(sql[0]).toContain('"docs".vessel_id = $1');
    expect(sql[1]).toEqual(['1']);
  });

  test('combines the row filters of every matching policy with OR', async () => {
    const { query, denied } = await applyRls(
      { measures: [expression('docs', () => 'COUNT(*)')] },
      ['restricted', 'second_vessel']
    );
    expect(denied).toBe(false);
    const filters = JSON.stringify(query.filters);
    expect(filters).toContain('"or"');
    expect(filters).toContain(docsFilter('1'));
    expect(filters).toContain(docsFilter('2'));
  });

  test('leaves the row filter as it was when the query names a member of the cube', async () => {
    const { query, denied } = await applyRls({
      measures: ['docs.n_docs', expression('docs', () => 'COUNT(*)')],
    });
    expect(denied).toBe(false);
    expect(query.filters).toEqual([{ member: 'docs.vessel_id', operator: 'equals', values: ['1'] }]);
  });
});
