import { SchemaFileRepository } from '@cubejs-backend/shared';
import { CompilerApi } from '../../src/core/CompilerApi';
import { DbTypeInternalFn } from '../../src/core/types';

/**
 * Registers the hooks that build a `CompilerApi` over `model` for each test of
 * the calling `describe`, and returns functions that apply RLS and render SQL.
 */
const setupRls = (model: string) => {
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

  afterEach(() => compilerApi.dispose());

  return {
    applyRls: async (query: any) => {
      const normalized = { timezone: 'UTC', filters: [], ...query };
      return compilerApi.applyRowLevelSecurity(normalized, normalized, context);
    },
    getSql: (query: any) => compilerApi.getSql(query),
  };
};

const model = `
cubes:
  - name: orders
    sql_table: orders
    joins:
      - name: users
        alias: customer
        sql: "{CUBE}.customer_id = {users}.id"
        relationship: many_to_one
      - name: users
        alias: manager
        sql: "{CUBE}.manager_id = {users}.id"
        relationship: many_to_one
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
    measures:
      - name: count
        type: count

  - name: users
    sql_table: users
    joins:
      - name: departments
        sql: "{CUBE}.department_id = {departments}.id"
        relationship: many_to_one
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: city
        sql: city
        type: string
      - name: email
        sql: email
        type: string
        mask: "'***'"
      - name: secret
        sql: secret
        type: string
      - name: department_head_city
        sql: "{departments.head_city}"
        type: string
      - name: department_region_code
        sql: "{departments.region_code}"
        type: string
    measures:
      - name: count
        type: count
    access_policy:
      - group: "*"
        member_level:
          includes:
            - id
            - city
            - count
            - department_head_city
            - department_region_code
        member_masking:
          includes:
            - email
        row_level:
          filters:
            - member: "{CUBE}.city"
              operator: equals
              values: ["Berlin"]

  - name: departments
    sql_table: departments
    joins:
      - name: users
        alias: head
        sql: "{CUBE}.head_id = {users}.id"
        relationship: many_to_one
      - name: regions
        sql: "{CUBE}.region_id = {regions}.id"
        relationship: many_to_one
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: name
        sql: name
        type: string
      - name: head_city
        sql: "{head.city}"
        type: string
      - name: region_code
        sql: "{regions.code}"
        type: string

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
      - name: code
        sql: code
        type: string
        mask: "'XX'"
    access_policy:
      - group: "*"
        member_level:
          includes:
            - id
            - name
        member_masking:
          includes:
            - code
        row_level:
          filters:
            - member: "{CUBE}.name"
              operator: equals
              values: ["EU"]

views:
  - name: orders_view
    cubes:
      - join_path: orders
        includes:
          - count
      - join_path: orders.customer
        prefix: true
        includes:
          - city
          - secret
`;

describe('CompilerApi row level security through join aliases', () => {
  const { applyRls, getSql } = setupRls(model);

  test('constrains each instance of the cube by its own row filter', async () => {
    const { query, denied } = await applyRls({
      measures: ['orders.count'],
      dimensions: ['orders.customer.city', 'orders.manager.city'],
    });
    expect(denied).toBe(false);
    const rendered = JSON.stringify(query.filters);
    expect(rendered).toContain('"member":"orders.customer.city","operator":"equals","values":["Berlin"]');
    expect(rendered).toContain('"member":"orders.manager.city","operator":"equals","values":["Berlin"]');
    expect(rendered).not.toContain('"users.city"');
  });

  test('masks a member of an instance under its path', async () => {
    const { query, denied } = await applyRls({
      dimensions: ['orders.customer.email'],
    });
    expect(denied).toBe(false);
    expect((query as any).maskedMembers).toEqual([{ member: 'orders.customer.email', filter: undefined }]);
  });

  test('denies a member the policy hides, through an alias too', async () => {
    const { denied } = await applyRls({
      dimensions: ['orders.customer.secret'],
    });
    expect(denied).toBe(true);
  });

  test('applies nothing to an instance the query only passes through', async () => {
    const { query, denied } = await applyRls({
      measures: ['orders.count'],
      dimensions: ['orders.manager.departments.name'],
    });
    expect(denied).toBe(false);
    expect(query.filters).toEqual([]);
  });

  test('renders the instance constraints into the query SQL', async () => {
    const { query } = await applyRls({
      measures: ['orders.count'],
      dimensions: ['orders.customer.city', 'orders.manager.email'],
    });
    const { sql } = await getSql(query as any);
    const [text, params] = sql;
    expect(text).toContain('"orders__customer".city = $');
    expect(text).toContain('"orders__manager".city = $');
    expect(text).toContain("'***'");
    expect(params).toEqual(['Berlin', 'Berlin']);
  });

  test('constrains the instance a view member reaches through an alias', async () => {
    const { query, denied } = await applyRls({
      measures: ['orders_view.count'],
      dimensions: ['orders_view.customer_city'],
    });
    expect(denied).toBe(false);
    const rendered = JSON.stringify(query.filters);
    expect(rendered).toContain('"member":"orders.customer.city","operator":"equals","values":["Berlin"]');
    expect(rendered).not.toContain('"users.city"');

    const { sql, dataSource } = await getSql(query as any);
    expect(dataSource).toBe('default');
    expect(sql[0]).toContain('"orders__customer".city = $');
  });

  test('exposes a hidden member through a view of an alias and retains the instance row filter', async () => {
    const { query, denied } = await applyRls({
      measures: ['orders_view.count'],
      dimensions: ['orders_view.customer_secret'],
    });
    expect(denied).toBe(false);
    expect(JSON.stringify(query.filters)).toContain('"member":"orders.customer.city","operator":"equals","values":["Berlin"]');
    const { sql } = await getSql(query as any);
    expect(sql[0]).toContain('"orders__customer".city = $');
    expect(sql[0]).toContain('"orders__customer".secret');
    expect(sql[1]).toEqual(['Berlin']);
  });

  test.each(['orders.customer.secret', 'orders.manager.secret'])(
    'does not grant direct access to %s through a view of the customer alias', async (member) => {
      const { denied } = await applyRls({
        measures: ['orders_view.count'],
        dimensions: ['orders_view.customer_secret', member],
      });
      expect(denied).toBe(true);
    }
  );

  test('constrains an instance reached through an alias inside another instance', async () => {
    const { query } = await applyRls({
      measures: ['orders.count'],
      dimensions: ['orders.manager.departments.head_city'],
    });
    const rendered = JSON.stringify(query.filters);
    expect(rendered).toContain('"member":"orders.manager.departments.head.city","operator":"equals","values":["Berlin"]');
    expect(rendered).not.toContain('"users.city"');

    const { sql } = await getSql(query as any);
    expect(sql[0]).toContain('"orders__manager__departments__head".city = $');
  });

  test('constrains an instance an alias reaches below a direct join of an instance', async () => {
    const { query } = await applyRls({
      measures: ['orders.count'],
      dimensions: ['orders.customer.department_head_city'],
    });
    const rendered = JSON.stringify(query.filters);
    expect(rendered).toContain('"member":"orders.customer.departments.head.city","operator":"equals","values":["Berlin"]');
    expect(rendered).toContain('"member":"orders.customer.city","operator":"equals","values":["Berlin"]');

    const { sql } = await getSql(query as any);
    expect(sql[0]).toContain('"orders__customer__departments__head".city = $');
  });

  test('constrains a cube two plain joins below an alias by its own instance', async () => {
    const { query, denied } = await applyRls({
      measures: ['orders.count'],
      dimensions: ['orders.customer.department_region_code'],
    });
    expect(denied).toBe(false);
    const rendered = JSON.stringify(query.filters);
    expect(rendered).toContain('"member":"orders.customer.departments.regions.name","operator":"equals","values":["EU"]');
    expect(rendered).not.toContain('"regions.name"');
    expect((query as any).maskedMembers).toEqual(expect.arrayContaining([
      expect.objectContaining({ member: 'orders.customer.departments.regions.code' }),
    ]));

    const { sql } = await getSql(query as any);
    expect(sql[0]).toContain('"orders__customer__departments__regions".name = $');
    expect(sql[0]).toContain("'XX'");
  });
});

const plainJoinsBelowAliasModel = `
cubes:
  - name: orders
    sql_table: orders
    joins:
      - name: users
        alias: customer
        sql: "{CUBE}.customer_id = {users}.id"
        relationship: many_to_one
      - name: users
        alias: manager
        sql: "{CUBE}.manager_id = {users}.id"
        relationship: many_to_one
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: customer_department_code
        sql: "{customer.departments.code}"
        type: string
    measures:
      - name: count
        type: count

  - name: users
    sql_table: users
    joins:
      - name: departments
        sql: "{CUBE}.department_id = {departments}.id"
        relationship: many_to_one
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: region_code
        sql: "{departments.regions.code}"
        type: string

  - name: departments
    sql_table: departments
    joins:
      - name: regions
        sql: "{CUBE}.region_id = {regions}.id"
        relationship: many_to_one
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: name
        sql: name
        type: string
      - name: code
        sql: code
        type: string
        mask: "'XX'"
    access_policy:
      - group: "*"
        member_level:
          includes:
            - id
            - name
        member_masking:
          includes:
            - code
        row_level:
          filters:
            - member: "{CUBE}.name"
              operator: equals
              values: ["Sales"]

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
      - name: code
        sql: code
        type: string
        mask: "'YY'"
    access_policy:
      - group: "*"
        member_level:
          includes:
            - id
            - name
        member_masking:
          includes:
            - code
        row_level:
          filters:
            - member: "{CUBE}.name"
              operator: equals
              values: ["EU"]

views:
  - name: staff_view
    cubes:
      - join_path: orders
        includes:
          - count
      - join_path: orders.manager.departments
        prefix: true
        includes:
          - name
          - code
`;

describe('CompilerApi member level access to the join keys of a join alias', () => {
  // The alias joins name the key as a member, and the policy of users doesn't grant it
  const memberKeyModel = model
    .replace('"{CUBE}.customer_id = {users}.id"', '"{CUBE}.customer_id = {users.id}"')
    .replace('"{CUBE}.manager_id = {users}.id"', '"{CUBE}.manager_id = {users.id}"')
    .replace('          includes:\n            - id\n            - city', '          includes:\n            - city');

  const { applyRls } = setupRls(memberKeyModel);

  const instanceRowFilter = '"member":"orders.customer.city","operator":"equals","values":["Berlin"]';

  test('the model names the join key as a member the policy does not grant', () => {
    expect(memberKeyModel).toContain('{CUBE}.customer_id = {users.id}');
    expect(memberKeyModel).toContain('{CUBE}.manager_id = {users.id}');
    expect(memberKeyModel).not.toContain('includes:\n            - id\n            - city');
  });

  test('exposes a view of the alias and constrains only the instance it joins', async () => {
    const { query, denied } = await applyRls({
      measures: ['orders_view.count'],
      dimensions: ['orders_view.customer_secret'],
    });
    expect(denied).toBe(false);
    const rendered = JSON.stringify(query.filters);
    expect(rendered).toContain(instanceRowFilter);
    expect(rendered).not.toContain('"users.');
  });

  test('still denies a hidden member of the instance read directly next to the view', async () => {
    const { denied } = await applyRls({
      measures: ['orders_view.count'],
      dimensions: ['orders_view.customer_city', 'orders.customer.secret'],
    });
    expect(denied).toBe(true);
  });
});

describe('CompilerApi row level security through plain joins below a join alias', () => {
  const { applyRls, getSql } = setupRls(plainJoinsBelowAliasModel);

  test.each([
    ['a view join path', ['staff_view.departments_code'], 'orders.manager.departments', '"orders__manager__departments"'],
    ['member SQL of the declaring cube', ['orders.customer_department_code'], 'orders.customer.departments', '"orders__customer__departments"'],
    ['member SQL read inside an instance', ['orders.customer.region_code'], 'orders.customer.departments.regions', '"orders__customer__departments__regions"'],
  ])('constrains the instance %s reaches', async (_, dimensions, instance, tableAlias) => {
    const { query, denied } = await applyRls({ measures: ['orders.count'], dimensions });
    expect(denied).toBe(false);
    const rendered = JSON.stringify(query.filters);
    expect(rendered).toContain(`"member":"${instance}.name"`);
    expect(rendered).not.toMatch(/"member":"(departments|regions)\.name"/);
    expect((query as any).maskedMembers).toEqual(expect.arrayContaining([
      expect.objectContaining({ member: `${instance}.code` }),
    ]));

    const { sql } = await getSql(query as any);
    expect(sql[0]).toContain(`${tableAlias}.name = $`);
  });
});

const joinKeysNextToAliasModel = `
cubes:
  - name: line_items
    sql_table: line_items
    joins:
      - name: orders
        sql: "{CUBE}.order_id = {orders}.id"
        relationship: many_to_one
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true

  - name: orders
    sql_table: orders
    joins:
      - name: customers
        sql: "{CUBE.customer_id} = {customers.id}"
        relationship: many_to_one
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: number
        sql: number
        type: number
      - name: customer_id
        sql: customer_id
        type: number
      - name: customer_region_city
        sql: "{customers.region.city}"
        type: string

  - name: customers
    sql_table: customers
    joins:
      - name: regions
        alias: region
        sql: "{CUBE.region_id} = {regions.id}"
        relationship: many_to_one
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: name
        sql: name
        type: string
      - name: region_id
        sql: region_id
        type: number
    access_policy:
      - group: "*"
        member_level:
          includes:
            - name

  - name: regions
    sql_table: regions
    joins:
      - name: countries
        sql: "{CUBE}.country_id = {countries}.id"
        relationship: many_to_one
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: city
        sql: "{CUBE}.city"
        type: string
      - name: country_name
        sql: "{countries.name}"
        type: string
    segments:
      - name: big
        sql: "{CUBE}.population > 100"
    access_policy:
      - group: "*"
        member_level:
          includes:
            - city
            - country_name
            - big

  - name: countries
    sql_table: countries
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: name
        sql: name
        type: string

views:
  - name: customers_view
    cubes:
      - join_path: customers
        includes:
          - name
      - join_path: customers.region
        prefix: true
        includes:
          - city
`;

describe('CompilerApi member level access to the join keys next to a join alias', () => {
  const { applyRls, getSql } = setupRls(joinKeysNextToAliasModel);

  test('checks a join key the policy hides', async () => {
    const { denied } = await applyRls({ dimensions: ['orders.number', 'customers.name'] });
    expect(denied).toBe(true);
  });

  test.each([
    ['a member of the declaring cube', { dimensions: ['orders.number', 'customers.name', 'customers.region.city'] }],
    ['a path through the joined cube', { dimensions: ['orders.number', 'customers.name', 'orders.customers.region.city'] }],
    ['a path through a cube joined below the first one', { dimensions: ['line_items.customers.region.city'] }],
    ['a segment', { dimensions: ['orders.number', 'customers.name'], segments: ['customers.region.big'] }],
    ['member SQL', { dimensions: ['orders.number', 'orders.customer_region_city'] }],
    ['member SQL of the cube the alias joins', { dimensions: ['orders.number', 'customers.name', 'customers.region.country_name'] }],
    ['a view', { dimensions: ['orders.number', 'customers.name', 'customers_view.region_city'] }],
  ])('still checks it when the query reads through an alias, in %s', async (_, query) => {
    const { denied } = await applyRls(query);
    expect(denied).toBe(true);
  });

  test('does not check the join keys of the aliased join', async () => {
    const { query, denied } = await applyRls({ dimensions: ['customers.name', 'customers.region.city'] });
    expect(denied).toBe(false);

    const { sql } = await getSql(query as any);
    expect(sql[0]).toContain('"customers__region"');
  });
});
