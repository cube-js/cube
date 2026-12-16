import { SchemaFileRepository } from '@cubejs-backend/shared';
import { CompilerApi } from '../../src/core/CompilerApi';
import { DbTypeInternalFn } from '../../src/core/types';

const model = `
cubes:
  - name: employees
    sql_table: employees
    joins:
      - name: offices
        sql: "{CUBE}.office_id = {offices.id}"
        relationship: many_to_one
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: department
        sql: department
        type: string
      - name: salary
        sql: salary
        type: number
      - name: salary_band
        sql: "CASE WHEN {salary} > 100 THEN 'high' ELSE 'low' END"
        type: string
      - name: hired_at
        sql: hired_at
        type: time
    measures:
      - name: count
        type: count
      - name: total_salary
        sql: salary
        type: sum
    segments:
      - name: well_paid
        sql: "{CUBE}.salary > 100"
    access_policy:
      - group: "*"
        member_level:
          includes: []
        row_level:
          filters:
            - member: "{CUBE}.department"
              operator: equals
              values: ["Sales"]

  - name: offices
    sql_table: offices
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: city
        sql: city
        type: string
    access_policy:
      - group: "*"
        member_level:
          includes: []

views:
  - name: employees_public
    cubes:
      - join_path: employees
        includes:
          - department
          - salary_band
          - count
      - join_path: employees.offices
        includes:
          - city
`;

describe('CompilerApi member level access to the cubes of a view', () => {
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

  const applyRls = async (query: any) => {
    const normalized = { timezone: 'UTC', filters: [], ...query };
    return compilerApi.applyRowLevelSecurity(normalized, normalized, context);
  };

  test('denies a hidden cube member on its own', async () => {
    const { denied } = await applyRls({ dimensions: ['employees.salary'] });
    expect(denied).toBe(true);
  });

  test('grants the members a view exposes, with the row filter of the cube', async () => {
    const { query, denied } = await applyRls({
      measures: ['employees_public.count'],
      dimensions: ['employees_public.department', 'employees_public.city'],
    });
    expect(denied).toBe(false);
    expect(JSON.stringify(query.filters)).toContain('"member":"employees.department","operator":"equals","values":["Sales"]');
  });

  test('grants a view member that reads a hidden cube member', async () => {
    const { denied } = await applyRls({ dimensions: ['employees_public.salary_band'] });
    expect(denied).toBe(false);
  });

  test('denies a hidden cube member queried next to a view member', async () => {
    const { denied } = await applyRls({
      dimensions: ['employees_public.department', 'employees.salary'],
    });
    expect(denied).toBe(true);
  });

  test('denies a hidden cube member the view exposes when it is named on the cube', async () => {
    const { denied } = await applyRls({
      dimensions: ['employees_public.department', 'employees.department'],
    });
    expect(denied).toBe(true);
  });

  test('denies a hidden cube member in a filter next to a view member', async () => {
    const { denied } = await applyRls({
      dimensions: ['employees_public.department'],
      filters: [{ member: 'employees.salary', operator: 'gt', values: ['100'] }],
    });
    expect(denied).toBe(true);
  });

  const viewExpression = (expression: (...cubes: any[]) => string) => ({
    cubeName: 'employees_public',
    name: 'expr',
    expressionName: 'expr',
    expression,
  });

  const hiddenMemberExpressions: [string, any][] = [
    ['dimension', { dimensions: [viewExpression((employees: any) => `${employees.salary}`)] }],
    ['dimension next to a view member', {
      dimensions: [
        viewExpression((employees_public: any, employees: any) => `CONCAT(${employees_public.department}, ${employees.salary})`),
      ],
    }],
    ['measure', {
      measures: [viewExpression((employees: any) => `SUM(${employees.salary})`)],
      dimensions: ['employees_public.department'],
    }],
    ['measure over a hidden measure', {
      measures: [viewExpression((employees: any) => `${employees.total_salary}`)],
      dimensions: ['employees_public.department'],
    }],
    ['segment', {
      dimensions: ['employees_public.department'],
      segments: [viewExpression((employees: any) => `${employees.salary} > 100`)],
    }],
  ];

  hiddenMemberExpressions.forEach(([kind, query]) => {
    test(`denies a hidden cube member read by a ${kind} expression on the view`, async () => {
      const { denied } = await applyRls(query);
      expect(denied).toBe(true);
    });
  });

  test('grants a member expression on the view that reads view members, with the row filter of the cube', async () => {
    const { query, denied } = await applyRls({
      dimensions: [viewExpression((employees_public: any) => `UPPER(${employees_public.department})`)],
    });
    expect(denied).toBe(false);
    expect(JSON.stringify(query.filters)).toContain('"member":"employees.department","operator":"equals","values":["Sales"]');
  });

  test('denies a hidden cube member in a nested filter next to a view member', async () => {
    const { denied } = await applyRls({
      dimensions: ['employees_public.department'],
      filters: [{
        or: [
          { member: 'employees_public.department', operator: 'equals', values: ['Sales'] },
          { and: [{ member: 'employees.salary', operator: 'gt', values: ['100'] }] },
        ],
      }],
    });
    expect(denied).toBe(true);
  });

  test('denies a hidden cube measure in a filter next to a view member', async () => {
    const { denied } = await applyRls({
      dimensions: ['employees_public.department'],
      filters: [{ member: 'employees.total_salary', operator: 'gt', values: ['100'] }],
    });
    expect(denied).toBe(true);
  });

  test('denies a hidden cube time dimension used as a date range next to a view member', async () => {
    const { denied } = await applyRls({
      dimensions: ['employees_public.department'],
      timeDimensions: [{ dimension: 'employees.hired_at', dateRange: ['2024-01-01', '2024-12-31'] }],
    });
    expect(denied).toBe(true);
  });

  test('denies a hidden cube segment next to a view member', async () => {
    const { denied } = await applyRls({
      dimensions: ['employees_public.department'],
      segments: ['employees.well_paid'],
    });
    expect(denied).toBe(true);
  });

  test('denies a hidden cube member after the same view was queried on its own', async () => {
    const viewOnly = await applyRls({ dimensions: ['employees_public.department'] });
    expect(viewOnly.denied).toBe(false);

    const mixed = await applyRls({
      dimensions: ['employees_public.department'],
      filters: [{ member: 'employees.salary', operator: 'gt', values: ['100'] }],
    });
    expect(mixed.denied).toBe(true);
  });
});

const tenantModel = `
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
      - name: secret
        sql: secret
        type: string
      - name: amount
        sql: amount
        type: number
    measures:
      - name: count
        type: count
      - name: total_amount
        sql: amount
        type: sum
    access_policy:
      - group: "*"
        member_level:
          includes: "*"
          excludes:
            - secret
        row_level:
          filters:
            - member: tenant_id
              operator: equals
              values: ["{ securityContext.tenant }"]

  - name: customers
    sql_table: customers
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: tenant_id
        sql: tenant_id
        type: string
      - name: plan
        sql: plan
        type: string
      - name: ssn
        sql: ssn
        type: string
    measures:
      - name: count
        type: count
    access_policy:
      - group: "*"
        member_level:
          includes:
            - tenant_id
            - plan
            - count

views:
  - name: orders_view
    cubes:
      - join_path: orders
        includes:
          - tenant_id
          - count
          - total_amount

  - name: customers_view
    cubes:
      - join_path: customers
        includes:
          - plan
          - count
    access_policy:
      - group: "*"
        member_level:
          includes: "*"
`;

describe('CompilerApi member level access to a cube excluded member next to its view', () => {
  let compilerApi: CompilerApi;

  const repository: SchemaFileRepository = {
    localPath: () => '/mock/path',
    dataSchemaFiles: () => Promise.resolve([{ fileName: 'model.yml', content: tenantModel }]),
  };
  const dbType: DbTypeInternalFn = async () => 'postgres';
  const context: any = { securityContext: { tenant: 'A' }, requestId: 'test' };

  beforeEach(() => {
    compilerApi = new CompilerApi(repository, dbType, {
      logger: () => {}, // eslint-disable-line @typescript-eslint/no-empty-function
      contextToGroups: async () => [],
    });
  });

  afterEach(() => compilerApi.dispose());

  const applyRls = async (query: any) => {
    const normalized = { timezone: 'UTC', filters: [], ...query };
    return compilerApi.applyRowLevelSecurity(normalized, normalized, context);
  };

  const secretFilter = (operator: string) => ({ member: 'orders.secret', operator, values: ['AAA-secret-1'] });

  test('denies a filter on the excluded member on its own', async () => {
    const { denied } = await applyRls({
      measures: ['orders.count'],
      filters: [secretFilter('startsWith')],
    });
    expect(denied).toBe(true);
  });

  ['startsWith', 'equals', 'contains', 'gt', 'lt', 'set'].forEach((operator) => {
    test(`denies a ${operator} filter on the excluded member next to a view member`, async () => {
      const { query, denied } = await applyRls({
        measures: ['orders.count'],
        dimensions: ['orders_view.tenant_id'],
        filters: [operator === 'set' ? { member: 'orders.secret', operator } : secretFilter(operator)],
      });
      expect(denied).toBe(true);
      expect((query.segments || []).map((s: any) => s.name)).toContain('rlsAccessDenied');
    });
  });

  test('denies the excluded member as a dimension next to a view member', async () => {
    const { denied } = await applyRls({
      measures: ['orders_view.count'],
      dimensions: ['orders.secret'],
    });
    expect(denied).toBe(true);
  });

  test('keeps the row filter of the cube for a query through the view', async () => {
    const { query, denied } = await applyRls({
      measures: ['orders_view.count'],
      dimensions: ['orders_view.tenant_id'],
    });
    expect(denied).toBe(false);
    expect(JSON.stringify(query.filters)).toContain('"member":"orders.tenant_id","operator":"equals","values":["A"]');
  });

  test('keeps the row filter of the cube for granted members read directly next to the view', async () => {
    const { query, denied } = await applyRls({
      measures: ['orders.count'],
      dimensions: ['orders_view.tenant_id', 'orders.amount'],
    });
    expect(denied).toBe(false);
    expect(JSON.stringify(query.filters)).toContain('"member":"orders.tenant_id","operator":"equals","values":["A"]');
  });

  test('denies a filter on a member the cube does not include next to a view with its own policy', async () => {
    const { denied } = await applyRls({
      measures: ['customers.count'],
      dimensions: ['customers_view.plan'],
      filters: [{ member: 'customers.ssn', operator: 'startsWith', values: ['B-999'] }],
    });
    expect(denied).toBe(true);
  });

  test('grants members the cube includes next to a view with its own policy', async () => {
    const { denied } = await applyRls({
      measures: ['customers_view.count'],
      dimensions: ['customers_view.plan', 'customers.plan', 'customers.tenant_id'],
    });
    expect(denied).toBe(false);
  });
});

const middleStepModel = `
cubes:
  - name: orders
    sql_table: orders
    joins:
      - name: customers
        sql: "{CUBE.customer_id} = {customers.id}"
        relationship: many_to_one
      - name: products
        sql: "{CUBE}.product_id = {products}.id"
        relationship: many_to_one
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: customer_id
        sql: customer_id
        type: number
      - name: number
        sql: number
        type: string
    access_policy:
      - group: "*"
        member_level:
          includes:
            - number
            - customer_id

  - name: customers
    sql_table: customers
    joins:
      - name: regions
        sql: "{CUBE.region_id} = {regions.id}"
        relationship: many_to_one
      - name: payments
        sql: "{CUBE.id} = {payments.customer_id}"
        relationship: one_to_many
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: region_id
        sql: region_id
        type: number
      - name: status
        sql: status
        type: string
    access_policy:
      - group: "*"
        member_level:
          includes:
            - status
        row_level:
          filters:
            - member: status
              operator: equals
              values: ["active"]

  - name: regions
    sql_table: regions
    joins:
      - name: countries
        sql: "{CUBE.country_id} = {countries.id}"
        relationship: many_to_one
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: country_id
        sql: country_id
        type: number
      - name: city
        sql: city
        type: string
      - name: country
        sql: "{countries.name}"
        type: string
      - name: continent
        sql: "{countries.continents.name}"
        type: string
    access_policy:
      - group: "*"
        member_level:
          includes:
            - city
            - id

  - name: countries
    sql_table: countries
    joins:
      - name: continents
        sql: "{CUBE.continent_id} = {continents.id}"
        relationship: many_to_one
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: continent_id
        sql: continent_id
        type: number
      - name: name
        sql: name
        type: string
    access_policy:
      - group: "*"
        member_level:
          includes: []

  - name: continents
    sql_table: continents
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: name
        sql: name
        type: string

  - name: payments
    sql_table: payments
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: customer_id
        sql: customer_id
        type: number
      - name: amount
        sql: amount
        type: number

  - name: products
    sql_table: products
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: title
        sql: title
        type: string
    access_policy:
      - group: "*"
        member_level:
          includes:
            - title

views:
  - name: orders_by_region
    cubes:
      - join_path: orders
        includes:
          - number
      - join_path: orders.customers
        includes:
          - name: status
            alias: customer_status
      - join_path: orders.customers.regions
        includes:
          - city
          - country
          - continent

  - name: orders_and_customers
    cubes:
      - join_path: orders
        includes:
          - number
      - join_path: customers
        includes:
          - status

  - name: customers_view
    cubes:
      - join_path: customers
        includes:
          - status

  - name: products_view
    cubes:
      - join_path: products
        includes:
          - title
`;

describe('CompilerApi member level access to a cube that is only a middle step of a view join path', () => {
  let compilerApi: CompilerApi;

  const repository: SchemaFileRepository = {
    localPath: () => '/mock/path',
    dataSchemaFiles: () => Promise.resolve([{ fileName: 'model.yml', content: middleStepModel }]),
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

  const applyRls = async (query: any) => {
    const normalized = { timezone: 'UTC', filters: [], ...query };
    return compilerApi.applyRowLevelSecurity(normalized, normalized, context);
  };

  const viewMembers = ['orders_by_region.number', 'orders_by_region.city'];
  const customersRowFilter = '"member":"customers.status","operator":"equals","values":["active"]';

  test('grants a view whose join path crosses a cube with hidden join keys, with the row filter of that cube', async () => {
    const { query, denied } = await applyRls({ dimensions: viewMembers });
    expect(denied).toBe(false);
    expect(JSON.stringify(query.filters)).toContain(customersRowFilter);
  });

  test('grants the view next to a granted member of a cube outside its join path', async () => {
    const { query, denied } = await applyRls({ dimensions: [...viewMembers, 'products.title'] });
    expect(denied).toBe(false);
    expect(JSON.stringify(query.filters)).toContain(customersRowFilter);
  });

  test('denies the view next to a member of the middle cube read directly', async () => {
    const { denied } = await applyRls({ dimensions: [...viewMembers, 'customers.status'] });
    expect(denied).toBe(true);
  });

  test('denies a member of the middle cube read directly after the view was queried on its own', async () => {
    const viewOnly = await applyRls({ dimensions: viewMembers });
    expect(viewOnly.denied).toBe(false);

    const mixed = await applyRls({ dimensions: [...viewMembers, 'customers.status'] });
    expect(mixed.denied).toBe(true);
  });

  test('requires a grant on the join keys of the middle cube without the view', async () => {
    const { denied } = await applyRls({ dimensions: ['orders.number', 'regions.city'] });
    expect(denied).toBe(true);
  });

  test('requires a grant on the join keys of the middle cube next to a view member that does not cross it', async () => {
    const { denied } = await applyRls({ dimensions: ['orders_by_region.number', 'regions.city'] });
    expect(denied).toBe(true);
  });

  test('grants the cubes of the view read directly next to the view members that cross the middle cube', async () => {
    const { denied } = await applyRls({ dimensions: [...viewMembers, 'orders.number', 'regions.city'] });
    expect(denied).toBe(false);
  });

  test('requires a grant on the join key of the middle cube for a join the view does not make', async () => {
    const { denied } = await applyRls({ dimensions: [...viewMembers, 'payments.amount'] });
    expect(denied).toBe(true);
  });

  test('grants a view member of the middle cube next to the view members that cross it', async () => {
    const { query, denied } = await applyRls({ dimensions: [...viewMembers, 'orders_by_region.customer_status'] });
    expect(denied).toBe(false);
    expect(JSON.stringify(query.filters)).toContain(customersRowFilter);
  });

  test('requires a grant on the join key of the middle cube for a join the view does not make, next to a view member of that cube', async () => {
    const { denied } = await applyRls({
      dimensions: [...viewMembers, 'orders_by_region.customer_status', 'payments.amount'],
    });
    expect(denied).toBe(true);
  });

  test('requires a grant on the join key of a cube read only through a view for a join the view does not make', async () => {
    const { denied } = await applyRls({ dimensions: ['customers_view.status', 'payments.amount'] });
    expect(denied).toBe(true);
  });

  test('grants a view that includes joined cubes at root join paths, with the row filter of the cube', async () => {
    const { query, denied } = await applyRls({
      dimensions: ['orders_and_customers.number', 'orders_and_customers.status'],
    });
    expect(denied).toBe(false);
    expect(JSON.stringify(query.filters)).toContain(customersRowFilter);
  });

  test('grants a view of root join paths next to a granted member of one of its cubes read directly', async () => {
    const { query, denied } = await applyRls({
      dimensions: ['orders_and_customers.number', 'orders_and_customers.status', 'orders.number'],
    });
    expect(denied).toBe(false);
    expect(JSON.stringify(query.filters)).toContain(customersRowFilter);
  });

  test('requires a grant on the join keys of a cube of a root join path view read directly', async () => {
    const { denied } = await applyRls({
      dimensions: ['orders_and_customers.number', 'orders_and_customers.status', 'customers.status'],
    });
    expect(denied).toBe(true);
  });

  test('requires a grant on the join key of a cube of a root join path view for a join to a cube outside it', async () => {
    const { denied } = await applyRls({
      dimensions: ['orders_and_customers.number', 'orders_and_customers.status', 'payments.amount'],
    });
    expect(denied).toBe(true);
  });

  test('grants a view member whose own SQL joins a cube with hidden join keys', async () => {
    const { denied } = await applyRls({ dimensions: ['orders_by_region.number', 'orders_by_region.country'] });
    expect(denied).toBe(false);
  });

  test('grants a view member whose own SQL crosses a cube with hidden join keys that the query does not read', async () => {
    const { denied } = await applyRls({ dimensions: ['orders_by_region.number', 'orders_by_region.continent'] });
    expect(denied).toBe(false);
  });

  test('requires a grant on the join keys of a join only the SQL of a view member makes, without that member', async () => {
    const { denied } = await applyRls({ dimensions: [...viewMembers, 'countries.name'] });
    expect(denied).toBe(true);
  });

  test('requires a grant on the join keys of the middle cube next to a view that does not cross it', async () => {
    const { denied } = await applyRls({
      dimensions: ['products_view.title', 'orders.number', 'regions.city'],
    });
    expect(denied).toBe(true);
  });
});

const twoPathsModel = `
cubes:
  - name: orders
    sql_table: orders
    joins:
      - name: customers
        sql: "{CUBE.customer_id} = {customers.id}"
        relationship: many_to_one
      - name: returns
        sql: "{CUBE.id} = {returns.order_id}"
        relationship: one_to_many
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: customer_id
        sql: customer_id
        type: string
      - name: number
        sql: number
        type: string

  - name: customers
    sql_table: customers
    joins:
      - name: regions
        sql: "{CUBE.region_id} = {regions.id}"
        relationship: many_to_one
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: region_id
        sql: region_id
        type: string
    access_policy:
      - group: "*"
        member_level:
          includes: []

  - name: returns
    sql_table: returns
    joins:
      - name: stores
        sql: "{CUBE.store_id} = {stores.id}"
        relationship: many_to_one
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: order_id
        sql: order_id
        type: string
      - name: store_id
        sql: store_id
        type: string

  - name: stores
    sql_table: stores
    joins:
      - name: regions
        sql: "{CUBE.region_id} = {regions.id}"
        relationship: many_to_one
      - name: store_owners
        sql: "{CUBE.owner_id} = {store_owners.id}"
        relationship: many_to_one
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: region_id
        sql: region_id
        type: string
      - name: owner_id
        sql: owner_id
        type: string
    access_policy:
      - group: "*"
        member_level:
          includes:
            - owner_id

  - name: regions
    sql_table: regions
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: city
        sql: city
        type: string

  - name: store_owners
    sql_table: store_owners
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: name
        sql: name
        type: string

views:
  - name: orders_cities
    cubes:
      - join_path: orders
        includes:
          - number
      - join_path: orders.customers.regions
        includes:
          - name: city
            alias: home_city
      # A view can reach one cube twice only from different roots
      - join_path: returns.stores.regions
        includes:
          - name: city
            alias: store_city
`;

describe('CompilerApi member level access to middle steps of two view join paths to one cube', () => {
  let compilerApi: CompilerApi;

  const repository: SchemaFileRepository = {
    localPath: () => '/mock/path',
    dataSchemaFiles: () => Promise.resolve([{ fileName: 'model.yml', content: twoPathsModel }]),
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

  const applyRls = async (query: any) => {
    const normalized = { timezone: 'UTC', filters: [], ...query };
    return compilerApi.applyRowLevelSecurity(normalized, normalized, context);
  };

  test.each(['home_city', 'store_city'])('grants the view member %s through its own join path', async (member) => {
    const { denied } = await applyRls({ dimensions: ['orders_cities.number', `orders_cities.${member}`] });
    expect(denied).toBe(false);
  });

  test('requires a grant on the join key of the middle cube of the path the query does not read', async () => {
    const { denied } = await applyRls({ dimensions: ['orders_cities.home_city', 'store_owners.name'] });
    expect(denied).toBe(true);
  });
});

const aliasedMiddleStepModel = `
cubes:
  - name: orders
    sql_table: orders
    joins:
      - name: users
        alias: manager
        sql: "{CUBE.manager_id} = {users.id}"
        relationship: many_to_one
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: manager_id
        sql: manager_id
        type: number
      - name: number
        sql: number
        type: string

  - name: users
    sql_table: users
    joins:
      - name: departments
        sql: "{CUBE.department_id} = {departments.id}"
        relationship: many_to_one
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: department_id
        sql: department_id
        type: number
    access_policy:
      - group: "*"
        member_level:
          includes: []

  - name: departments
    sql_table: departments
    joins:
      - name: regions
        sql: "{CUBE.region_id} = {regions.id}"
        relationship: many_to_one
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: region_id
        sql: region_id
        type: number
      - name: name
        sql: name
        type: string
    access_policy:
      - group: "*"
        member_level:
          includes: []

  - name: regions
    sql_table: regions
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: city
        sql: city
        type: string

views:
  - name: staff_view
    cubes:
      - join_path: orders
        includes:
          - number
      - join_path: orders.manager.departments
        prefix: true
        includes:
          - name

  - name: regions_view
    cubes:
      - join_path: orders
        includes:
          - number
      - join_path: orders.manager.departments.regions
        includes:
          - city
`;

describe('CompilerApi member level access to a view over cubes with hidden join keys behind a join alias', () => {
  let compilerApi: CompilerApi;

  const repository: SchemaFileRepository = {
    localPath: () => '/mock/path',
    dataSchemaFiles: () => Promise.resolve([{ fileName: 'model.yml', content: aliasedMiddleStepModel }]),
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

  const applyRls = async (query: any) => {
    const normalized = { timezone: 'UTC', filters: [], ...query };
    return compilerApi.applyRowLevelSecurity(normalized, normalized, context);
  };

  test('does not check the join keys of an aliased cube', async () => {
    const { denied } = await applyRls({ dimensions: ['staff_view.number', 'staff_view.departments_name'] });
    expect(denied).toBe(false);
  });

  test('does not check the join keys of a cube below an alias', async () => {
    const { denied } = await applyRls({ dimensions: ['regions_view.number', 'regions_view.city'] });
    expect(denied).toBe(false);
  });
});
