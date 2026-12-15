// Access policies end to end: security context → groups → policies → SQL → rows on Postgres,
// through the REST load path and the SQL API. Expected rows are what a user may see when each
// cube's row filter holds wherever the query reads that cube.

import net from 'net';
import { Client as PgClient } from 'pg';
import type { StartedTestContainer } from 'testcontainers';
import type { ApiGateway, SQLServer } from '@cubejs-backend/api-gateway';
import { PostgresDriver } from '@cubejs-backend/postgres-driver';
import { PostgresDBRunner } from '@cubejs-backend/testing-shared';
import { CubejsServerCore } from '../../../src/core/server';
import type { RequestContext } from '../../../src/core/types';

class Core extends CubejsServerCore {
  public gateway(): ApiGateway {
    return this.apiGateway();
  }
}

const SEED = `
  CREATE TABLE countries (id INT PRIMARY KEY, code TEXT);
  INSERT INTO countries VALUES (1, 'US'), (2, 'CA');

  CREATE TABLE users (id INT PRIMARY KEY, name TEXT, country_id INT, tier TEXT);
  INSERT INTO users VALUES
    (1, 'alice', 1, 'gold'),
    (2, 'bob', 1, 'silver'),
    (3, 'carol', 2, 'gold'),
    (4, 'dave', 2, 'silver');

  CREATE TABLE orders (id INT PRIMARY KEY, user_id INT, status TEXT, amount INT, created_at TIMESTAMP);
  INSERT INTO orders VALUES
    (1, 1, 'completed', 100, '2025-01-10'),
    (2, 1, 'pending', 200, '2025-02-10'),
    (3, 2, 'completed', 300, '2025-02-15'),
    (4, 3, 'completed', 400, '2025-03-05'),
    (5, 4, 'pending', 500, '2025-03-20'),
    (6, NULL, 'completed', 600, '2025-04-01');

  CREATE TABLE line_items (id INT PRIMARY KEY, order_id INT, qty INT);
  INSERT INTO line_items VALUES (1, 1, 4), (2, 1, 3), (3, 2, 2), (4, 3, 1), (5, 4, 5), (6, 6, 2);

  CREATE TABLE returns (id INT PRIMARY KEY, user_id INT, amount INT, created_at TIMESTAMP);
  INSERT INTO returns VALUES
    (1, 1, 10, '2025-02-01'),
    (2, 2, 20, '2025-03-01'),
    (3, 3, 30, '2025-03-10'),
    (4, 4, 40, '2025-04-10');

  CREATE TABLE transfers (id INT PRIMARY KEY, sender_id INT, receiver_id INT, amount INT);
  INSERT INTO transfers VALUES (1, 1, 3, 5), (2, 1, 2, 7), (3, 2, 3, 11), (4, 3, 1, 13);

  CREATE TABLE calendar AS
    SELECT d AS date_val, d - INTERVAL '1 month' AS prev_month
    FROM generate_series('2024-12-01'::timestamp, '2025-05-31'::timestamp, INTERVAL '1 day') AS d;
`;

// Row filters by group. Every cube and view with a policy also has an `open` group that grants
// everything, so a test restricts one cube and leaves the rest open.
const ROW_FILTERS: Record<string, Record<string, any[]>> = {
  countries: {
    us: [{ member: 'code', operator: 'equals', values: ['US'] }],
  },
  users: {
    gold: [{ member: 'tier', operator: 'equals', values: ['gold'] }],
  },
  orders: {
    completed: [{ member: 'status', operator: 'equals', values: ['completed'] }],
    feb: [{ member: 'created_at', operator: 'inDateRange', values: ['2025-02-01', '2025-02-28'] }],
    gold_buyers: [{ member: 'user_tier', operator: 'equals', values: ['gold'] }],
    // Read from the security context as the API received it, before `u` is flattened into it
    own_status: [{ member: 'status', operator: 'equals', values: ['{ securityContext.u.status }'] }],
    until_next_years: [{ member: 'created_at', operator: 'beforeDate', values: ['next 2 years'] }],
    pending_or_big_completed: [{
      or: [
        { member: 'status', operator: 'equals', values: ['pending'] },
        {
          and: [
            { member: 'status', operator: 'equals', values: ['completed'] },
            { member: 'amount', operator: 'gt', values: ['350'] },
          ],
        },
      ],
    }],
  },
  line_items: {
    big: [{ member: 'qty', operator: 'gt', values: ['1'] }],
  },
  returns: {
    small: [{ member: 'amount', operator: 'lt', values: ['35'] }],
  },
  orders_view: {
    us: [{ member: 'countries_code', operator: 'equals', values: ['US'] }],
  },
  orders_items_view: {
    big: [{ member: 'line_items_qty', operator: 'gt', values: ['1'] }],
  },
  returns_policy_view: {
    tiny: [{ member: 'amount', operator: 'lt', values: ['15'] }],
  },
};

// Policies that do more than filter rows; their groups follow the same naming
const EXTRA_POLICIES: Record<string, any[]> = {
  orders: [{
    group: 'orders_flagged',
    conditions: [{ if: '{ securityContext.flag }' }],
    member_level: { includes: '*' },
    row_level: { filters: [{ member: 'status', operator: 'equals', values: ['completed'] }] },
  }],
  users: [{
    group: 'users_masked',
    member_level: { includes: ['id', 'tier', 'count'] },
    member_masking: { includes: ['name'] },
    row_level: { filters: [{ member: 'tier', operator: 'equals', values: ['gold'] }] },
  }],
};

const accessPolicy = (name: string) => [
  { group: `${name}_open`, member_level: { includes: '*' } },
  ...Object.entries(ROW_FILTERS[name]).map(([restriction, filters]) => ({
    group: `${name}_${restriction}`,
    member_level: { includes: '*' },
    row_level: { filters },
  })),
  ...(EXTRA_POLICIES[name] || []),
];

// What a user may read: per cube or view, the restrictions they hold (`open` when unnamed);
// null leaves them no policy, which denies the cube.
type Access = Record<string, string | string[] | null>;

const groupsFor = (access: Access): string[] => Object.keys(ROW_FILTERS).flatMap((name) => {
  const restrictions = name in access ? access[name] : 'open';
  if (restrictions === null) {
    return [];
  }
  return [restrictions].flat().map(restriction => `${name}_${restriction}`);
});

// Rollups live in their own model, so they serve only the queries written for them
const model = (withRollups: boolean) => JSON.stringify({
  cubes: [
    {
      name: 'countries',
      sql_table: 'countries',
      dimensions: [
        { name: 'id', sql: 'id', type: 'number', primary_key: true },
        { name: 'code', sql: 'code', type: 'string' },
      ],
      measures: [{ name: 'count', type: 'count' }],
      access_policy: accessPolicy('countries'),
    },
    {
      name: 'users',
      sql_table: 'users',
      joins: [{ name: 'countries', relationship: 'many_to_one', sql: '{CUBE}.country_id = {countries.id}' }],
      dimensions: [
        { name: 'id', sql: 'id', type: 'number', primary_key: true, public: true },
        { name: 'name', sql: 'name', type: 'string', mask: "'***'" },
        { name: 'tier', sql: 'tier', type: 'string' },
        { name: 'total_spent', sql: '{orders.total}', type: 'number', sub_query: true },
        {
          name: 'total_spent_propagated',
          sql: '{orders.total}',
          type: 'number',
          sub_query: true,
          propagate_filters_to_sub_query: true,
        },
      ],
      measures: [{ name: 'count', type: 'count' }],
      pre_aggregations: withRollups ? [
        { name: 'by_total_spent', external: false, dimensions: ['name', 'total_spent'] },
      ] : [],
      access_policy: accessPolicy('users'),
    },
    {
      name: 'orders',
      sql_table: 'orders',
      joins: [
        { name: 'users', relationship: 'many_to_one', sql: '{CUBE}.user_id = {users.id}' },
        { name: 'line_items', relationship: 'one_to_many', sql: '{CUBE}.id = {line_items}.order_id' },
        { name: 'calendar', relationship: 'many_to_one', sql: '{CUBE}.created_at = {calendar.date_val}' },
      ],
      dimensions: [
        { name: 'id', sql: 'id', type: 'number', primary_key: true, public: true },
        { name: 'status', sql: 'status', type: 'string' },
        { name: 'amount', sql: 'amount', type: 'number' },
        { name: 'created_at', sql: 'created_at', type: 'time' },
        { name: 'user_tier', sql: '{users.tier}', type: 'string' },
      ],
      measures: [
        { name: 'count', type: 'count' },
        { name: 'total', sql: 'amount', type: 'sum' },
        {
          name: 'total_prev_month',
          multi_stage: true,
          sql: '{total}',
          type: 'number',
          time_shift: [{ time_dimension: 'created_at', interval: '1 month', type: 'prior' }],
        },
        {
          name: 'total_prev_month_calendar',
          multi_stage: true,
          sql: '{total}',
          type: 'number',
          time_shift: [{ interval: '1 month', type: 'prior' }],
        },
        { name: 'total_running', sql: 'amount', type: 'sum', rolling_window: { trailing: 'unbounded' } },
        {
          name: 'total_year_to_date',
          sql: 'amount',
          type: 'sum',
          rolling_window: { type: 'to_date', granularity: 'year' },
        },
        {
          name: 'total_of_status',
          multi_stage: true,
          sql: '{total}',
          type: 'sum',
          group_by: ['status'],
        },
        {
          name: 'user_rank',
          multi_stage: true,
          type: 'rank',
          reduce_by: ['users.name'],
          order_by: [{ sql: '{total}', dir: 'desc' }],
        },
        {
          name: 'total_all_statuses',
          multi_stage: true,
          sql: '{total}',
          type: 'sum',
          reduce_by: ['status'],
        },
      ],
      pre_aggregations: withRollups ? [
        {
          name: 'by_status_and_tier',
          external: false,
          measures: ['count', 'total'],
          dimensions: ['status', 'users.tier'],
        },
        {
          name: 'by_country',
          external: false,
          measures: ['count'],
          dimensions: ['users.countries.code'],
        },
      ] : [],
      access_policy: accessPolicy('orders'),
    },
    {
      name: 'line_items',
      sql_table: 'line_items',
      joins: [{ name: 'orders', relationship: 'many_to_one', sql: '{CUBE}.order_id = {orders.id}' }],
      dimensions: [
        { name: 'id', sql: 'id', type: 'number', primary_key: true },
        { name: 'qty', sql: 'qty', type: 'number' },
      ],
      measures: [
        { name: 'count', type: 'count' },
        { name: 'total_qty', sql: 'qty', type: 'sum' },
      ],
      access_policy: accessPolicy('line_items'),
    },
    {
      // No `count` member: the SQL API sends COUNT(*) as a member expression
      name: 'returns',
      sql_table: 'returns',
      // Names the joined cube, not a member of it
      joins: [{ name: 'users', relationship: 'many_to_one', sql: '{CUBE}.user_id = {users}.id' }],
      dimensions: [
        { name: 'id', sql: 'id', type: 'number', primary_key: true },
        { name: 'amount', sql: 'amount', type: 'number' },
        { name: 'created_at', sql: 'created_at', type: 'time' },
      ],
      measures: [{ name: 'total', sql: 'amount', type: 'sum' }],
      access_policy: accessPolicy('returns'),
    },
    {
      name: 'calendar',
      sql_table: 'calendar',
      calendar: true,
      dimensions: [{
        name: 'date_val',
        sql: 'date_val',
        type: 'time',
        primary_key: true,
        public: true,
        time_shift: [{ interval: '1 month', type: 'prior', sql: '{CUBE}.prev_month' }],
      }],
    },
    {
      // One cube joined twice: each instance is read separately
      name: 'transfers',
      sql_table: 'transfers',
      joins: [
        { name: 'users', alias: 'sender', relationship: 'many_to_one', sql: '{CUBE}.sender_id = {users}.id' },
        { name: 'users', alias: 'receiver', relationship: 'many_to_one', sql: '{CUBE}.receiver_id = {users}.id' },
      ],
      dimensions: [{ name: 'id', sql: 'id', type: 'number', primary_key: true }],
      measures: [{ name: 'total', sql: 'amount', type: 'sum' }],
    },
  ],
  views: [
    {
      name: 'orders_view',
      cubes: [
        { join_path: 'orders', includes: ['status', 'count', 'total'] },
        { join_path: 'orders.users', prefix: true, includes: ['name', 'tier'] },
        { join_path: 'orders.users.countries', prefix: true, includes: ['code'] },
      ],
      access_policy: accessPolicy('orders_view'),
    },
    {
      name: 'users_view',
      cubes: [{ join_path: 'users', includes: ['name', 'total_spent'] }],
    },
    {
      name: 'returns_view',
      cubes: [{ join_path: 'returns', includes: ['amount', 'total'] }],
    },
    {
      name: 'returns_policy_view',
      cubes: [{ join_path: 'returns', includes: ['amount', 'total'] }],
      access_policy: accessPolicy('returns_policy_view'),
    },
    {
      name: 'orders_items_view',
      cubes: [
        { join_path: 'orders', includes: ['status', 'count'] },
        { join_path: 'orders.line_items', prefix: true, includes: ['qty'] },
      ],
      access_policy: accessPolicy('orders_items_view'),
    },
  ],
});

const planner = process.env.CUBEJS_TESSERACT_SQL_PLANNER === 'false' ? 'legacy' : 'tesseract';
// Join aliases, calendar time shifts and facts joined through a dimension cube they share
const tesseractOnlyTest = planner === 'tesseract' ? test : test.skip;
// The legacy planner filters the query as a whole rather than each cube where it is read
const legacyGapTest = planner === 'tesseract' ? test : test.failing;

// Numbers come back as strings; compare them as numbers
const normalize = (rows: any[]) => rows.map(row => Object.fromEntries(
  Object.entries(row).map(([key, value]) => [
    key,
    typeof value === 'string' && /^-?\d+(\.\d+)?$/.test(value) ? Number(value) : value,
  ])
));

const freePort = () => new Promise<number>((resolve, reject) => {
  const server = net.createServer();
  server.unref();
  server.on('error', reject);
  server.listen(0, () => {
    const { port } = server.address() as net.AddressInfo;
    server.close(() => resolve(port));
  });
});

describe(`access policies (${planner})`, () => {
  jest.setTimeout(3 * 60 * 1000);

  let db: StartedTestContainer;
  let core: Core;
  let gateway: ApiGateway;
  let rollupCore: Core;
  let rollupGateway: ApiGateway;
  let sqlServer: SQLServer;
  let sqlPort: number;
  let requestNumber = 0;

  const driverConfig = () => ({
    host: db.getHost(),
    port: db.getMappedPort(5432),
    user: 'test',
    password: 'test',
    database: 'test',
  });

  const startCore = (content: string) => new Core(<any>{
    apiSecret: 'secret',
    devServer: false,
    scheduledRefreshTimer: false,
    cacheAndQueueDriver: 'memory',
    logger: () => {}, // eslint-disable-line @typescript-eslint/no-empty-function
    driverFactory: () => ({ type: 'postgres', ...driverConfig() }),
    repositoryFactory: () => ({
      localPath: () => '/mock/path',
      dataSchemaFiles: () => Promise.resolve([{ fileName: 'model.yml', content }]),
    }),
    contextToGroups: ({ securityContext }: RequestContext) => securityContext.groups,
    queryRewrite: (query: any, { securityContext }: RequestContext) => (
      securityContext.replaceFilters ? { ...query, filters: securityContext.replaceFilters } : query
    ),
    // Build rollups when a query first reads them
    orchestratorOptions: { preAggregationsOptions: { externalRefresh: false } },
  });

  beforeAll(async () => {
    db = await PostgresDBRunner.startContainer({});

    const seeder = new PostgresDriver(driverConfig());

    // The port opens before PostgreSQL finishes its first start
    for (let attempt = 1; ; attempt++) {
      try {
        await seeder.query('SELECT 1', []);
        break;
      } catch (e) {
        if (attempt >= 30) {
          throw e;
        }
        await new Promise(resolve => setTimeout(resolve, 500));
      }
    }
    await seeder.query(SEED, []);
    await seeder.release();

    core = startCore(model(false));
    gateway = core.gateway();
    rollupCore = startCore(model(true));
    rollupGateway = rollupCore.gateway();

    sqlPort = await freePort();
    sqlServer = core.initSQLServer();
    await sqlServer.init({
      pgSqlPort: sqlPort,
      // The user name is the access, as JSON
      checkSqlAuth: async (_req: any, user: string) => ({
        password: null as string | null,
        superuser: false,
        skipPasswordCheck: true,
        securityContext: { groups: groupsFor(JSON.parse(user)) },
      }),
    } as any);
  });

  afterAll(async () => {
    await sqlServer?.shutdown('fast');
    await core?.shutdown();
    await rollupCore?.shutdown();
    await db?.stop();
  });

  const loadResponse = async (
    access: Access,
    query: any,
    via: ApiGateway = gateway,
    securityContext: Record<string, any> = {},
  ): Promise<any> => {
    requestNumber += 1;
    const context: RequestContext = {
      securityContext: { ...securityContext, groups: groupsFor(access) },
      requestId: `access-policies-${requestNumber}`,
    };
    let response: any;
    await via.load({
      query: { timezone: 'UTC', ...query },
      context,
      res: async (r: any) => {
        // The native side renders a result as JSON
        response = r.getFinalResult ? JSON.parse(Buffer.from(await r.getFinalResult()).toString()) : r;
      },
    } as any);
    // Pre-aggregations build in the background on the first read
    if (response?.error === 'Continue wait') {
      return loadResponse(access, query, via, securityContext);
    }
    if (response?.error) {
      throw new Error(response.error);
    }
    return response;
  };

  const load = async (access: Access, query: any, via?: ApiGateway) => (
    normalize((await loadResponse(access, query, via)).data)
  );

  const sql = async (access: Access, text: string) => {
    const client = new PgClient({
      host: '127.0.0.1',
      port: sqlPort,
      user: JSON.stringify(access),
      password: 'unused',
      database: 'db',
      ssl: false,
    });

    await client.connect();

    try {
      return normalize((await client.query(text)).rows);
    } finally {
      await client.end();
    }
  };

  describe('policies on the cubes a query names', () => {
    test('a row filter', async () => {
      expect(await load({ orders: 'completed' }, { measures: ['orders.count'] }))
        .toEqual([{ 'orders.count': 4 }]);
    });

    test('a row filter of a joined cube drops the rows it hides', async () => {
      expect(await load({ users: 'gold' }, {
        measures: ['orders.count'],
        dimensions: ['users.name'],
        order: { 'users.name': 'asc' },
      })).toEqual([
        { 'users.name': 'alice', 'orders.count': 2 },
        { 'users.name': 'carol', 'orders.count': 1 },
      ]);
    });

    test('row filters of two cubes', async () => {
      expect(await load({ users: 'gold', orders: 'completed' }, {
        measures: ['orders.count'],
        dimensions: ['users.name'],
        order: { 'users.name': 'asc' },
      })).toEqual([
        { 'users.name': 'alice', 'orders.count': 1 },
        { 'users.name': 'carol', 'orders.count': 1 },
      ]);
    });

    test('two policies of one cube grant the union of their rows', async () => {
      expect(await load({ orders: ['completed', 'feb'] }, { measures: ['orders.count'] }))
        .toEqual([{ 'orders.count': 5 }]);
    });

    test('a row filter value read from the security context', async () => {
      const response = await loadResponse(
        { orders: 'own_status' },
        { measures: ['orders.count'] },
        gateway,
        { u: { status: 'completed' } },
      );
      expect(normalize(response.data)).toEqual([{ 'orders.count': 4 }]);
    });

    // A single condition is read as truthy, so a claim the token lacks rules the policy out
    test.each([
      ['applies a policy whose only condition is truthy', { flag: 'yes' }, 5],
      ['leaves out a policy whose only condition is undefined', {}, 2],
    ])('%s', async (_title, securityContext, count) => {
      const response = await loadResponse(
        { orders: ['feb', 'flagged'] },
        { measures: ['orders.count'] },
        gateway,
        securityContext,
      );
      expect(normalize(response.data)).toEqual([{ 'orders.count': count }]);
    });

    test('a relative date in a row filter', async () => {
      expect(await load({ orders: 'until_next_years' }, { measures: ['orders.count'] }))
        .toEqual([{ 'orders.count': 6 }]);
    });

    test('no policy hides the cube', async () => {
      await expect(load({ orders: null }, { measures: ['orders.count'] }))
        .rejects.toThrow("You requested hidden member: 'orders.count'");
    });

    test('no policy denies the cube read through a view', async () => {
      expect(await load({ orders: null }, { measures: ['orders_view.count'] }))
        .toEqual([{ 'orders_view.count': 0 }]);
    });

    test('a dimension that reads another cube', async () => {
      expect(await load({ users: 'gold' }, {
        measures: ['orders.count'],
        dimensions: ['orders.user_tier'],
      })).toEqual([{ 'orders.user_tier': 'gold', 'orders.count': 3 }]);
    });

    test('a row filter on a dimension that reads another cube', async () => {
      expect(await load({ orders: 'gold_buyers' }, { measures: ['orders.count'] }))
        .toEqual([{ 'orders.count': 3 }]);
    });

    test('a row filter of the cube a measure fans out over', async () => {
      expect(await load({ line_items: 'big' }, {
        measures: ['orders.total', 'line_items.count'],
        dimensions: ['users.name'],
        order: { 'users.name': 'asc' },
      })).toEqual(planner === 'tesseract' ? [
        { 'users.name': 'alice', 'orders.total': 300, 'line_items.count': 3 },
        { 'users.name': 'bob', 'orders.total': 300, 'line_items.count': null },
        { 'users.name': 'carol', 'orders.total': 400, 'line_items.count': 1 },
        { 'users.name': 'dave', 'orders.total': 500, 'line_items.count': null },
        { 'users.name': null, 'orders.total': 600, 'line_items.count': 1 },
      ] : [
        // The legacy planner filters the query's rows, so hidden line items hide their orders
        { 'users.name': 'alice', 'orders.total': 300, 'line_items.count': 3 },
        { 'users.name': 'carol', 'orders.total': 400, 'line_items.count': 1 },
        { 'users.name': null, 'orders.total': 600, 'line_items.count': 1 },
      ]);
    });

    test('a row filter of nested and / or conditions', async () => {
      expect(await load({ orders: 'pending_or_big_completed' }, { measures: ['orders.total'] }))
        .toEqual([{ 'orders.total': 1700 }]);
    });

    test('a masked member next to a row filter', async () => {
      expect(await load({ users: 'masked' }, {
        dimensions: ['users.id', 'users.name'],
        order: { 'users.id': 'asc' },
        ungrouped: true,
      })).toEqual([
        { 'users.id': 1, 'users.name': '***' },
        { 'users.id': 3, 'users.name': '***' },
      ]);
    });

    legacyGapTest('a query rewrite that replaces the query filters', async () => {
      expect(normalize((await loadResponse(
        { orders: 'completed' },
        { measures: ['orders.count'] },
        gateway,
        { replaceFilters: [{ member: 'orders.amount', operator: 'gt', values: ['0'] }] },
      )).data)).toEqual([{ 'orders.count': 4 }]);
    });

    test('an ungrouped query', async () => {
      expect(await load({ orders: 'completed' }, {
        dimensions: ['orders.id'],
        order: { 'orders.id': 'asc' },
        ungrouped: true,
      })).toEqual([{ 'orders.id': 1 }, { 'orders.id': 3 }, { 'orders.id': 4 }, { 'orders.id': 6 }]);
    });

    test('the total of a query', async () => {
      const response = await loadResponse({ orders: 'completed' }, {
        measures: ['orders.count'],
        dimensions: ['orders.status'],
        total: true,
      });
      expect(normalize(response.data)).toEqual([{ 'orders.status': 'completed', 'orders.count': 4 }]);
      expect(Number(response.total)).toEqual(1);
    });
  });

  describe('cubes a query reads without naming their members', () => {
    test('a cube on the join path', async () => {
      expect(await load({ users: 'gold' }, {
        measures: ['orders.count'],
        dimensions: ['countries.code'],
        order: { 'countries.code': 'asc' },
      })).toEqual([
        { 'countries.code': 'CA', 'orders.count': 1 },
        { 'countries.code': 'US', 'orders.count': 2 },
      ]);
    });

    legacyGapTest('a cube joined by a condition that names no member of it', async () => {
      expect(await load({ users: 'gold' }, {
        measures: ['returns.total'],
        dimensions: ['countries.code'],
        order: { 'countries.code': 'asc' },
      })).toEqual([
        { 'countries.code': 'CA', 'returns.total': 30 },
        { 'countries.code': 'US', 'returns.total': 10 },
      ]);
    });

    test('a denied cube on the join path', async () => {
      expect(await load({ users: null }, {
        measures: ['orders.count'],
        dimensions: ['countries.code'],
      })).toEqual([]);
    });

    test('a cube between a measure and the dimension it is grouped by', async () => {
      expect(await load({ orders: 'completed' }, {
        measures: ['line_items.total_qty'],
        dimensions: ['users.name'],
        order: { 'users.name': 'asc' },
      })).toEqual([
        { 'users.name': 'alice', 'line_items.total_qty': 7 },
        { 'users.name': 'bob', 'line_items.total_qty': 1 },
        { 'users.name': 'carol', 'line_items.total_qty': 5 },
        { 'users.name': null, 'line_items.total_qty': 2 },
      ]);
    });

    legacyGapTest('the root of a view queried by a joined cube member', async () => {
      expect(await load({ orders: 'completed' }, {
        dimensions: ['orders_view.users_name'],
        order: { 'orders_view.users_name': 'asc' },
      })).toEqual([
        { 'orders_view.users_name': 'alice' },
        { 'orders_view.users_name': 'bob' },
        { 'orders_view.users_name': 'carol' },
        { 'orders_view.users_name': null },
      ]);
    });

    test('a denied cube on the join path of a view', async () => {
      expect(await load({ users: null }, {
        dimensions: ['orders_view.countries_code'],
      })).toEqual([]);
    });

    tesseractOnlyTest('each instance of a cube joined twice', async () => {
      expect(await load({ users: 'gold' }, {
        measures: ['transfers.total'],
        dimensions: ['transfers.sender.name', 'transfers.receiver.name'],
        order: { 'transfers.sender.name': 'asc' },
      })).toEqual([
        { 'transfers.sender.name': 'alice', 'transfers.receiver.name': 'carol', 'transfers.total': 5 },
        { 'transfers.sender.name': 'carol', 'transfers.receiver.name': 'alice', 'transfers.total': 13 },
      ]);
    });

    tesseractOnlyTest('an instance of a cube joined twice on the join path', async () => {
      expect(await load({ users: 'gold' }, {
        measures: ['transfers.total'],
        dimensions: ['transfers.sender.countries.code'],
        order: { 'transfers.sender.countries.code': 'asc' },
      })).toEqual([
        { 'transfers.sender.countries.code': 'CA', 'transfers.total': 13 },
        { 'transfers.sender.countries.code': 'US', 'transfers.total': 12 },
      ]);
    });

    legacyGapTest('the cube a sub-query dimension aggregates', async () => {
      expect(await load({ orders: 'completed' }, {
        dimensions: ['users.name', 'users.total_spent'],
        order: { 'users.name': 'asc' },
      })).toEqual([
        { 'users.name': 'alice', 'users.total_spent': 100 },
        { 'users.name': 'bob', 'users.total_spent': 300 },
        { 'users.name': 'carol', 'users.total_spent': 400 },
        { 'users.name': 'dave', 'users.total_spent': null },
      ]);
    });

    legacyGapTest('the cube a sub-query dimension aggregates, with filters propagated', async () => {
      expect(await load({ orders: 'completed' }, {
        dimensions: ['users.name', 'users.total_spent_propagated'],
        order: { 'users.name': 'asc' },
      })).toEqual([
        { 'users.name': 'alice', 'users.total_spent_propagated': 100 },
        { 'users.name': 'bob', 'users.total_spent_propagated': 300 },
        { 'users.name': 'carol', 'users.total_spent_propagated': 400 },
        { 'users.name': 'dave', 'users.total_spent_propagated': null },
      ]);
    });

    legacyGapTest('the cube a sub-query dimension the query only filters by aggregates', async () => {
      expect(await load({ orders: 'completed' }, {
        dimensions: ['users.name'],
        filters: [{ member: 'users.total_spent', operator: 'gt', values: ['0'] }],
        order: { 'users.name': 'asc' },
      })).toEqual([
        { 'users.name': 'alice' },
        { 'users.name': 'bob' },
        { 'users.name': 'carol' },
      ]);
    });

    legacyGapTest('the cube a sub-query dimension aggregates, read by the query too', async () => {
      expect(await load({ orders: 'completed' }, {
        measures: ['orders.count'],
        dimensions: ['users.name', 'users.total_spent'],
        order: { 'users.name': 'asc' },
      })).toEqual([
        { 'users.name': 'alice', 'users.total_spent': 100, 'orders.count': 1 },
        { 'users.name': 'bob', 'users.total_spent': 300, 'orders.count': 1 },
        { 'users.name': 'carol', 'users.total_spent': 400, 'orders.count': 1 },
        { 'users.name': null, 'users.total_spent': null, 'orders.count': 1 },
      ]);
    });

    // The users are still granted, their orders are not.
    legacyGapTest('a denied cube a sub-query dimension aggregates', async () => {
      expect(await load({ orders: null }, {
        dimensions: ['users.name', 'users.total_spent'],
        order: { 'users.name': 'asc' },
      })).toEqual([
        { 'users.name': 'alice', 'users.total_spent': null },
        { 'users.name': 'bob', 'users.total_spent': null },
        { 'users.name': 'carol', 'users.total_spent': null },
        { 'users.name': 'dave', 'users.total_spent': null },
      ]);
    });

    legacyGapTest('the cube a sub-query dimension of a view aggregates', async () => {
      expect(await load({ orders: 'completed' }, {
        dimensions: ['users_view.name', 'users_view.total_spent'],
        order: { 'users_view.name': 'asc' },
      })).toEqual([
        { 'users_view.name': 'alice', 'users_view.total_spent': 100 },
        { 'users_view.name': 'bob', 'users_view.total_spent': 300 },
        { 'users_view.name': 'carol', 'users_view.total_spent': 400 },
        { 'users_view.name': 'dave', 'users_view.total_spent': null },
      ]);
    });
  });

  describe('multi-stage and multi-fact reads', () => {
    legacyGapTest('a time shift does not move the row filter', async () => {
      const rows = await load({ orders: 'feb' }, {
        measures: ['orders.total', 'orders.total_prev_month'],
        timeDimensions: [{
          dimension: 'orders.created_at',
          granularity: 'month',
          dateRange: ['2025-02-01', '2025-04-30'],
        }],
        order: { 'orders.created_at.month': 'asc' },
      });
      const nonEmpty = rows.filter(row => row['orders.total'] !== null || row['orders.total_prev_month'] !== null);
      expect(nonEmpty).toEqual([
        {
          'orders.created_at.month': '2025-02-01T00:00:00.000',
          'orders.created_at': '2025-02-01T00:00:00.000',
          'orders.total': 500,
          'orders.total_prev_month': null,
        },
        {
          'orders.created_at.month': '2025-03-01T00:00:00.000',
          'orders.created_at': '2025-03-01T00:00:00.000',
          'orders.total': null,
          'orders.total_prev_month': 500,
        },
      ]);
    });

    tesseractOnlyTest('a calendar time shift does not move the row filter', async () => {
      const rows = await load({ orders: 'feb' }, {
        measures: ['orders.total', 'orders.total_prev_month_calendar'],
        timeDimensions: [{
          dimension: 'calendar.date_val',
          granularity: 'month',
          dateRange: ['2025-02-01', '2025-04-30'],
        }],
        order: { 'calendar.date_val.month': 'asc' },
      });
      const nonEmpty = rows.filter(
        row => row['orders.total'] !== null || row['orders.total_prev_month_calendar'] !== null
      );
      expect(nonEmpty).toEqual([
        {
          'calendar.date_val.month': '2025-02-01T00:00:00.000',
          'calendar.date_val': '2025-02-01T00:00:00.000',
          'orders.total': 500,
          'orders.total_prev_month_calendar': null,
        },
        {
          'calendar.date_val.month': '2025-03-01T00:00:00.000',
          'calendar.date_val': '2025-03-01T00:00:00.000',
          'orders.total': null,
          'orders.total_prev_month_calendar': 500,
        },
      ]);
    });

    test('a to-date rolling window reads only the rows the filter allows', async () => {
      expect(await load({ orders: 'feb' }, {
        measures: ['orders.total_year_to_date'],
        timeDimensions: [{
          dimension: 'orders.created_at',
          granularity: 'month',
          dateRange: ['2025-01-01', '2025-04-30'],
        }],
        order: { 'orders.created_at.month': 'asc' },
      })).toEqual(['2025-01', '2025-02', '2025-03', '2025-04'].map((month, i) => ({
        'orders.created_at.month': `${month}-01T00:00:00.000`,
        'orders.created_at': `${month}-01T00:00:00.000`,
        'orders.total_year_to_date': i === 0 ? null : 500,
      })));
    });

    test('a measure grouped by a dimension reads only the allowed rows', async () => {
      expect(await load({ orders: 'completed' }, {
        measures: ['orders.total_of_status'],
        dimensions: ['users.name', 'orders.status'],
        order: { 'users.name': 'asc' },
      })).toEqual(['alice', 'bob', 'carol', null].map(name => ({
        'users.name': name,
        'orders.status': 'completed',
        'orders.total_of_status': 1400,
      })));
    });

    test('a rank over the allowed rows', async () => {
      expect(await load({ orders: 'completed' }, {
        measures: ['orders.user_rank'],
        dimensions: ['users.name'],
        order: { 'users.name': 'asc' },
      })).toEqual([
        { 'users.name': 'alice', 'orders.user_rank': 4 },
        { 'users.name': 'bob', 'orders.user_rank': 3 },
        { 'users.name': 'carol', 'orders.user_rank': 2 },
        { 'users.name': null, 'orders.user_rank': 1 },
      ]);
    });

    test('a rolling window reads only the rows the filter allows', async () => {
      expect(await load({ orders: 'feb' }, {
        measures: ['orders.total_running'],
        timeDimensions: [{
          dimension: 'orders.created_at',
          granularity: 'month',
          dateRange: ['2025-01-01', '2025-04-30'],
        }],
        order: { 'orders.created_at.month': 'asc' },
      })).toEqual(['2025-01', '2025-02', '2025-03', '2025-04'].map((month, i) => ({
        'orders.created_at.month': `${month}-01T00:00:00.000`,
        'orders.created_at': `${month}-01T00:00:00.000`,
        'orders.total_running': i === 0 ? null : 500,
      })));
    });

    test('a measure reduced by a dimension reads only the allowed rows', async () => {
      expect(await load({ orders: 'completed' }, {
        measures: ['orders.total_all_statuses'],
        dimensions: ['orders.status'],
      })).toEqual([{ 'orders.status': 'completed', 'orders.total_all_statuses': 1400 }]);
    });

    tesseractOnlyTest('a row filter of the shared dimension cube holds in each fact', async () => {
      expect(await load({ users: 'gold' }, {
        measures: ['orders.count', 'returns.total'],
        dimensions: ['users.name'],
        order: { 'users.name': 'asc' },
      })).toEqual([
        { 'users.name': 'alice', 'orders.count': 2, 'returns.total': 10 },
        { 'users.name': 'carol', 'orders.count': 1, 'returns.total': 30 },
      ]);
    });

    // A fact's row filter hides that fact's rows only: the other fact reads its own cube
    tesseractOnlyTest('a row filter of one fact leaves the other fact whole', async () => {
      expect(await load({ returns: 'small' }, {
        measures: ['orders.count', 'returns.total'],
        dimensions: ['users.name'],
        filters: [{ member: 'users.name', operator: 'set' }],
        order: { 'users.name': 'asc' },
      })).toEqual([
        { 'users.name': 'alice', 'orders.count': 2, 'returns.total': 10 },
        { 'users.name': 'bob', 'orders.count': 1, 'returns.total': 20 },
        { 'users.name': 'carol', 'orders.count': 1, 'returns.total': 30 },
        { 'users.name': 'dave', 'orders.count': 1, 'returns.total': null },
      ]);
    });
  });

  describe('views', () => {
    test('a row filter of the view', async () => {
      expect(await load({ orders_view: 'us' }, {
        measures: ['orders_view.count'],
        dimensions: ['orders_view.users_name'],
        order: { 'orders_view.users_name': 'asc' },
      })).toEqual([
        { 'orders_view.users_name': 'alice', 'orders_view.count': 2 },
        { 'orders_view.users_name': 'bob', 'orders_view.count': 1 },
      ]);
    });

    test('a row filter of the view on a cube the query does not name', async () => {
      expect(await load({ orders_view: 'us' }, { measures: ['orders_view.count'] }))
        .toEqual([{ 'orders_view.count': 3 }]);
    });

    test('a row filter of the view on a cube the root fans out to', async () => {
      expect(await load({ orders_items_view: 'big' }, {
        measures: ['orders_items_view.count'],
        dimensions: ['orders_items_view.status'],
        order: { 'orders_items_view.status': 'asc' },
      })).toEqual([
        { 'orders_items_view.status': 'completed', 'orders_items_view.count': 3 },
        { 'orders_items_view.status': 'pending', 'orders_items_view.count': 1 },
      ]);
    });

    test('a row filter of a cube read through the view', async () => {
      expect(await load({ users: 'gold' }, {
        measures: ['orders_view.count'],
        dimensions: ['orders_view.users_name'],
        order: { 'orders_view.users_name': 'asc' },
      })).toEqual([
        { 'orders_view.users_name': 'alice', 'orders_view.count': 2 },
        { 'orders_view.users_name': 'carol', 'orders_view.count': 1 },
      ]);
    });

    test('row filters of the view and of a cube', async () => {
      expect(await load({ orders_view: 'us', orders: 'completed' }, {
        measures: ['orders_view.count'],
        dimensions: ['orders_view.users_name'],
        order: { 'orders_view.users_name': 'asc' },
      })).toEqual([
        { 'orders_view.users_name': 'alice', 'orders_view.count': 1 },
        { 'orders_view.users_name': 'bob', 'orders_view.count': 1 },
      ]);
    });
  });

  describe('pre-aggregations', () => {
    test('a rollup with the filtered member serves the query', async () => {
      const response = await loadResponse({ orders: 'completed' }, {
        measures: ['orders.count'],
        dimensions: ['orders.status'],
      }, rollupGateway);
      expect(normalize(response.data)).toEqual([{ 'orders.status': 'completed', 'orders.count': 4 }]);
      expect(Object.keys(response.usedPreAggregations || {})).toHaveLength(1);
    });

    test('a rollup without the filtered member is not read unfiltered', async () => {
      expect(await load({ orders: 'feb' }, {
        measures: ['orders.count'],
        dimensions: ['users.tier'],
        order: { 'users.tier': 'asc' },
      }, rollupGateway)).toEqual([
        { 'users.tier': 'gold', 'orders.count': 1 },
        { 'users.tier': 'silver', 'orders.count': 1 },
      ]);
    });

    legacyGapTest('a rollup storing a sub-query dimension over all rows is not read filtered', async () => {
      const members = { dimensions: ['users.name', 'users.total_spent'], order: { 'users.name': 'asc' } };
      const open = await loadResponse({}, members, rollupGateway);
      expect(Object.keys(open.usedPreAggregations || {})).toHaveLength(1);
      expect(await load({ orders: 'completed' }, members, rollupGateway)).toEqual([
        { 'users.name': 'alice', 'users.total_spent': 100 },
        { 'users.name': 'bob', 'users.total_spent': 300 },
        { 'users.name': 'carol', 'users.total_spent': 400 },
        { 'users.name': 'dave', 'users.total_spent': null },
      ]);
    });

    test('a rollup over a cube on the join path is not read unfiltered', async () => {
      expect(await load({ users: 'gold' }, {
        measures: ['orders.count'],
        dimensions: ['countries.code'],
        order: { 'countries.code': 'asc' },
      }, rollupGateway)).toEqual([
        { 'countries.code': 'CA', 'orders.count': 1 },
        { 'countries.code': 'US', 'orders.count': 2 },
      ]);
    });

    test('a row filter of the view is not lost on a rollup without its member', async () => {
      expect(await load({ orders_view: 'us' }, {
        measures: ['orders_view.count'],
        dimensions: ['orders_view.status'],
        order: { 'orders_view.status': 'asc' },
      }, rollupGateway)).toEqual([
        { 'orders_view.status': 'completed', 'orders_view.count': 2 },
        { 'orders_view.status': 'pending', 'orders_view.count': 1 },
      ]);
    });

    test('a cube denied under a view returns nothing from the rollup', async () => {
      expect(await load({ orders: null }, {
        measures: ['orders_view.count'],
        dimensions: ['orders_view.status'],
      }, rollupGateway)).toEqual([]);
    });
  });

  describe('SQL API', () => {
    legacyGapTest('COUNT(*) of a cube', async () => {
      expect(await sql({ returns: 'small' }, 'SELECT COUNT(*) AS n FROM returns'))
        .toEqual([{ n: 3 }]);
    });

    legacyGapTest('an expression over a joined cube member of a view', async () => {
      expect(await sql(
        { orders: 'completed' },
        'SELECT UPPER(users_name) AS name FROM orders_view GROUP BY 1 ORDER BY 1'
      )).toEqual([{ name: 'ALICE' }, { name: 'BOB' }, { name: 'CAROL' }, { name: null }]);
    });

    test('a join to a grouped subquery', async () => {
      expect(await sql({ orders: 'completed' }, `
        SELECT orders_view.users_name AS name, MEASURE(orders_view.count) AS n, g.total AS total
        FROM orders_view
        INNER JOIN (
          SELECT users_name, MEASURE(total) AS total FROM orders_view GROUP BY 1
        ) g ON orders_view.users_name = g.users_name
        GROUP BY 1, 3
        ORDER BY 1
      `)).toEqual([
        { name: 'alice', n: 1, total: 100 },
        { name: 'bob', n: 1, total: 300 },
        { name: 'carol', n: 1, total: 400 },
      ]);
    });

    legacyGapTest('a view grouped by a joined cube member', async () => {
      expect(await sql(
        { orders: 'completed' },
        'SELECT users_name FROM orders_view GROUP BY 1 ORDER BY 1'
      )).toEqual([{ users_name: 'alice' }, { users_name: 'bob' }, { users_name: 'carol' }, { users_name: null }]);
    });

    test('a view measure by a cube on its join path', async () => {
      expect(await sql(
        { users: 'gold' },
        'SELECT countries_code, MEASURE(count) AS n FROM orders_view GROUP BY 1 ORDER BY 1'
      )).toEqual([{ countries_code: 'CA', n: 1 }, { countries_code: 'US', n: 2 }]);
    });

    test('a pushed-down query over a filtered cube', async () => {
      expect(await sql(
        { orders: 'completed' },
        'SELECT status, SUM(amount) + 0 AS total FROM orders GROUP BY 1'
      )).toEqual([{ status: 'completed', total: 1400 }]);
    });
  });
});
