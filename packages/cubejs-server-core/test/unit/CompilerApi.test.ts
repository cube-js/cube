import { SchemaFileRepository } from '@cubejs-backend/shared';
import { NormalizedQuery } from '@cubejs-backend/api-gateway';
import { BaseQuery, MysqlQuery, PostgresQuery } from '@cubejs-backend/schema-compiler';
import type { Compilers, QueryFactory } from '@cubejs-backend/schema-compiler';
import { CompilerApi } from '../../src/core/CompilerApi';
import { DbTypeInternalFn } from '../../src/core/types';

// Test helper class to expose protected properties
class CompilerApiTestable extends CompilerApi {
  public getCompilersProperty(): Promise<Compilers> | any {
    return this.compilers;
  }

  public getQueryFactoryProperty(): QueryFactory | any {
    return this.queryFactory;
  }

  public leafFilterImplies(
    queryLeaf: any,
    targetLeaf: any,
    isNumberDimension: (member: string) => boolean = () => true,
  ): boolean {
    return super.leafFilterImplies(queryLeaf, targetLeaf, isNumberDimension);
  }

  public queryFiltersImplyFilter(
    queryFilters: any[],
    maskFilter: any,
    isNumberDimension: (member: string) => boolean = () => true,
  ): boolean {
    return super.queryFiltersImplyFilter(queryFilters, maskFilter, isNumberDimension);
  }
}

describe('CompilerApi', () => {
  describe('dispose', () => {
    let compilerApi: CompilerApiTestable;

    // Mock repository
    const mockRepository: SchemaFileRepository = {
      localPath: () => '/mock/path',
      dataSchemaFiles: () => Promise.resolve([
        {
          fileName: 'test.js',
          content: `
            cube('TestCube', {
              sql: 'SELECT * FROM test',
              measures: {
                count: {
                  type: 'count'
                }
              }
            });
          `
        }
      ])
    };

    // Mock dbType function
    const mockDbType: DbTypeInternalFn = async () => 'postgres';

    beforeEach(() => {
      compilerApi = new CompilerApiTestable(
        mockRepository,
        mockDbType,
        {
          logger: () => {}, // eslint-disable-line @typescript-eslint/no-empty-function
        }
      );
    });

    afterEach(() => {
      if (compilerApi) {
        compilerApi.dispose();
      }
    });

    test('should replace compilers with disposed proxy after dispose', async () => {
      await compilerApi.getCompilers();

      compilerApi.dispose();

      // Try to access compilers after dispose - should throw
      const compilers = compilerApi.getCompilersProperty();

      // Since compilers is now a disposed proxy (not a Promise),
      // any property access should throw immediately
      expect(() => compilers.cubeEvaluator).toThrow(/disposed CompilerApi instance/);
    });

    test('should replace queryFactory with disposed proxy after dispose', async () => {
      await compilerApi.getCompilers();

      compilerApi.dispose();

      // Try to access queryFactory - should throw
      const queryFactory = compilerApi.getQueryFactoryProperty();

      expect(() => queryFactory.createQuery).toThrow(/disposed CompilerApi instance/);
    });

    test('should drop cached GraphQL schemas on dispose', async () => {
      const mockSchema = {} as any;
      compilerApi.setGraphQLSchema('compiler-id', mockSchema);

      expect(compilerApi.getGraphQLSchema('compiler-id')).toBe(mockSchema);
      expect(compilerApi.getGraphQLSchema('other-compiler-id')).toBeUndefined();

      compilerApi.dispose();

      expect(compilerApi.getGraphQLSchema('compiler-id')).toBeUndefined();
    });

    test('should be safe to call dispose multiple times', async () => {
      await compilerApi.getCompilers();

      compilerApi.dispose();
      compilerApi.dispose();
      compilerApi.dispose();

      // Should still throw on access
      const compilers = compilerApi.getCompilersProperty();

      expect(() => compilers.cubeEvaluator).toThrow(/disposed CompilerApi instance/);
    });
  });

  describe('getSql cache', () => {
    const model = (values: string) => `
cubes:
  - name: orders
    sql: SELECT * FROM orders
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: created_at
        sql: created_at
        type: time
    measures:
      - name: amount
        sql: amount
        type: sum
      - name: amount_in_range
        multi_stage: true
        type: number
        sql: "{amount}"
        filter:
          include:
            - member: orders.created_at
              operator: inDateRange
              values: ${values}
  - name: customers
    sql: SELECT * FROM customers
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
    measures:
      - name: count
        type: count
  - name: shops
    sql: SELECT * FROM shops
    joins:
      - name: orders
        alias: latest_order
        sql: "{CUBE}.latest_order_id = {latest_order}.id"
        relationship: many_to_one
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true

views:
  - name: orders_view
    cubes:
      - join_path: orders
        includes:
          - amount_in_range
`;

    const compilerApiFor = (values: string) => new CompilerApi(
      {
        localPath: () => '/mock/path',
        dataSchemaFiles: () => Promise.resolve([{ fileName: 'orders.yml', content: model(values) }]),
      },
      async () => 'postgres',
      {
        logger: () => {}, // eslint-disable-line @typescript-eslint/no-empty-function
        sqlCache: true,
      }
    );

    const sqlInTwoMinutes = async (compilerApi: CompilerApi, measure = 'orders.amount_in_range') => {
      const query: any = { measures: [measure], timezone: 'UTC' };
      const now = jest.spyOn(Date, 'now').mockReturnValue(Date.UTC(2026, 9, 7, 12, 0, 10));

      try {
        const first = await compilerApi.getSql(query);
        const sameMinute = await compilerApi.getSql(query);
        now.mockReturnValue(Date.UTC(2026, 9, 7, 12, 1, 10));
        const nextMinute = await compilerApi.getSql(query);
        return { first, sameMinute, nextMinute };
      } finally {
        now.mockRestore();
        compilerApi.dispose();
      }
    };

    test('a relative date range in the data model is compiled again in the next minute', async () => {
      const { first, sameMinute, nextMinute } = await sqlInTwoMinutes(compilerApiFor('[today]'));
      expect(sameMinute).toBe(first);
      expect(nextMinute).not.toBe(first);
    });

    test('a view over a relative date range is compiled again in the next minute', async () => {
      const { first, nextMinute } = await sqlInTwoMinutes(compilerApiFor('[today]'), 'orders_view.amount_in_range');
      expect(nextMinute).not.toBe(first);
    });

    test('a cube instance over a relative date range is compiled again in the next minute', async () => {
      const { first, nextMinute } = await sqlInTwoMinutes(compilerApiFor('[today]'), 'shops.latest_order.amount_in_range');
      expect(nextMinute).not.toBe(first);
    });

    test('a cube without relative date ranges keeps the cached SQL', async () => {
      const { first, nextMinute } = await sqlInTwoMinutes(compilerApiFor('[today]'), 'customers.count');
      expect(nextMinute).toBe(first);
    });

    test('absolute date ranges keep the cached SQL', async () => {
      const { first, nextMinute } = await sqlInTwoMinutes(compilerApiFor('["2026-10-01", "2026-10-07"]'));
      expect(nextMinute).toBe(first);
    });

    describe('refresh keys across a DST switch', () => {
      // America/Los_Angeles leaves daylight saving time at 2026-11-01T09:00Z
      const sqlAt = async (
        compilerApi: CompilerApi,
        times: string[],
        query: any = { measures: ['customers.count'], timezone: 'America/Los_Angeles' },
      ) => {
        const results = [];

        try {
          for (const time of times) {
            jest.useFakeTimers({ now: new Date(time), doNotFake: ['nextTick', 'setImmediate', 'setTimeout', 'clearTimeout', 'setInterval', 'clearInterval', 'queueMicrotask'] });
            results.push(await compilerApi.getSql(query));
            jest.useRealTimers();
          }
          return results;
        } finally {
          jest.useRealTimers();
          compilerApi.dispose();
        }
      };

      test('SQL cached before the switch is rendered again with the new UTC offset', async () => {
        const [before, after] = await sqlAt(
          compilerApiFor('["2026-10-01", "2026-10-07"]'),
          ['2026-10-31T12:00:00Z', '2026-11-02T12:00:00Z'],
        );
        expect(before.cacheKeyQueries[0][0]).toContain('-25200');
        expect(after.cacheKeyQueries[0][0]).toContain('-28800');
      });

      test('a cube refresh key with its own time zone is rendered again for a UTC query', async () => {
        const compilerApi = new CompilerApi(
          {
            localPath: () => '/mock/path',
            dataSchemaFiles: () => Promise.resolve([{
              fileName: 'events.yml',
              content: `
cubes:
  - name: events
    sql: SELECT * FROM events
    refresh_key:
      every: "0 0 * * *"
      timezone: America/Los_Angeles
    measures:
      - name: count
        type: count
`,
            }]),
          },
          async () => 'postgres',
          { logger: () => {}, sqlCache: true }, // eslint-disable-line @typescript-eslint/no-empty-function
        );
        const [before, after] = await sqlAt(
          compilerApi,
          ['2026-10-31T12:00:00Z', '2026-11-02T12:00:00Z'],
          { measures: ['events.count'], timezone: 'UTC' },
        );
        expect(before.cacheKeyQueries[0][0]).toContain('-25200');
        expect(after.cacheKeyQueries[0][0]).toContain('-28800');
      });

      test('SQL is kept while the UTC offset stays the same', async () => {
        const [first, second] = await sqlAt(
          compilerApiFor('["2026-10-01", "2026-10-07"]'),
          ['2026-11-02T12:00:00Z', '2026-11-03T12:00:00Z'],
        );
        expect(second).toBe(first);
      });
    });

    // Counts the queries planned, which is most of the cost of getSql
    class PlanCountingCompilerApi extends CompilerApi {
      public plans = 0;

      public failures = 0;

      protected async createSqlGenerator(compilers: Compilers, query: any) {
        this.plans++;
        if (this.failures > 0) {
          this.failures--;
          throw new Error('planning failed');
        }
        return super.createSqlGenerator(compilers, query);
      }
    }

    const countingCompilerApi = () => new PlanCountingCompilerApi(
      {
        localPath: () => '/mock/path',
        dataSchemaFiles: () => Promise.resolve([{ fileName: 'orders.yml', content: model('["2026-10-01", "2026-10-07"]') }]),
      },
      async () => 'postgres',
      {
        logger: () => {}, // eslint-disable-line @typescript-eslint/no-empty-function
        sqlCache: true,
      }
    );

    test('reuses the SQL of another request without planning the query again', async () => {
      const compilerApi = countingCompilerApi();

      try {
        const query = (requestId: string): any => ({ measures: ['customers.count'], timezone: 'UTC', requestId });
        const first = await compilerApi.getSql(query('request-1'), { requestId: 'request-1' });
        const second = await compilerApi.getSql(query('request-2'), { requestId: 'request-2' });
        expect(second).toBe(first);
        expect(compilerApi.plans).toBe(1);
      } finally {
        compilerApi.dispose();
      }
    });

    test('collects the member names of a query once across requests', async () => {
      const compilerApi = countingCompilerApi();

      try {
        const query = (requestId: string): any => ({
          measures: ['shops.latest_order.amount'],
          dimensions: ['shops.id'],
          timezone: 'UTC',
          requestId,
        });
        const first = await compilerApi.getQueryMemberNames(query('request-1'), 'request-1');
        const second = await compilerApi.getQueryMemberNames(query('request-2'), 'request-2');
        expect(second).toBe(first);
        expect(compilerApi.plans).toBe(1);
        // The same members the SQL reads
        const sql = await compilerApi.getSql(query('request-3'));
        expect([...first].sort()).toEqual([...sql.memberNames].sort());
      } finally {
        compilerApi.dispose();
      }
    });

    test('plans the query again after a failure', async () => {
      const compilerApi = countingCompilerApi();
      compilerApi.failures = 1;

      try {
        const query: any = { measures: ['customers.count'], timezone: 'UTC' };
        await expect(compilerApi.getSql(query)).rejects.toThrow('planning failed');
        const sql = await compilerApi.getSql(query);
        expect(sql.sql[0]).toContain('customers');
        expect(compilerApi.plans).toBe(2);
      } finally {
        compilerApi.dispose();
      }
    });
  });

  describe('access policy', () => {
    const model = `
cubes:
  - name: orders
    sql: SELECT * FROM orders
    joins:
      - name: customers
        sql: "{CUBE}.customer_id = {customers.id}"
        relationship: many_to_one
      - name: users
        alias: customer
        relationship: many_to_one
        sql: "{CUBE}.customer_id = {customer.id}"
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: status
        sql: status
        type: string
      - name: status_copy
        sql: "{status}"
        type: string
      - name: region
        sql: region
        type: string
    measures:
      - name: count
        type: count
        drill_queries:
          - name: by_status
            members: [status, count]
          - name: by_region
            members: [region, count]
          - name: filtered_by_status
            members: [region, count]
            filters: [{ member: status, operator: equals, values: [completed] }]
          - name: by_customer_city
            members: [customer.city, count]
    access_policy:
      - group: admin
        member_level:
          includes: "*"
      - group: basic
        member_level:
          includes:
            - region
            - count
      - group: mixed
        member_level:
          includes: [region, status_copy]
        row_level:
          allow_all: true
      - group: join_view
        member_level:
          includes: []
        row_level:
          filters:
            - member: "{CUBE}.id"
              operator: equals
              values: ["1"]
      - group: mixed
        member_level:
          includes: [status]
        row_level:
          filters:
            - member: "{CUBE}.id"
              operator: equals
              values: ["1"]

  - name: customers
    sql_table: customers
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
    access_policy:
      - group: join_view
        member_level:
          includes: []
        row_level:
          filters:
            - member: "{CUBE}.city"
              operator: equals
              values: [Berlin]
      - group: mixed
        member_level:
          includes: [id, city]
        row_level:
          allow_all: true
      - group: mixed
        member_level:
          includes: [email]
        row_level:
          filters:
            - member: "{CUBE}.city"
              operator: equals
              values: [Berlin]

  - name: users
    sql: SELECT * FROM users
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: city
        sql: city
        type: string
    access_policy:
      - group: admin
        member_level:
          includes: "*"
      - group: basic
        member_level:
          includes:
            - id

views:
  - name: orders_view
    cubes:
      - join_path: orders
        includes: [region, status, id, count]
      - join_path: orders.customers
        prefix: true
        includes: [city]
  - name: regional_orders_view
    cubes:
      - join_path: orders
        includes: [region, status]
    access_policy:
      - group: mixed
        member_level:
          includes: [region]
        row_level:
          filters:
            - member: "{CUBE}.region"
              operator: equals
              values: [EU]
  - name: outer_orders_view
    cubes:
      - join_path: regional_orders_view
        includes: [region, status]
`;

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
          contextToGroups: (context: any) => context.securityContext.groups,
        }
      );
    });

    afterEach(() => {
      compilerApi.dispose();
    });

    const meta = (requestId: string, groups: string[], extra: Record<string, unknown> = {}) => compilerApi.metaConfig(
      { requestId, securityContext: { groups, ...extra } } as any,
      { includeCompilerId: true }
    );
    const visible = (result: any) => result.cubes[0].config.dimensions
      .filter((d: any) => d.isVisible)
      .map((d: any) => d.name);

    test('reuses the visibility of another request with the same applicable policies', async () => {
      const first = await meta('request-1', ['basic']);
      const second = await meta('request-2', ['basic'], { email: 'someone@example.com' });
      expect(second.cubes).toBe(first.cubes);
      expect(second.compilerId).toBe(first.compilerId);
      expect(visible(first)).toEqual(['orders.region']);
    });

    test('resolves the groups of a request once, whatever number of cubes have access policies', async () => {
      const cubeWithPolicy = (name: string) => `
  - name: ${name}
    sql: SELECT * FROM ${name}
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
    measures:
      - name: count
        type: count
    access_policy:
      - group: basic
        member_level:
          includes: "*"
`;
      const contextToGroups = jest.fn((context: any) => context.securityContext.groups);
      const api = new CompilerApi(
        {
          localPath: () => '/mock/path',
          dataSchemaFiles: () => Promise.resolve([{
            fileName: 'cubes.yml',
            content: `cubes:${['a', 'b', 'c', 'd'].map(cubeWithPolicy).join('')}`,
          }]),
        },
        async () => 'postgres',
        {
          logger: () => {}, // eslint-disable-line @typescript-eslint/no-empty-function
          contextToGroups,
        }
      );

      try {
        await api.metaConfig({ requestId: 'request-1', securityContext: { groups: ['basic'] } } as any, {});
        expect(contextToGroups).toHaveBeenCalledTimes(1);

        await api.metaConfig({ requestId: 'request-2', securityContext: { groups: ['basic'] } } as any, {});
        expect(contextToGroups).toHaveBeenCalledTimes(2);
      } finally {
        api.dispose();
      }
    });

    test('patches another set of applicable policies on its own', async () => {
      const basic = await meta('request-1', ['basic']);
      const admin = await meta('request-2', ['admin']);
      expect(visible(admin)).toEqual(['orders.status', 'orders.status_copy', 'orders.region']);
      expect(visible(basic)).toEqual(['orders.region']);
      expect(admin.compilerId).not.toBe(basic.compilerId);
    });

    describe('row grants for joins through views', () => {
      const applyRls = async (members: Partial<NormalizedQuery>, groups = ['join_view']) => {
        const query: NormalizedQuery = { measures: [], dimensions: [], filters: [], timezone: 'UTC', ...members };
        return compilerApi.applyRowLevelSecurity(query, query, { securityContext: { groups }, requestId: 'test' });
      };

      test('allows a view over private cubes while retaining both cubes row filters', async () => {
        const { query, denied } = await applyRls({
          measures: ['orders_view.count'], dimensions: ['orders_view.customers_city'],
        });
        expect(denied).toBe(false);
        expect(JSON.stringify(query.filters)).toContain('"member":"orders.id","operator":"equals","values":["1"]');
        expect(JSON.stringify(query.filters)).toContain('"member":"customers.city","operator":"equals","values":["Berlin"]');
        const { sql } = await compilerApi.getSql(query);
        expect(sql[0]).toContain('"orders".customer_id = "customers".id');
        expect(sql[1]).toEqual(['1', 'Berlin']);
      });

      test('does not grant direct access to a private join key', async () => {
        const { denied } = await applyRls({
          measures: ['orders_view.count'], dimensions: ['orders_view.customers_city', 'customers.id'],
        });
        expect(denied).toBe(true);
      });

      test('retains a direct member row filter when the same cube is joined through a view', async () => {
        const { query, denied } = await applyRls({
          dimensions: ['orders_view.region', 'orders_view.customers_city', 'customers.email'],
        }, ['mixed']);
        expect(denied).toBe(false);
        const { sql } = await compilerApi.getSql(query);
        expect(sql[0]).toContain('"customers".city = $1');
        expect(sql[1]).toEqual(['Berlin']);
      });

      test('does not reuse the view exemption for a later query reading a join key directly', async () => {
        const members = { measures: ['orders_view.count'], dimensions: ['orders_view.customers_city'] };
        expect((await applyRls(members)).denied).toBe(false);
        expect((await applyRls({ ...members, dimensions: [...members.dimensions, 'customers.id'] })).denied).toBe(true);
      });
    });

    describe('row grants for mixed view and base members', () => {
      const context = { securityContext: { groups: ['mixed'] }, requestId: 'test' };
      const rowFilter = { member: 'orders.id', operator: 'equals', values: ['1'] };

      const applyRls = async (dimensions: string[], filters: any[] = []) => {
        const query: NormalizedQuery = { measures: [], dimensions, filters, timezone: 'UTC' };
        return compilerApi.applyRowLevelSecurity(query, query, context);
      };

      test.each([
        ['orders.status'],
        ['orders.status', 'orders.region'],
        ['orders.status', 'orders_view.region'],
        ['orders_view.region', 'orders.status'],
        ['orders_view.status', 'orders.status'],
        ['orders.status_copy', 'orders_view.region'],
      ].map(dimensions => ({ dimensions })))('retains the row filter for $dimensions', async ({ dimensions }) => {
        const { query, denied } = await applyRls(dimensions);
        expect(denied).toBe(false);
        expect(JSON.stringify(query.filters)).toContain(JSON.stringify(rowFilter));
        const { sql } = await compilerApi.getSql(query);
        expect(sql[0]).toContain('"orders".id = $1');
        expect(sql[1]).toEqual(['1']);
      });

      test('enforces a direct member used only in a nested filter', async () => {
        const { query, denied } = await applyRls(['orders_view.region'], [{
          or: [{ member: 'orders.status', operator: 'contains', values: ['completed'] }],
        }]);
        expect(denied).toBe(false);
        expect(JSON.stringify(query.filters)).toContain(JSON.stringify(rowFilter));
      });

      test('does not grant a hidden direct member because a view exposes it', async () => {
        const { denied } = await applyRls(['orders_view.id', 'orders.id']);
        expect(denied).toBe(true);
      });

      test('preserves member access through a view', async () => {
        const { query, denied } = await applyRls(['orders_view.id']);
        expect(denied).toBe(false);
        expect(query.filters).toEqual([]);
      });

      test('intersects the view policy with the directly accessed member policy', async () => {
        const { query, denied } = await applyRls(['regional_orders_view.region', 'orders.status']);
        expect(denied).toBe(false);
        const { sql } = await compilerApi.getSql(query);
        expect(sql[0]).toContain('"orders".region = $1');
        expect(sql[0]).toContain('"orders".id = $2');
        expect(sql[1]).toEqual(['EU', '1']);
      });

      test('a view-only query does not change the grants of a later mixed query', async () => {
        expect((await applyRls(['orders_view.status'])).query.filters).toEqual([]);
        const { query, denied } = await applyRls(['orders_view.status', 'orders.status']);
        expect(denied).toBe(false);
        expect(JSON.stringify(query.filters)).toContain(JSON.stringify(rowFilter));
      });

      test('applies the inner view row filter when reading through an outer view', async () => {
        const { query, denied } = await applyRls(['outer_orders_view.region']);
        expect(denied).toBe(false);
        const { sql } = await compilerApi.getSql(query);
        expect(sql[0]).toContain('"orders".region = $1');
        expect(sql[1]).toEqual(['EU']);
      });

      test('exposes a member the outer view includes, with the inner view row filter', async () => {
        const { query, denied } = await applyRls(['outer_orders_view.status']);
        expect(denied).toBe(false);
        const { sql } = await compilerApi.getSql(query);
        expect(sql[0]).toContain('"orders".region = $1');
        expect(sql[1]).toEqual(['EU']);
      });
    });

    test('offers only the drill queries whose members the user can access', async () => {
      const drillQueryNames = (result: any) => result.cubes[0].config.measures[0].drillQueries
        .map((q: any) => q.name);

      // `orders.customer.city` goes through a join alias and is checked as `users.city`
      expect(drillQueryNames(await meta('request-1', ['admin'])))
        .toEqual(['by_status', 'by_region', 'filtered_by_status', 'by_customer_city']);
      expect(drillQueryNames(await meta('request-2', ['basic']))).toEqual(['by_region']);
    });
  });

  describe('model context', () => {
    const repository: SchemaFileRepository = {
      localPath: () => '/mock/path',
      dataSchemaFiles: () => Promise.resolve([
        {
          fileName: 'cubes.js',
          content: `
            cube('pg_orders', {
              sql: 'SELECT * FROM orders',
              measures: { count: { type: 'count' } },
              dimensions: { status: { sql: 'status', type: 'string' } },
            });
            cube('bq_orders', {
              sql: 'SELECT * FROM orders',
              dataSource: 'bigquery',
              measures: { count: { type: 'count' } },
              dimensions: { status: { sql: 'status', type: 'string' } },
            });
          `
        }
      ])
    };

    let compilerApi: CompilerApi;
    let sqlTemplates: jest.SpyInstance;

    beforeEach(() => {
      compilerApi = new CompilerApi(
        repository,
        // Unlike MysqlQuery, BigqueryQuery doesn't read its data source when constructed
        async ({ dataSource }) => (dataSource === 'bigquery' ? 'bigquery' : 'postgres'),
        {
          logger: () => {}, // eslint-disable-line @typescript-eslint/no-empty-function
          sqlCache: false,
        }
      );
      sqlTemplates = jest.spyOn(BaseQuery.prototype, 'sqlTemplates');
    });

    afterEach(() => {
      sqlTemplates.mockRestore();
      compilerApi.dispose();
    });

    const sql = async (cube: string) => (await compilerApi.getSql(
      { measures: [`${cube}.count`], dimensions: [`${cube}.status`], timezone: 'UTC' } as any
    )).sql[0];

    test('renders each data source in its own dialect', async () => {
      const pg = await sql('pg_orders');
      const bq = await sql('bq_orders');

      expect(pg).toContain('"pg_orders".status');
      expect(bq).toContain('`bq_orders`.status');
      expect(await sql('pg_orders')).toEqual(pg);
      expect(await sql('bq_orders')).toEqual(bq);
    });

    test('compiles the templates of a data source once per model', async () => {
      await sql('pg_orders');
      await sql('bq_orders');
      const calls = sqlTemplates.mock.calls.length;
      expect(calls).toBeGreaterThan(0);

      await sql('pg_orders');
      await sql('bq_orders');

      expect(sqlTemplates).toHaveBeenCalledTimes(calls);
    });

    test('renders a data source in its own dialect class when the dbType is the same', async () => {
      class BacktickPostgresQuery extends PostgresQuery {
        public sqlTemplates() {
          const templates = super.sqlTemplates();
          templates.quotes.identifiers = '`';
          templates.quotes.escape = '\\`';
          return templates;
        }
      }

      const api = new CompilerApi(
        {
          localPath: () => '/mock/path',
          dataSchemaFiles: () => Promise.resolve([{
            fileName: 'cubes.js',
            content: `
              cube('pg_orders', {
                sql: 'SELECT * FROM orders',
                measures: { count: { type: 'count' } },
                dimensions: { status: { sql: 'status', type: 'string' } },
              });
              cube('analytics_orders', {
                sql: 'SELECT * FROM orders',
                dataSource: 'analytics',
                measures: { count: { type: 'count' } },
                dimensions: { status: { sql: 'status', type: 'string' } },
              });
            `
          }]),
        },
        async () => 'postgres',
        {
          logger: () => {}, // eslint-disable-line @typescript-eslint/no-empty-function
          sqlCache: false,
          dialectClass: ({ dataSource }) => (dataSource === 'analytics' ? BacktickPostgresQuery : undefined) as typeof BaseQuery,
        }
      );
      const apiSql = async (cube: string) => (await api.getSql(
        { measures: [`${cube}.count`], dimensions: [`${cube}.status`], timezone: 'UTC' } as any
      )).sql[0];

      try {
        // Either one first must not leave its templates to the other
        expect(await apiSql('analytics_orders')).toContain('`analytics_orders`.status');
        expect(await apiSql('pg_orders')).toContain('"pg_orders".status');
        expect(await apiSql('analytics_orders')).toContain('`analytics_orders`.status');
      } finally {
        api.dispose();
      }
    });

    // Without an external dialect, a query renders its external pre-aggregations in its
    // own dialect, so those templates must stay apart per data source
    test('renders external pre-aggregations of each data source in its own dialect', async () => {
      const api = new CompilerApi(
        {
          localPath: () => '/mock/path',
          dataSchemaFiles: () => Promise.resolve([{
            fileName: 'cubes.js',
            content: `
              cube('pg_orders', {
                sql: 'SELECT * FROM orders',
                measures: { count: { type: 'count' } },
                dimensions: { status: { sql: 'status', type: 'string' } },
                preAggregations: { byStatus: { measures: [CUBE.count], dimensions: [CUBE.status], external: true } },
              });
              cube('bq_orders', {
                sql: 'SELECT * FROM orders',
                dataSource: 'bigquery',
                measures: { count: { type: 'count' } },
                dimensions: { status: { sql: 'status', type: 'string' } },
                preAggregations: { byStatus: { measures: [CUBE.count], dimensions: [CUBE.status], external: true } },
              });
            `
          }]),
        },
        async ({ dataSource }) => (dataSource === 'bigquery' ? 'bigquery' : 'postgres'),
        {
          logger: () => {}, // eslint-disable-line @typescript-eslint/no-empty-function
          sqlCache: false,
        }
      );
      const apiSql = async (cube: string) => {
        const result = await api.getSql(
          { measures: [`${cube}.count`], dimensions: [`${cube}.status`], timezone: 'UTC' } as any
        );
        expect(result.preAggregations.map((p: any) => p.preAggregationId)).toEqual([`${cube}.byStatus`]);
        return result.sql[0];
      };

      try {
        expect(await apiSql('pg_orders')).toContain('"pg_orders__status"');
        expect(await apiSql('bq_orders')).toContain('`bq_orders__status`');
      } finally {
        api.dispose();
      }
    });
  });

  describe('getSql', () => {
    const repository: SchemaFileRepository = {
      localPath: () => '/mock/path',
      dataSchemaFiles: () => Promise.resolve([
        {
          fileName: 'visits.js',
          content: `
            cube('visits', {
              sql: "SELECT 1 AS id, 'a' AS source, 'b' AS browser",
              measures: { count: { type: 'count' } },
              dimensions: {
                id: { sql: 'id', type: 'number', primaryKey: true },
                source: { sql: 'source', type: 'string' },
                browser: { sql: 'browser', type: 'string' },
              },
              preAggregations: {
                bySource: { measures: [CUBE.count], dimensions: [CUBE.source] },
              },
            });
          `
        }
      ])
    };

    let compilerApi: CompilerApi;
    let matchOnlyRun: jest.SpyInstance;

    beforeEach(() => {
      compilerApi = new CompilerApi(repository, async () => 'postgres', {
        logger: () => {}, // eslint-disable-line @typescript-eslint/no-empty-function
        externalDbType: 'cubestore',
      });
      matchOnlyRun = jest.spyOn(BaseQuery.prototype, 'findPreAggregationForQueryRust');
    });

    afterEach(() => {
      matchOnlyRun.mockRestore();
      compilerApi.dispose();
    });

    const getSql = (dimension: string, options = {}) => compilerApi.getSql(
      { measures: ['visits.count'], dimensions: [dimension], timezone: 'UTC' } as any,
      options,
    );

    // Tesseract matches pre-aggregations while building the SQL, so a separate match-only
    // planner run would only repeat that work
    test('takes the pre-aggregation match from the build on a hit', async () => {
      const result = await getSql('visits.source');

      expect(result.external).toEqual(true);
      expect(result.preAggregations.map((p: any) => p.preAggregationId)).toEqual(['visits.bySource']);
      expect(matchOnlyRun).not.toHaveBeenCalled();
    });

    test('takes the pre-aggregation match from the build on a miss', async () => {
      const result = await getSql('visits.browser');

      expect(result.external).toEqual(false);
      expect(result.preAggregations).toEqual([]);
      expect(matchOnlyRun).not.toHaveBeenCalled();
    });

    test('renders the external pre-aggregation and the data source in their own dialects', async () => {
      const filtered = (dimension: string) => compilerApi.getSql({
        measures: ['visits.count'],
        dimensions: [dimension],
        filters: [{ member: dimension, operator: 'equals', values: ['a'] }],
        timezone: 'UTC',
      } as any);

      const hit = (await filtered('visits.source')).sql[0];
      const miss = (await filtered('visits.browser')).sql[0];

      expect(hit).toContain('= ?');
      expect(miss).toContain('= $1');
      expect((await filtered('visits.source')).sql[0]).toEqual(hit);
    });

    test('fetches the templates of each dialect once, pre-aggregation SQL included', async () => {
      const sqlTemplates = jest.spyOn(BaseQuery.prototype, 'sqlTemplates');
      try {
        const result = await getSql('visits.source');

        expect(result.preAggregations[0].loadSql[0]).toContain('"visits".source');
        expect(sqlTemplates.mock.contexts.map((query: any) => query.constructor.name).sort())
          .toEqual(['CubeStoreQuery', 'PostgresQuery']);
      } finally {
        sqlTemplates.mockRestore();
      }
    });

    test('matches once without a build for preAggregationsOnly', async () => {
      const result = await getSql('visits.source', { preAggregationsOnly: true });

      expect(result.sql).toBeNull();
      expect(result.preAggregations.map((p: any) => p.preAggregationId)).toEqual(['visits.bySource']);
      expect(matchOnlyRun).toHaveBeenCalledTimes(1);
    });
  });

  describe('getSqlGenerator data source', () => {
    // `analytics` has its own dbType, so it needs its own dialect
    const model = `
      cube('pg_orders', {
        sql: 'SELECT * FROM orders',
        measures: { count: { type: 'count' } },
        dimensions: {
          id: { sql: 'id', type: 'number', primaryKey: true },
          status: { sql: 'status', type: 'string' },
        },
        preAggregations: {
          byStatus: { measures: [CUBE.count], dimensions: [CUBE.status], external: true },
          joined: {
            type: 'rollupJoin',
            measures: [CUBE.count],
            dimensions: [bq_customers.name],
            rollups: [pg_orders.byStatus, bq_customers.byName],
            external: true,
          },
        },
        joins: {
          bq_customers: { relationship: 'many_to_one', sql: \`\${CUBE.status} = \${bq_customers.name}\` },
        },
      });

      cube('bq_customers', {
        sql: 'SELECT * FROM customers',
        dataSource: 'analytics',
        measures: { count: { type: 'count' } },
        dimensions: {
          id: { sql: 'id', type: 'number', primaryKey: true },
          name: { sql: 'name', type: 'string' },
        },
        preAggregations: {
          byName: { dimensions: [CUBE.name], external: true },
        },
      });

      cube('bq_orders', {
        sql: 'SELECT * FROM orders',
        dataSource: 'analytics',
        measures: { count: { type: 'count' } },
        dimensions: {
          id: { sql: 'id', type: 'number', primaryKey: true },
          customer_id: { sql: 'customer_id', type: 'number' },
          status: { sql: 'status', type: 'string' },
          customer_name: { sql: \`\${bq_customers.name}\`, type: 'string' },
        },
        joins: {
          bq_customers: { relationship: 'many_to_one', sql: \`\${CUBE}.customer_id = \${bq_customers.id}\` },
        },
      });

      cube('bq_masked', {
        sql: 'SELECT * FROM masked',
        dataSource: 'analytics',
        dimensions: {
          id: { sql: 'id', type: 'number', primaryKey: true },
          status: { sql: \`\${pg_orders.status}\`, type: 'string', mask: 'hidden' },
        },
      });

      view('bq_view', {
        cubes: [
          { join_path: bq_orders, includes: ['count', 'status'] },
          { join_path: bq_orders.bq_customers, prefix: true, includes: ['name'] },
        ],
      });
    `;

    let compilerApi: CompilerApi;
    let builds: jest.SpyInstance;

    beforeEach(() => {
      compilerApi = new CompilerApi(
        {
          localPath: () => '/mock/path',
          dataSchemaFiles: () => Promise.resolve([{ fileName: 'model.js', content: model }]),
        },
        async ({ dataSource }) => (dataSource === 'analytics' ? 'bigquery' : 'postgres'),
        {
          logger: () => {}, // eslint-disable-line @typescript-eslint/no-empty-function
          externalDbType: 'cubestore',
          sqlCache: false,
        }
      );
      builds = jest.spyOn(compilerApi, 'createQueryByDataSource');
    });

    afterEach(() => {
      builds.mockRestore();
      compilerApi.dispose();
    });

    const generate = async (query: Record<string, unknown>) => {
      const { sqlGenerator, compilers } = await compilerApi.getSqlGenerator({ timezone: 'UTC', ...query } as any);
      const [sql] = compilers.compiler.withQuery(sqlGenerator, () => sqlGenerator.buildSqlAndParams());
      const dataSource = compilers.compiler.withQuery(sqlGenerator, () => sqlGenerator.dataSource);
      return { sqlGenerator, sql, dataSource };
    };

    // Built straight in the right dialect, so it plans the query itself
    const generateWithoutPlan = async (query: Record<string, unknown>, dataSource: string) => {
      const compilers = await compilerApi.getCompilers();
      const sqlGenerator = await compilerApi.createQueryByDataSource(compilers, { timezone: 'UTC', ...query }, dataSource);
      const [sql] = compilers.compiler.withQuery(sqlGenerator, () => sqlGenerator.buildSqlAndParams());
      return sql;
    };

    const builtDataSources = () => builds.mock.calls.map(([, , dataSource]) => dataSource);

    describe.each([true, false])('useNativeSqlPlanner: %s', (useNativeSqlPlanner) => {
      test.each([
        ['member SQL that references another cube', {
          measures: ['bq_orders.count'],
          dimensions: ['bq_orders.customer_name'],
        }],
        ['a view', {
          measures: ['bq_view.count'],
          dimensions: ['bq_view.bq_customers_name'],
        }],
        ['a cube it only filters by', {
          measures: ['bq_orders.count'],
          filters: [{
            or: [
              { member: 'bq_customers.name', operator: 'equals', values: ['a'] },
              { member: 'bq_orders.status', operator: 'set' },
            ],
          }],
        }],
      ])('builds a query on %s once, in its data source\'s dialect from the plan', async (_, query) => {
        const { sqlGenerator, sql, dataSource } = await generate({ ...query, useNativeSqlPlanner });

        expect(sqlGenerator.constructor.name).toEqual('BigqueryQuery');
        expect(dataSource).toEqual('analytics');
        expect(builtDataSources()).toEqual(['analytics']);
        expect(builds.mock.calls[0][1].plan.dataSource).toEqual('analytics');
        expect(sql).toEqual(await generateWithoutPlan({ ...query, useNativeSqlPlanner }, 'analytics'));
      });
    });

    test('looks up the dbType of the planned data source only', async () => {
      // Compiling looks up the dbType of every data source, once
      await compilerApi.getCompilers();
      const dbTypes = jest.spyOn(compilerApi, 'getDbType');
      await compilerApi.getSqlGenerator({ measures: ['bq_orders.count'] } as any);

      expect(dbTypes.mock.calls).toEqual([['analytics']]);
    });

    test('builds a query on a masked member, which reads only its own cube, in its dialect', async () => {
      const { sqlGenerator } = await compilerApi.getSqlGenerator({
        dimensions: ['bq_masked.status'],
        maskedMembers: [{ member: 'bq_masked.status' }],
      } as any);

      expect(sqlGenerator.constructor.name).toEqual('BigqueryQuery');
      expect(builtDataSources()).toEqual(['analytics']);
    });

    test('builds a rollupJoin query across data sources once, in the first one\'s dialect', async () => {
      const { sqlGenerator, sql, dataSource } = await generate({
        measures: ['pg_orders.count'],
        dimensions: ['bq_customers.name'],
      });

      expect(sqlGenerator.constructor.name).toEqual('PostgresQuery');
      expect(dataSource).toEqual('default');
      expect(sql).toContain('pg_orders_by_status');
      expect(builtDataSources()).toEqual(['default']);
    });

    test('builds a query without members in the default data source', async () => {
      const { sqlGenerator } = await compilerApi.getSqlGenerator({} as any);

      expect(sqlGenerator.constructor.name).toEqual('PostgresQuery');
      expect(builtDataSources()).toEqual(['default']);
    });

    // The api-gateway builds those to initialize the SQL API of each data source
    test('builds a query without members in the given data source', async () => {
      const compilers = await compilerApi.getCompilers();
      const sqlGenerator = await compilerApi.createQueryByDataSource(compilers, {}, 'analytics');

      expect(sqlGenerator.constructor.name).toEqual('BigqueryQuery');
    });

    // The rollup's own query is built in its cube's data source, which the joined cube is not in
    test('rejects a rollup that joins a cube of another data source', async () => {
      const api = new CompilerApi(
        {
          localPath: () => '/mock/path',
          dataSchemaFiles: () => Promise.resolve([{
            fileName: 'cubes.js',
            content: `
              cube('orders', {
                sql: 'SELECT * FROM orders',
                joins: { users: { relationship: 'many_to_one', sql: \`\${CUBE}.user_id = \${users}.id\` } },
                measures: { count: { type: 'count' } },
                dimensions: {
                  id: { sql: 'id', type: 'number', primaryKey: true },
                  user_id: { sql: 'user_id', type: 'number' },
                },
                preAggregations: { byCity: { measures: [CUBE.count], dimensions: [users.city], external: true } },
              });
              cube('users', {
                sql: 'SELECT * FROM users',
                dataSource: 'crm',
                measures: { count: { type: 'count' } },
                dimensions: {
                  id: { sql: 'id', type: 'number', primaryKey: true },
                  city: { sql: 'city', type: 'string' },
                },
              });
            `
          }]),
        },
        async () => 'postgres',
        {
          logger: () => {}, // eslint-disable-line @typescript-eslint/no-empty-function
          externalDbType: 'cubestore',
        }
      );

      try {
        await expect(api.getSql(
          { measures: ['orders.count'], dimensions: ['users.city'], preAggregationId: 'orders.byCity', timezone: 'UTC' } as any,
          { preAggregationsOnly: true },
        )).rejects.toThrow('To join across data sources use rollupJoin with Cube Store');
      } finally {
        api.dispose();
      }
    });
  });

  // BaseQuery throws for these, so planning without a dialect must not reach them
  describe('getSqlGenerator over dialect functions BaseQuery lacks', () => {
    const model = `
      cube('orders', {
        sql: 'SELECT * FROM orders',
        measures: {
          count: { type: 'count' },
          approx_users: { sql: 'user_id', type: 'count_distinct_approx' },
        },
        dimensions: {
          id: { sql: 'id', type: 'number', primaryKey: true },
          created_at: { sql: 'created_at', type: 'time' },
        },
      });
    `;

    let compilerApi: CompilerApi;

    beforeEach(() => {
      compilerApi = new CompilerApi(
        {
          localPath: () => '/mock/path',
          dataSchemaFiles: () => Promise.resolve([{ fileName: 'model.js', content: model }]),
        },
        async () => 'postgres',
        {
          logger: () => {}, // eslint-disable-line @typescript-eslint/no-empty-function
          sqlCache: false,
        }
      );
    });

    afterEach(() => {
      compilerApi.dispose();
    });

    test.each([
      ['an approximate distinct count', { measures: ['orders.approx_users'] }],
      // As the SQL API pushes down `date_trunc('day', orders.created_at)`
      ['a member expression over a time granularity', {
        measures: ['orders.count'],
        dimensions: [{
          cubeName: 'orders',
          name: 'created_at_day',
          expressionName: 'created_at_day',
          expression: (orders: any) => `${orders.created_at.day}`,
          definition: 'created_at.day',
          cubeParams: ['orders'],
        }],
      }],
    ])('builds a query on %s', async (_, query) => {
      const { sqlGenerator, compilers } = await compilerApi.getSqlGenerator({ timezone: 'UTC', ...query } as any);
      const [sql] = compilers.compiler.withQuery(sqlGenerator, () => sqlGenerator.buildSqlAndParams());

      expect(sqlGenerator.constructor.name).toEqual('PostgresQuery');
      expect(sql).toContain('orders');
    });
  });

  describe('createQueryFactory', () => {
    const repository: SchemaFileRepository = {
      localPath: () => '/mock/path',
      dataSchemaFiles: () => Promise.resolve([
        {
          fileName: 'model.js',
          content: `
            cube('orders', {
              sql: 'SELECT * FROM orders',
              measures: { count: { type: 'count' } },
            });
            cube('customers', {
              sql: 'SELECT * FROM customers',
              measures: { count: { type: 'count' } },
            });
            cube('events', {
              sql: 'SELECT * FROM events',
              dataSource: 'events',
              measures: { count: { type: 'count' } },
            });
            cube('sessions', {
              sql: 'SELECT * FROM sessions',
              dataSource: 'events',
              measures: { count: { type: 'count' } },
            });
          `
        }
      ])
    };

    test('resolves the dialect once per data source', async () => {
      const dbType = jest.fn(async ({ dataSource }) => (dataSource === 'events' ? 'mysql' : 'postgres'));
      const compilerApi = new CompilerApi(repository, dbType, {
        logger: () => {}, // eslint-disable-line @typescript-eslint/no-empty-function
      });

      try {
        const compilers = await compilerApi.getCompilers();
        dbType.mockClear();

        const queryFactory = await compilerApi.createQueryFactory(compilers);
        expect(dbType.mock.calls.map(([ctx]) => ctx.dataSource).sort()).toEqual(['default', 'events']);

        expect(queryFactory.createQuery('orders', compilers, {})).toBeInstanceOf(PostgresQuery);
        expect(queryFactory.createQuery('sessions', compilers, {})).toBeInstanceOf(MysqlQuery);
      } finally {
        compilerApi.dispose();
      }
    });
  });
});

describe('CompilerApi leafFilterImplies', () => {
  const repository: SchemaFileRepository = {
    localPath: () => '/mock/path',
    dataSchemaFiles: () => Promise.resolve([]),
  };
  const compilerApi = new CompilerApiTestable(repository, async () => 'postgres', {
    logger: () => {}, // eslint-disable-line @typescript-eslint/no-empty-function
  });

  afterAll(() => compilerApi.dispose());

  const leaf = (operator: string, values: (string | number)[]) => ({ member: 'statements.booked', operator, values });

  test('a range filter with reversed endpoints does not imply the policy range', () => {
    for (const operator of ['inDateRange', 'notInDateRange']) {
      expect(compilerApi.leafFilterImplies(
        leaf(operator, ['2025-03-31', '2025-02-01']),
        leaf(operator, ['2025-02-01', '2025-03-31']),
      )).toBe(false);
      expect(compilerApi.leafFilterImplies(
        leaf(operator, ['2025-02-01', '2025-03-31']),
        leaf(operator, ['2025-02-01', '2025-03-31']),
      )).toBe(true);
    }
  });

  test('date conditions only match the policy byte for byte', () => {
    const policy = leaf('inDateRange', ['2025-02-01', '2025-03-31']);
    const notImplied: [string, any[]][] = [
      ['inDateRange', ['2025-02-10', '2025-02-20']],
      ['inDateRange', ['2025-02-01T00:00:00.000', '2025-03-31T23:59:59.999']],
      ['inDateRange', ['2025-02-01T00:00:00.000Z', '2025-03-31T23:59:59.999Z']],
      ['inDateRange', ['2025-02-01', '2025-03-31', '2025-04-01']],
      ['inDateRange', ['2025-02-01']],
      ['notInDateRange', ['2025-02-01', '2025-03-31']],
      ['onTheDate', ['2025-02-01', '2025-03-31']],
      ['equals', ['2025-02-01', '2025-03-31']],
    ];

    for (const [operator, values] of notImplied) {
      expect(compilerApi.leafFilterImplies(leaf(operator, values), policy)).toBe(false);
    }

    expect(compilerApi.leafFilterImplies(leaf('afterDate', ['2025-03-01']), leaf('afterDate', ['2025-02-01']))).toBe(false);
    expect(compilerApi.leafFilterImplies(leaf('beforeDate', ['2025-02-01']), leaf('beforeOrOnDate', ['2025-02-01']))).toBe(false);
    expect(compilerApi.leafFilterImplies(leaf('gt', ['2025-03-01']), leaf('gt', ['2025-02-01']))).toBe(false);
    expect(compilerApi.leafFilterImplies(leaf('afterDate', ['2025-02-01']), leaf('afterDate', ['2025-02-01']))).toBe(true);
  });

  test('null is not the string "null"', () => {
    expect(compilerApi.leafFilterImplies(leaf('equals', ['null']), leaf('equals', [null] as any))).toBe(false);
    expect(compilerApi.leafFilterImplies(leaf('equals', ['null']), leaf('equals', ['a', null] as any))).toBe(false);
    expect(compilerApi.leafFilterImplies(leaf('notEquals', ['a', 'null']), leaf('notEquals', ['a', null] as any))).toBe(false);
    expect(compilerApi.leafFilterImplies(
      leaf('inDateRange', ['null', 'null']),
      leaf('inDateRange', [null, null] as any),
    )).toBe(false);
    expect(compilerApi.leafFilterImplies(leaf('equals', ['undefined']), leaf('equals', [undefined] as any))).toBe(false);
    expect(compilerApi.leafFilterImplies(leaf('equals', [['a', 'b']] as any), leaf('equals', ['a,b']))).toBe(false);
  });

  test('values that are not an array never imply', () => {
    expect(compilerApi.leafFilterImplies(
      leaf('inDateRange', ['2025-02-01', '2025-03-31']),
      { member: 'statements.booked', operator: 'inDateRange', values: 'last month' },
    )).toBe(false);
  });

  test('numeric bounds only compare plain decimals', () => {
    const loose = ['0x100', '0b1111111', '0o777', '', ' ', 'Infinity', '1e3', ' 200', '+200'];

    for (const value of loose) {
      expect(compilerApi.leafFilterImplies(leaf('gt', [value]), leaf('gt', ['100']))).toBe(false);
    }
    expect(compilerApi.leafFilterImplies(
      leaf('gt', ['9007199254740992']),
      leaf('gt', ['9007199254740993']),
    )).toBe(false);

    expect(compilerApi.leafFilterImplies(leaf('gt', ['200']), leaf('gt', ['100']))).toBe(true);
    expect(compilerApi.leafFilterImplies(leaf('gt', ['100.5']), leaf('gte', ['100']))).toBe(true);
    expect(compilerApi.leafFilterImplies(leaf('lt', ['-3']), leaf('lt', ['-2.5']))).toBe(true);
    expect(compilerApi.leafFilterImplies(leaf('gt', ['50']), leaf('gt', ['100']))).toBe(false);
  });

  test.each<[string, string, boolean[]]>([
    ['gt', 'gt', [false, true, true]],
    ['gt', 'gte', [false, true, true]],
    ['gte', 'gt', [false, false, false]],
    ['gte', 'gte', [false, true, true]],
    ['lt', 'lt', [true, true, false]],
    ['lt', 'lte', [true, true, false]],
    ['lte', 'lt', [false, false, false]],
    ['lte', 'lte', [true, true, false]],
    ['gt', 'lt', [false, false, false]],
    ['gt', 'lte', [false, false, false]],
    ['gte', 'lt', [false, false, false]],
    ['gte', 'lte', [false, false, false]],
    ['lt', 'gt', [false, false, false]],
    ['lt', 'gte', [false, false, false]],
    ['lte', 'gt', [false, false, false]],
    ['lte', 'gte', [false, false, false]],
  ])('query %s versus policy %s at lower, equal and higher bounds', (queryOperator, policyOperator, expected) => {
    const actual = ['10', '20', '30'].map(value => compilerApi.leafFilterImplies(
      leaf(queryOperator, [value]), leaf(policyOperator, ['20']),
    ));
    expect(actual).toEqual(expected);
  });

  test.each<[string, string, boolean, boolean]>([
    ['1', '-1', true, false],
    ['-1', '1', false, true],
    ['0', '-0.1', true, false],
    ['0', '0.1', false, true],
    ['-0.1', '0', false, true],
    ['0.1', '-0', true, false],
  ])('compares query bound %s with policy bound %s across zero', (queryBound, policyBound, lower, upper) => {
    for (const [operator, expected] of [['gt', lower], ['gte', lower], ['lt', upper], ['lte', upper]] as const) {
      expect(compilerApi.leafFilterImplies(
        leaf(operator, [queryBound]), leaf(operator, [policyBound]),
      )).toBe(expected);
    }
  });

  test('numeric bounds compare as numbers of any length', () => {
    const implies = (qOp: string, q: string, tOp: string, t: string) => compilerApi.leafFilterImplies(leaf(qOp, [q]), leaf(tOp, [t]));

    // Number() reads both of these as 9007199254740992.
    expect(implies('gt', '9007199254740993', 'gt', '9007199254740992')).toBe(true);
    expect(implies('lt', '9007199254740992', 'lt', '9007199254740993')).toBe(true);
    expect(implies('lt', '9007199254740993', 'lt', '9007199254740992')).toBe(false);
    expect(implies('gte', '12345678901234567890.123456789013', 'gte', '12345678901234567890.123456789012')).toBe(true);
    expect(implies('gte', '12345678901234567890.123456789011', 'gte', '12345678901234567890.123456789012')).toBe(false);
    expect(implies('lte', '-12345678901234567890.5', 'lte', '-12345678901234567890.4')).toBe(true);
    expect(implies('gt', '-12345678901234567890.5', 'gt', '-12345678901234567890.4')).toBe(false);

    expect(implies('gt', '100', 'gt', '99.999')).toBe(true);
    expect(implies('gt', '0100.50', 'gte', '100.5')).toBe(true);
    expect(implies('gt', '9', 'gt', '10')).toBe(false);
    expect(implies('gt', '-0', 'gt', '0.0')).toBe(true);
    expect(implies('lt', '-9', 'lt', '-10')).toBe(false);
    expect(implies('lt', '-10', 'lt', '-9')).toBe(true);
    expect(implies('gt', '-1', 'gt', '1')).toBe(false);
  });

  test('an inclusive query bound never implies an exclusive policy bound', () => {
    const implies = (qOp: string, q: string, tOp: string, t: string) => compilerApi.leafFilterImplies(leaf(qOp, [q]), leaf(tOp, [t]));

    // The bound is sent untyped and takes the column type: a `real` column runs
    // `amount >= 1.00000001` as `amount >= 1`, which returns the `amount = 1` row.
    expect(implies('gte', '1.00000001', 'gt', '1')).toBe(false);
    expect(implies('lte', '0.99999999', 'lt', '1')).toBe(false);
    expect(implies('gte', '100.004', 'gt', '100')).toBe(false);
    expect(implies('gte', '9007199254740993', 'gt', '9007199254740992')).toBe(false);
    expect(implies('lte', '9007199254740992', 'lt', '9007199254740993')).toBe(false);
    expect(implies('gte', '100.5', 'gt', '100')).toBe(false);
    expect(implies('gte', '200', 'gt', '100')).toBe(false);
    expect(implies('lte', '-3', 'lt', '-2.5')).toBe(false);
    expect(implies('gte', '100', 'gt', '100')).toBe(false);
    expect(implies('lte', '100', 'lt', '100')).toBe(false);

    // Rounding keeps the order of the bounds, so the other pairs still hold.
    expect(implies('gt', '1.00000001', 'gt', '1')).toBe(true);
    expect(implies('gte', '1.00000001', 'gte', '1')).toBe(true);
    expect(implies('gt', '1', 'gte', '1')).toBe(true);
    expect(implies('lt', '1', 'lte', '1')).toBe(true);
  });

  test('numeric bounds only compare on number dimensions', () => {
    // As text '1000' passes `gt '100'` and fails `gt '20'`.
    expect(compilerApi.leafFilterImplies(leaf('gt', ['100']), leaf('gt', ['20']), () => false)).toBe(false);
    expect(compilerApi.leafFilterImplies(leaf('lt', ['-3']), leaf('lt', ['-2.5']), () => false)).toBe(false);
    expect(compilerApi.leafFilterImplies(leaf('gt', ['20']), leaf('gt', ['20']), () => false)).toBe(true);
  });

  test('an empty policy group does not unmask', () => {
    const queryFilters = [leaf('equals', ['a'])];
    expect(compilerApi.queryFiltersImplyFilter(queryFilters, { and: [] })).toBe(false);
    expect(compilerApi.queryFiltersImplyFilter(queryFilters, { or: [] })).toBe(false);
    expect(compilerApi.queryFiltersImplyFilter(queryFilters, {})).toBe(false);
    expect(compilerApi.queryFiltersImplyFilter([{ or: queryFilters }], leaf('equals', ['a']))).toBe(false);
    expect(compilerApi.queryFiltersImplyFilter([{ and: queryFilters }], leaf('equals', ['a']))).toBe(true);
  });

  test('an AND policy requires every condition, including nested conditions on other members', () => {
    const amount = leaf('gt', ['20']);
    const status = { member: 'statements.status', operator: 'equals', values: ['paid'] };
    const country = { member: 'statements.country', operator: 'equals', values: ['NL'] };
    const policy = { and: [amount, { and: [status, country] }] };
    const narrower = leaf('gt', ['100']);

    expect(compilerApi.queryFiltersImplyFilter([narrower], policy)).toBe(false);
    expect(compilerApi.queryFiltersImplyFilter([narrower, status], policy)).toBe(false);
    expect(compilerApi.queryFiltersImplyFilter([{ and: [narrower, { and: [status, country] }] }], policy)).toBe(true);
  });

  test('an OR policy requires one complete branch', () => {
    const status = { member: 'statements.status', operator: 'equals', values: ['paid'] };
    const policy = { or: [{ and: [leaf('gt', ['20']), status] }, leaf('lt', ['-20'])] };

    expect(compilerApi.queryFiltersImplyFilter([leaf('gt', ['100'])], policy)).toBe(false);
    expect(compilerApi.queryFiltersImplyFilter([leaf('gt', ['100']), status], policy)).toBe(true);
    expect(compilerApi.queryFiltersImplyFilter([leaf('lt', ['-100'])], policy)).toBe(true);
    expect(compilerApi.queryFiltersImplyFilter([leaf('equals', ['0'])], policy)).toBe(false);
  });

  test.each(['and', 'or'])('a nested %s policy preserves each member type', (operator) => {
    const numericPolicy = leaf('gt', ['20']);
    const numericQuery = leaf('gt', ['100']);
    const stringPolicy = { ...numericPolicy, member: 'statements.code' };
    const stringQuery = { ...numericQuery, member: 'statements.code' };
    const isNumberDimension = (member: string) => member === 'statements.booked';

    expect(compilerApi.queryFiltersImplyFilter(
      [numericQuery, stringQuery],
      { [operator]: [{ and: [numericPolicy, stringPolicy] }] },
      isNumberDimension,
    )).toBe(false);
    expect(compilerApi.queryFiltersImplyFilter(
      [numericQuery, stringPolicy],
      { [operator]: [{ and: [numericPolicy, stringPolicy] }] },
      isNumberDimension,
    )).toBe(true);
    expect(compilerApi.queryFiltersImplyFilter(
      [stringQuery], { [operator]: [stringPolicy] }, isNumberDimension,
    )).toBe(false);
  });

  test('conditions inside query OR groups cannot prove a policy, even inside AND groups', () => {
    const policy = leaf('gt', ['20']);
    const alternatives = { or: [leaf('gt', ['100']), leaf('lt', ['0'])] };
    const status = { member: 'statements.status', operator: 'equals', values: ['paid'] };

    expect(compilerApi.queryFiltersImplyFilter([{ and: [status, alternatives] }], policy)).toBe(false);
    expect(compilerApi.queryFiltersImplyFilter([{ and: [policy, alternatives] }], policy)).toBe(true);
  });

  test('set operators still match regardless of value order', () => {
    expect(compilerApi.leafFilterImplies(leaf('equals', ['b', 'a']), leaf('equals', ['a', 'b']))).toBe(true);
    expect(compilerApi.leafFilterImplies(leaf('notEquals', ['b', 'a']), leaf('notEquals', ['a', 'b']))).toBe(true);
  });
});

describe('CompilerApi externalPreAggregationMembers', () => {
  // cubesql plans a scan over a Cube Store rollup only when the scan's members fit one
  // of these sets, so each external rollup has to show up with every member it holds,
  // rollup joins expanded, members reading those (even through others) included, and
  // views spelled in their own member names. `amount` reads none of them.
  const model = `
cubes:
  - name: orders
    sql: SELECT * FROM orders
    joins:
      - name: customers
        sql: "{CUBE}.customer_id = {customers}.id"
        relationship: many_to_one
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
      - name: status_label
        sql: "CONCAT({CUBE.status}, '!')"
        type: string
    measures:
      - name: count
        type: count
      - name: amount
        sql: amount
        type: sum
      - name: double_count
        sql: "{CUBE.count} * 2"
        type: number
      - name: double_count_share
        sql: "{CUBE.double_count} / 2"
        type: number
    pre_aggregations:
      - name: main
        external: true
        dimensions:
          - status
          - customers.gender
        measures:
          - count
        time_dimension: created_at
        granularity: day
      - name: internal
        external: false
        dimensions:
          - status
  - name: customers
    sql: SELECT * FROM customers
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: gender
        sql: gender
        type: string
    measures:
      - name: count
        type: count

views:
  - name: orders_view
    cubes:
      - join_path: orders
        includes:
          - status
          - count
      - join_path: orders.customers
        prefix: true
        includes:
          - gender
`;

  test('lists the members of every external rollup, views in their own names', async () => {
    const compilerApi = new CompilerApi(
      {
        localPath: () => '/mock/path',
        dataSchemaFiles: () => Promise.resolve([{ fileName: 'orders.yml', content: model }]),
      },
      async () => 'postgres',
      {
        logger: () => {}, // eslint-disable-line @typescript-eslint/no-empty-function
      }
    );

    try {
      const rollups = (await compilerApi.externalPreAggregationMembers())
        .map((members) => [...members].sort());

      expect(rollups).toEqual([
        [
          'customers.gender', 'orders.count', 'orders.created_at', 'orders.double_count',
          'orders.double_count_share', 'orders.status', 'orders.status_label',
        ],
        ['orders_view.count', 'orders_view.customers_gender', 'orders_view.status'],
      ]);
    } finally {
      compilerApi.dispose();
    }
  });
});

describe('CompilerApi conditional mask lifting', () => {
  const model = `
cubes:
  - name: orders
    sql_table: orders
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: created_at
        sql: created_at
        type: time
      - name: created_at_ref
        sql: "{CUBE.created_at}"
        type: time
      - name: status
        sql: status
        type: string
      - name: status_all_time
        multi_stage: true
        sql: "{CUBE.status}"
        type: string
        filter:
          exclude:
            - orders.created_at
      - name: status_keep_only_id
        multi_stage: true
        sql: "{CUBE.status}"
        type: string
        filter:
          keep_only:
            - orders.id
      - name: code
        sql: code
        type: string
      - name: amount
        sql: amount
        type: number
    measures:
      - name: total
        sql: amount
        type: sum
      - name: total_prev_month
        multi_stage: true
        sql: "{total}"
        type: number
        time_shift:
          - time_dimension: created_at
            interval: 1 month
            type: prior
      - name: total_prev_month_doubled
        multi_stage: true
        sql: "{total_prev_month} * 2"
        type: number
      - name: total_all_time
        multi_stage: true
        sql: "{total}"
        type: sum
        filter:
          exclude:
            - orders.created_at
      - name: total_all_time_doubled
        multi_stage: true
        sql: "{total_all_time} * 2"
        type: number
      - name: total_keep_only_id
        multi_stage: true
        sql: "{total}"
        type: sum
        filter:
          keep_only:
            - orders.id
      - name: total_any_status
        multi_stage: true
        sql: "{total}"
        type: sum
        filter:
          exclude:
            - orders.status
      - name: total_keep_only_created_at
        multi_stage: true
        sql: "{total}"
        type: sum
        filter:
          keep_only:
            - orders.created_at
      - name: total_from_march
        multi_stage: true
        sql: "{total}"
        type: sum
        filter:
          include:
            - member: orders.created_at
              operator: afterOrOnDate
              values: ["2025-03-01"]
    access_policy:
      - group: "*"
        member_level:
          includes: []
        member_masking:
          includes: "*"
      - group: dates
        member_level:
          includes: "*"
        row_level:
          filters:
            - member: created_at
              operator: inDateRange
              values: ["2025-02-01", "2025-03-31"]
      - group: dates_ref
        member_level:
          includes: "*"
        row_level:
          filters:
            - member: created_at_ref
              operator: inDateRange
              values: ["2025-02-01", "2025-03-31"]
      - group: codes
        member_level:
          includes: "*"
        row_level:
          filters:
            - member: code
              operator: gt
              values: ["20"]
      - group: amounts
        member_level:
          includes: "*"
        row_level:
          filters:
            - member: amount
              operator: gt
              values: ["20"]
`;
  const repository: SchemaFileRepository = {
    localPath: () => '/mock/path',
    dataSchemaFiles: () => Promise.resolve([{ fileName: 'model.yml', content: model }]),
  };
  const compilerApi = new CompilerApi(repository, async () => 'postgres', {
    logger: () => {}, // eslint-disable-line @typescript-eslint/no-empty-function
    contextToGroups: async (context: any) => context.securityContext.groups,
  });

  afterAll(() => compilerApi.dispose());

  const maskedMembersOf = async (group: string, members: any, filter: any) => {
    const query: any = { timezone: 'UTC', ...members, filters: [filter] };
    const context: any = { securityContext: { groups: [group] }, requestId: 'test' };
    const result = await compilerApi.applyRowLevelSecurity(query, query, context);
    return ((result.query as any).maskedMembers || []).map((m: any) => m.member);
  };

  const maskedMembers = (group: string, measure: string, filter: any) => (
    maskedMembersOf(group, { measures: [`orders.${measure}`] }, filter)
  );

  const policyRange = { member: 'orders.created_at', operator: 'inDateRange', values: ['2025-02-01', '2025-03-31'] };

  test('the policy filter unmasks a measure that reads the filtered rows', async () => {
    expect(await maskedMembers('dates', 'total', policyRange)).toEqual([]);
  });

  test('a time-shifted measure stays masked, also behind another measure', async () => {
    expect(await maskedMembers('dates', 'total_prev_month', policyRange)).toContain('orders.total_prev_month');
    expect(await maskedMembers('dates', 'total_prev_month_doubled', policyRange))
      .toContain('orders.total_prev_month_doubled');
  });

  test('a measure whose filter directive drops query filters stays masked, also behind another measure', async () => {
    for (const measure of ['total_all_time', 'total_all_time_doubled', 'total_keep_only_id']) {
      expect(await maskedMembers('dates', measure, policyRange)).toContain(`orders.${measure}`);
    }
  });

  test('a dimension whose filter directive drops query filters stays masked', async () => {
    for (const dimension of ['status_all_time', 'status_keep_only_id']) {
      expect(await maskedMembersOf('dates', { dimensions: [`orders.${dimension}`] }, policyRange))
        .toContain(`orders.${dimension}`);
    }
  });

  test('such a dimension keeps the mask on a measure queried next to it', async () => {
    const members = { measures: ['orders.total'], dimensions: ['orders.status_all_time'] };
    expect(await maskedMembersOf('dates', members, policyRange)).toContain('orders.total');
    expect(await maskedMembersOf('dates', { measures: ['orders.total'], dimensions: ['orders.status'] }, policyRange))
      .toEqual([]);
  });

  // The planner drops a filter on created_at_ref when created_at is excluded,
  // although the directive doesn't name the member the policy filters on.
  test('excluding a member the policy filter only references keeps the mask', async () => {
    const refRange = { ...policyRange, member: 'orders.created_at_ref' };
    expect(await maskedMembers('dates_ref', 'total', refRange)).toEqual([]);
    expect(await maskedMembers('dates_ref', 'total_all_time', refRange)).toContain('orders.total_all_time');
  });

  test('a directive that leaves the policy filter in place still keeps the mask', async () => {
    for (const measure of ['total_any_status', 'total_keep_only_created_at']) {
      expect(await maskedMembers('dates', measure, policyRange)).toContain(`orders.${measure}`);
    }
  });

  test('a filter directive that only adds filters does not keep the mask', async () => {
    expect(await maskedMembers('dates', 'total_from_march', policyRange)).toEqual([]);
  });

  test('a narrower bound unmasks on a number dimension only', async () => {
    const narrower = (member: string) => ({ member: `orders.${member}`, operator: 'gt', values: ['100'] });

    expect(await maskedMembers('amounts', 'total', narrower('amount'))).toEqual([]);
    expect(await maskedMembers('codes', 'total', narrower('code'))).toContain('orders.total');
  });

  test('an inclusive bound above an exclusive policy bound keeps the mask', async () => {
    const amount = (operator: string, value: string) => ({ member: 'orders.amount', operator, values: [value] });

    expect(await maskedMembers('amounts', 'total', amount('gte', '20.0000001'))).toContain('orders.total');
    expect(await maskedMembers('amounts', 'total', amount('gte', '100'))).toContain('orders.total');
    expect(await maskedMembers('amounts', 'total', amount('gt', '20.0000001'))).toEqual([]);
  });
});
