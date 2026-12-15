import { PostgresQuery } from '../../src/adapter/PostgresQuery';
import { QueryFactory } from '../../src/adapter/QueryFactory';
import { prepareCompiler, prepareJsCompiler, prepareYamlCompiler } from './PrepareCompiler';
import { ErrorReporter } from '../../src/compiler/ErrorReporter';

const ordersYaml = (preAggregationRefreshGroup: string) => `
cubes:
  - name: orders
    sql_table: orders
    refresh_groups:
      - name: etl
        watermark:
          sql: SELECT MAX(loaded_at) FROM etl_runs
    measures:
      - name: count
        type: count
    dimensions:
      - name: created_at
        sql: created_at
        type: time
    pre_aggregations:
      - name: daily
        measures:
          - count
        time_dimension: created_at
        granularity: day
        refresh_group: ${preAggregationRefreshGroup}
`;

describe('Refresh groups', () => {
  it.each(['etl', 'orders.etl'])('describes the group of a pre-aggregation that names it as %s', async refreshGroup => {
    const compilers = prepareYamlCompiler(ordersYaml(refreshGroup));
    await compilers.compiler.compile();

    const query = compilers.createQuery(PostgresQuery, {
      measures: ['orders.count'],
      timeDimensions: [{ dimension: 'orders.created_at', granularity: 'day' }],
      timezone: 'UTC',
    });
    const [description] = query.preAggregations!.preAggregationsDescription();

    const groupKeyQuery = ['SELECT MAX(loaded_at) FROM etl_runs', [], { external: false, renewalThreshold: 10 }];
    expect(description.refreshGroups).toEqual([{ id: 'orders.etl', invalidateKeyQueries: [groupKeyQuery], version: expect.any(String) }]);
    // Its SQL doesn't read the watermark, so a new one doesn't rebuild it: its own refresh keys decide
    expect(description.invalidateKeyQueries).not.toContainEqual(groupKeyQuery);
    expect(description.watermarks).toBeUndefined();
  });

  it.each([
    ['inherits', '', 'SELECT MAX(loaded_at) FROM etl_runs'],
    ['overrides', `
      - name: etl
        watermark:
          sql: SELECT MAX(loaded_at) FROM eu_etl_runs`, 'SELECT MAX(loaded_at) FROM eu_etl_runs'],
  ])('puts an inherited pre-aggregation in a group of the cube that %s the group', async (_, etlGroup, groupKeySql) => {
    const compilers = prepareYamlCompiler(`${ordersYaml('etl')}
  - name: orders_eu
    extends: orders
    refresh_groups:
      - name: eu_etl
        watermark:
          sql: SELECT MAX(loaded_at) FROM eu_etl_runs${etlGroup}
`);
    await compilers.compiler.compile();

    const query = compilers.createQuery(PostgresQuery, {
      measures: ['orders_eu.count'],
      timeDimensions: [{ dimension: 'orders_eu.created_at', granularity: 'day' }],
      timezone: 'UTC',
    });
    const [description] = query.preAggregations!.preAggregationsDescription();

    expect(description.refreshGroups[0].id).toEqual('orders_eu.etl');
    expect(description.refreshGroups[0].invalidateKeyQueries[0][0]).toEqual(groupKeySql);
  });

  it.each([
    ['etl', 'parent first', 'orders_eu.etl'],
    ['etl', 'child first', 'orders_eu.etl'],
    ['orders.etl', 'parent first', 'orders.etl'],
    ['orders.etl', 'child first', 'orders.etl'],
  ])('puts the pre-aggregations of a cube that extends a cube in group %s in the group it names, defined %s', async (refreshGroup, order, extendedGroup) => {
    const parent = `
  - name: orders
    sql_table: orders
    refresh_group: ${refreshGroup}
    refresh_groups:
      - name: etl
        watermark:
          sql: SELECT MAX(loaded_at) FROM etl_runs
    measures:
      - name: count
        type: count
    dimensions:
      - name: created_at
        sql: created_at
        type: time
    pre_aggregations:
      - name: daily
        measures:
          - count
        time_dimension: created_at
        granularity: day
`;
    const child = `
  - name: orders_eu
    extends: orders
`;
    const compilers = prepareYamlCompiler(`cubes:${order === 'parent first' ? parent + child : child + parent}`);
    await compilers.compiler.compile();

    const describe = (cube: string) => compilers.createQuery(PostgresQuery, {
      measures: [`${cube}.count`],
      timeDimensions: [{ dimension: `${cube}.created_at`, granularity: 'day' }],
      timezone: 'UTC',
    }).preAggregations!.preAggregationsDescription()[0];

    expect(describe('orders').refreshGroups.map(({ id }: { id: string }) => id)).toEqual(['orders.etl']);
    // A group named alone is one of the cube being compiled: the extending cube's own copy
    expect(describe('orders_eu').refreshGroups.map(({ id }: { id: string }) => id)).toEqual([extendedGroup]);
  });

  it('rejects a streaming pre-aggregation', async () => {
    // As KsqlQuery does: its partitions are real time
    class StreamingQuery extends PostgresQuery {
      public partitionInvalidateKeyQueries() {
        return [];
      }
    }

    const compilers = prepareYamlCompiler(ordersYaml('etl'));
    await compilers.compiler.compile();
    const query = compilers.createQuery(StreamingQuery, {
      measures: ['orders.count'],
      timeDimensions: [{ dimension: 'orders.created_at', granularity: 'day' }],
      timezone: 'UTC',
    });

    expect(() => query.preAggregations!.preAggregationsDescription())
      .toThrow("Streaming pre-aggregation 'orders.daily' can't be in refresh group 'orders.etl'");
  });

  it('renders the cadence of a watermark', async () => {
    const compilers = prepareYamlCompiler(ordersYaml('etl').replace(
      '          sql: SELECT MAX(loaded_at) FROM etl_runs',
      '          sql: SELECT MAX(loaded_at) FROM etl_runs\n          every: 1 hour',
    ));
    await compilers.compiler.compile();

    const query = compilers.createQuery(PostgresQuery, {
      measures: ['orders.count'],
      timeDimensions: [{ dimension: 'orders.created_at', granularity: 'day' }],
      timezone: 'UTC',
    });
    const [description] = query.preAggregations!.preAggregationsDescription();

    expect(description.refreshGroups[0].invalidateKeyQueries).toEqual([
      ['SELECT MAX(loaded_at) FROM etl_runs', [], { external: false, renewalThreshold: 3600 }],
    ]);
  });

  it('renders the watermark of a group once for the queries that render it alike', async () => {
    class CountingQuery extends PostgresQuery {
      public static renders: string[] = [];

      protected renderRefreshGroupInvalidateKeyQueries(groupPath: string, contextSymbols: Record<string, unknown>): unknown[][] {
        CountingQuery.renders.push(groupPath);
        return super.renderRefreshGroupInvalidateKeyQueries(groupPath, contextSymbols);
      }
    }
    const compilers = prepareYamlCompiler(ordersYaml('etl'));
    await compilers.compiler.compile();

    const descriptionOf = (granularity: string, timezone: string) => compilers.createQuery(CountingQuery, {
      measures: ['orders.count'],
      timeDimensions: [{ dimension: 'orders.created_at', granularity }],
      timezone,
    }).preAggregations!.preAggregationsDescription()[0];

    const first = descriptionOf('day', 'UTC');
    expect(descriptionOf('month', 'UTC').refreshGroups).toEqual(first.refreshGroups);
    expect(CountingQuery.renders).toEqual(['orders.etl']);
    // The SQL can render differently in another time zone
    descriptionOf('day', 'America/Los_Angeles');
    expect(CountingQuery.renders).toEqual(['orders.etl', 'orders.etl']);
  });

  describe('version', () => {
    const versionOf = async (yaml: string, contextSymbols: Record<string, unknown> = {}) => {
      const compilers = prepareYamlCompiler(yaml);
      await compilers.compiler.compile();
      const [description] = compilers.createQuery(PostgresQuery, {
        measures: ['orders.count'],
        timeDimensions: [{ dimension: 'orders.created_at', granularity: 'day' }],
        timezone: 'UTC',
        contextSymbols,
      }).preAggregations!.preAggregationsDescription();
      return description.refreshGroups[0].version;
    };
    const withCustomers = (customersSql: string) => `${ordersYaml('etl')}
  - name: customers
    sql: ${customersSql}
    measures:
      - name: count
        type: count
    dimensions:
      - name: created_at
        sql: created_at
        type: time
    pre_aggregations:
      - name: daily
        measures:
          - count
        time_dimension: created_at
        granularity: day
        refresh_group: orders.etl
`;

    it('changes with the SQL of any pre-aggregation of the group, of any cube', async () => {
      const version = await versionOf(withCustomers('SELECT * FROM customers'));
      expect(await versionOf(withCustomers('SELECT * FROM customers'))).toEqual(version);
      expect(await versionOf(withCustomers('SELECT * FROM customers WHERE active'))).not.toEqual(version);
      expect(await versionOf(ordersYaml('etl'))).not.toEqual(version);
    });

    it('changes with the watermark query', async () => {
      const yaml = ordersYaml('etl');
      expect(await versionOf(yaml.replace('FROM etl_runs', 'FROM etl_loads'))).not.toEqual(await versionOf(yaml));
    });

    it('is one of each security context the SQL renders differently in', async () => {
      const yaml = ordersYaml('etl').replace('    sql_table: orders', '    sql: "SELECT * FROM orders WHERE tenant = {SECURITY_CONTEXT.tenant.unsafeValue()}"');
      const a = await versionOf(yaml, { securityContext: { tenant: 'a' } });
      expect(await versionOf(yaml, { securityContext: { tenant: 'a' } })).toEqual(a);
      expect(await versionOf(yaml, { securityContext: { tenant: 'b' } })).not.toEqual(a);
    });

    class CountingQuery extends PostgresQuery {
      public static renders = 0;

      protected renderRefreshGroupVersion(groupPath: string, contextSymbols: Record<string, unknown>): string {
        CountingQuery.renders++;
        return super.renderRefreshGroupVersion(groupPath, contextSymbols);
      }
    }

    // A query factory gives subqueries a param allocator of their own, as the API does
    const counting = async (yaml: string, withQueryFactory = false, js = false) => {
      CountingQuery.renders = 0;
      const compilers = js ? prepareJsCompiler(yaml) : prepareYamlCompiler(yaml);
      await compilers.compiler.compile();
      const queryFactory = withQueryFactory ? new QueryFactory({ default: CountingQuery }) : undefined;
      return (contextSymbols: Record<string, unknown> = {}, granularity = 'day') => compilers.createQuery(CountingQuery, {
        measures: ['orders.count'],
        timeDimensions: [{ dimension: 'orders.created_at', granularity }],
        timezone: 'UTC',
        contextSymbols,
        queryFactory,
      }).preAggregations!.preAggregationsDescription()[0].refreshGroups[0];
    };

    it('is computed once for the queries that render the group alike', async () => {
      const groupFor = await counting(ordersYaml('etl'));

      expect(groupFor({}, 'month')).toEqual(groupFor({}, 'day'));
      expect(CountingQuery.renders).toEqual(1);
    });

    it.each([false, true])('is computed once for security contexts that differ only in values the SQL doesn\'t read (query factory: %s)', async withQueryFactory => {
      const groupFor = await counting(ordersYaml('etl'), withQueryFactory);

      const version = groupFor({ securityContext: { userId: 'a' } });
      expect(groupFor({ securityContext: { userId: 'b' } })).toEqual(version);
      expect(groupFor({ securityContext: { userId: 'c', groups: ['x'] } })).toEqual(version);
      expect(CountingQuery.renders).toEqual(1);
    });

    it.each([
      ['a pre-aggregation\'s SQL', (yaml: string) => yaml.replace('    sql_table: orders', '    sql: "SELECT * FROM orders WHERE {SECURITY_CONTEXT.tenant.filter(\'tenant\')}"')],
      ['the watermark query', (yaml: string) => yaml.replace('FROM etl_runs', 'FROM etl_runs WHERE tenant = {SECURITY_CONTEXT.tenant.unsafeValue()}')],
    ])('is computed per value of the security context that %s reads', async (_, withTenant) => {
      const groupFor = await counting(withTenant(ordersYaml('etl')));

      const a = groupFor({ securityContext: { tenant: 'a', userId: 'x' } });
      expect(groupFor({ securityContext: { tenant: 'a', userId: 'y' } })).toEqual(a);
      expect(groupFor({ securityContext: { tenant: 'b', userId: 'x' } })).not.toEqual(a);
      expect(groupFor({ securityContext: { userId: 'x' } })).not.toEqual(a);
      expect(CountingQuery.renders).toEqual(3);
    });
    it('is computed per value of a security context object the watermark query serialises', async () => {
      const groupFor = await counting(`
cube('orders', {
  sql_table: 'orders',
  refresh_groups: [{
    name: 'etl',
    watermark: { sql: () => \`SELECT MAX(loaded_at) FROM etl_runs WHERE tenant_ids = '\${JSON.stringify(SECURITY_CONTEXT.tenantIds.unsafeValue())}'\` },
  }],
  measures: { count: { type: 'count' } },
  dimensions: { created_at: { sql: 'created_at', type: 'time' } },
  pre_aggregations: { daily: { measures: [CUBE.count], time_dimension: CUBE.created_at, granularity: 'day', refresh_group: 'etl' } },
});
`, false, true);

      const a = groupFor({ securityContext: { tenantIds: ['a'] } });
      expect(a.invalidateKeyQueries[0][0]).toContain('tenant_ids = \'["a"]\'');
      expect(groupFor({ securityContext: { tenantIds: ['a'] } })).toEqual(a);
      const b = groupFor({ securityContext: { tenantIds: ['b'] } });
      expect(b.invalidateKeyQueries[0][0]).toContain('tenant_ids = \'["b"]\'');
      expect(b.version).not.toEqual(a.version);
      expect(CountingQuery.renders).toEqual(2);
    });

    it('is computed once per security context array the watermark query filters on', async () => {
      const groupFor = await counting(`
cube('orders', {
  sql_table: 'orders',
  refresh_groups: [{
    name: 'etl',
    watermark: { sql: () => \`SELECT MAX(loaded_at) FROM etl_runs WHERE \${SECURITY_CONTEXT.regions.filter('region')}\` },
  }],
  measures: { count: { type: 'count' } },
  dimensions: { created_at: { sql: 'created_at', type: 'time' } },
  pre_aggregations: { daily: { measures: [CUBE.count], time_dimension: CUBE.created_at, granularity: 'day', refresh_group: 'etl' } },
});
`, false, true);

      const eu = groupFor({ securityContext: { userId: 'a', regions: ['eu'] } });
      expect(groupFor({ securityContext: { userId: 'b', regions: ['eu'] } })).toEqual(eu);
      expect(CountingQuery.renders).toEqual(1);
      expect(groupFor({ securityContext: { userId: 'c', regions: ['us'] } }).version).not.toEqual(eu.version);
    });

    it('reads a Date and a Map of the security context as they are', async () => {
      const groupFor = await counting(`
cube('orders', {
  sql_table: 'orders',
  refresh_groups: [{
    name: 'etl',
    watermark: { sql: () => \`SELECT MAX(loaded_at) FROM etl_runs WHERE loaded_at >= '\${SECURITY_CONTEXT.since.unsafeValue().toISOString()}' AND region = '\${SECURITY_CONTEXT.regions.unsafeValue().get('main')}'\` },
  }],
  measures: { count: { type: 'count' } },
  dimensions: { created_at: { sql: 'created_at', type: 'time' } },
  pre_aggregations: { daily: { measures: [CUBE.count], time_dimension: CUBE.created_at, granularity: 'day', refresh_group: 'etl' } },
});
`, false, true);
      // userId keeps the queries' own caches apart, as in contexts of different users
      const context = (since: string, region: string) => ({
        securityContext: { userId: region, since: new Date(since), regions: new Map([['main', region]]) },
      });

      const a = groupFor(context('2024-01-01T00:00:00.000Z', 'eu'));
      expect(a.invalidateKeyQueries[0][0]).toContain('loaded_at >= \'2024-01-01T00:00:00.000Z\' AND region = \'eu\'');
      const b = groupFor(context('2024-02-01T00:00:00.000Z', 'eu'));
      expect(b.invalidateKeyQueries[0][0]).toContain('loaded_at >= \'2024-02-01T00:00:00.000Z\'');
      expect(b.version).not.toEqual(a.version);
      // A Map serialises to {} whatever it holds, so it can't key a cached value
      const c = groupFor(context('2024-01-01T00:00:00.000Z', 'us'));
      expect(c.invalidateKeyQueries[0][0]).toContain('region = \'us\'');
      expect(c.version).not.toEqual(a.version);
    });
  });

  describe('WATERMARKS', () => {
    const watermarkYaml = `
cubes:
  - name: orders
    sql: SELECT * FROM orders FOR TIMESTAMP AS OF {WATERMARKS.etl}
    refresh_group: etl
    refresh_groups:
      - name: etl
        watermark:
          sql: SELECT MAX(loaded_at) FROM etl_runs
    measures:
      - name: count
        type: count
    dimensions:
      - name: created_at
        sql: created_at
        type: time
    pre_aggregations:
      - name: daily
        measures:
          - count
        time_dimension: created_at
        granularity: day
        refresh_key:
          sql: SELECT MAX(updated_at) FROM orders WHERE updated_at <= {WATERMARKS.etl}
`;
    const groupKeyQuery = ['SELECT MAX(loaded_at) FROM etl_runs', [], { external: false, renewalThreshold: 10 }];

    it('renders as the param of the cube\'s group in a query', async () => {
      const compilers = prepareYamlCompiler(watermarkYaml);
      await compilers.compiler.compile();

      // Not served by the rollup
      const query = compilers.createQuery(PostgresQuery, { measures: ['orders.count'], dimensions: ['orders.created_at'], timezone: 'UTC' });
      const [sql, params] = query.buildSqlAndParams();

      expect(sql).toMatch(/FOR TIMESTAMP AS OF \$1/);
      expect(params).toEqual(['__cube_watermark__:orders.etl']);
      // Of the version the group's pre-aggregations name, so it reads their snapshot's watermark
      const [description] = compilers.createQuery(PostgresQuery, {
        measures: ['orders.count'],
        timeDimensions: [{ dimension: 'orders.created_at', granularity: 'day' }],
        timezone: 'UTC',
      }).preAggregations!.preAggregationsDescription();
      expect(query.watermarkQueries(params)).toEqual({ 'orders.etl': { query: groupKeyQuery, version: description.refreshGroups[0].version } });
    });

    it('renders as the param of the cube\'s group in a query of a view', async () => {
      const compilers = prepareYamlCompiler(`${watermarkYaml}
views:
  - name: orders_view
    cubes:
      - join_path: orders
        includes: '*'
`);
      await compilers.compiler.compile();

      const query = compilers.createQuery(PostgresQuery, { measures: ['orders_view.count'], dimensions: ['orders_view.created_at'], timezone: 'UTC' });
      const [sql, params] = query.buildSqlAndParams();

      expect(sql).toMatch(/FOR TIMESTAMP AS OF \$1/);
      expect(params).toEqual(['__cube_watermark__:orders.etl']);
    });

    it('renders in the SQL and refresh keys of a pre-aggregation, which is in the cube\'s group', async () => {
      const compilers = prepareYamlCompiler(watermarkYaml);
      await compilers.compiler.compile();

      const query = compilers.createQuery(PostgresQuery, {
        measures: ['orders.count'],
        timeDimensions: [{ dimension: 'orders.created_at', granularity: 'day' }],
        timezone: 'UTC',
      });
      const [description] = query.preAggregations!.preAggregationsDescription();

      expect(description.refreshGroups).toEqual([{ id: 'orders.etl', invalidateKeyQueries: [groupKeyQuery], version: expect.any(String) }]);
      expect(description.loadSql[1]).toContain('__cube_watermark__:orders.etl');
      expect(description.invalidateKeyQueries[0]).toEqual([
        'SELECT MAX(updated_at) FROM orders WHERE updated_at <= $1',
        ['__cube_watermark__:orders.etl'],
        { external: false, renewalThreshold: 10 },
      ]);
      expect(description.watermarks).toEqual({ 'orders.etl': { query: groupKeyQuery, version: description.refreshGroups[0].version } });
      // Its SQL reads the watermark, so a new one rebuilds it
      expect(description.invalidateKeyQueries[description.invalidateKeyQueries.length - 1]).toEqual(groupKeyQuery);
    });

    it('rebuilds a rollup for a new watermark of the original_sql it is built from', async () => {
      const compilers = prepareYamlCompiler(watermarkYaml.replace(`    pre_aggregations:
      - name: daily`, `    pre_aggregations:
      - name: source
        type: original_sql
      - name: daily
        use_original_sql_pre_aggregations: true`));
      await compilers.compiler.compile();

      const query = compilers.createQuery(PostgresQuery, {
        measures: ['orders.count'],
        timeDimensions: [{ dimension: 'orders.created_at', granularity: 'day' }],
        timezone: 'UTC',
      });
      const descriptions = query.preAggregations!.preAggregationsDescription();
      const rollup = descriptions.find(d => d.tableName.endsWith('orders_daily'))!;

      expect(descriptions.map(d => d.tableName)).toEqual(['orders_source', 'orders_daily'].map(t => `stb_pre_aggregations.${t}`));
      // Its SQL reads the source table, not WATERMARKS
      expect(rollup.loadSql[1]).not.toContain('__cube_watermark__:orders.etl');
      expect(rollup.invalidateKeyQueries).toContainEqual(groupKeyQuery);
      expect(rollup.invalidateKeyQueries.filter((q: unknown) => JSON.stringify(q) === JSON.stringify(groupKeyQuery))).toHaveLength(1);
    });

    it('rebuilds a pre-aggregation whose refresh key alone reads WATERMARKS when that key\'s value changes', async () => {
      const compilers = prepareYamlCompiler(watermarkYaml.replace(
        'sql: SELECT * FROM orders FOR TIMESTAMP AS OF {WATERMARKS.etl}',
        'sql_table: orders',
      ));
      await compilers.compiler.compile();

      const query = compilers.createQuery(PostgresQuery, {
        measures: ['orders.count'],
        timeDimensions: [{ dimension: 'orders.created_at', granularity: 'day' }],
        timezone: 'UTC',
      });
      const [description] = query.preAggregations!.preAggregationsDescription();

      expect(description.loadSql[1]).not.toContain('__cube_watermark__:orders.etl');
      // The key reads the watermark, and the group's key isn't one of the table's
      expect(description.invalidateKeyQueries).toEqual([[
        'SELECT MAX(updated_at) FROM orders WHERE updated_at <= $1',
        ['__cube_watermark__:orders.etl'],
        { external: false, renewalThreshold: 10 },
      ]]);
      expect(description.watermarks).toEqual({ 'orders.etl': { query: groupKeyQuery, version: description.refreshGroups[0].version } });
      expect(description.refreshGroups).toEqual([{ id: 'orders.etl', invalidateKeyQueries: [groupKeyQuery], version: expect.any(String) }]);
    });

    it('versions a pre-aggregation out of the group with the watermark it reads', async () => {
      const compilers = prepareYamlCompiler(watermarkYaml.replace(
        '        granularity: day\n',
        '        granularity: day\n        scheduled_refresh: false\n',
      ));
      await compilers.compiler.compile();

      const query = compilers.createQuery(PostgresQuery, {
        measures: ['orders.count'],
        timeDimensions: [{ dimension: 'orders.created_at', granularity: 'day' }],
        timezone: 'UTC',
      });
      const [description] = query.preAggregations!.preAggregationsDescription();

      expect(description.refreshGroups).toBeUndefined();
      expect(description.invalidateKeyQueries[description.invalidateKeyQueries.length - 1]).toEqual(groupKeyQuery);
    });

    it('refuses a query value that looks like a WATERMARKS param', async () => {
      const compilers = prepareYamlCompiler(watermarkYaml.replace('    dimensions:\n', `    dimensions:
      - name: status
        sql: status
        type: string
`));
      await compilers.compiler.compile();

      // It would read the watermark of any group it names, one the caller can't query included
      const forged = '__cube_watermark__:payroll.load';
      expect(() => compilers.createQuery(PostgresQuery, {
        measures: ['orders.count'],
        filters: [{ or: [{ member: 'orders.status', operator: 'equals', values: ['shipped', forged] }] }],
        timezone: 'UTC',
      })).toThrow("A query value can't start with '__cube_watermark__:'");
      expect(() => compilers.createQuery(PostgresQuery, {
        measures: ['orders.count'],
        expressionParams: [forged],
        timezone: 'UTC',
      })).toThrow("A query value can't start with '__cube_watermark__:'");
      expect(() => compilers.createQuery(PostgresQuery, {
        measures: ['orders.count'],
        timeDimensions: [{ dimension: 'orders.created_at', dateRange: [forged, '2024-01-31'] }],
        timezone: 'UTC',
      })).toThrow("A query value can't start with '__cube_watermark__:'");
      // SECURITY_CONTEXT renders params too, and an auth hook can copy a request value into it
      expect(() => compilers.createQuery(PostgresQuery, {
        measures: ['orders.count'],
        contextSymbols: { securityContext: { tenant: forged } },
        timezone: 'UTC',
      })).toThrow("A query value can't start with '__cube_watermark__:'");
    });

    const joinedYaml = (customersRefreshGroups = '') => `${watermarkYaml.replace('    dimensions:\n', `    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
`)}
    joins:
      - name: customers
        sql: "{CUBE}.customer_id = {customers.id}"
        relationship: many_to_one

  - name: customers
    sql_table: customers
${customersRefreshGroups}    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: region
        sql: region
        type: string
    pre_aggregations:
      - name: by_region
        measures:
          - orders.count
        dimensions:
          - region
        refresh_key:
          sql: SELECT MAX(updated_at) FROM customers
`;

    it('versions a rollup of another cube with the watermark of a grouped cube it joins', async () => {
      const compilers = prepareYamlCompiler(joinedYaml());
      await compilers.compiler.compile();

      const query = compilers.createQuery(PostgresQuery, {
        measures: ['orders.count'],
        dimensions: ['customers.region'],
        timezone: 'UTC',
      });
      const [description] = query.preAggregations!.preAggregationsDescription();

      expect(description.preAggregationId).toEqual('customers.by_region');
      expect(description.refreshGroups).toBeUndefined();
      expect(description.invalidateKeyQueries).toEqual([
        ['SELECT MAX(updated_at) FROM customers', [], { external: false, renewalThreshold: 10 }],
        groupKeyQuery,
      ]);
    });

    const originalSql = `    pre_aggregations:
      - name: source
        type: original_sql
`;
    const error = "Pre-aggregation 'customers.by_region' is built with the watermark of refresh group 'orders.etl': add it to its refresh_group";
    it.each([
      ['sync', false, error],
      ['[sync, orders.etl]', false, null],
      // Its SQL reads the table of orders' original_sql, built with the watermark
      ['sync', true, error],
      ['[sync, orders.etl]', true, null],
    ])('is an error in a rollup of another group built with a watermark it isn\'t gated by (refresh_group: %s, use_original_sql_pre_aggregations: %s)', async (refreshGroup, useOriginalSql, expectedError) => {
      const yaml = joinedYaml(`    refresh_groups:
      - name: sync
        watermark:
          sql: SELECT MAX(synced_at) FROM syncs
`).replace('          sql: SELECT MAX(updated_at) FROM customers\n', `          sql: SELECT MAX(updated_at) FROM customers
        refresh_group: ${refreshGroup}
${useOriginalSql ? '        use_original_sql_pre_aggregations: true\n' : ''}`);
      const compilers = prepareYamlCompiler(useOriginalSql ? yaml.replace('    pre_aggregations:\n', originalSql) : yaml);
      await compilers.compiler.compile();

      const describe = () => compilers.createQuery(PostgresQuery, {
        measures: ['orders.count'],
        dimensions: ['customers.region'],
        timezone: 'UTC',
      }).preAggregations!.preAggregationsDescription().find(d => d.preAggregationId === 'customers.by_region')!;

      if (expectedError) {
        expect(describe).toThrow(expectedError);
      } else {
        expect(describe().refreshGroups!.map(({ id }: { id: string }) => id)).toEqual(['customers.sync', 'orders.etl']);
      }
    });

    it('is an error in a cube without a refresh group', async () => {
      const compilers = prepareYamlCompiler(watermarkYaml.replace('    refresh_group: etl\n', ''));
      await compilers.compiler.compile();

      const query = compilers.createQuery(PostgresQuery, { measures: ['orders.count'], dimensions: ['orders.created_at'], timezone: 'UTC' });

      expect(() => query.buildSqlAndParams()).toThrow("WATERMARKS.etl is used in cube 'orders', which isn't in refresh group 'etl'");
    });

    it('is an error in the watermark of a group', async () => {
      const compilers = prepareYamlCompiler(
        watermarkYaml.replace('SELECT MAX(loaded_at) FROM etl_runs', 'SELECT MAX(loaded_at) FROM etl_runs WHERE loaded_at > {WATERMARKS.etl}')
      );
      await compilers.compiler.compile();

      const query = compilers.createQuery(PostgresQuery, {
        measures: ['orders.count'],
        timeDimensions: [{ dimension: 'orders.created_at', granularity: 'day' }],
        timezone: 'UTC',
      });

      expect(() => query.preAggregations!.preAggregationsDescription())
        .toThrow("The watermark of refresh group 'orders.etl' can't use WATERMARKS");
    });

    it('renders in a JavaScript model', async () => {
      const compilers = prepareCompiler({
        fileName: 'main.js',
        content: `
          cube('orders', {
            sql: \`SELECT * FROM orders FOR TIMESTAMP AS OF \${WATERMARKS.etl}\`,
            refreshGroup: 'etl',
            refreshGroups: [{ name: 'etl', watermark: { sql: 'SELECT MAX(loaded_at) FROM etl_runs' } }],
            measures: { count: { type: 'count' } },
          });
        `,
      });
      await compilers.compiler.compile();

      const query = compilers.createQuery(PostgresQuery, { measures: ['orders.count'], timezone: 'UTC' });

      expect(query.buildSqlAndParams()[1]).toEqual(['__cube_watermark__:orders.etl']);
    });

    it('is an error without a group', async () => {
      const compilers = prepareCompiler({
        fileName: 'main.js',
        content: `
          cube('orders', {
            sql: \`SELECT * FROM orders FOR TIMESTAMP AS OF \${WATERMARKS}\`,
            refreshGroup: 'etl',
            refreshGroups: [{ name: 'etl', watermark: { sql: 'SELECT MAX(loaded_at) FROM etl_runs' } }],
            measures: { count: { type: 'count' } },
          });
        `,
      });

      await compilers.compiler.compile();
      const query = compilers.createQuery(PostgresQuery, { measures: ['orders.count'], timezone: 'UTC' });

      expect(() => query.buildSqlAndParams()).toThrow('WATERMARKS needs a group: WATERMARKS.<group> or WATERMARKS.<cube>.<group>');
    });

    describe('in a cube of several groups', () => {
      const twoGroupsYaml = (sql: string) => `
cubes:
  - name: orders
    sql: ${sql}
    refresh_group: [etl, sales]
    refresh_groups:
      - name: etl
        watermark:
          sql: SELECT MAX(loaded_at) FROM etl_runs
      - name: sales
        watermark:
          sql: SELECT MAX(loaded_at) FROM sales_runs
    measures:
      - name: count
        type: count
    dimensions:
      - name: created_at
        sql: created_at
        type: time
    pre_aggregations:
      - name: daily
        measures:
          - count
        time_dimension: created_at
        granularity: day
`;
      const salesKeyQuery = ['SELECT MAX(loaded_at) FROM sales_runs', [], { external: false, renewalThreshold: 10 }];
      const bothGroupsSql = 'SELECT * FROM orders FOR TIMESTAMP AS OF {WATERMARKS.sales} WHERE region_id IN ' +
        '(SELECT id FROM regions FOR TIMESTAMP AS OF {WATERMARKS.orders.etl})';

      it('renders WATERMARKS.<group> as the param of that group, named alone or by path', async () => {
        const compilers = prepareYamlCompiler(twoGroupsYaml(bothGroupsSql));
        await compilers.compiler.compile();

        const query = compilers.createQuery(PostgresQuery, { measures: ['orders.count'], dimensions: ['orders.created_at'], timezone: 'UTC' });
        const [, params] = query.buildSqlAndParams();

        expect(params).toEqual(['__cube_watermark__:orders.sales', '__cube_watermark__:orders.etl']);
        expect(query.watermarkQueries(params)).toEqual({
          'orders.etl': { query: groupKeyQuery, version: expect.any(String) },
          'orders.sales': { query: salesKeyQuery, version: expect.any(String) },
        });
      });

      it('renders WATERMARKS.<group> in a JavaScript model', async () => {
        const compilers = prepareCompiler({
          fileName: 'main.js',
          content: `
            cube('orders', {
              sql: \`SELECT * FROM orders FOR TIMESTAMP AS OF \${WATERMARKS.sales}\`,
              refreshGroup: ['etl', 'sales'],
              refreshGroups: [
                { name: 'etl', watermark: { sql: 'SELECT MAX(loaded_at) FROM etl_runs' } },
                { name: 'sales', watermark: { sql: 'SELECT MAX(loaded_at) FROM sales_runs' } },
              ],
              measures: { count: { type: 'count' } },
            });
          `,
        });
        await compilers.compiler.compile();

        const query = compilers.createQuery(PostgresQuery, { measures: ['orders.count'], timezone: 'UTC' });

        expect(query.buildSqlAndParams()[1]).toEqual(['__cube_watermark__:orders.sales']);
      });

      it('puts the pre-aggregations of the cube in each of its groups', async () => {
        const compilers = prepareYamlCompiler(twoGroupsYaml(bothGroupsSql));
        await compilers.compiler.compile();

        const query = compilers.createQuery(PostgresQuery, {
          measures: ['orders.count'],
          timeDimensions: [{ dimension: 'orders.created_at', granularity: 'day' }],
          timezone: 'UTC',
        });
        const [description] = query.preAggregations!.preAggregationsDescription();

        expect(description.refreshGroups).toEqual([
          { id: 'orders.etl', invalidateKeyQueries: [groupKeyQuery], version: expect.any(String) },
          { id: 'orders.sales', invalidateKeyQueries: [salesKeyQuery], version: expect.any(String) },
        ]);
        expect(description.watermarks).toEqual({
          'orders.etl': { query: groupKeyQuery, version: description.refreshGroups[0].version },
          'orders.sales': { query: salesKeyQuery, version: description.refreshGroups[1].version },
        });
        // Its SQL reads both watermarks, so a new one of either rebuilds it
        expect(description.invalidateKeyQueries).toEqual(expect.arrayContaining([groupKeyQuery, salesKeyQuery]));
      });

      it('rebuilds a pre-aggregation only for the watermarks its SQL reads', async () => {
        const compilers = prepareYamlCompiler(twoGroupsYaml('SELECT * FROM orders FOR TIMESTAMP AS OF {WATERMARKS.sales}'));
        await compilers.compiler.compile();

        const query = compilers.createQuery(PostgresQuery, {
          measures: ['orders.count'],
          timeDimensions: [{ dimension: 'orders.created_at', granularity: 'day' }],
          timezone: 'UTC',
        });
        const [description] = query.preAggregations!.preAggregationsDescription();

        expect(description.refreshGroups.map((g: { id: string }) => g.id)).toEqual(['orders.etl', 'orders.sales']);
        expect(description.invalidateKeyQueries).toContainEqual(salesKeyQuery);
        expect(description.invalidateKeyQueries).not.toContainEqual(groupKeyQuery);
      });

      it('is an error to name a group the cube is not in', async () => {
        const compilers = prepareYamlCompiler(twoGroupsYaml('SELECT * FROM orders FOR TIMESTAMP AS OF {WATERMARKS.returns}'));
        await compilers.compiler.compile();

        const query = compilers.createQuery(PostgresQuery, { measures: ['orders.count'], dimensions: ['orders.created_at'], timezone: 'UTC' });

        expect(() => query.buildSqlAndParams())
          .toThrow("WATERMARKS.returns is used in cube 'orders', which isn't in refresh group 'returns'");
      });
    });

    it('is an error in the refresh key of a cube', async () => {
      const compilers = prepareYamlCompiler(watermarkYaml.replace('    refresh_group: etl\n', `    refresh_group: etl
    refresh_key:
      sql: SELECT MAX(id) FROM orders FOR TIMESTAMP AS OF {WATERMARKS.etl}
`));
      await compilers.compiler.compile();

      // Its query runs with the cache keys of queries, which have no refresh group state to read
      const query = compilers.createQuery(PostgresQuery, { measures: ['orders.count'], dimensions: ['orders.created_at'], timezone: 'UTC' });
      expect(() => query.cacheKeyQueries()).toThrow("WATERMARKS.etl can't be used in the refresh_key of cube 'orders'");
    });

    it('is an error in the source data a rollup lambda unions', async () => {
      const compilers = prepareCompiler({
        fileName: 'main.js',
        content: `
          cube('orders', {
            sql: \`SELECT * FROM orders FOR TIMESTAMP AS OF \${WATERMARKS.etl}\`,
            refreshGroup: 'etl',
            refreshGroups: [{ name: 'etl', watermark: { sql: 'SELECT MAX(loaded_at) FROM etl_runs' } }],
            measures: { count: { type: 'count' } },
            dimensions: { createdAt: { sql: 'created_at', type: 'time' } },
            preAggregations: {
              lambda: { type: 'rollupLambda', unionWithSourceData: true, rollups: [CUBE.daily] },
              daily: {
                measures: [CUBE.count],
                timeDimension: CUBE.createdAt,
                granularity: 'day',
                partitionGranularity: 'month',
              },
            },
          });
        `,
      });
      await compilers.compiler.compile();

      const query = compilers.createQuery(PostgresQuery, {
        measures: ['orders.count'],
        timeDimensions: [{ dimension: 'orders.createdAt', granularity: 'day', dateRange: ['2024-01-01', '2024-01-31'] }],
        timezone: 'UTC',
      });

      expect(() => query.buildLambdaQuery()).toThrow(/unions source data of a cube that uses WATERMARKS/);
    });
  });

  it('puts a pre-aggregation in each group it lists', async () => {
    const compilers = prepareYamlCompiler(ordersYaml('[etl, other]').replace('    refresh_groups:', `    refresh_groups:
      - name: other
        watermark:
          sql: SELECT 1`));
    await compilers.compiler.compile();

    const query = compilers.createQuery(PostgresQuery, {
      measures: ['orders.count'],
      timeDimensions: [{ dimension: 'orders.created_at', granularity: 'day' }],
      timezone: 'UTC',
    });
    const [description] = query.preAggregations!.preAggregationsDescription();

    expect(description.refreshGroups.map((g: { id: string }) => g.id)).toEqual(['orders.etl', 'orders.other']);
  });

  it('rejects a pre-aggregation in another group than its cube', async () => {
    const { compiler } = prepareYamlCompiler(ordersYaml('other').replace('    refresh_groups:', `    refresh_group: etl
    refresh_groups:
      - name: other
        watermark:
          sql: SELECT 1`));

    await expect(compiler.compile()).rejects.toThrow(
      /Pre-aggregation 'orders.daily' isn't in refresh group 'orders.etl' of its cube/
    );
  });

  it('rejects a cube in a group that is not defined', async () => {
    const { compiler } = prepareYamlCompiler(ordersYaml('etl').replace('    refresh_groups:', `    refresh_group: missing
    refresh_groups:`));

    await expect(compiler.compile()).rejects.toThrow(/Cube 'orders' references refresh group 'orders.missing', which is not defined/);
  });

  it('reports no follow-on error for a group of a cube that failed to compile', async () => {
    const { compiler } = prepareYamlCompiler(`${ordersYaml('etl').replace('        type: count', '        type: not_a_type')}
  - name: returns
    sql_table: returns
    refresh_group: orders.etl
    measures:
      - name: count
        type: count
`);

    const error = await compiler.compile().then(() => null, (e: Error) => e);
    expect(error?.message).toMatch(/measures.count.type = notAType/);
    expect(error?.message).not.toMatch(/which is not defined/);
  });

  it('rejects a reference to a group that is not defined', async () => {
    const { compiler } = prepareYamlCompiler(ordersYaml('missing'));

    await expect(compiler.compile()).rejects.toThrow(
      /Pre-aggregation 'orders.daily' references refresh group 'orders.missing', which is not defined/
    );
  });

  it('rejects a group of another data source', async () => {
    const { compiler } = prepareYamlCompiler(`${ordersYaml('etl')}
  - name: returns
    sql_table: returns
    data_source: other
    measures:
      - name: count
        type: count
    pre_aggregations:
      - name: total
        measures:
          - count
        refresh_group: orders.etl
`);

    await expect(compiler.compile()).rejects.toThrow(
      /Pre-aggregation 'returns.total' references refresh group 'orders.etl' of another data source/
    );
  });

  it('rejects a pre-aggregation the scheduler does not refresh', async () => {
    const { compiler } = prepareYamlCompiler(
      ordersYaml('etl').replace('refresh_group: etl', 'refresh_group: etl\n        scheduled_refresh: false')
    );

    await expect(compiler.compile()).rejects.toThrow(/has a refresh_group but no scheduled_refresh/);
  });

  it('rejects a rollup_lambda in a group without the advice for a rollup_join', async () => {
    const { compiler } = prepareYamlCompiler(`${ordersYaml('etl')}
      - name: lambda
        type: rollup_lambda
        rollups:
          - daily
        refresh_group: etl
`);

    const error = compiler.compile();
    await expect(error).rejects.toThrow(/\(preAggregations\.lambda\.refreshGroup = etl\) is not allowed/);
    await expect(error).rejects.not.toThrow(/put the rollups it references in the group/);
  });

  it('warns that a rollup_lambda reads the newest tables of grouped rollups', async () => {
    const warning = jest.spyOn(ErrorReporter.prototype, 'warning');

    try {
      const { compiler } = prepareYamlCompiler(`${ordersYaml('etl')}
        partition_granularity: month
      - name: lambda
        type: rollup_lambda
        rollups:
          - daily
`);
      await compiler.compile();

      expect(warning).toHaveBeenCalledWith(expect.objectContaining({
        message: expect.stringMatching(/^Rollup lambda 'orders.lambda' reads the newest tables of orders.daily, not the tables of their refresh group/),
      }));
    } finally {
      warning.mockRestore();
    }
  });

  it('warns of a rollup_lambda over the rollups of a grouped cube defined after it', async () => {
    const warning = jest.spyOn(ErrorReporter.prototype, 'warning');

    try {
      const { compiler } = prepareYamlCompiler(`
cubes:
  - name: lambdas
    sql_table: orders
    measures:
      - name: count
        type: count
    dimensions:
      - name: created_at
        sql: created_at
        type: time
    pre_aggregations:
      - name: lambda
        type: rollup_lambda
        rollups:
          - orders.daily
  - name: orders
    sql_table: orders
    refresh_group: etl
    refresh_groups:
      - name: etl
        watermark:
          sql: SELECT MAX(loaded_at) FROM etl_runs
    measures:
      - name: count
        type: count
    dimensions:
      - name: created_at
        sql: created_at
        type: time
    pre_aggregations:
      - name: daily
        measures:
          - count
        time_dimension: created_at
        granularity: day
`);
      await compiler.compile();

      expect(warning).toHaveBeenCalledWith(expect.objectContaining({
        message: expect.stringMatching(/^Rollup lambda 'lambdas.lambda' reads the newest tables of orders.daily, not the tables of their refresh group/),
      }));
    } finally {
      warning.mockRestore();
    }
  });

  it('rejects a group defined twice', async () => {
    const { compiler } = prepareYamlCompiler(
      ordersYaml('etl').replace('    measures:', `      - name: etl
        watermark:
          sql: SELECT 1
    measures:`)
    );

    await expect(compiler.compile()).rejects.toThrow(/Refresh group 'orders.etl' is defined more than once/);
  });

  it.each(['then', 'toJSON', 'toString', 'valueOf'])('rejects a group named %s, which WATERMARKS can\'t resolve', async name => {
    const { compiler } = prepareYamlCompiler(ordersYaml(name).replace('      - name: etl', `      - name: ${name}`));

    await expect(compiler.compile()).rejects.toThrow(`(refreshGroups.0.name = ${name}) is reserved: WATERMARKS can't read a group of that name`);
  });
});
