import { LRUCache } from 'lru-cache';
import R from 'ramda';
import { BaseDriver, ContinueWaitError, PreAggregations, QueryWithParams } from '@cubejs-backend/query-orchestrator';
import type { PreAggregationDescription } from '@cubejs-backend/query-orchestrator';
import { pausePromise, SchemaFileRepository, createPromiseLock, testLogger } from '@cubejs-backend/shared';
import type { NormalizedQuery } from '@cubejs-backend/api-gateway';
import type { PreAggregationInfo } from '@cubejs-backend/schema-compiler';
import { CubejsServerCore, CompilerApi, OrchestratorApi, RefreshScheduler } from '../../src';
import type { RequestContext } from '../../src/core/types';

const schemaContent = `
cube('Foo', {
  sql: \`select * from foo_\${SECURITY_CONTEXT.tenantId.unsafeValue()}\`,

  measures: {
    count: {
      type: 'count'
    },

    total: {
      sql: 'amount',
      type: 'sum'
    },
  },

  dimensions: {
    time: {
      sql: 'timestamp',
      type: 'time'
    }
  },

  preAggregations: {
    main: {
      type: 'originalSql',
      scheduledRefresh: false
    },
    first: {
      type: 'rollup',
      measureReferences: [count],
      timeDimensionReference: time,
      granularity: 'day',
      partitionGranularity: 'day',
      refreshKey: {
        every: '1 hour',
        updateWindow: '1 day',
        incremental: true
      }
    },
    orphaned: {
      type: 'rollup',
      measureReferences: [count],
      timeDimensionReference: time,
      granularity: 'day',
      partitionGranularity: 'day',
      refreshKey: {
        every: '1 hour',
        updateWindow: '1 day',
        incremental: true
      }
    },
    second: {
      type: 'rollup',
      measureReferences: [total],
      timeDimensionReference: time,
      granularity: 'day',
      partitionGranularity: 'day',
      refreshKey: {
        every: '1 hour',
        updateWindow: '1 day',
        incremental: true
      },
      useOriginalSqlPreAggregations: COMPILE_CONTEXT.useOriginalSqlPreAggregations
    },
    noRefresh: {
      type: 'rollup',
      measureReferences: [count],
      timeDimensionReference: time,
      granularity: 'hour',
      partitionGranularity: 'day',
      scheduledRefresh: false,
      refreshKey: {
        every: '1 hour',
        updateWindow: '1 day',
        incremental: true
      }
    },
  }
});

cube('Bar', {
  sql: 'select * from bar',

  measures: {
    count: {
      type: 'count'
    }
  },

  dimensions: {
    time: {
      sql: 'timestamp',
      type: 'time'
    }
  },

  preAggregations: {
    first: {
      type: 'rollup',
      measureReferences: [count],
      timeDimensionReference: time,
      granularity: 'day',
      partitionGranularity: 'day',
      refreshKey: {
        every: '1 hour',
        updateWindow: '1 day',
        incremental: true
      }
    }
  }
});
`;

const repositoryWithPreAggregations: SchemaFileRepository = {
  localPath: () => __dirname,
  dataSchemaFiles: () => Promise.resolve([
    { fileName: 'main.js', content: schemaContent },
  ]),
};

const repositoryWithRollupJoin: SchemaFileRepository = {
  localPath: () => __dirname,
  dataSchemaFiles: () => Promise.resolve([
    { fileName: 'main.js', content: `
      cube(\`Users\`, {
          sql: \`SELECT * FROM public.users\`,

          preAggregations: {
            usersRollup: {
              dimensions: [CUBE.id],
            },
          },

          measures: {
            count: {
              type: \`count\`,
            },
          },

          dimensions: {
            id: {
              sql: \`id\`,
              type: \`string\`,
              primaryKey: true,
            },

            name: {
              sql: \`name\`,
              type: \`string\`,
            },
          },
        });

        cube('Orders', {
          sql: \`SELECT * FROM orders\`,

          preAggregations: {
            ordersRollup: {
              measures: [CUBE.count],
              dimensions: [CUBE.userId, CUBE.status],
            },

            ordersRollupJoin: {
              type: \`rollupJoin\`,
              measures: [CUBE.count],
              dimensions: [Users.name],
              rollups: [Users.usersRollup, CUBE.ordersRollup],
            },
          },

          joins: {
            Users: {
              relationship: \`belongsTo\`,
              sql: \`\${CUBE.userId} = \${Users.id}\`,
            },
          },

          measures: {
            count: {
              type: \`count\`,
            },
          },

          dimensions: {
            id: {
              sql: \`id\`,
              type: \`number\`,
              primaryKey: true,
            },
            userId: {
              sql: \`user_id\`,
              type: \`number\`,
            },
            status: {
              sql: \`status\`,
              type: \`string\`,
            },
          },
        });
    ` },
  ]),
};

const repositoryWithoutPreAggregations: SchemaFileRepository = {
  localPath: () => __dirname,
  dataSchemaFiles: () => Promise.resolve([
    {
      fileName: 'main.js', content: `
cube('Bar', {
  sql: 'select * from bar',

  measures: {
    count: {
      type: 'count'
    }
  },

  dimensions: {
    time: {
      sql: 'timestamp',
      type: 'time'
    }
  }
});
`,
    },
  ]),
};

const repositoryWithRefreshKeys: SchemaFileRepository = {
  localPath: () => __dirname,
  dataSchemaFiles: () => Promise.resolve([
    {
      fileName: 'main.js', content: `
cube('Interval', {
  sql: 'select * from interval_cube',

  refreshKey: {
    every: '1 hour'
  },

  measures: {
    count: {
      type: 'count'
    }
  }
});

cube('Sql', {
  sql: 'select * from sql_cube',

  refreshKey: {
    sql: 'SELECT MAX(updated_at) AS refresh_key FROM sql_cube_refresh'
  },

  measures: {
    count: {
      type: 'count'
    }
  }
});
`,
    },
  ]),
};

const repositoryWithRefreshKeysAndView: SchemaFileRepository = {
  localPath: () => __dirname,
  dataSchemaFiles: async () => [
    ...(await repositoryWithRefreshKeys.dataSchemaFiles()),
    {
      fileName: 'view.js', content: `
view('SqlView', {
  cubes: [{
    join_path: Sql,
    includes: '*',
  }],
});
`,
    },
  ],
};

const repositoryWithRefreshSql: SchemaFileRepository = {
  localPath: () => __dirname,
  dataSchemaFiles: () => Promise.resolve([
    {
      fileName: 'main.js', content: `
cube('Foo', {
  sql: \`select * from foo_\${SECURITY_CONTEXT.tenantId.unsafeValue()}\`,

  measures: {
    count: {
      type: 'count'
    },

    total: {
      sql: 'amount',
      type: 'sum'
    }
  },

  dimensions: {
    time: {
      sql: 'timestamp',
      type: 'time'
    }
  },

  preAggregations: {
    partitioned: {
      type: 'rollup',
      measureReferences: [count],
      timeDimensionReference: time,
      granularity: 'day',
      partitionGranularity: 'day',
      refreshKey: {
        sql: 'SELECT MAX(updated_at) FROM foo_updates'
      }
    },
    incremental: {
      type: 'rollup',
      measureReferences: [count],
      timeDimensionReference: time,
      granularity: 'hour',
      partitionGranularity: 'day',
      refreshKey: {
        every: '1 hour',
        incremental: true,
        updateWindow: '1 day'
      },
      buildRangeStart: {
        sql: 'SELECT min(timestamp) FROM foo_range'
      },
      buildRangeEnd: {
        sql: 'SELECT max(timestamp) FROM foo_range'
      }
    },
    buildRange: {
      type: 'rollup',
      measureReferences: [count],
      timeDimensionReference: time,
      granularity: 'day',
      partitionGranularity: 'month',
      buildRangeStart: {
        sql: 'SELECT min(timestamp) FROM foo_range'
      },
      buildRangeEnd: {
        sql: 'SELECT max(timestamp) FROM foo_range'
      }
    },
    notPartitioned: {
      type: 'rollup',
      measureReferences: [count],
      timeDimensionReference: time,
      granularity: 'day',
      refreshKey: {
        sql: 'SELECT MAX(updated_at) FROM foo_updates'
      }
    },
    original: {
      type: 'originalSql',
      refreshKey: {
        sql: 'SELECT MAX(updated_at) FROM foo_updates'
      }
    },
    every: {
      type: 'rollup',
      measureReferences: [count],
      timeDimensionReference: time,
      granularity: 'day',
      partitionGranularity: 'day',
      refreshKey: {
        every: '1 hour'
      }
    },
    namesItsTable: {
      type: 'rollup',
      measureReferences: [count, total],
      timeDimensionReference: time,
      granularity: 'day',
      partitionGranularity: 'day',
      refreshKey: {
        sql: 'SELECT MAX(updated_at) FROM stb_pre_aggregations.foo_names_its_table'
      }
    }
  }
});
`,
    },
  ]),
};

const repositoryWithRefreshGroup: SchemaFileRepository = {
  localPath: () => __dirname,
  dataSchemaFiles: () => Promise.resolve([
    { fileName: 'orders.yml', content: `
cubes:
  - name: Orders
    sql: SELECT * FROM orders WHERE loaded_at <= {WATERMARKS.etl}
    refresh_group: etl
    refresh_groups:
      - name: etl
        watermark:
          sql: SELECT group_version
          every: 1 second
    measures:
      - name: count
        type: count
    dimensions:
      - name: time
        sql: timestamp
        type: time
    pre_aggregations:
      - name: daily
        measures:
          - count
        time_dimension: time
        granularity: day
        partition_granularity: month
        scheduled_refresh: true
        refresh_group: etl
        refresh_key:
          sql: SELECT daily_version
          every: 1 second
` },
    { fileName: 'returns.js', content: `
      cube('Returns', {
        sql: \`select * from returns where loaded_at <= \${WATERMARKS.etl}\`,
        refreshGroup: 'Orders.etl',
        measures: {
          count: { type: 'count' },
        },
        preAggregations: {
          total: {
            measures: [count],
            scheduledRefresh: true,
            refreshGroup: 'Orders.etl',
            refreshKey: { sql: 'SELECT total_version', every: '1 second' },
          },
        },
      });
    ` },
  ]),
};

const repositoryWithTwoRefreshGroups: SchemaFileRepository = {
  localPath: () => __dirname,
  dataSchemaFiles: async () => (await repositoryWithRefreshGroup.dataSchemaFiles()).concat({ fileName: 'refunds.yml', content: `
cubes:
  - name: Refunds
    sql: SELECT * FROM refunds WHERE loaded_at <= {WATERMARKS.nightly}
    refresh_group: nightly
    refresh_groups:
      - name: nightly
        watermark:
          sql: SELECT group_version
          every: 1 second
    measures:
      - name: count
        type: count
    pre_aggregations:
      - name: total
        measures:
          - count
        scheduled_refresh: true
        refresh_group: nightly
        refresh_key:
          sql: SELECT total_version
          every: 1 second
` }),
};

class MockDriver extends BaseDriver {
  public tables: any[] = [];

  public createdTables: any[] = [];

  public tablesReady: any[] = [];

  public executedQueries: any[] = [];

  public cancelledQueries: any[] = [];

  // Keeps queries in flight across event-loop turns, like a real driver. The suite also
  // passes with 0; larger values only add wall-clock time.
  protected tablesQueryDelay: number = 10;

  protected queryDelay: number = 10;

  // Extra delay of the queries that match, such as the build of one pre-aggregation
  public slowQueryPattern: RegExp | null = null;

  public slowQueryDelay: number = 0;

  private schema: any;

  public shouldFailQuery: boolean = false;

  public failQueryPattern: RegExp | null = null;

  public queryAttempts: number = 0;

  /** Values of the refresh keys whose SQL selects them, by name: a function gets the query's params */
  public refreshKeyValues: Record<string, unknown> = {};

  public constructor() {
    super();
  }

  // eslint-disable-next-line @typescript-eslint/no-empty-function
  public async testConnection() {}

  /** The params of each executed query, in the order of `executedQueries` */
  public executedParams: unknown[][] = [];

  public query(query: string, values: unknown[] = []) {
    this.executedQueries.push(query);
    this.executedParams.push(values);

    // Track query attempts for backoff testing
    if (this.failQueryPattern && query.match(this.failQueryPattern)) {
      this.queryAttempts++;
    }

    // Each part in order, without a regular expression that could backtrack on a long query
    const contains = (...parts: string[]) => {
      let from = 0;
      return parts.every(part => {
        const index = query.indexOf(part, from);
        from = index + part.length;
        return index !== -1;
      });
    };

    let promise: any = Promise.resolve([query]);
    const delay = this.queryDelay + (this.slowQueryPattern && query.match(this.slowQueryPattern) ? this.slowQueryDelay : 0);
    promise = promise.then((res: unknown) => new Promise(resolve => setTimeout(() => resolve(res), delay)));

    if (query.includes('sql_cube_refresh')) {
      promise = promise.then(() => [{ refresh_key: 'sql-key' }]);
    }

    const refreshKeyName = Object.keys(this.refreshKeyValues).find(name => query.includes(`SELECT ${name}`));
    if (refreshKeyName) {
      const value = this.refreshKeyValues[refreshKeyName];
      promise = promise.then(() => [{ refresh_key: typeof value === 'function' ? value(values) : value }]);
    }

    // Simulate query failure for backoff testing
    if (this.shouldFailQuery && this.failQueryPattern && query.match(this.failQueryPattern)) {
      promise = promise.then(() => {
        throw new Error('Simulated datasource error');
      });
    }

    if (contains('min(', 'timestamp', 'foo')) {
      promise = promise.then(() => [{ min: '2020-12-27T00:00:00.000' }]);
    }

    if (contains('max(', 'timestamp')) {
      promise = promise.then(() => [{ max: '2020-12-31T01:00:00.000' }]);
    }

    if (query.includes('min(') && query.includes('timestamp') && query.includes('orders')) {
      promise = promise.then(() => [{ min: '2020-10-15T00:00:00.000' }]);
    }

    if (contains('min(', 'timestamp', 'bar')) {
      promise = promise.then(() => [{ min: '2020-12-29T00:00:00.000' }]);
    }

    if (contains('max(', 'timestamp', 'bar')) {
      promise = promise.then(() => [{ max: '2020-12-31T01:00:00.000' }]);
    }

    if (this.tablesReady.find(t => query.indexOf(t) !== -1)) {
      promise = promise.then((res: unknown[]) => res.concat({ tableReady: true }));
    }

    promise.cancel = () => {
      this.cancelledQueries.push(query);
    };
    return promise;
  }

  public async getTablesQuery(schema: string) {
    if (this.tablesQueryDelay) {
      await this.delay(this.tablesQueryDelay);
    }
    return this.tables.map(t => ({ table_name: t.replace(`${schema}.`, '') }));
  }

  public delay(timeout: number) {
    return new Promise(resolve => setTimeout(() => resolve(null), timeout));
  }

  public async createSchemaIfNotExists(schema: string): Promise<null> {
    this.schema = schema;
    return null;
  }

  public loadPreAggregationIntoTable(preAggregationTableName: string, loadSql: string, params: unknown[] = []) {
    const matchedTableName = preAggregationTableName.match(/^(.*)_([0-9a-z]+)_([0-9a-z]+)_([0-9a-z]+)$/);
    const timezoneMatch = loadSql.match(/AT TIME ZONE '(.*?)'/);
    const timezone = timezoneMatch && timezoneMatch[1];
    const match = loadSql.match(/FROM\s+(?:(\S+)(?:_(?:[0-9a-z]+)_(?:[0-9a-z]+)_(?:[0-9a-z]+))|(\S+))/i);
    this.createdTables.push({
      tableName: matchedTableName[1],
      timezone,
      fromTable: match[1] ? { preAggTable: match[1] && match[1].trim() } : match[2] && match[2].trim(),
    });
    this.tables.push(preAggregationTableName.substring(0, 100));
    const promise: any = this.query(loadSql, params);
    const resPromise: any = promise.then(() => this.tablesReady.push(preAggregationTableName.substring(0, 100)));
    resPromise.cancel = promise.cancel;
    return resPromise;
  }

  public async dropTable(tableName: string) {
    this.tables = this.tables.filter(t => t !== tableName);
    return this.query(`DROP TABLE ${tableName}`);
  }

  public async tableColumnTypes() {
    return [{ name: 'foo', type: 'int' }];
  }
}

let testCounter = 1;

let backgroundErrors: unknown[] = [];

const assertSecurityContext = (securityContext: unknown, skipAssertSecurityContext?: true) => {
  try {
    expect(typeof securityContext).toEqual('object');
    if (!skipAssertSecurityContext) {
      expect(securityContext).toHaveProperty('tenantId');
    }
  } catch (e) {
    backgroundErrors.push(e);
    throw e;
  }
};

class TestRefreshScheduler extends RefreshScheduler {
  public declare readonly refreshGroupSnapshotUpdatedAt: LRUCache<string, number>;

  public declare manualBuildQueuePollInterval: number;

  public declare manualBuildQueueTimeout: number;

  public declare readonly manualBuildQueueWatches: RefreshScheduler['manualBuildQueueWatches'];

  public static readonly chainsOf: typeof RefreshScheduler.partitionChains = RefreshScheduler.partitionChains;

  public updateRefreshGroupSnapshots(...args: Parameters<RefreshScheduler['updateRefreshGroupSnapshots']>) {
    return super.updateRefreshGroupSnapshots(...args);
  }

  public refreshPreAggregations(...args: Parameters<RefreshScheduler['refreshPreAggregations']>) {
    return super.refreshPreAggregations(...args);
  }

  public refreshPreAggregationsWithWorkers(...args: Parameters<RefreshScheduler['refreshPreAggregationsWithWorkers']>) {
    return super.refreshPreAggregationsWithWorkers(...args);
  }

  public updateRefreshGroupsAfterQueue(...args: Parameters<RefreshScheduler['updateRefreshGroupsAfterQueue']>) {
    return super.updateRefreshGroupsAfterQueue(...args);
  }

  public updateRefreshGroupsOfBuild(...args: Parameters<RefreshScheduler['updateRefreshGroupsOfBuild']>) {
    return super.updateRefreshGroupsOfBuild(...args);
  }
}

/**
 * Collects the refresh group checks that manual builds start without awaiting them, waits for
 * them, and reads a group's snapshot through a query's pre-aggregation.
 */
const trackRefreshGroupChecks = (
  { refreshScheduler, mockDriver, serverCore, compilerApi }: ReturnType<typeof setupScheduler>,
  ctx: { authInfo: object, securityContext: object, requestId: string },
) => {
  const updates: Promise<void>[] = [];
  const updateAfterJobs = refreshScheduler.updateRefreshGroupSnapshotsAfterJobs.bind(refreshScheduler);
  const update = jest.spyOn(refreshScheduler, 'updateRefreshGroupSnapshotsAfterJobs')
    .mockImplementation((...args) => {
      const done = updateAfterJobs(...args);
      updates.push(done);
      return done;
    });

  return {
    /** The time zones and groups of each check, in order */
    checks: () => update.mock.calls.map(args => args.slice(1)),
    waitForChecks: async (count = 1) => {
      for (let i = 0; updates.length < count && i < 100; i++) {
        await mockDriver.delay(100);
      }
      await Promise.all(updates);
    },
    snapshot: async (measure = 'Returns.count') => {
      const preAggregations = (await serverCore.getOrchestratorApi(ctx)).getQueryOrchestrator().getPreAggregations();
      const sqlQuery = await compilerApi.getSql(<NormalizedQuery>{ measures: [measure], timezone: 'UTC' });
      return preAggregations.getRefreshGroupSnapshot(PreAggregations.refreshGroupKeyDescriptions(sqlQuery.preAggregations[0])[0]);
    },
  };
};

const setupScheduler = ({ repository, useOriginalSqlPreAggregations, skipAssertSecurityContext, refreshKeyRenewalThreshold }: {
  repository: SchemaFileRepository,
  useOriginalSqlPreAggregations?: boolean,
  skipAssertSecurityContext?: true,
  refreshKeyRenewalThreshold?: number
}) => {
  const mockDriver = new MockDriver();
  const externalDriver = new MockDriver();

  class CubejsServerCoreDisabledRefreshTimer extends CubejsServerCore {
    public startScheduledRefreshTimer(): null {
      // disabling interval
      return null;
    }
  }

  const serverCore = new CubejsServerCoreDisabledRefreshTimer({
    apiSecret: 'foo',
    logger: testLogger,
    driverFactory: async ({ securityContext }) => {
      assertSecurityContext(securityContext, skipAssertSecurityContext);

      return mockDriver;
    },
    externalDriverFactory: async ({ securityContext }) => {
      assertSecurityContext(securityContext, skipAssertSecurityContext);

      return externalDriver;
    },
    orchestratorOptions: () => ({
      continueWaitTimeout: 1,
      queryCacheOptions: {
        queueOptions: () => ({
          concurrency: 2,
        }),
        ...(refreshKeyRenewalThreshold !== undefined && { refreshKeyRenewalThreshold }),
      },
      preAggregationsOptions: {
        queueOptions: () => ({
          executionTimeout: 2,
          concurrency: 2,
        }),
      },
      redisPrefix: `TEST_${testCounter++}`,
    })
  });

  const compilerApi = new CompilerApi(
    repository,
    async () => 'postgres',
    {
      compileContext: {
        useOriginalSqlPreAggregations,
      },
      logger: testLogger,
    }
  );

  jest.spyOn(serverCore, 'getCompilerApi').mockImplementation(async () => compilerApi);

  const refreshScheduler = new TestRefreshScheduler(serverCore);
  return { refreshScheduler, compilerApi, mockDriver, serverCore };
};

// As if the touch pass interval had passed: clears the markers of every scope's last touch pass
const removeTouchPasses = async (serverCore: CubejsServerCore, ctx: any) => {
  const queryCache = (await serverCore.getOrchestratorApi(ctx)).getQueryOrchestrator().getQueryCache();
  const keys = await queryCache.getCacheDriver().keysStartingWith(queryCache.getKey('SQL_PRE_AGGREGATIONS_TOUCH_PASS', ''));
  await Promise.all(keys.map(key => queryCache.getCacheDriver().remove(key)));
};

describe('Refresh Scheduler', () => {
  jest.setTimeout(60000);

  beforeEach(async () => {
    delete process.env.CUBEJS_DROP_PRE_AGG_WITHOUT_TOUCH;
    delete process.env.CUBEJS_TOUCH_PRE_AGG_TIMEOUT;
    delete process.env.CUBEJS_TOUCH_PRE_AGG_CACHE_MAX_AGE;
    delete process.env.CUBEJS_DB_QUERY_TIMEOUT;
    delete process.env.CUBEJS_REFRESH_KEY_LOCAL_TIME;
    backgroundErrors = [];
  });

  afterEach(() => {
    const [error] = backgroundErrors;
    backgroundErrors = [];
    if (error) {
      throw error;
    }
  });

  afterAll(async () => {
    // align logs from STDOUT
    await pausePromise(250);
  });

  test('Round robin pre-aggregation refresh by history priority', async () => {
    process.env.CUBEJS_EXTERNAL_DEFAULT = 'false';
    process.env.CUBEJS_SCHEDULED_REFRESH_DEFAULT = 'true';
    const {
      refreshScheduler, mockDriver,
    } = setupScheduler({ repository: repositoryWithPreAggregations, useOriginalSqlPreAggregations: true });
    const result1 = [
      { tableName: 'stb_pre_aggregations.foo_first20201231', timezone: 'UTC', fromTable: 'foo_tenant1' },
      { tableName: 'stb_pre_aggregations.foo_main', timezone: null, fromTable: 'foo_tenant1' },
      {
        tableName: 'stb_pre_aggregations.foo_second20201231',
        timezone: 'UTC',
        fromTable: { preAggTable: 'stb_pre_aggregations.foo_main' },
      },
      { tableName: 'stb_pre_aggregations.foo_first20201230', timezone: 'UTC', fromTable: 'foo_tenant1' },
      {
        tableName: 'stb_pre_aggregations.foo_second20201230',
        timezone: 'UTC',
        fromTable: { preAggTable: 'stb_pre_aggregations.foo_main' },
      },
      { tableName: 'stb_pre_aggregations.foo_first20201229', timezone: 'UTC', fromTable: 'foo_tenant1' },
      {
        tableName: 'stb_pre_aggregations.foo_second20201229',
        timezone: 'UTC',
        fromTable: { preAggTable: 'stb_pre_aggregations.foo_main' },
      },
      { tableName: 'stb_pre_aggregations.foo_first20201228', timezone: 'UTC', fromTable: 'foo_tenant1' },
      {
        tableName: 'stb_pre_aggregations.foo_second20201228',
        timezone: 'UTC',
        fromTable: { preAggTable: 'stb_pre_aggregations.foo_main' },
      },
      { tableName: 'stb_pre_aggregations.foo_orphaned20201227', timezone: 'UTC', fromTable: 'foo_tenant1' },
    ];

    const result2 = [
      { tableName: 'stb_pre_aggregations.foo_orphaned20201231', timezone: 'UTC', fromTable: 'foo_tenant1' },
      { tableName: 'stb_pre_aggregations.bar_first20201231', timezone: 'UTC', fromTable: 'bar' },
      { tableName: 'stb_pre_aggregations.foo_orphaned20201230', timezone: 'UTC', fromTable: 'foo_tenant1' },
      { tableName: 'stb_pre_aggregations.bar_first20201230', timezone: 'UTC', fromTable: 'bar' },
      { tableName: 'stb_pre_aggregations.foo_orphaned20201229', timezone: 'UTC', fromTable: 'foo_tenant1' },
      { tableName: 'stb_pre_aggregations.bar_first20201229', timezone: 'UTC', fromTable: 'bar' },
      { tableName: 'stb_pre_aggregations.foo_orphaned20201228', timezone: 'UTC', fromTable: 'foo_tenant1' },
      { tableName: 'stb_pre_aggregations.foo_first20201227', timezone: 'UTC', fromTable: 'foo_tenant1', },
      {
        tableName: 'stb_pre_aggregations.foo_second20201227',
        timezone: 'UTC',
        fromTable: { preAggTable: 'stb_pre_aggregations.foo_main' },
      },
    ];

    const ctx = { authInfo: { tenantId: 'tenant1' }, securityContext: { tenantId: 'tenant1' }, requestId: 'XXX' };
    const queryIteratorState = {};

    for (let i = 0; i < 1000; i++) {
      const refreshResult = await refreshScheduler.runScheduledRefresh(ctx, {
        concurrency: 2, workerIndices: [0], queryIteratorState, preAggregationsWarmup: true,
      });
      expect(mockDriver.createdTables).toEqual(
        R.take(mockDriver.createdTables.length, result1),
      );
      if (refreshResult.finished) {
        break;
      }
    }

    for (let i = 0; i < 1000; i++) {
      const refreshResult = await refreshScheduler.runScheduledRefresh(ctx, {
        concurrency: 2, workerIndices: [1], queryIteratorState, preAggregationsWarmup: true,
      });
      expect(mockDriver.createdTables).toEqual(
        R.take(mockDriver.createdTables.length, result1.concat(result2)),
      );
      if (refreshResult.finished) {
        break;
      }
    }
  });

  test('Refresh group serves the tables of its last complete refresh', async () => {
    process.env.CUBEJS_EXTERNAL_DEFAULT = 'false';
    const { refreshScheduler, mockDriver, serverCore, compilerApi } = setupScheduler({
      repository: repositoryWithRefreshGroup,
      skipAssertSecurityContext: true,
    });
    const ctx = { authInfo: {}, securityContext: {}, requestId: 'refresh-group' };
    mockDriver.refreshKeyValues = { group_version: 1, daily_version: 1, total_version: 1 };

    const orchestratorApi = await serverCore.getOrchestratorApi(ctx);
    const preAggregations = orchestratorApi.getQueryOrchestrator().getPreAggregations();

    let refreshCounter = 0;
    const refresh = async () => {
      // `every: 1 second` refresh keys are renewed after a second, by a request other than the last one
      await mockDriver.delay(1100);
      refreshCounter++;

      for (let i = 0; i < 1000; i++) {
        const { finished } = await refreshScheduler.runScheduledRefresh({ ...ctx, requestId: `refresh-group-${refreshCounter}` }, {
          concurrency: 1, workerIndices: [0], timezones: ['UTC'],
        });

        if (finished) {
          return;
        }
      }
      throw new Error('Scheduled refresh did not finish');
    };

    // The tables a query reads for each pre-aggregation, by its table name
    const servedTables = async () => {
      const result: Record<string, string> = {};

      for (const query of [
        { measures: ['Orders.count'], timeDimensions: [{ dimension: 'Orders.time', granularity: 'day' }], timezone: 'UTC' },
        { measures: ['Returns.count'], timezone: 'UTC' },
      ] as NormalizedQuery[]) {
        const sqlQuery = await compilerApi.getSql(query);
        const { preAggregationsTablesToTempTables } = await preAggregations.loadAllPreAggregationsIfNeeded({
          preAggregations: sqlQuery.preAggregations,
          requestId: 'refresh-group-query',
        });

        for (const [tableName, { targetTableName }] of preAggregationsTablesToTempTables) {
          result[tableName] = targetTableName;
        }
      }
      return result;
    };

    const snapshot = async () => {
      const sqlQuery = await compilerApi.getSql({ measures: ['Returns.count'], timezone: 'UTC' });
      return preAggregations.getRefreshGroupSnapshot(PreAggregations.refreshGroupKeyDescriptions(sqlQuery.preAggregations[0])[0]);
    };
    const snapshotTables = async () => R.map(({ tables }) => tables, (await snapshot())!.preAggregations);

    // Only tables that are built record their group key values, however many queries wait for a build
    const recordKeyValues = jest.spyOn(preAggregations, 'setRefreshGroupTableKeyValues');
    mockDriver.slowQueryPattern = /CREATE TABLE stb_pre_aggregations\.returns_total/;
    mockDriver.slowQueryDelay = 1000;

    try {
      const running = refresh();

      while (!mockDriver.executedQueries.some(q => mockDriver.slowQueryPattern!.test(q))) {
        await mockDriver.delay(10);
      }
      await Promise.all([servedTables(), servedTables()]);
      await running;
      expect(R.uniq(recordKeyValues.mock.calls.map(([table]) => table)).sort()).toEqual([...mockDriver.tables].sort());
    } finally {
      recordKeyValues.mockRestore();
      mockDriver.slowQueryPattern = null;
    }
    const first = await snapshotTables();
    expect(Object.keys(first).sort()).toEqual([
      'stb_pre_aggregations.orders_daily',
      'stb_pre_aggregations.returns_total',
    ]);
    // October to December
    expect(first['stb_pre_aggregations.orders_daily']).toHaveLength(3);
    expect(first['stb_pre_aggregations.returns_total']).toHaveLength(1);
    const unionOf = (tables: string[]) => `(${tables.map(t => `SELECT * FROM ${t}`).join(' UNION ALL ')})`;
    expect(await servedTables()).toEqual({
      'stb_pre_aggregations.orders_daily': unionOf(first['stb_pre_aggregations.orders_daily']),
      'stb_pre_aggregations.returns_total': first['stb_pre_aggregations.returns_total'][0],
    });

    // A date range reads only the partitions it overlaps
    const { preAggregationsTablesToTempTables: inRange } = await preAggregations.loadAllPreAggregationsIfNeeded({
      preAggregations: (await compilerApi.getSql(<NormalizedQuery>{
        measures: ['Orders.count'],
        timeDimensions: [{ dimension: 'Orders.time', granularity: 'day', dateRange: ['2020-11-10', '2020-12-05'] }],
        timezone: 'UTC',
      })).preAggregations,
      requestId: 'refresh-group-in-range',
    });
    expect(inRange.map(([, { targetTableName }]) => targetTableName)).toEqual([
      unionOf(first['stb_pre_aggregations.orders_daily'].filter(t => /orders_daily2020(11|12)/.test(t))),
    ]);

    // The group's refresh key is the same: a rebuilt table replaces its entry right away
    mockDriver.refreshKeyValues.daily_version = 2;
    await refresh();
    const second = await snapshotTables();
    // Each partition was rebuilt
    second['stb_pre_aggregations.orders_daily'].forEach(t => expect(first['stb_pre_aggregations.orders_daily']).not.toContain(t));
    expect(second['stb_pre_aggregations.returns_total']).toEqual(first['stb_pre_aggregations.returns_total']);

    // A new value of the group's key rebuilds every member whose SQL reads WATERMARKS, here all of
    // them, even with their own keys unchanged. Until every member is rebuilt, the group serves the
    // tables of the old value.
    mockDriver.refreshKeyValues.group_version = 2;
    mockDriver.failQueryPattern = /returns/;
    mockDriver.shouldFailQuery = true;
    await refresh();
    const dailyBuilds = mockDriver.createdTables.filter(t => t.tableName.startsWith('stb_pre_aggregations.orders_daily'));
    expect(dailyBuilds).toHaveLength(9);
    expect(await snapshotTables()).toEqual(second);
    expect((await snapshot())!.refreshKeyValues).toEqual([[{ refresh_key: 1 }]]);
    expect(await servedTables()).toEqual({
      'stb_pre_aggregations.orders_daily': unionOf(second['stb_pre_aggregations.orders_daily']),
      'stb_pre_aggregations.returns_total': second['stb_pre_aggregations.returns_total'][0],
    });
    // A newer version of a member isn't dropped while the snapshot names an older one
    expect(mockDriver.tables).toEqual(expect.arrayContaining(second['stb_pre_aggregations.orders_daily']));

    // Every member is refreshed for the new version: the group switches to all of them at once
    mockDriver.shouldFailQuery = false;
    // Past the backoff of the failed build
    await mockDriver.delay(2000);
    await refresh();
    const third = await snapshotTables();
    third['stb_pre_aggregations.orders_daily'].forEach(t => expect(second['stb_pre_aggregations.orders_daily']).not.toContain(t));
    expect(third['stb_pre_aggregations.returns_total']).not.toEqual(second['stb_pre_aggregations.returns_total']);
    expect((await snapshot())!.refreshKeyValues).toEqual([[{ refresh_key: 2 }]]);

    // A partition the snapshot doesn't have holds no data instead of failing or being built
    const outOfRange = await compilerApi.getSql(<NormalizedQuery>{
      measures: ['Orders.count'],
      timeDimensions: [{ dimension: 'Orders.time', granularity: 'day', dateRange: ['2021-03-01', '2021-03-31'] }],
      timezone: 'UTC',
    });
    const createdTables = mockDriver.createdTables.length;
    const { preAggregationsTablesToTempTables } = await preAggregations.loadAllPreAggregationsIfNeeded({
      preAggregations: outOfRange.preAggregations,
      requestId: 'refresh-group-out-of-range',
    });
    expect(preAggregationsTablesToTempTables.map(([, { targetTableName }]) => targetTableName)).toEqual([
      `(SELECT * FROM ${third['stb_pre_aggregations.orders_daily'][2]} WHERE 1 = 0)`,
    ]);
    expect(mockDriver.createdTables).toHaveLength(createdTables);

    // A group that fails to update neither fails the pass nor changes its snapshot
    const update = jest.spyOn(preAggregations, 'updateRefreshGroupSnapshot').mockRejectedValueOnce(new Error('Group failed'));

    try {
      const { finished } = await refreshScheduler.runScheduledRefresh({ ...ctx, requestId: 'refresh-group-failure' }, {
        concurrency: 1, workerIndices: [0], timezones: ['UTC'],
      });
      expect(finished).toBe(true);
      expect(update).toHaveBeenCalled();
      expect(await snapshotTables()).toEqual(third);
    } finally {
      update.mockRestore();
    }

    // Builds tables for new key values, with snapshot updates held off
    const refreshWithoutSnapshot = async () => {
      const skip = jest.spyOn(preAggregations, 'updateRefreshGroupSnapshot').mockResolvedValue(null);

      try {
        await refresh();
      } finally {
        skip.mockRestore();
      }
    };

    // A member that fails before its partitions are known holds its group back
    mockDriver.refreshKeyValues.group_version = 3;
    await refreshWithoutSnapshot();
    const getSql = compilerApi.getSql.bind(compilerApi);
    const failReturns = jest.spyOn(compilerApi, 'getSql').mockImplementation((query, options) => (
      (<NormalizedQuery & { preAggregationId?: string }>query).preAggregationId === 'Returns.total'
        ? Promise.reject(new Error('Returns failed'))
        : getSql(query, options)
    ));
    // The snapshot step runs after a pass that fails too, and checks the rest of the group
    const snapshotKey = jest.spyOn(preAggregations, 'refreshGroupSnapshotKey');

    try {
      await mockDriver.delay(1100);
      // As if the last update was over a minute ago
      refreshScheduler.refreshGroupSnapshotUpdatedAt.clear();
      await refreshScheduler.runScheduledRefresh({ ...ctx, requestId: 'refresh-group-member-failure' }, {
        concurrency: 1, workerIndices: [0], timezones: ['UTC'],
      }).catch((): undefined => undefined);
      expect(snapshotKey).toHaveBeenCalled();
    } finally {
      failReturns.mockRestore();
      snapshotKey.mockRestore();
    }

    expect(await snapshotTables()).toEqual(third);
    expect((await snapshot())!.refreshKeyValues).toEqual([[{ refresh_key: 2 }]]);

    // A pass that stops to wait for a build still updates the snapshots, at most once a minute
    const executeQuery = orchestratorApi.executeQuery.bind(orchestratorApi);
    const continueWait = jest.spyOn(orchestratorApi, 'executeQuery').mockImplementation(query => (
      query.preAggregations?.length ? Promise.reject({ error: 'Continue wait' }) : executeQuery(query)
    ));
    const snapshotUpdate = jest.spyOn(preAggregations, 'updateRefreshGroupSnapshot');
    const waitingPass = (requestId: string) => refreshScheduler.runScheduledRefresh({ ...ctx, requestId }, {
      concurrency: 1, workerIndices: [0], timezones: ['UTC'],
    }).catch((): undefined => undefined);

    try {
      // The failed pass above has just updated them
      await waitingPass('refresh-group-continue-wait-1');
      expect(continueWait).toHaveBeenCalled();
      expect(snapshotUpdate).not.toHaveBeenCalled();

      refreshScheduler.refreshGroupSnapshotUpdatedAt.clear();
      await waitingPass('refresh-group-continue-wait-2');
      expect(snapshotUpdate).toHaveBeenCalled();
    } finally {
      continueWait.mockRestore();
      snapshotUpdate.mockRestore();
    }

    // A member's own key changing again after its tables are built for the group's new value
    // doesn't keep the group from switching to them
    mockDriver.refreshKeyValues.group_version = 4;
    await refreshWithoutSnapshot();
    const builtForGroup = mockDriver.tables.filter(t => t.startsWith('stb_pre_aggregations.orders_daily'));
    mockDriver.refreshKeyValues.daily_version = 3;
    mockDriver.failQueryPattern = /orders_daily/;
    mockDriver.shouldFailQuery = true;

    try {
      await refresh();
    } finally {
      mockDriver.shouldFailQuery = false;
    }
    expect((await snapshot())!.refreshKeyValues).toEqual([[{ refresh_key: 4 }]]);
    const fourth = await snapshotTables();
    expect(fourth['stb_pre_aggregations.orders_daily']).toHaveLength(3);
    fourth['stb_pre_aggregations.orders_daily'].forEach(t => {
      expect(builtForGroup).toContain(t);
      expect(third['stb_pre_aggregations.orders_daily']).not.toContain(t);
    });

    // The snapshot step checks no more partitions at once than the pass's concurrency
    const loadAll = preAggregations.loadAllPreAggregationsIfNeeded.bind(preAggregations);
    let inFlight = 0;
    let maxInFlight = 0;
    let dryRuns = 0;
    const countDryRuns = jest.spyOn(preAggregations, 'loadAllPreAggregationsIfNeeded').mockImplementation(async options => {
      if (!options.dryRun) {
        return loadAll(options);
      }
      dryRuns++;
      inFlight++;
      maxInFlight = Math.max(maxInFlight, inFlight);

      try {
        await mockDriver.delay(5);
        return await loadAll(options);
      } finally {
        inFlight--;
      }
    });

    try {
      await refresh();
    } finally {
      countDryRuns.mockRestore();
    }
    expect(dryRuns).toBe(4);
    expect(maxInFlight).toBe(1);

    // The group's key changes again before the group is rebuilt for it: the snapshot still moves
    // to the value every table was built for
    mockDriver.refreshKeyValues.group_version = 5;
    await refreshWithoutSnapshot();
    mockDriver.refreshKeyValues.group_version = 6;
    mockDriver.failQueryPattern = /orders_daily|returns/;
    mockDriver.shouldFailQuery = true;

    try {
      await refresh();
    } finally {
      mockDriver.shouldFailQuery = false;
    }
    expect((await snapshot())!.refreshKeyValues).toEqual([[{ refresh_key: 5 }]]);
  });

  test('WATERMARKS renders as the watermark a table is built for and a query reads', async () => {
    process.env.CUBEJS_EXTERNAL_DEFAULT = 'false';
    const { refreshScheduler, mockDriver, serverCore, compilerApi } = setupScheduler({
      repository: {
        localPath: () => __dirname,
        dataSchemaFiles: () => Promise.resolve([{ fileName: 'orders.yml', content: `
cubes:
  - name: Orders
    sql: SELECT * FROM orders WHERE loaded_at <= {WATERMARKS.etl}
    refresh_group: etl
    refresh_groups:
      - name: etl
        watermark:
          sql: SELECT group_version
          every: 1 second
    measures:
      - name: count
        type: count
    dimensions:
      - name: time
        sql: timestamp
        type: time
    pre_aggregations:
      - name: total
        measures:
          - count
        refresh_key:
          sql: SELECT total_version FROM orders WHERE loaded_at <= {WATERMARKS.etl}
          every: 1 second
` }]),
      },
      skipAssertSecurityContext: true,
    });
    const ctx = { authInfo: {}, securityContext: {}, requestId: 'watermark' };
    mockDriver.refreshKeyValues = { group_version: 'w1', total_version: 1 };

    const orchestratorApi = await serverCore.getOrchestratorApi(ctx);
    const preAggregations = orchestratorApi.getQueryOrchestrator().getPreAggregations();

    let refreshCounter = 0;
    const refresh = async () => {
      await mockDriver.delay(1100);
      refreshCounter++;

      for (let i = 0; i < 1000; i++) {
        const { finished } = await refreshScheduler.runScheduledRefresh({ ...ctx, requestId: `watermark-${refreshCounter}` }, {
          concurrency: 1, workerIndices: [0], timezones: ['UTC'],
        });
        if (finished) {
          return;
        }
      }
      throw new Error('Scheduled refresh did not finish');
    };
    const paramsOf = (pattern: RegExp) => mockDriver.executedQueries
      .map((query, i) => [query, mockDriver.executedParams[i]] as const)
      .filter(([query]) => pattern.test(query))
      .map(([, params]) => params);

    await refresh();
    // The table and its own refresh key read the watermark the group key versions the table with
    expect(R.uniq(paramsOf(/CREATE TABLE stb_pre_aggregations\.orders_total/))).toEqual([['w1']]);
    expect(R.uniq(paramsOf(/SELECT total_version/))).toEqual([['w1']]);

    const rollupQuery = await compilerApi.getSql(<NormalizedQuery>{ measures: ['Orders.count'], timezone: 'UTC' });
    const liveQuery = await compilerApi.getSql(<NormalizedQuery>{ measures: ['Orders.count'], dimensions: ['Orders.time'], timezone: 'UTC' });
    expect(liveQuery.watermarks).toEqual({
      'Orders.etl': { query: [expect.stringContaining('SELECT group_version'), [], expect.any(Object)], version: expect.any(String) },
    });
    const watermarkOf = async (body: Record<string, unknown>) => (await preAggregations.loadAllPreAggregationsIfNeeded({
      requestId: 'watermark-query',
      ...body,
    })).values;

    // A query that reads no table of the group reads the group's snapshot its tables would be served from
    expect(liveQuery.watermarkScope).toEqual({
      timezone: 'UTC',
      preAggregationsSchema: 'stb_pre_aggregations',
    });
    const live = { values: liveQuery.sql[1], watermarks: liveQuery.watermarks, watermarkScope: liveQuery.watermarkScope };
    expect(await watermarkOf(live)).toEqual(['w1']);

    // The group's watermark moves on, but its table fails to build: queries the group serves keep
    // the watermark of the tables they read
    mockDriver.refreshKeyValues.group_version = 'w2';
    mockDriver.failQueryPattern = /CREATE TABLE stb_pre_aggregations\.orders_total/;
    mockDriver.shouldFailQuery = true;

    try {
      await refresh();
    } finally {
      mockDriver.shouldFailQuery = false;
    }
    expect(await watermarkOf({
      preAggregations: rollupQuery.preAggregations,
      values: liveQuery.sql[1],
      watermarks: liveQuery.watermarks,
    })).toEqual(['w1']);
    // ...and so does a query that reads none of them: the watermark the group last finished a refresh with
    expect(await watermarkOf(live)).toEqual(['w1']);

    await refresh();
    expect(paramsOf(/CREATE TABLE stb_pre_aggregations\.orders_total/).slice(-1)).toEqual([['w2']]);
    expect(await watermarkOf({
      preAggregations: rollupQuery.preAggregations,
      values: liveQuery.sql[1],
      watermarks: liveQuery.watermarks,
    })).toEqual(['w2']);
    expect(await watermarkOf(live)).toEqual(['w2']);
  });

  test('A new watermark rebuilds only the pre-aggregations it changes', async () => {
    process.env.CUBEJS_EXTERNAL_DEFAULT = 'false';
    const { refreshScheduler, mockDriver, serverCore, compilerApi } = setupScheduler({
      repository: {
        localPath: () => __dirname,
        dataSchemaFiles: () => Promise.resolve([{ fileName: 'model.yml', content: `
cubes:
  - name: Orders
    sql: SELECT * FROM orders WHERE loaded_at <= {WATERMARKS.etl}
    refresh_group: etl
    refresh_groups:
      - name: etl
        watermark:
          sql: SELECT group_version
          every: 1 second
    measures:
      - name: count
        type: count
    pre_aggregations:
      - name: total
        measures:
          - count
        refresh_key:
          sql: SELECT orders_version
          every: 1 second
  - name: Plain
    sql_table: plain
    measures:
      - name: count
        type: count
    pre_aggregations:
      - name: total
        measures:
          - count
        refresh_group: Orders.etl
        refresh_key:
          sql: SELECT plain_version
          every: 1 second
  - name: Keyed
    sql_table: keyed
    refresh_group: Orders.etl
    measures:
      - name: count
        type: count
    pre_aggregations:
      - name: total
        measures:
          - count
        refresh_key:
          sql: SELECT keyed_version FROM keyed WHERE loaded_at <= {WATERMARKS.etl}
          every: 1 second
` }]),
      },
      skipAssertSecurityContext: true,
    });
    const ctx = { authInfo: {}, securityContext: {}, requestId: 'watermark-members' };
    // Rows of `keyed` loaded up to w3 change its key: it reads the watermark
    mockDriver.refreshKeyValues = {
      group_version: 'w1',
      orders_version: 1,
      plain_version: 1,
      keyed_version: (params: unknown[]) => (params.includes('w3') ? 2 : 1),
    };

    const orchestratorApi = await serverCore.getOrchestratorApi(ctx);
    const preAggregations = orchestratorApi.getQueryOrchestrator().getPreAggregations();

    let refreshCounter = 0;
    const refresh = async () => {
      await mockDriver.delay(1100);
      refreshCounter++;

      for (let i = 0; i < 1000; i++) {
        const { finished } = await refreshScheduler.runScheduledRefresh({ ...ctx, requestId: `watermark-members-${refreshCounter}` }, {
          concurrency: 1, workerIndices: [0], timezones: ['UTC'],
        });
        if (finished) {
          return;
        }
      }
      throw new Error('Scheduled refresh did not finish');
    };
    const failing = async (pattern: RegExp) => {
      mockDriver.failQueryPattern = pattern;
      mockDriver.shouldFailQuery = true;

      try {
        await refresh();
      } finally {
        mockDriver.shouldFailQuery = false;
      }
      // Past the backoff of the failed build
      await mockDriver.delay(2000);
    };
    const snapshot = async () => {
      const sqlQuery = await compilerApi.getSql(<NormalizedQuery>{ measures: ['Plain.count'], timezone: 'UTC' });
      return preAggregations.getRefreshGroupSnapshot(PreAggregations.refreshGroupKeyDescriptions(sqlQuery.preAggregations[0])[0]);
    };
    const snapshotTables = async () => R.map(({ tables }) => tables, (await snapshot())!.preAggregations);
    // Attempts, failed ones included
    const builds = (name: string) => mockDriver.createdTables.filter(t => t.tableName.startsWith(`stb_pre_aggregations.${name}`)).length;

    await refresh();
    expect((await snapshot())!.refreshKeyValues).toEqual([[{ refresh_key: 'w1' }]]);
    const first = await snapshotTables();
    expect(Object.keys(first).sort()).toEqual([
      'stb_pre_aggregations.keyed_total',
      'stb_pre_aggregations.orders_total',
      'stb_pre_aggregations.plain_total',
    ]);
    expect([builds('orders_total'), builds('plain_total'), builds('keyed_total')]).toEqual([1, 1, 1]);

    // A new watermark rebuilds the table its SQL reads it in. The others' refresh keys call for
    // their tables as they are, so they're current for it at once, and wait for that one only.
    mockDriver.refreshKeyValues.group_version = 'w2';
    await failing(/CREATE TABLE stb_pre_aggregations\.orders_total/);
    expect([builds('plain_total'), builds('keyed_total')]).toEqual([1, 1]);
    expect((await snapshot())!.refreshKeyValues).toEqual([[{ refresh_key: 'w1' }]]);
    expect(await snapshotTables()).toEqual(first);

    await refresh();
    expect([builds('plain_total'), builds('keyed_total')]).toEqual([1, 1]);
    expect((await snapshot())!.refreshKeyValues).toEqual([[{ refresh_key: 'w2' }]]);
    const second = await snapshotTables();
    expect(second['stb_pre_aggregations.orders_total']).not.toEqual(first['stb_pre_aggregations.orders_total']);
    expect(second['stb_pre_aggregations.plain_total']).toEqual(first['stb_pre_aggregations.plain_total']);
    expect(second['stb_pre_aggregations.keyed_total']).toEqual(first['stb_pre_aggregations.keyed_total']);

    // WATERMARKS in a refresh key rebuilds the table when the key's value changes with it, and the
    // group waits for that table too
    mockDriver.refreshKeyValues.group_version = 'w3';
    await failing(/CREATE TABLE stb_pre_aggregations\.keyed_total/);
    expect(builds('plain_total')).toBe(1);
    expect((await snapshot())!.refreshKeyValues).toEqual([[{ refresh_key: 'w2' }]]);
    expect(await snapshotTables()).toEqual(second);

    await refresh();
    expect(builds('plain_total')).toBe(1);
    expect((await snapshot())!.refreshKeyValues).toEqual([[{ refresh_key: 'w3' }]]);
    const third = await snapshotTables();
    expect(third['stb_pre_aggregations.orders_total']).not.toEqual(second['stb_pre_aggregations.orders_total']);
    expect(third['stb_pre_aggregations.keyed_total']).not.toEqual(second['stb_pre_aggregations.keyed_total']);
    expect(third['stb_pre_aggregations.plain_total']).toEqual(first['stb_pre_aggregations.plain_total']);
  });

  test('A new watermark no table reads moves its group at once', async () => {
    process.env.CUBEJS_EXTERNAL_DEFAULT = 'false';
    const { refreshScheduler, mockDriver, serverCore, compilerApi } = setupScheduler({
      repository: {
        localPath: () => __dirname,
        dataSchemaFiles: () => Promise.resolve([{ fileName: 'plain.yml', content: `
cubes:
  - name: Plain
    sql_table: plain
    refresh_groups:
      - name: etl
        watermark:
          sql: SELECT group_version
          every: 1 second
    measures:
      - name: count
        type: count
    pre_aggregations:
      - name: total
        measures:
          - count
        refresh_group: etl
        refresh_key:
          sql: SELECT plain_version
          every: 1 second
` }]),
      },
      skipAssertSecurityContext: true,
    });
    const ctx = { authInfo: {}, securityContext: {}, requestId: 'watermark-unread' };
    mockDriver.refreshKeyValues = { group_version: 'w1', plain_version: 1 };

    const orchestratorApi = await serverCore.getOrchestratorApi(ctx);
    const preAggregations = orchestratorApi.getQueryOrchestrator().getPreAggregations();
    const refresh = async (requestId: string) => {
      await mockDriver.delay(1100);

      for (let i = 0; i < 1000; i++) {
        const { finished } = await refreshScheduler.runScheduledRefresh({ ...ctx, requestId }, {
          concurrency: 1, workerIndices: [0], timezones: ['UTC'],
        });
        if (finished) {
          return;
        }
      }
      throw new Error('Scheduled refresh did not finish');
    };
    const snapshot = async () => {
      const sqlQuery = await compilerApi.getSql(<NormalizedQuery>{ measures: ['Plain.count'], timezone: 'UTC' });
      return preAggregations.getRefreshGroupSnapshot(PreAggregations.refreshGroupKeyDescriptions(sqlQuery.preAggregations[0])[0]);
    };

    await refresh('watermark-unread-1');
    const { preAggregations: first } = (await snapshot())!;
    expect(mockDriver.createdTables).toHaveLength(1);

    // Every partition is checked for the new watermark, and its refresh key calls for its table as
    // it is: the pass builds nothing and the group moves to the new watermark
    mockDriver.refreshKeyValues.group_version = 'w2';
    await refresh('watermark-unread-2');
    expect(mockDriver.createdTables).toHaveLength(1);
    expect((await snapshot())!.refreshKeyValues).toEqual([[{ refresh_key: 'w2' }]]);
    expect((await snapshot())!.preAggregations).toEqual(first);
  });

  test('Build jobs alone record the tables of their refresh group', async () => {
    process.env.CUBEJS_EXTERNAL_DEFAULT = 'false';
    const { refreshScheduler, mockDriver, serverCore, compilerApi } = setupScheduler({
      repository: repositoryWithRefreshGroup,
      skipAssertSecurityContext: true,
    });
    const ctx = { authInfo: {}, securityContext: {}, requestId: 'refresh-group-jobs' };
    mockDriver.refreshKeyValues = { group_version: 1, daily_version: 1, total_version: 1 };

    const preAggregations = (await serverCore.getOrchestratorApi(ctx)).getQueryOrchestrator().getPreAggregations();
    const snapshot = async () => {
      const sqlQuery = await compilerApi.getSql(<NormalizedQuery>{ measures: ['Returns.count'], timezone: 'UTC' });
      return preAggregations.getRefreshGroupSnapshot(PreAggregations.refreshGroupKeyDescriptions(sqlQuery.preAggregations[0])[0]);
    };

    const queryingOptions = {
      timezones: ['UTC'],
      preAggregations: [{ id: 'Orders.daily' }, { id: 'Returns.total' }],
      forceBuildPreAggregations: false,
    };
    await refreshScheduler.postBuildJobs(ctx, queryingOptions);

    // Until every partition is built, as a client polling the jobs waits
    for (let i = 0; ; i++) {
      const statuses = (await refreshScheduler.getBuildJobsStatus(ctx, queryingOptions)).map(job => job.status);
      // October to December, and the one table of Returns
      if (statuses.length === 4 && statuses.every(status => status === 'done')) {
        break;
      }
      if (i === 100) {
        throw new Error(`Build jobs did not finish: ${statuses}`);
      }
      await mockDriver.delay(100);
    }
    expect(await snapshot()).toBeNull();

    // Calls while a check runs make it run once more, so a job that finished meanwhile is seen
    const update = jest.spyOn(refreshScheduler, 'updateRefreshGroupSnapshots');
    const updateAfterJobs = () => refreshScheduler.updateRefreshGroupSnapshotsAfterJobs(ctx, ['UTC'], ['Orders.etl']);
    const first = updateAfterJobs();
    while (!update.mock.calls.length) {
      await mockDriver.delay(1);
    }
    await Promise.all([first, updateAfterJobs(), updateAfterJobs()]);
    expect(update).toHaveBeenCalledTimes(2);

    const recorded = (await snapshot())!;
    expect(recorded.refreshKeyValues).toEqual([[{ refresh_key: 1 }]]);
    expect(R.map(({ tables }) => [...tables].sort(), recorded.preAggregations)).toEqual({
      'stb_pre_aggregations.orders_daily': mockDriver.tables.filter(t => t.includes('orders_daily')).sort(),
      'stb_pre_aggregations.returns_total': mockDriver.tables.filter(t => t.includes('returns_total')),
    });
  });

  test('A manual build that ends within the wait records the tables of its refresh group', async () => {
    process.env.CUBEJS_EXTERNAL_DEFAULT = 'false';
    const scheduler = setupScheduler({ repository: repositoryWithRefreshGroup, skipAssertSecurityContext: true });
    const { refreshScheduler, mockDriver } = scheduler;
    // A call that has to continue waiting never checks the group within the test
    refreshScheduler.manualBuildQueuePollInterval = 10 * 60 * 1000;
    const ctx = { authInfo: {}, securityContext: {}, requestId: 'refresh-group-quick-build' };
    mockDriver.refreshKeyValues = { group_version: 1, daily_version: 1, total_version: 1 };
    const { checks, waitForChecks, snapshot } = trackRefreshGroupChecks(scheduler, ctx);

    // Calls again until one ends within the wait, so the last check comes from that call
    for (let i = 0; ; i++) {
      try {
        await refreshScheduler.buildPreAggregations(ctx, {
          timezones: ['UTC'],
          preAggregations: [{ id: 'Orders.daily' }, { id: 'Returns.total' }],
          forceBuildPreAggregations: false,
          throwErrors: true,
        });
        break;
      } catch (e) {
        if ((<{ error: string }>e).error !== 'Continue wait' || i === 100) {
          throw e;
        }
      }
    }
    await waitForChecks();

    expect(checks()).toEqual([[['UTC'], ['Orders.etl']]]);
    expect((await snapshot())?.refreshKeyValues).toEqual([[{ refresh_key: 1 }]]);
  });

  test('A manual build that outlasts the wait records the tables of its refresh group once it ends', async () => {
    process.env.CUBEJS_EXTERNAL_DEFAULT = 'false';
    const scheduler = setupScheduler({ repository: repositoryWithRefreshGroup, skipAssertSecurityContext: true });
    const { refreshScheduler, mockDriver, serverCore } = scheduler;
    refreshScheduler.manualBuildQueuePollInterval = 100;
    const ctx = { authInfo: {}, securityContext: {}, requestId: 'refresh-group-manual-build' };
    mockDriver.refreshKeyValues = { group_version: 1, daily_version: 1, total_version: 1 };
    // Longer than continueWaitTimeout (1s), so the request returns while the table builds, and
    // shorter than the queue's executionTimeout (2s)
    mockDriver.slowQueryPattern = /CREATE TABLE stb_pre_aggregations\.returns_total/;
    mockDriver.slowQueryDelay = 1500;
    const { checks, waitForChecks, snapshot } = trackRefreshGroupChecks(scheduler, ctx);

    // A queue read that fails while the table builds doesn't end the wait
    const orchestratorApi = await serverCore.getOrchestratorApi(ctx);
    const readQueue = orchestratorApi.getPreAggregationQueueQueryDefs.bind(orchestratorApi);
    const queueRead = jest.spyOn(orchestratorApi, 'getPreAggregationQueueQueryDefs')
      .mockRejectedValueOnce(new Error('Queue is unavailable'))
      .mockImplementation(readQueue);

    // As the Build button calls it: once, without waiting for the build
    expect(await refreshScheduler.buildPreAggregations(ctx, {
      timezones: ['UTC'],
      preAggregations: [{ id: 'Orders.daily' }, { id: 'Returns.total' }],
      forceBuildPreAggregations: false,
    })).toBe(true);
    await waitForChecks();

    // One check for the group, once the build ends
    expect(queueRead.mock.calls.length).toBeGreaterThan(1);
    expect(mockDriver.tables.some(t => t.includes('returns_total'))).toBe(true);
    expect(checks()).toEqual([[['UTC'], ['Orders.etl']]]);
    const recorded = (await snapshot())!;
    expect(recorded.refreshKeyValues).toEqual([[{ refresh_key: 1 }]]);
    expect(R.map(({ tables }) => [...tables].sort(), recorded.preAggregations)).toEqual({
      'stb_pre_aggregations.orders_daily': mockDriver.tables.filter(t => t.includes('orders_daily')).sort(),
      'stb_pre_aggregations.returns_total': mockDriver.tables.filter(t => t.includes('returns_total')),
    });
  });

  test('A manual build that joins a build another request queued checks its refresh group once that build ends', async () => {
    process.env.CUBEJS_EXTERNAL_DEFAULT = 'false';
    const scheduler = setupScheduler({ repository: repositoryWithRefreshGroup, skipAssertSecurityContext: true });
    const { refreshScheduler, mockDriver, serverCore } = scheduler;
    refreshScheduler.manualBuildQueuePollInterval = 100;
    const ctx = { authInfo: {}, securityContext: {}, requestId: 'refresh-group-joined-build' };
    mockDriver.refreshKeyValues = { group_version: 1, daily_version: 1, total_version: 1 };
    mockDriver.slowQueryPattern = /CREATE TABLE stb_pre_aggregations\.returns_total/;
    mockDriver.slowQueryDelay = 1500;
    const { waitForChecks, snapshot } = trackRefreshGroupChecks(scheduler, ctx);

    // A query queues the slow build under its own request ID, as one that finds no table does
    const orchestratorApi = await serverCore.getOrchestratorApi(ctx);
    const [{ partitionsWithDependencies: [{ partitions, dependencies }] }] = await refreshScheduler.preAggregationPartitions(ctx, {
      timezones: ['UTC'],
      preAggregations: [{ id: 'Returns.total' }],
    });
    const queryBuild = orchestratorApi.executeQuery({
      preAggregations: dependencies.concat(partitions),
      cacheMode: 'must-revalidate',
      requestId: 'user-query',
      timezone: 'UTC',
      scheduledRefresh: true,
    }).catch((): null => null);
    await mockDriver.delay(200);

    expect(await refreshScheduler.buildPreAggregations(ctx, {
      timezones: ['UTC'],
      preAggregations: [{ id: 'Orders.daily' }, { id: 'Returns.total' }],
      forceBuildPreAggregations: false,
    })).toBe(true);
    await waitForChecks();
    await queryBuild;

    expect(mockDriver.tables.filter(t => t.includes('returns_total'))).toHaveLength(1);
    expect((await snapshot())?.refreshKeyValues).toEqual([[{ refresh_key: 1 }]]);
  });

  test('A manual build with a failed partition still records the refresh groups whose members all built', async () => {
    process.env.CUBEJS_EXTERNAL_DEFAULT = 'false';
    const scheduler = setupScheduler({ repository: repositoryWithTwoRefreshGroups, skipAssertSecurityContext: true });
    const { refreshScheduler, mockDriver } = scheduler;
    refreshScheduler.manualBuildQueuePollInterval = 100;
    const ctx = { authInfo: {}, securityContext: {}, requestId: 'refresh-group-failed-build' };
    mockDriver.refreshKeyValues = { group_version: 1, daily_version: 1, total_version: 1 };
    mockDriver.failQueryPattern = /CREATE TABLE stb_pre_aggregations\.refunds_total/;
    mockDriver.shouldFailQuery = true;
    const { checks, waitForChecks, snapshot } = trackRefreshGroupChecks(scheduler, ctx);

    let error: unknown = null;

    for (let i = 0; !error && i < 100; i++) {
      try {
        await refreshScheduler.buildPreAggregations(ctx, {
          timezones: ['UTC'],
          preAggregations: [{ id: 'Orders.daily' }, { id: 'Returns.total' }, { id: 'Refunds.total' }],
          forceBuildPreAggregations: false,
          throwErrors: true,
        });
      } catch (e) {
        if ((<{ error: string }>e).error !== 'Continue wait') {
          error = e;
        }
      }
    }
    await waitForChecks();

    // The build still reports its error, and checks both groups
    expect(JSON.stringify(error)).toContain('Simulated datasource error');
    expect(checks().at(-1)).toEqual([['UTC'], ['Orders.etl', 'Refunds.nightly']]);
    expect((await snapshot())?.refreshKeyValues).toEqual([[{ refresh_key: 1 }]]);
    expect(await snapshot('Refunds.count')).toBeFalsy();
  });

  test('Manual builds that outlast the wait together share one watch of the queue', async () => {
    process.env.CUBEJS_EXTERNAL_DEFAULT = 'false';
    const scheduler = setupScheduler({ repository: repositoryWithRefreshGroup, skipAssertSecurityContext: true });
    const { refreshScheduler, mockDriver } = scheduler;
    refreshScheduler.manualBuildQueuePollInterval = 100;
    const ctx = { authInfo: {}, securityContext: {}, requestId: 'refresh-group-shared-watch' };
    mockDriver.refreshKeyValues = { group_version: 1, daily_version: 1, total_version: 1 };
    mockDriver.slowQueryPattern = /CREATE TABLE stb_pre_aggregations\.returns_total/;
    mockDriver.slowQueryDelay = 1500;
    const { checks, waitForChecks, snapshot } = trackRefreshGroupChecks(scheduler, ctx);

    // The second click comes while the first build runs, as on a page that shows no progress
    const build = () => refreshScheduler.buildPreAggregations(ctx, {
      timezones: ['UTC'],
      preAggregations: [{ id: 'Orders.daily' }, { id: 'Returns.total' }],
      forceBuildPreAggregations: false,
    });
    expect(await build()).toBe(true);
    await mockDriver.delay(100);
    expect(await build()).toBe(true);
    await waitForChecks();
    await mockDriver.delay(500);

    // Both builds end at the same read of one watch, so they share one check
    expect(checks()).toEqual([[['UTC'], ['Orders.etl']]]);
    expect((await snapshot())?.refreshKeyValues).toEqual([[{ refresh_key: 1 }]]);
  });

  test('A manual build that ends first in a shared watch is checked without waiting for the others', async () => {
    process.env.CUBEJS_EXTERNAL_DEFAULT = 'false';
    const scheduler = setupScheduler({ repository: repositoryWithTwoRefreshGroups, skipAssertSecurityContext: true });
    const { refreshScheduler, mockDriver } = scheduler;
    refreshScheduler.manualBuildQueuePollInterval = 100;
    const ctx = { authInfo: {}, securityContext: {}, requestId: 'refresh-group-watch-order' };
    mockDriver.refreshKeyValues = { group_version: 1, daily_version: 1, total_version: 1 };
    mockDriver.slowQueryPattern = /CREATE TABLE stb_pre_aggregations\.(returns|refunds)_total/;
    mockDriver.slowQueryDelay = 1500;
    const { checks, waitForChecks } = trackRefreshGroupChecks(scheduler, ctx);

    // The second build starts later, so it ends later, and joins the first one's watch
    expect(await refreshScheduler.buildPreAggregations(ctx, {
      timezones: ['UTC'],
      preAggregations: [{ id: 'Orders.daily' }, { id: 'Returns.total' }],
      forceBuildPreAggregations: false,
    })).toBe(true);
    await mockDriver.delay(300);
    expect(await refreshScheduler.buildPreAggregations(ctx, {
      timezones: ['UTC'],
      preAggregations: [{ id: 'Refunds.total' }],
      forceBuildPreAggregations: false,
    })).toBe(true);

    // The first build's group is checked alone, before the second build ends
    await waitForChecks();
    expect(checks()).toEqual([[['UTC'], ['Orders.etl']]]);

    await waitForChecks(2);
    expect(checks()).toEqual([[['UTC'], ['Orders.etl']], [['UTC'], ['Refunds.nightly']]]);
  });

  test('A queue watch checks its build an hour after it started when the queue never clears', async () => {
    process.env.CUBEJS_EXTERNAL_DEFAULT = 'false';
    const scheduler = setupScheduler({ repository: repositoryWithRefreshGroup, skipAssertSecurityContext: true });
    const { refreshScheduler, mockDriver, serverCore } = scheduler;
    refreshScheduler.manualBuildQueuePollInterval = 100;
    // The hour, shortened: past continueWaitTimeout (1s), well before the slow build ends
    refreshScheduler.manualBuildQueueTimeout = 300;
    const ctx = { authInfo: {}, securityContext: {}, requestId: 'refresh-group-watch-deadline' };
    mockDriver.refreshKeyValues = { group_version: 1, daily_version: 1, total_version: 1 };
    mockDriver.slowQueryPattern = /CREATE TABLE stb_pre_aggregations\.returns_total/;
    mockDriver.slowQueryDelay = 1500;
    const { checks, waitForChecks } = trackRefreshGroupChecks(scheduler, ctx);

    // Every read fails, so only the deadline ends the watch
    const orchestratorApi = await serverCore.getOrchestratorApi(ctx);
    jest.spyOn(orchestratorApi, 'getPreAggregationQueueQueryDefs').mockRejectedValue(new Error('Queue is unavailable'));

    expect(await refreshScheduler.buildPreAggregations(ctx, {
      timezones: ['UTC'],
      preAggregations: [{ id: 'Orders.daily' }, { id: 'Returns.total' }],
      forceBuildPreAggregations: false,
    })).toBe(true);
    await waitForChecks();

    expect(checks()).toEqual([[['UTC'], ['Orders.etl']]]);
    expect(refreshScheduler.manualBuildQueueWatches.size).toBe(0);
  });

  test('Builds of two apps that share a security context are watched and checked apart', async () => {
    process.env.CUBEJS_EXTERNAL_DEFAULT = 'false';
    const scheduler = setupScheduler({ repository: repositoryWithRefreshGroup, skipAssertSecurityContext: true });
    const { refreshScheduler, serverCore, compilerApi } = scheduler;
    refreshScheduler.manualBuildQueuePollInterval = 200;
    const otherCompilerApi = new CompilerApi(repositoryWithRefreshGroup, async () => 'postgres', { logger: testLogger });
    jest.spyOn(serverCore, 'getCompilerApi')
      .mockImplementation(async context => (context.authInfo?.app === 'other' ? otherCompilerApi : compilerApi));
    const ctx = { authInfo: { app: 'one' }, securityContext: {}, requestId: 'refresh-group-app-one' };
    const otherCtx = { authInfo: { app: 'other' }, securityContext: {}, requestId: 'refresh-group-app-other' };
    const orchestratorApi = await serverCore.getOrchestratorApi(ctx);
    const preAggregations = await refreshScheduler.preAggregationPartitions(ctx, {
      timezones: ['UTC'],
      preAggregations: [{ id: 'Orders.daily' }],
    });

    // Each app's build ends in its own watch, under its own context
    const ofBuild = jest.spyOn(refreshScheduler, 'updateRefreshGroupsOfBuild').mockResolvedValue(undefined);
    await Promise.all([ctx, otherCtx].map(context => refreshScheduler.updateRefreshGroupsAfterQueue(
      context, orchestratorApi, ['UTC'], preAggregations
    )));
    expect(ofBuild.mock.calls.map(([context]) => context.requestId).sort())
      .toEqual(['refresh-group-app-one', 'refresh-group-app-other']);

    // Each app's check after build jobs runs with its own compiler
    const update = jest.spyOn(refreshScheduler, 'updateRefreshGroupSnapshots').mockResolvedValue(true);
    await Promise.all([ctx, otherCtx].map(context => refreshScheduler.updateRefreshGroupSnapshotsAfterJobs(
      context, ['UTC'], ['Orders.etl']
    )));
    expect(update).toHaveBeenCalledTimes(2);
    expect(update.mock.calls.map(args => args[1])).toEqual(expect.arrayContaining([compilerApi, otherCompilerApi]));
  });

  test('A waiting pass of one app doesn\'t delay the snapshot update of another app with the same security context', async () => {
    const { refreshScheduler, compilerApi } = setupScheduler({ repository: repositoryWithRefreshGroup, skipAssertSecurityContext: true });
    const otherCompilerApi = new CompilerApi(repositoryWithRefreshGroup, async () => 'postgres', { logger: testLogger });
    const ctx = { authInfo: {}, securityContext: {}, requestId: 'refresh-group-interval-apps' };
    // Each pass stops before its end, as one that waits for a build does
    jest.spyOn(refreshScheduler, 'refreshPreAggregationsWithWorkers').mockRejectedValue({ error: 'Continue wait' });
    const update = jest.spyOn(refreshScheduler, 'updateRefreshGroupSnapshots').mockResolvedValue(true);

    for (const api of [compilerApi, otherCompilerApi]) {
      await refreshScheduler.refreshPreAggregations(ctx, api, {
        concurrency: 1, workerIndices: [0], timezones: ['UTC'], contextSymbols: { securityContext: {} },
      }).catch((): undefined => undefined);
    }
    expect(update.mock.calls.map(args => args[1])).toEqual([compilerApi, otherCompilerApi]);
  });

  test('A queue watch whose compiler lookup fails logs the error instead of rejecting', async () => {
    process.env.CUBEJS_EXTERNAL_DEFAULT = 'false';
    const { refreshScheduler, serverCore } = setupScheduler({ repository: repositoryWithRefreshGroup, skipAssertSecurityContext: true });
    const ctx = { authInfo: {}, securityContext: {}, requestId: 'refresh-group-watch-compiler-error' };
    const orchestratorApi = await serverCore.getOrchestratorApi(ctx);
    const preAggregations = await refreshScheduler.preAggregationPartitions(ctx, {
      timezones: ['UTC'],
      preAggregations: [{ id: 'Orders.daily' }],
    });
    jest.spyOn(serverCore, 'getCompilerApi').mockRejectedValue(new Error('compiler failed'));

    // Nobody awaits the watch, so a rejection would be unhandled
    await expect(refreshScheduler.updateRefreshGroupsAfterQueue(ctx, orchestratorApi, ['UTC'], preAggregations))
      .resolves.toBeUndefined();
    expect(refreshScheduler.manualBuildQueueWatches.size).toBe(0);
  });

  test('A manual build of pre-aggregations in no refresh group checks no group', async () => {
    process.env.CUBEJS_EXTERNAL_DEFAULT = 'false';
    process.env.CUBEJS_SCHEDULED_REFRESH_DEFAULT = 'true';
    const { refreshScheduler } = setupScheduler({ repository: repositoryWithPreAggregations, useOriginalSqlPreAggregations: true });
    const ctx = { authInfo: { tenantId: 'tenant1' }, securityContext: { tenantId: 'tenant1' }, requestId: 'no-group-manual-build' };
    const update = jest.spyOn(refreshScheduler, 'updateRefreshGroupSnapshotsAfterJobs');

    for (let i = 0; ; i++) {
      try {
        await refreshScheduler.buildPreAggregations(ctx, {
          timezones: ['UTC'],
          preAggregations: [{ id: 'Foo.second', partitions: ['stb_pre_aggregations.foo_second20201230'] }],
          forceBuildPreAggregations: false,
          throwErrors: true,
        });
        break;
      } catch (e) {
        if ((<{ error: string }>e).error !== 'Continue wait' || i === 100) {
          throw e;
        }
      }
    }

    expect(update).not.toHaveBeenCalled();
  });

  test('A check after build jobs waits for the group\'s lock and retries a failed check', async () => {
    const { refreshScheduler } = setupScheduler({ repository: repositoryWithRefreshGroup, skipAssertSecurityContext: true });
    const ctx = { authInfo: {}, securityContext: {}, requestId: 'refresh-group-jobs-retry' };
    const update = jest.spyOn(refreshScheduler, 'updateRefreshGroupSnapshots')
      .mockResolvedValueOnce(false)
      .mockResolvedValueOnce(true);

    await refreshScheduler.updateRefreshGroupSnapshotsAfterJobs(ctx, ['UTC'], ['Orders.etl']);
    expect(update).toHaveBeenCalledTimes(2);
    expect(update.mock.calls.map(args => args[5])).toEqual([true, true]);
  });

  test('A stored iterator\'s refresh group step reuses the partitions the iterator expanded', async () => {
    process.env.CUBEJS_EXTERNAL_DEFAULT = 'false';
    const { refreshScheduler, mockDriver, serverCore } = setupScheduler({
      repository: repositoryWithRefreshGroup,
      skipAssertSecurityContext: true,
    });
    const ctx = { authInfo: {}, securityContext: {}, requestId: 'refresh-group-iterator-state' };
    mockDriver.refreshKeyValues = { group_version: 1, daily_version: 1, total_version: 1 };
    const queryIteratorState = {};
    const run = () => refreshScheduler.runScheduledRefresh(ctx, { concurrency: 1, workerIndices: [0], queryIteratorState });

    await run();
    const orchestratorApi = await serverCore.getOrchestratorApi(ctx);
    const expand = jest.spyOn(orchestratorApi, 'expandPartitionsInPreAggregations');

    try {
      await run();
      expect(expand).not.toHaveBeenCalled();
    } finally {
      expand.mockRestore();
    }
  });

  test('Manual build', async () => {
    process.env.CUBEJS_EXTERNAL_DEFAULT = 'false';
    process.env.CUBEJS_SCHEDULED_REFRESH_DEFAULT = 'true';
    const {
      refreshScheduler, mockDriver,
    } = setupScheduler({ repository: repositoryWithPreAggregations, useOriginalSqlPreAggregations: true });

    const ctx = { authInfo: { tenantId: 'tenant1' }, securityContext: { tenantId: 'tenant1' }, requestId: 'XXX' };

    for (let i = 0; i < 100; i++) {
      try {
        await refreshScheduler.buildPreAggregations(ctx, {
          timezones: ['UTC'],
          preAggregations: [{
            id: 'Foo.second',
            partitions: ['stb_pre_aggregations.foo_second20201230'],
          }],
          forceBuildPreAggregations: false,
          throwErrors: true,
        });
      } catch (e) {
        if ((<{ error: string }>e).error !== 'Continue wait') {
          throw e;
        } else {
          // eslint-disable-next-line no-continue
          continue;
        }
      }
      break;
    }

    expect(mockDriver.createdTables).toEqual(
      [
        { tableName: 'stb_pre_aggregations.foo_main', timezone: null, fromTable: 'foo_tenant1' },
        {
          tableName: 'stb_pre_aggregations.foo_second20201230',
          timezone: 'UTC',
          fromTable: { preAggTable: 'stb_pre_aggregations.foo_main' },
        },
      ],
    );
  });

  test('Drop without touch', async () => {
    process.env.CUBEJS_EXTERNAL_DEFAULT = 'false';
    process.env.CUBEJS_SCHEDULED_REFRESH_DEFAULT = 'false';
    process.env.CUBEJS_DROP_PRE_AGG_WITHOUT_TOUCH = 'true';
    process.env.CUBEJS_TOUCH_PRE_AGG_TIMEOUT = '3';
    process.env.CUBEJS_DB_QUERY_TIMEOUT = '3';
    const {
      refreshScheduler, mockDriver,
    } = setupScheduler({
      repository: repositoryWithPreAggregations
    });

    const ctx = { authInfo: { tenantId: 'tenant1' }, securityContext: { tenantId: 'tenant1' }, requestId: 'XXX' };

    for (let i = 0; i < 1000; i++) {
      const refreshResult = await refreshScheduler.runScheduledRefresh(
        ctx,
        { concurrency: 1, workerIndices: [0], timezones: ['UTC'] },
      );
      if (refreshResult.finished) {
        break;
      }
    }

    expect(mockDriver.tables).toHaveLength(0);

    for (let i = 0; i < 100; i++) {
      try {
        await refreshScheduler.buildPreAggregations(ctx, {
          timezones: ['UTC'],
          preAggregations: [{
            id: 'Foo.first',
            partitions: ['stb_pre_aggregations.foo_first20201230'],
          }],
          forceBuildPreAggregations: false,
          throwErrors: true,
        });
      } catch (e) {
        if ((<{ error: string }>e).error !== 'Continue wait') {
          throw e;
        } else {
          // eslint-disable-next-line no-continue
          continue;
        }
      }
      break;
    }

    expect(mockDriver.tables).toHaveLength(1);
    expect(mockDriver.tables[0]).toMatch(/^stb_pre_aggregations\.foo_first20201230/);

    // A table no pre-aggregation of the data model serves anymore
    const removedTable = 'stb_pre_aggregations.foo_removed20201230_qwerty_asdfgh_zxcvbn';
    mockDriver.tables.push(removedTable);

    await mockDriver.delay(3000);

    // Touches the partitions of the pre-aggregations without scheduled refresh too
    for (let i = 0; i < 1000; i++) {
      const refreshResult = await refreshScheduler.runScheduledRefresh(
        ctx,
        { concurrency: 1, workerIndices: [0], timezones: ['UTC'] },
      );
      if (refreshResult.finished) {
        break;
      }
    }

    expect(mockDriver.tables).toHaveLength(2);

    for (let i = 0; i < 100; i++) {
      try {
        await refreshScheduler.buildPreAggregations(ctx, {
          timezones: ['UTC'],
          preAggregations: [{
            id: 'Foo.first',
            partitions: ['stb_pre_aggregations.foo_first20201229'],
          }],
          forceBuildPreAggregations: false,
          throwErrors: true,
        });
      } catch (e) {
        if ((<{ error: string }>e).error !== 'Continue wait') {
          throw e;
        } else {
          // eslint-disable-next-line no-continue
          continue;
        }
      }
      break;
    }

    expect(mockDriver.tables).toHaveLength(2);
    expect(mockDriver.tables).not.toContain(removedTable);
    expect(mockDriver.tables).toEqual(expect.arrayContaining([
      expect.stringMatching(/^stb_pre_aggregations\.foo_first20201230_/),
      expect.stringMatching(/^stb_pre_aggregations\.foo_first20201229_/),
    ]));
  });

  test('Touches the partitions the refresh doesn\'t get to', async () => {
    process.env.CUBEJS_EXTERNAL_DEFAULT = 'false';
    process.env.CUBEJS_SCHEDULED_REFRESH_DEFAULT = 'true';
    const {
      refreshScheduler, mockDriver, serverCore,
    } = setupScheduler({ repository: repositoryWithPreAggregations });

    const ctx = { authInfo: { tenantId: 'tenant1' }, securityContext: { tenantId: 'tenant1' }, requestId: 'XXX' };

    for (let i = 0; i < 1000; i++) {
      const refreshResult = await refreshScheduler.runScheduledRefresh(
        ctx,
        { concurrency: 1, workerIndices: [0], timezones: ['UTC'] },
      );
      if (refreshResult.finished) {
        break;
      }
    }

    // Without scheduled refresh: built by other means, but still part of the data model
    for (let i = 0; i < 100; i++) {
      try {
        await refreshScheduler.buildPreAggregations(ctx, {
          timezones: ['UTC'],
          preAggregations: [{
            id: 'Foo.noRefresh',
            partitions: ['stb_pre_aggregations.foo_no_refresh20201230'],
          }],
          forceBuildPreAggregations: false,
          throwErrors: true,
        });
      } catch (e) {
        if ((<{ error: string }>e).error !== 'Continue wait') {
          throw e;
        } else {
          // eslint-disable-next-line no-continue
          continue;
        }
      }
      break;
    }

    const builtTables = [...mockDriver.tables];
    expect(builtTables).toEqual(expect.arrayContaining([
      expect.stringMatching(/^stb_pre_aggregations\.foo_no_refresh20201230_/),
    ]));

    const orchestratorApi = await serverCore.getOrchestratorApi(ctx);
    const preAggsInstance = orchestratorApi.getQueryOrchestrator().getPreAggregations();

    // The touches expire, and the refresh doesn't get to any partition: all of them are in backoff
    for (const table of await preAggsInstance.tablesTouched()) {
      await preAggsInstance.removeTableTouched(table);
    }
    expect(await preAggsInstance.tablesTouched()).toEqual([]);
    // As if the touch pass interval had passed
    await removeTouchPasses(serverCore, ctx);

    for (const table of builtTables) {
      await preAggsInstance.updatePreAggBackoff(table.replace(/_[0-9a-z]+_[0-9a-z]+_[0-9a-z]+$/, ''), {
        backoffMultiplier: 1,
        nextTimestamp: new Date(Date.now() + 60 * 1000),
      });
    }
    const createdTables = mockDriver.createdTables.length;

    await refreshScheduler.runScheduledRefresh(
      ctx,
      { concurrency: 1, workerIndices: [0], timezones: ['UTC'] },
    );

    expect(mockDriver.createdTables).toHaveLength(createdTables);
    expect((await preAggsInstance.tablesTouched()).sort()).toEqual(builtTables.sort());

    // A pre-aggregation that fails doesn't keep the others from being touched
    class FailingTouchRefreshScheduler extends RefreshScheduler {
      public async touchAll(context: RequestContext) {
        return this.touchPreAggregationPartitions(context, await this.serverCore.getCompilerApi(context), {
          timezones: ['UTC'],
          concurrency: 1,
          workerIndices: [0],
          contextSymbols: { securityContext: context.securityContext },
        });
      }

      protected cachedRefreshQueries(
        context: RequestContext,
        compilerApi: CompilerApi,
        preAggregation: PreAggregationInfo,
        queryingOptions: any,
        queriesCache: any
      ) {
        if (preAggregation.id === 'Foo.first') {
          return Promise.reject(new Error('Expected test error'));
        }
        return super.cachedRefreshQueries(context, compilerApi, preAggregation, queryingOptions, queriesCache);
      }
    }

    for (const table of await preAggsInstance.tablesTouched()) {
      await preAggsInstance.removeTableTouched(table);
    }

    // Counts as complete: a pre-aggregation that always fails mustn't make every run a full pass
    await expect(new FailingTouchRefreshScheduler(serverCore).touchAll(ctx)).resolves.toBe(true);
    expect((await preAggsInstance.tablesTouched()).sort())
      .toEqual(builtTables.filter(t => !t.startsWith('stb_pre_aggregations.foo_first')).sort());
  });

  test('Touch passes touch the tables a rollup is built from', async () => {
    process.env.CUBEJS_EXTERNAL_DEFAULT = 'false';
    process.env.CUBEJS_SCHEDULED_REFRESH_DEFAULT = 'true';
    const {
      refreshScheduler, mockDriver, serverCore,
    } = setupScheduler({ repository: repositoryWithPreAggregations, useOriginalSqlPreAggregations: true });

    const ctx = { authInfo: { tenantId: 'tenant1' }, securityContext: { tenantId: 'tenant1' }, requestId: 'XXX' };

    for (let i = 0; i < 1000; i++) {
      if ((await refreshScheduler.runScheduledRefresh(ctx, { concurrency: 1, workerIndices: [0], timezones: ['UTC'] })).finished) {
        break;
      }
    }

    const builtTables = [...mockDriver.tables];
    const originalSqlTables = builtTables.filter(t => t.startsWith('stb_pre_aggregations.foo_main'));
    const secondTables = builtTables.filter(t => t.startsWith('stb_pre_aggregations.foo_second'));
    expect(originalSqlTables).not.toHaveLength(0);
    expect(secondTables).not.toHaveLength(0);

    // Only the rollup is touched on its own: as if another worker took the originalSql pre-aggregation
    class RollupOnlyRefreshScheduler extends RefreshScheduler {
      public async touchAll(context: RequestContext) {
        return this.touchPreAggregationPartitions(context, await this.serverCore.getCompilerApi(context), {
          timezones: ['UTC'],
          concurrency: 1,
          workerIndices: [0],
          contextSymbols: { securityContext: context.securityContext },
        });
      }

      protected cachedRefreshQueries(
        context: RequestContext,
        compilerApi: CompilerApi,
        preAggregation: PreAggregationInfo,
        queryingOptions: any,
        queriesCache: any
      ) {
        if (preAggregation.id !== 'Foo.second') {
          return Promise.resolve({ partitions: <PreAggregationDescription[]>[], groupedPartitions: <PreAggregationDescription[][]>[] });
        }
        return super.cachedRefreshQueries(context, compilerApi, preAggregation, queryingOptions, queriesCache);
      }
    }

    const orchestratorApi = await serverCore.getOrchestratorApi(ctx);
    const preAggsInstance = orchestratorApi.getQueryOrchestrator().getPreAggregations();

    for (const table of await preAggsInstance.tablesTouched()) {
      await preAggsInstance.removeTableTouched(table);
    }

    await expect(new RollupOnlyRefreshScheduler(serverCore).touchAll(ctx)).resolves.toBe(true);
    expect((await preAggsInstance.tablesTouched()).sort()).toEqual([...originalSqlTables, ...secondTables].sort());
  });

  test('Touch passes renew touches this process cached', async () => {
    process.env.CUBEJS_EXTERNAL_DEFAULT = 'false';
    process.env.CUBEJS_SCHEDULED_REFRESH_DEFAULT = 'true';
    // The in-process touch cache outlasts the pass interval, a quarter of the timeout
    process.env.CUBEJS_TOUCH_PRE_AGG_TIMEOUT = '4';
    process.env.CUBEJS_TOUCH_PRE_AGG_CACHE_MAX_AGE = '4';
    const { refreshScheduler, serverCore } = setupScheduler({ repository: repositoryWithPreAggregations });

    const ctx = { authInfo: { tenantId: 'tenant1' }, securityContext: { tenantId: 'tenant1' }, requestId: 'XXX' };
    const run = () => refreshScheduler.runScheduledRefresh(ctx, { concurrency: 1, workerIndices: [0], timezones: ['UTC'] });

    for (let i = 0; i < 1000; i++) {
      if ((await run()).finished) {
        break;
      }
    }

    const orchestratorApi = await serverCore.getOrchestratorApi(ctx);
    const preAggsInstance = orchestratorApi.getQueryOrchestrator().getPreAggregations();
    await removeTouchPasses(serverCore, ctx);
    await run();
    const touched = (await preAggsInstance.tablesTouched()).sort();
    expect(touched.length).toBeGreaterThan(0);

    // A later pass writes the touches again, so they outlive the timeout counted from the first one
    await pausePromise(2500);
    await removeTouchPasses(serverCore, ctx);
    await run();
    await pausePromise(2000);

    expect((await preAggsInstance.tablesTouched()).sort()).toEqual(touched);
  });

  test('Workers split the touch by pre-aggregation', async () => {
    process.env.CUBEJS_EXTERNAL_DEFAULT = 'false';
    process.env.CUBEJS_SCHEDULED_REFRESH_DEFAULT = 'true';
    const { serverCore } = setupScheduler({ repository: repositoryWithPreAggregations });

    class RecordingRefreshScheduler extends RefreshScheduler {
      public touched: string[] = [];

      public async touchAll(context: RequestContext, workerIndices: number[]) {
        return this.touchPreAggregationPartitions(context, await this.serverCore.getCompilerApi(context), {
          timezones: ['UTC'],
          concurrency: 2,
          workerIndices,
          contextSymbols: { securityContext: context.securityContext },
        });
      }

      protected cachedRefreshQueries(
        _context: RequestContext,
        _compilerApi: CompilerApi,
        preAggregation: PreAggregationInfo
      ) {
        this.touched.push(preAggregation.id);
        return Promise.resolve({ partitions: <PreAggregationDescription[]>[], groupedPartitions: <PreAggregationDescription[][]>[] });
      }
    }

    const ctx = { authInfo: { tenantId: 'tenant1' }, securityContext: { tenantId: 'tenant1' }, requestId: 'XXX' };
    const [first, second] = [new RecordingRefreshScheduler(serverCore), new RecordingRefreshScheduler(serverCore)];
    await first.touchAll(ctx, [0]);
    await second.touchAll(ctx, [1]);

    expect(first.touched.filter(id => second.touched.includes(id))).toEqual([]);
    expect([...first.touched, ...second.touched].sort()).toEqual(
      ['Bar.first', 'Foo.first', 'Foo.main', 'Foo.noRefresh', 'Foo.orphaned', 'Foo.second']
    );
  });

  test('Touch passes skip originalSql pre-aggregations of cubes without members', async () => {
    process.env.CUBEJS_EXTERNAL_DEFAULT = 'false';
    process.env.CUBEJS_SCHEDULED_REFRESH_DEFAULT = 'true';
    const { refreshScheduler, serverCore } = setupScheduler({
      repository: {
        localPath: () => __dirname,
        dataSchemaFiles: () => Promise.resolve([{
          fileName: 'main.js',
          content: `
cube('Empty', {
  sql: 'select * from empty',

  preAggregations: {
    main: {
      type: 'originalSql',
      scheduledRefresh: false
    }
  }
});
`,
        }]),
      },
    });
    const logger = jest.spyOn(serverCore, 'logger');

    const ctx = { authInfo: { tenantId: 'tenant1' }, securityContext: { tenantId: 'tenant1' }, requestId: 'XXX' };
    await removeTouchPasses(serverCore, ctx);
    await refreshScheduler.runScheduledRefresh(ctx, { concurrency: 1, workerIndices: [0], timezones: ['UTC'] });

    expect(logger).not.toHaveBeenCalledWith('Refresh Scheduler Touch Error', expect.anything());
  });

  test('Touch passes skip warm-up runs and setups that keep untouched tables', async () => {
    process.env.CUBEJS_EXTERNAL_DEFAULT = 'false';
    process.env.CUBEJS_SCHEDULED_REFRESH_DEFAULT = 'false';

    class PassCountingRefreshScheduler extends RefreshScheduler {
      public passes = 0;

      protected async touchPreAggregationPartitions(
        context: RequestContext,
        compilerApi: CompilerApi,
        queryingOptions: any,
        caches: any
      ) {
        this.passes++;
        return super.touchPreAggregationPartitions(context, compilerApi, queryingOptions, caches);
      }
    }

    const ctx = { authInfo: { tenantId: 'tenant1' }, securityContext: { tenantId: 'tenant1' }, requestId: 'XXX' };
    const options = { concurrency: 1, workerIndices: [0], timezones: ['UTC'] };

    const { serverCore } = setupScheduler({ repository: repositoryWithPreAggregations });
    const refreshScheduler = new PassCountingRefreshScheduler(serverCore);
    await removeTouchPasses(serverCore, ctx);

    await refreshScheduler.runScheduledRefresh(ctx, { ...options, preAggregationsWarmup: true });
    expect(refreshScheduler.passes).toBe(0);

    await refreshScheduler.runScheduledRefresh(ctx, options);
    expect(refreshScheduler.passes).toBe(1);

    process.env.CUBEJS_DROP_PRE_AGG_WITHOUT_TOUCH = 'false';
    const { serverCore: keepingServerCore } = setupScheduler({ repository: repositoryWithPreAggregations });
    const keepingRefreshScheduler = new PassCountingRefreshScheduler(keepingServerCore);
    await removeTouchPasses(keepingServerCore, ctx);

    await keepingRefreshScheduler.runScheduledRefresh(ctx, options);
    expect(keepingRefreshScheduler.passes).toBe(0);
  });

  test('A touch pass stops at the first pending pre-aggregation and its retry skips what it touched', async () => {
    process.env.CUBEJS_EXTERNAL_DEFAULT = 'false';
    process.env.CUBEJS_SCHEDULED_REFRESH_DEFAULT = 'false';
    const { serverCore } = setupScheduler({ repository: repositoryWithPreAggregations });

    class ExpansionRecordingRefreshScheduler extends RefreshScheduler {
      public expansions: string[] = [];

      // Rejects the expansion with this index in `expansions` with `Continue wait`
      public pendingExpansion: number | null = null;

      // Records only the expansions of the touch flow, not the refresh's
      protected recording = false;

      // Shifts the ids of the app's compiler and orchestrator, so the next runs act as another app's
      public appIdOffset = 0;

      protected instanceId(instance: object): number {
        return super.instanceId(instance) + this.appIdOffset;
      }

      protected async touchPreAggregationPartitions(
        context: RequestContext,
        compilerApi: CompilerApi,
        queryingOptions: any,
        caches: any,
        touched?: Set<string>
      ) {
        this.recording = true;

        try {
          return await super.touchPreAggregationPartitions(context, compilerApi, queryingOptions, caches, touched);
        } finally {
          this.recording = false;
        }
      }

      protected cachedRefreshQueries(
        context: RequestContext,
        compilerApi: CompilerApi,
        preAggregation: PreAggregationInfo,
        queryingOptions: any,
        queriesCache: any
      ) {
        if (this.recording) {
          this.expansions.push(preAggregation.id);
          if (this.pendingExpansion === this.expansions.length - 1) {
            return Promise.reject(new ContinueWaitError());
          }
        }
        return super.cachedRefreshQueries(context, compilerApi, preAggregation, queryingOptions, queriesCache);
      }
    }

    const refreshScheduler = new ExpansionRecordingRefreshScheduler(serverCore);
    const ctx = { authInfo: { tenantId: 'tenant1' }, securityContext: { tenantId: 'tenant1' }, requestId: 'XXX' };
    const run = () => refreshScheduler.runScheduledRefresh(ctx, { concurrency: 1, workerIndices: [0], timezones: ['UTC'] });

    // Until the build ranges are cached, passes wait for them: let one complete first
    for (let i = 0; i < 100; i++) {
      refreshScheduler.expansions = [];
      await run();
      if (refreshScheduler.expansions.length === 0) {
        break;
      }
    }
    await removeTouchPasses(serverCore, ctx);

    refreshScheduler.expansions = [];
    await run();
    const all = refreshScheduler.expansions;
    expect(all).toHaveLength(6);
    await removeTouchPasses(serverCore, ctx);

    refreshScheduler.expansions = [];
    refreshScheduler.pendingExpansion = 2;
    await run();
    expect(refreshScheduler.expansions).toEqual(all.slice(0, 3));

    refreshScheduler.expansions = [];
    refreshScheduler.pendingExpansion = null;
    await run();
    expect(refreshScheduler.expansions).toEqual(all.slice(2));

    refreshScheduler.expansions = [];
    await run();
    expect(refreshScheduler.expansions).toEqual([]);
    await removeTouchPasses(serverCore, ctx);

    // Another app with the same scope doesn't skip what this app's pending pass touched
    refreshScheduler.expansions = [];
    refreshScheduler.pendingExpansion = 2;
    await run();
    expect(refreshScheduler.expansions).toEqual(all.slice(0, 3));

    refreshScheduler.expansions = [];
    refreshScheduler.pendingExpansion = null;
    refreshScheduler.appIdOffset = 1000;
    await run();
    expect(refreshScheduler.expansions).toEqual(all);
  });

  test('Touch passes run once per interval and retry when incomplete', async () => {
    process.env.CUBEJS_EXTERNAL_DEFAULT = 'false';
    process.env.CUBEJS_SCHEDULED_REFRESH_DEFAULT = 'false';
    const { serverCore, compilerApi: modelCompilerApi } = setupScheduler({ repository: repositoryWithPreAggregations });

    class CountingTouchRefreshScheduler extends RefreshScheduler {
      public passes = 0;

      // Rejects the next partition expansion of the touch flow
      public nextError: unknown = null;

      protected async touchPreAggregationPartitions(
        context: RequestContext,
        compilerApi: CompilerApi,
        queryingOptions: any,
        caches: any
      ) {
        this.passes++;
        return super.touchPreAggregationPartitions(context, compilerApi, queryingOptions, caches);
      }

      protected cachedRefreshQueries(
        context: RequestContext,
        compilerApi: CompilerApi,
        preAggregation: PreAggregationInfo,
        queryingOptions: any,
        queriesCache: any
      ) {
        if (this.nextError) {
          const error = this.nextError;
          this.nextError = null;
          return Promise.reject(error);
        }
        return super.cachedRefreshQueries(context, compilerApi, preAggregation, queryingOptions, queriesCache);
      }
    }

    const refreshScheduler = new CountingTouchRefreshScheduler(serverCore);
    const ctx = { authInfo: { tenantId: 'tenant1' }, securityContext: { tenantId: 'tenant1' }, requestId: 'XXX' };
    const run = (timezones = ['UTC']) => refreshScheduler.runScheduledRefresh(ctx, { concurrency: 1, workerIndices: [0], timezones });

    // Until the build ranges are cached, a pass waits for them and runs again on the next run
    for (let i = 0; i < 100; i++) {
      const { passes } = refreshScheduler;
      await run();
      if (refreshScheduler.passes === passes) {
        break;
      }
    }
    await removeTouchPasses(serverCore, ctx);
    refreshScheduler.passes = 0;

    // A pass still waiting for partitions runs again on the next run, a complete one waits for the interval
    refreshScheduler.nextError = { error: 'Continue wait' };
    await run();
    await run();
    expect(refreshScheduler.passes).toBe(2);

    await run();
    expect(refreshScheduler.passes).toBe(2);

    // So is one waiting for its table list, which throws `ContinueWaitError` itself
    await removeTouchPasses(serverCore, ctx);
    refreshScheduler.nextError = new ContinueWaitError();
    await run();
    await run();
    expect(refreshScheduler.passes).toBe(4);

    await run();
    expect(refreshScheduler.passes).toBe(4);

    // A worker that covers every index shares the interval, whatever its concurrency
    await refreshScheduler.runScheduledRefresh(ctx, { concurrency: 2, workerIndices: [0, 1], timezones: ['UTC'] });
    expect(refreshScheduler.passes).toBe(4);

    // Other time zones keep their own pass interval
    await run(['America/Los_Angeles']);
    expect(refreshScheduler.passes).toBe(5);

    // A recompile of the same files shares the pass interval, another data model keeps its own
    const recompiled = new CompilerApi(repositoryWithPreAggregations, async () => 'postgres', { logger: testLogger });
    expect(await recompiled.compilerId()).not.toBe(await modelCompilerApi.compilerId());
    expect(await recompiled.dataModelHash()).toBe(await modelCompilerApi.dataModelHash());
    // The same files can compile to another data model under another schema version
    const otherSchemaVersion = new CompilerApi(
      repositoryWithPreAggregations,
      async () => 'postgres',
      { logger: testLogger, schemaVersion: () => 'other' }
    );
    expect(await otherSchemaVersion.dataModelHash()).not.toBe(await modelCompilerApi.dataModelHash());

    // Another app can compile the same files into tables in another schema, which its own passes must touch
    for (const schemas of [{ preAggregationsSchema: 'other_app' }, { cubeStorePreAggregationsSchema: 'other_app' }]) {
      const otherApp = new CompilerApi(repositoryWithPreAggregations, async () => 'postgres', { logger: testLogger, ...schemas });
      expect(await otherApp.dataModelHash()).not.toBe(await modelCompilerApi.dataModelHash());
    }
    // A compile keeps its own version's hash when a recompile for a newer version starts before it finishes
    let schemaVersion = 'first';
    const switching = new CompilerApi(
      repositoryWithPreAggregations,
      async () => 'postgres',
      { logger: testLogger, schemaVersion: () => schemaVersion }
    );
    const firstHash = switching.dataModelHash();
    await pausePromise(0);
    schemaVersion = 'other';
    const otherCompilers = switching.getCompilers();
    expect(await firstHash).not.toBe(await otherSchemaVersion.dataModelHash());
    await otherCompilers;
    expect(await switching.dataModelHash()).toBe(await otherSchemaVersion.dataModelHash());

    const dataModelHash = jest.spyOn(CompilerApi.prototype, 'dataModelHash').mockResolvedValueOnce('another-data-model');

    try {
      await run();
    } finally {
      dataModelHash.mockRestore();
    }
    expect(refreshScheduler.passes).toBe(6);

    // Any other error is logged and waits for the next interval, not to make every run a full pass
    await removeTouchPasses(serverCore, ctx);
    refreshScheduler.nextError = new Error('Expected test error');
    await run();
    await run();
    expect(refreshScheduler.passes).toBe(7);
  });

  test('Cache only pre-aggregation partitions', async () => {
    process.env.CUBEJS_EXTERNAL_DEFAULT = 'false';
    process.env.CUBEJS_SCHEDULED_REFRESH_DEFAULT = 'true';
    const {
      refreshScheduler,
    } = setupScheduler({ repository: repositoryWithPreAggregations, useOriginalSqlPreAggregations: true });

    const ctx = { authInfo: { tenantId: 'tenant1' }, securityContext: { tenantId: 'tenant1' }, requestId: 'XXX' };

    for (let i = 0; i < 100; i++) {
      try {
        const res = await refreshScheduler.preAggregationPartitions(ctx, {
          timezones: ['UTC'],
          preAggregations: [{
            id: 'Foo.noRefresh',
            cacheOnly: true,
          }],
          throwErrors: true,
        });

        expect(JSON.parse(JSON.stringify(res))).toEqual(
          [{
            timezones: ['UTC'],
            preAggregation: {
              id: 'Foo.noRefresh',
              preAggregationName: 'noRefresh',
              preAggregation: {
                type: 'rollup',
                granularity: 'hour',
                partitionGranularity: 'day',
                scheduledRefresh: false,
                refreshKey: { every: '1 hour', updateWindow: '1 day', incremental: true },
                external: false,
              },
              cube: 'Foo',
              dataSource: 'default',
              references: {
                dimensions: [],
                measures: ['Foo.count'],
                timeDimensions: [{ dimension: 'Foo.time', granularity: 'hour' }],
                rollups: [],
                rollupsReferences: [],
              },
              refreshKey: { every: '1 hour', updateWindow: '1 day', incremental: true },
            },
            partitions: [],
            errors: ['Waiting for cache'],
            partitionsWithDependencies: [{ dependencies: [], partitions: [] }],
          }],
        );
      } catch (e) {
        if ((<{ error: string }>e).error !== 'Continue wait') {
          throw e;
        } else {
          // eslint-disable-next-line no-continue
          continue;
        }
      }
      break;
    }
  });

  test('Round robin pre-aggregation with timezones', async () => {
    process.env.CUBEJS_EXTERNAL_DEFAULT = 'false';
    process.env.CUBEJS_SCHEDULED_REFRESH_DEFAULT = 'true';
    const {
      refreshScheduler, mockDriver,
    } = setupScheduler({ repository: repositoryWithPreAggregations });
    const result = [
      { tableName: 'stb_pre_aggregations.foo_first20201231', timezone: 'UTC', fromTable: 'foo_tenant1' },
      { tableName: 'stb_pre_aggregations.foo_orphaned20201231', timezone: 'UTC', fromTable: 'foo_tenant1' },
      { tableName: 'stb_pre_aggregations.foo_second20201231', timezone: 'UTC', fromTable: 'foo_tenant1' },
      { tableName: 'stb_pre_aggregations.bar_first20201231', timezone: 'UTC', fromTable: 'bar' },
      {
        tableName: 'stb_pre_aggregations.foo_first20201230',
        timezone: 'America/Los_Angeles',
        fromTable: 'foo_tenant1',
      },
      { tableName: 'stb_pre_aggregations.foo_orphaned20201230', timezone: 'America/Los_Angeles', fromTable: 'foo_tenant1' },
      {
        tableName: 'stb_pre_aggregations.foo_second20201230',
        timezone: 'America/Los_Angeles',
        fromTable: 'foo_tenant1',
      },
      { tableName: 'stb_pre_aggregations.bar_first20201230', timezone: 'America/Los_Angeles', fromTable: 'bar' },

      { tableName: 'stb_pre_aggregations.foo_first20201230', timezone: 'UTC', fromTable: 'foo_tenant1' },
      { tableName: 'stb_pre_aggregations.foo_orphaned20201230', timezone: 'UTC', fromTable: 'foo_tenant1' },
      { tableName: 'stb_pre_aggregations.foo_second20201230', timezone: 'UTC', fromTable: 'foo_tenant1' },
      { tableName: 'stb_pre_aggregations.bar_first20201230', timezone: 'UTC', fromTable: 'bar' },
      {
        tableName: 'stb_pre_aggregations.foo_first20201229',
        timezone: 'America/Los_Angeles',
        fromTable: 'foo_tenant1',
      },
      { tableName: 'stb_pre_aggregations.foo_orphaned20201229', timezone: 'America/Los_Angeles', fromTable: 'foo_tenant1' },
      {
        tableName: 'stb_pre_aggregations.foo_second20201229',
        timezone: 'America/Los_Angeles',
        fromTable: 'foo_tenant1',
      },
      { tableName: 'stb_pre_aggregations.bar_first20201229', timezone: 'America/Los_Angeles', fromTable: 'bar' },

      { tableName: 'stb_pre_aggregations.foo_first20201229', timezone: 'UTC', fromTable: 'foo_tenant1' },
      { tableName: 'stb_pre_aggregations.foo_orphaned20201229', timezone: 'UTC', fromTable: 'foo_tenant1' },
      { tableName: 'stb_pre_aggregations.foo_second20201229', timezone: 'UTC', fromTable: 'foo_tenant1' },
      { tableName: 'stb_pre_aggregations.bar_first20201229', timezone: 'UTC', fromTable: 'bar' },
      {
        tableName: 'stb_pre_aggregations.foo_first20201228',
        timezone: 'America/Los_Angeles',
        fromTable: 'foo_tenant1',
      },
      { tableName: 'stb_pre_aggregations.foo_orphaned20201228', timezone: 'America/Los_Angeles', fromTable: 'foo_tenant1' },
      {
        tableName: 'stb_pre_aggregations.foo_second20201228',
        timezone: 'America/Los_Angeles',
        fromTable: 'foo_tenant1',
      },
      { tableName: 'stb_pre_aggregations.bar_first20201228', timezone: 'America/Los_Angeles', fromTable: 'bar' },

      { tableName: 'stb_pre_aggregations.foo_first20201228', timezone: 'UTC', fromTable: 'foo_tenant1' },
      { tableName: 'stb_pre_aggregations.foo_orphaned20201228', timezone: 'UTC', fromTable: 'foo_tenant1' },
      { tableName: 'stb_pre_aggregations.foo_second20201228', timezone: 'UTC', fromTable: 'foo_tenant1' },
      {
        tableName: 'stb_pre_aggregations.foo_first20201227',
        timezone: 'America/Los_Angeles',
        fromTable: 'foo_tenant1',
      },
      { tableName: 'stb_pre_aggregations.foo_orphaned20201227', timezone: 'America/Los_Angeles', fromTable: 'foo_tenant1' },
      {
        tableName: 'stb_pre_aggregations.foo_second20201227',
        timezone: 'America/Los_Angeles',
        fromTable: 'foo_tenant1',
      },

      { tableName: 'stb_pre_aggregations.foo_first20201227', timezone: 'UTC', fromTable: 'foo_tenant1' },
      { tableName: 'stb_pre_aggregations.foo_orphaned20201227', timezone: 'UTC', fromTable: 'foo_tenant1' },
      { tableName: 'stb_pre_aggregations.foo_second20201227', timezone: 'UTC', fromTable: 'foo_tenant1' },
      {
        tableName: 'stb_pre_aggregations.foo_first20201226',
        timezone: 'America/Los_Angeles',
        fromTable: 'foo_tenant1',
      },
      { tableName: 'stb_pre_aggregations.foo_orphaned20201226', timezone: 'America/Los_Angeles', fromTable: 'foo_tenant1' },
      {
        tableName: 'stb_pre_aggregations.foo_second20201226',
        timezone: 'America/Los_Angeles',
        fromTable: 'foo_tenant1',
      },
    ];

    const ctx = { authInfo: { tenantId: 'tenant1' }, securityContext: { tenantId: 'tenant1' }, requestId: 'XXX' };
    const queryIteratorState = {};

    for (let i = 0; i < 1000; i++) {
      const refreshResult = await refreshScheduler.runScheduledRefresh(
        ctx,
        { concurrency: 2, workerIndices: [0], timezones: ['UTC', 'America/Los_Angeles'], queryIteratorState },
      );
      expect(mockDriver.createdTables).toEqual(
        R.take(mockDriver.createdTables.length, result.filter((x, qi) => qi % 2 === 0)),
      );
      if (refreshResult.finished) {
        break;
      }
    }

    for (let i = 0; i < 1000; i++) {
      const refreshResult = await refreshScheduler.runScheduledRefresh(
        ctx,
        { concurrency: 2, workerIndices: [1], timezones: ['UTC', 'America/Los_Angeles'], queryIteratorState },
      );
      const prevWorkerResult = result.filter((x, qi) => qi % 2 === 0);
      expect(mockDriver.createdTables).toEqual(
        R.take(mockDriver.createdTables.length, prevWorkerResult.concat(result.filter((x, qi) => qi % 2 === 1))),
      );
      if (refreshResult.finished) {
        break;
      }
    }

    expect(mockDriver.createdTables).toEqual(
      result.filter((x, qi) => qi % 2 === 0).concat(result.filter((x, qi) => qi % 2 === 1)),
    );

    const refreshResult = await refreshScheduler.runScheduledRefresh(
      ctx,
      { concurrency: 2, workerIndices: [1], timezones: ['UTC', 'America/Los_Angeles'], queryIteratorState },
    );

    expect(refreshResult.finished).toEqual(true);
  });

  describe('Manual pre-aggregations rebuild via postBuildJobs', () => {
    test('A dry run reports statuses and builds nothing', async () => {
      process.env.CUBEJS_EXTERNAL_DEFAULT = 'false';
      process.env.CUBEJS_SCHEDULED_REFRESH_DEFAULT = 'true';

      const {
        refreshScheduler, mockDriver, serverCore
      } = setupScheduler({ repository: repositoryWithPreAggregations });

      const ctx = { authInfo: { tenantId: 'tenant1' }, securityContext: { tenantId: 'tenant1' }, requestId: 'XXX' };
      const options = {
        metadata: undefined as unknown,
        preAggregations: [{ id: 'Foo.first' }],
        timezones: ['UTC'],
        throwErrors: false,
        preAggregationLoadConcurrency: 1,
      };
      const retryContinueWait = async <T>(fn: () => Promise<T>): Promise<T> => {
        for (;;) {
          try {
            return await fn();
          } catch (err: any) {
            if (err.error !== 'Continue wait') {
              throw err;
            }
          }
        }
      };
      const waitForQueue = async () => {
        const orchestrator = await serverCore.getOrchestratorApi(ctx);
        const lock = createPromiseLock();
        const interval = setInterval(async () => {
          if ((await orchestrator.getPreAggregationQueueStates()).length === 0) {
            lock.resolve();
          }
        }, 500);
        await lock.promise;
        clearInterval(interval);
      };

      const before = await retryContinueWait(() => refreshScheduler.getBuildJobsStatus(ctx, options));
      expect(before.length).toEqual(5);
      expect(before.map(({ status }) => status)).toEqual(Array(5).fill('missing_partition'));
      await waitForQueue();
      expect(mockDriver.createdTables).toEqual([]);

      await retryContinueWait(() => refreshScheduler.postBuildJobs(ctx, options));
      await waitForQueue();
      const createdTables = mockDriver.createdTables.length;
      expect(createdTables).toEqual(5);

      const after = await retryContinueWait(() => refreshScheduler.getBuildJobsStatus(ctx, options));
      expect(after.map(({ status }) => status)).toEqual(Array(5).fill('done'));
      expect(mockDriver.createdTables.length).toEqual(createdTables);
    });

    test('All pre-aggregations', async () => {
      process.env.CUBEJS_EXTERNAL_DEFAULT = 'false';
      process.env.CUBEJS_SCHEDULED_REFRESH_DEFAULT = 'true';

      const {
        refreshScheduler, mockDriver, serverCore
      } = setupScheduler({ repository: repositoryWithPreAggregations });

      const ctx = { authInfo: { tenantId: 'tenant1' }, securityContext: { tenantId: 'tenant1' }, requestId: 'XXX' };

      let finish = false;
      let jobs: string[];

      while (!finish) {
        try {
          jobs = await refreshScheduler.postBuildJobs(
            ctx,
            {
              metadata: undefined,
              preAggregations: [],
              timezones: ['UTC', 'America/Los_Angeles'],
              forceBuildPreAggregations: false,
              throwErrors: false,
              preAggregationLoadConcurrency: 1,
            }
          );
          finish = true;
        } catch (err: any) {
          if (err.error !== 'Continue wait') {
            throw err;
          }
        }
      }

      const lock = createPromiseLock();
      const orchestrator = await serverCore.getOrchestratorApi(ctx);

      const interval = setInterval(async () => {
        const queuedList = await orchestrator.getPreAggregationQueueStates();

        if (queuedList.length === 0) {
          lock.resolve();
        }
      }, 500);

      await lock.promise;
      clearInterval(interval);

      expect(mockDriver.createdTables.filter(o => o.tableName.includes('foo_first') && o.timezone === 'UTC').length).toEqual(5);
      expect(mockDriver.createdTables.filter(o => o.tableName.includes('foo_first') && o.timezone === 'America/Los_Angeles').length).toEqual(5);
      expect(mockDriver.createdTables.filter(o => o.tableName.includes('foo_orphaned') && o.timezone === 'UTC').length).toEqual(5);
      expect(mockDriver.createdTables.filter(o => o.tableName.includes('foo_orphaned') && o.timezone === 'America/Los_Angeles').length).toEqual(5);
      expect(mockDriver.createdTables.filter(o => o.tableName.includes('foo_second') && o.timezone === 'UTC').length).toEqual(5);
      expect(mockDriver.createdTables.filter(o => o.tableName.includes('foo_second') && o.timezone === 'America/Los_Angeles').length).toEqual(5);

      // Let's also test the getCachedBuildJobs()
      const buildJobs = await refreshScheduler.getCachedBuildJobs(ctx, jobs);
      const allTokensExist = jobs.every(token => buildJobs.some(job => job.token === token));
      expect(allTokensExist).toBeTruthy();

      // Not only the first entry: every entry of a posted job is its own poll token.
      // https://github.com/cube-js/cube/issues/11615
      buildJobs.forEach(({ job }) => {
        expect(job?.dataSource).toEqual('default');
        expect(['UTC', 'America/Los_Angeles']).toContain(job?.timezone);
        expect(job?.context.securityContext).toMatchObject({ tenantId: 'tenant1' });
      });
    });

    test('Only `first` pre-aggregation', async () => {
      process.env.CUBEJS_EXTERNAL_DEFAULT = 'false';
      process.env.CUBEJS_SCHEDULED_REFRESH_DEFAULT = 'true';

      const {
        refreshScheduler, mockDriver, serverCore
      } = setupScheduler({ repository: repositoryWithPreAggregations });

      const ctx = { authInfo: { tenantId: 'tenant1' }, securityContext: { tenantId: 'tenant1' }, requestId: 'XXX' };

      let finish = false;
      let jobs: string[] = [];
      // What the job stores when the context it runs in was extended from it.
      const jobContext = { securityContext: { tenant: 'posted' } };

      while (!finish) {
        try {
          jobs = await refreshScheduler.postBuildJobs(
            ctx,
            {
              metadata: undefined,
              preAggregations: [{ id: 'Foo.first' }],
              timezones: ['UTC', 'America/Los_Angeles'],
              forceBuildPreAggregations: false,
              throwErrors: false,
            },
            jobContext,
          );
          finish = true;
        } catch (err: any) {
          if (err.error !== 'Continue wait') {
            throw err;
          }
        }
      }

      const lock = createPromiseLock();
      const orchestrator = await serverCore.getOrchestratorApi(ctx);

      const interval = setInterval(async () => {
        const queuedList = await orchestrator.getPreAggregationQueueStates();

        if (queuedList.length === 0) {
          lock.resolve();
        }
      }, 500);

      await lock.promise;
      clearInterval(interval);

      expect(mockDriver.createdTables.filter(o => o.tableName.includes('foo_first') && o.timezone === 'UTC').length).toEqual(5);
      expect(mockDriver.createdTables.filter(o => o.tableName.includes('foo_first') && o.timezone === 'America/Los_Angeles').length).toEqual(5);
      expect(mockDriver.createdTables.filter(o => o.tableName.includes('foo_orphaned')).length).toEqual(0);
      expect(mockDriver.createdTables.filter(o => o.tableName.includes('foo_second')).length).toEqual(0);

      const buildJobs = await refreshScheduler.getCachedBuildJobs(ctx, jobs);
      expect(buildJobs.length).toBeGreaterThan(0);
      buildJobs.forEach(({ job }) => expect(job?.context).toEqual(jobContext));
    });

    test('Only `first` pre-aggregation with dateRange', async () => {
      process.env.CUBEJS_EXTERNAL_DEFAULT = 'false';
      process.env.CUBEJS_SCHEDULED_REFRESH_DEFAULT = 'true';

      const {
        refreshScheduler, mockDriver, serverCore
      } = setupScheduler({ repository: repositoryWithPreAggregations });

      const ctx = { authInfo: { tenantId: 'tenant1' }, securityContext: { tenantId: 'tenant1' }, requestId: 'XXX' };

      let finish = false;

      while (!finish) {
        try {
          await refreshScheduler.postBuildJobs(
            ctx,
            {
              metadata: undefined,
              preAggregations: [{ id: 'Foo.first' }],
              timezones: ['UTC', 'America/Los_Angeles'],
              dateRange: ['2020-12-29T00:00:00.000', '2021-01-01T00:00:00.000'],
              forceBuildPreAggregations: false,
              throwErrors: false,
            }
          );
          finish = true;
        } catch (err: any) {
          if (err.error !== 'Continue wait') {
            throw err;
          }
        }
      }

      const lock = createPromiseLock();
      const orchestrator = await serverCore.getOrchestratorApi(ctx);

      const interval = setInterval(async () => {
        const queuedList = await orchestrator.getPreAggregationQueueStates();

        if (queuedList.length === 0) {
          lock.resolve();
        }
      }, 500);

      await lock.promise;
      clearInterval(interval);

      expect(mockDriver.createdTables.filter(o => o.tableName.includes('foo_first') && o.timezone === 'UTC').length).toEqual(3);
      expect(mockDriver.createdTables.filter(o => o.tableName.includes('foo_first') && o.timezone === 'America/Los_Angeles').length).toEqual(2);
      expect(mockDriver.createdTables.filter(o => o.tableName.includes('foo_orphaned')).length).toEqual(0);
      expect(mockDriver.createdTables.filter(o => o.tableName.includes('foo_second')).length).toEqual(0);
    });
  });

  test('Iterator waits before advance', async () => {
    process.env.CUBEJS_EXTERNAL_DEFAULT = 'false';
    process.env.CUBEJS_SCHEDULED_REFRESH_DEFAULT = 'true';
    const {
      refreshScheduler, mockDriver,
    } = setupScheduler({ repository: repositoryWithPreAggregations });
    const result = [
      { tableName: 'stb_pre_aggregations.foo_first20201231', timezone: 'UTC', fromTable: 'foo_tenant1' },
      { tableName: 'stb_pre_aggregations.foo_orphaned20201231', timezone: 'UTC', fromTable: 'foo_tenant1' },
      { tableName: 'stb_pre_aggregations.foo_second20201231', timezone: 'UTC', fromTable: 'foo_tenant1' },
      { tableName: 'stb_pre_aggregations.bar_first20201231', timezone: 'UTC', fromTable: 'bar' },
      { tableName: 'stb_pre_aggregations.foo_first20201230', timezone: 'UTC', fromTable: 'foo_tenant1' },
      { tableName: 'stb_pre_aggregations.foo_orphaned20201230', timezone: 'UTC', fromTable: 'foo_tenant1' },
      { tableName: 'stb_pre_aggregations.foo_second20201230', timezone: 'UTC', fromTable: 'foo_tenant1' },
      { tableName: 'stb_pre_aggregations.bar_first20201230', timezone: 'UTC', fromTable: 'bar' },
      { tableName: 'stb_pre_aggregations.foo_first20201229', timezone: 'UTC', fromTable: 'foo_tenant1' },
      { tableName: 'stb_pre_aggregations.foo_orphaned20201229', timezone: 'UTC', fromTable: 'foo_tenant1' },
      { tableName: 'stb_pre_aggregations.foo_second20201229', timezone: 'UTC', fromTable: 'foo_tenant1' },
      { tableName: 'stb_pre_aggregations.bar_first20201229', timezone: 'UTC', fromTable: 'bar' },
      { tableName: 'stb_pre_aggregations.foo_first20201228', timezone: 'UTC', fromTable: 'foo_tenant1' },
      { tableName: 'stb_pre_aggregations.foo_orphaned20201228', timezone: 'UTC', fromTable: 'foo_tenant1' },
      { tableName: 'stb_pre_aggregations.foo_second20201228', timezone: 'UTC', fromTable: 'foo_tenant1' },
      { tableName: 'stb_pre_aggregations.foo_first20201227', timezone: 'UTC', fromTable: 'foo_tenant1' },
      { tableName: 'stb_pre_aggregations.foo_orphaned20201227', timezone: 'UTC', fromTable: 'foo_tenant1' },
      { tableName: 'stb_pre_aggregations.foo_second20201227', timezone: 'UTC', fromTable: 'foo_tenant1' },
    ];

    const ctx = { authInfo: { tenantId: 'tenant1' }, securityContext: { tenantId: 'tenant1' }, requestId: 'XXX' };
    const queryIteratorState = {};

    for (let i = 0; i < 5; i++) {
      refreshScheduler.runScheduledRefresh(ctx, { concurrency: 2, workerIndices: [0], queryIteratorState });
    }

    for (let i = 0; i < 1000; i++) {
      const refreshResult = await refreshScheduler.runScheduledRefresh(ctx, {
        concurrency: 2,
        workerIndices: [0],
        queryIteratorState,
      });
      expect(mockDriver.createdTables).toEqual(
        R.take(mockDriver.createdTables.length, result.filter((x, qi) => qi % 2 === 0)),
      );
      if (refreshResult.finished) {
        break;
      }
    }
  });

  test('Partition chains are built once per refresh queries', () => {
    const partition = (tableName: string) => ({ tableName }) as Parameters<typeof TestRefreshScheduler.chainsOf>[0]['partitions'][number];
    const queries = {
      preAggregation: partition('main'),
      partitions: [],
      groupedPartitions: [[partition('dep')], [partition('p1'), partition('p2')]],
    } as Parameters<typeof TestRefreshScheduler.chainsOf>[0];

    const chains = TestRefreshScheduler.chainsOf(queries);
    expect(chains.map(chain => chain.map(p => p.tableName))).toEqual([['dep', 'p1'], ['dep', 'p2']]);
    expect(TestRefreshScheduler.chainsOf(queries)).toBe(chains);
  });

  test('Empty pre-aggregations', async () => {
    process.env.CUBEJS_EXTERNAL_DEFAULT = 'false';
    process.env.CUBEJS_SCHEDULED_REFRESH_DEFAULT = 'true';
    const { refreshScheduler, mockDriver } = setupScheduler({
      repository: repositoryWithoutPreAggregations,
    });

    const ctx = { authInfo: { tenantId: 'tenant1' }, securityContext: { tenantId: 'tenant1' }, requestId: 'XXX' };
    const queryIteratorState = {};

    for (let i = 0; i < 1000; i++) {
      const refreshResult = await refreshScheduler.runScheduledRefresh(ctx, {
        concurrency: 1,
        workerIndices: [0],
        queryIteratorState,
      });
      expect(mockDriver.createdTables).toEqual([]);
      if (refreshResult.finished) {
        break;
      }
    }
  });

  test('Empty security context', async () => {
    process.env.CUBEJS_EXTERNAL_DEFAULT = 'false';
    process.env.CUBEJS_SCHEDULED_REFRESH_DEFAULT = 'true';
    const { refreshScheduler } = setupScheduler({
      repository: repositoryWithoutPreAggregations,
      skipAssertSecurityContext: true,
    });

    for (let i = 0; i < 50; i++) {
      await refreshScheduler.runScheduledRefresh({
        securityContext: undefined,
        authInfo: null,
        requestId: 'empty-security-context'
      }, {
        concurrency: 1,
        workerIndices: [0],
      });
    }
    await refreshScheduler.runScheduledRefresh({
      securityContext: undefined,
      authInfo: null,
      requestId: 'empty-security-context'
    }, {
      concurrency: 1,
      workerIndices: [0],
      throwErrors: true
    });
  });

  test('Invalid requestId in context only warns', async () => {
    const { serverCore } = setupScheduler({
      repository: repositoryWithoutPreAggregations,
      skipAssertSecurityContext: true,
    });
    const logger = jest.spyOn(serverCore, 'logger');
    // Not in UserBackgroundContext, but JS configs pass it and it reaches the scheduler
    const ctx = { securityContext: {}, requestId: 'tenant 1' };

    await serverCore.runScheduledRefresh(ctx, { concurrency: 1, workerIndices: [0], throwErrors: true });

    expect(logger).toHaveBeenCalledWith('Refresh Scheduler Warning', expect.objectContaining({
      warning: expect.stringContaining('"tenant 1"'),
    }));
    expect(logger).toHaveBeenCalledWith('Refresh Scheduler Run', expect.objectContaining({
      requestId: 'scheduler-tenant 1',
    }));
  });

  test('rollupJoin scheduledRefresh', async () => {
    process.env.CUBEJS_SCHEDULED_REFRESH_DEFAULT = 'true';
    const {
      refreshScheduler
    } = setupScheduler({ repository: repositoryWithRollupJoin, useOriginalSqlPreAggregations: true });
    const ctx = { authInfo: { tenantId: 'tenant1' }, securityContext: { tenantId: 'tenant1' }, requestId: 'XXX' };

    for (let i = 0; i < 1000; i++) {
      try {
        // eslint-disable-next-line @typescript-eslint/no-unused-vars
        const refreshResult = await refreshScheduler.runScheduledRefresh(ctx, {
          concurrency: 1,
          workerIndices: [0],
          throwErrors: true,
        });
        break;
      } catch (e) {
        if ((<{ error: string }>e).error !== 'Continue wait') {
          throw e;
        } else {
          // eslint-disable-next-line no-continue
          continue;
        }
      }
    }
  });

  test('Exponential backoff', async () => {
    process.env.CUBEJS_EXTERNAL_DEFAULT = 'false';
    process.env.CUBEJS_SCHEDULED_REFRESH_DEFAULT = 'true';
    process.env.CUBEJS_PRE_AGGREGATIONS_BACKOFF_MAX_TIME = '10'; // 10 seconds max backoff

    const {
      refreshScheduler, mockDriver, serverCore
    } = setupScheduler({ repository: repositoryWithPreAggregations });

    const ctx = { authInfo: { tenantId: 'tenant1' }, securityContext: { tenantId: 'tenant1' }, requestId: 'XXX' };

    const orchestratorApi = await serverCore.getOrchestratorApi(ctx);
    const preAggsInstance = orchestratorApi.getQueryOrchestrator().getPreAggregations();

    // Target specific pre-aggregation: foo_first (all partitions)
    // Scheduler processes multiple partitions: foo_first20201231, foo_first20201230, etc.
    // Configure driver to fail only for foo_first table creation
    mockDriver.shouldFailQuery = true;
    mockDriver.failQueryPattern = /foo_first/;

    // Run refresh until it tries to create foo_first table and fails
    const queryIteratorState = {};
    const maxIterations = 100;

    for (let i = 0; i < maxIterations; i++) {
      try {
        await refreshScheduler.runScheduledRefresh(ctx, {
          concurrency: 1,
          workerIndices: [0],
          timezones: ['UTC'],
          queryIteratorState,
        });
      } catch (e) {
        // Expected to fail when hitting foo_first
      }

      // Check if we started attempting to create foo_first table
      if (mockDriver.queryAttempts > 0) {
        break;
      }
    }

    const initialAttempts = mockDriver.queryAttempts;
    expect(initialAttempts).toBeGreaterThan(0);

    // Wait for backoff to be set in storage (increased delay for async Redis writes)
    await mockDriver.delay(1000);

    // Find which foo_first partition has backoff set
    // Scheduler may process different partitions (20201231, 20201230, etc.)
    const possiblePartitions = ['20201231', '20201230', '20201229', '20201228', '20201227'];
    let backoffData: { backoffMultiplier: number, nextTimestamp: Date } | null = null;
    let targetTableName: string | null = null;

    for (const partition of possiblePartitions) {
      const tableName = `stb_pre_aggregations.foo_first${partition}`;
      const data = await preAggsInstance.getPreAggBackoff(tableName);
      if (data) {
        backoffData = data;
        targetTableName = tableName;
        break;
      }
    }

    // Verify backoff was set for at least one foo_first table
    expect(backoffData).not.toBeNull();
    expect(targetTableName).not.toBeNull();
    // Initial backoff multiplier is 1 second
    expect(backoffData!.backoffMultiplier).toBeGreaterThanOrEqual(1);

    // The first windows (1s from each build start) have passed, and the earliest entries have expired,
    // by now; force all foo_first partitions into backoff so the retries below run inside it
    for (const partition of possiblePartitions) {
      const tableName = `stb_pre_aggregations.foo_first${partition}`;
      const data = await preAggsInstance.getPreAggBackoff(tableName);
      await preAggsInstance.updatePreAggBackoff(tableName, {
        backoffMultiplier: data?.backoffMultiplier ?? 1,
        nextTimestamp: new Date(Date.now() + 60 * 1000),
      });
    }

    // Step 1: Immediate retry - should skip due to backoff
    const beforeSkipAttempts = mockDriver.queryAttempts;
    const immediateRetryCount = 5;

    for (let i = 0; i < immediateRetryCount; i++) {
      try {
        await refreshScheduler.runScheduledRefresh(ctx, {
          concurrency: 1,
          workerIndices: [0],
          timezones: ['UTC'],
          queryIteratorState,
        });
      } catch (e) {
        // Expected to skip due to backoff
      }
    }

    // No new attempts: every partition in backoff is skipped
    expect(mockDriver.queryAttempts).toBe(beforeSkipAttempts);
  });

  describe('Local refresh key', () => {
    const ctx = { authInfo: { tenantId: 'tenant1' }, securityContext: { tenantId: 'tenant1' }, requestId: 'local-refresh-key' };

    const runRefresh = async (refreshKeyRenewalThreshold?: number) => {
      const { refreshScheduler, mockDriver, serverCore, compilerApi } = setupScheduler({
        repository: repositoryWithRefreshKeys,
        refreshKeyRenewalThreshold,
      });

      const orchestrator = await serverCore.getOrchestratorApi(ctx);
      const queryCache = orchestrator.getQueryOrchestrator().getQueryCache();
      const intervalQuery = await compilerApi.getSql({ measures: ['Interval.count'], timezone: 'UTC' });
      const intervalKeys = new Set<string>(intervalQuery.cacheKeyQueries.map((q: QueryWithParams) => queryCache.refreshKeyCacheKey(q, intervalQuery.dataSource)));
      const set = jest.spyOn(queryCache.getCacheDriver(), 'set');
      let localEntries;

      try {
        await refreshScheduler.runScheduledRefresh(ctx, {
          concurrency: 1,
          workerIndices: [0],
          throwErrors: true,
          timezones: ['UTC'],
        });
        localEntries = set.mock.calls.filter(([key]) => intervalKeys.has(key));
      } finally {
        set.mockRestore();
      }

      return {
        localEntries,
        intervalKeyQueries: mockDriver.executedQueries.filter(q => intervalQuery.cacheKeyQueries.some(([sql]: QueryWithParams) => sql === q)),
        sqlKeyQueries: mockDriver.executedQueries.filter(q => q.match(/sql_cube_refresh/)),
      };
    };

    test('warms both kinds of refresh key with the flag off', async () => {
      const { intervalKeyQueries, sqlKeyQueries } = await runRefresh();

      expect(intervalKeyQueries.length).toBeGreaterThan(0);
      expect(sqlKeyQueries.length).toBeGreaterThan(0);
    });

    test.each([undefined, 0])('skips uncached local interval keys (threshold=%s)', async threshold => {
      process.env.CUBEJS_REFRESH_KEY_LOCAL_TIME = 'true';

      const { intervalKeyQueries, sqlKeyQueries, localEntries } = await runRefresh(threshold);

      expect(localEntries).toEqual([]);
      expect(intervalKeyQueries).toEqual([]);
      expect(sqlKeyQueries.length).toBeGreaterThan(0);
    });

    // A query on a view runs its cubes' refresh keys, which the cubes warm themselves
    test('warms refresh keys from cubes only, not views', async () => {
      const { refreshScheduler, mockDriver, compilerApi } = setupScheduler({ repository: repositoryWithRefreshKeysAndView });
      const getSql = jest.spyOn(compilerApi, 'getSql');

      await refreshScheduler.runScheduledRefresh(ctx, {
        concurrency: 1,
        workerIndices: [0],
        throwErrors: true,
        timezones: ['UTC'],
      });

      const plannedMembers = getSql.mock.calls
        .flatMap(([query]) => [...(query.measures || []), ...(query.dimensions || [])])
        .filter((member): member is string => typeof member === 'string');
      expect(plannedMembers).toEqual(expect.arrayContaining(['Interval.count', 'Sql.count']));
      expect(plannedMembers.filter(member => member.startsWith('SqlView.'))).toEqual([]);
      expect(mockDriver.executedQueries.filter(q => q.match(/sql_cube_refresh/)).length).toBeGreaterThan(0);
    });

    test('warms local refresh key entries without SQL when refreshKeyRenewalThreshold is set', async () => {
      process.env.CUBEJS_REFRESH_KEY_LOCAL_TIME = 'true';

      const { intervalKeyQueries, sqlKeyQueries, localEntries } = await runRefresh(120);

      expect(localEntries.length).toBeGreaterThan(0);
      expect(intervalKeyQueries).toEqual([]);
      expect(sqlKeyQueries.length).toBeGreaterThan(0);
    });
  });
  describe('Pre-aggregations list', () => {
    const ctx = { authInfo: { tenantId: 'tenant1' }, securityContext: { tenantId: 'tenant1' }, requestId: 'pre-aggregations-list' };

    const retryContinueWait = async <T>(fn: () => Promise<T>): Promise<T> => {
      for (let i = 0; i < 100; i++) {
        try {
          return await fn();
        } catch (e) {
          if ((<{ error: string }>e).error !== 'Continue wait') {
            throw e;
          }
        }
      }
      throw new Error('Continue wait did not resolve');
    };

    const listQuery = async (compilerApi: CompilerApi, cacheOnly: boolean) => ({
      timezones: ['UTC', 'America/Los_Angeles'],
      preAggregations: (await compilerApi.preAggregations()).map(p => ({ id: p.id, cacheOnly })),
    });

    const json = (value: unknown) => JSON.parse(JSON.stringify(value));

    test.each([false, true])('returns the refresh SQL of preAggregationPartitions without expanding partitions (cacheOnly=%s)', async cacheOnly => {
      process.env.CUBEJS_EXTERNAL_DEFAULT = 'false';
      const { refreshScheduler, compilerApi } = setupScheduler({ repository: repositoryWithRefreshSql });
      const query = await listQuery(compilerApi, cacheOnly);

      // Builds the range cache first, so the cache-only run below reads SQL rather than 'Waiting for cache'
      await retryContinueWait(() => refreshScheduler.preAggregationPartitions(ctx, { ...query, preAggregations: query.preAggregations.map(p => ({ ...p, cacheOnly: false })) }));
      const expected = (await retryContinueWait(() => refreshScheduler.preAggregationPartitions(ctx, query)))
        .map(({ preAggregation }) => preAggregation);

      const expand = jest.spyOn(OrchestratorApi.prototype, 'expandPartitionsInPreAggregations');
      let actual;

      try {
        actual = await retryContinueWait(() => refreshScheduler.preAggregationsWithRefreshSql(ctx, query));
        // Only a refresh key that names the pre-aggregation's own table differs per partition.
        expect(expand.mock.calls.map(([{ preAggregations }]) => preAggregations[preAggregations.length - 1].preAggregationId))
          .toEqual(['Foo.namesItsTable']);
      } finally {
        expand.mockRestore();
      }

      expect(json(actual)).toEqual(json(expected));

      const byId = Object.fromEntries(json(actual).map((p: any) => [p.id, p.preAggregation]));
      expect(byId['Foo.partitioned'].refreshKey.sql).toEqual(expect.any(String));
      expect(byId['Foo.incremental'].refreshRangeStart.sql).toEqual(expect.any(String));
      expect(byId['Foo.notPartitioned'].refreshKey.sql).toEqual(expect.any(String));
      expect(byId['Foo.original'].refreshKey.sql).toEqual(expect.any(String));
      expect(byId['Foo.buildRange'].refreshRangeStart.sql).toEqual(expect.any(String));
      expect(byId['Foo.buildRange'].refreshRangeEnd.sql).toEqual(expect.any(String));
      expect(byId['Foo.namesItsTable'].refreshKey.sql).toMatch(/foo_names_its_table\d{8}/);
    });

    test('leaves out the refresh SQL of partitioned pre-aggregations until their build range is cached', async () => {
      process.env.CUBEJS_EXTERNAL_DEFAULT = 'false';
      const { refreshScheduler, compilerApi, mockDriver } = setupScheduler({ repository: repositoryWithRefreshSql });
      const query = await listQuery(compilerApi, true);

      const actual = await refreshScheduler.preAggregationsWithRefreshSql(ctx, query);
      const expected = (await refreshScheduler.preAggregationPartitions(ctx, query)).map(({ preAggregation }) => preAggregation);

      expect(json(actual)).toEqual(json(expected));
      expect(mockDriver.executedQueries).toEqual([]);
      const byId = Object.fromEntries(json(actual).map((p: any) => [p.id, p.preAggregation]));
      expect(byId['Foo.partitioned'].refreshKey).toEqual({});
      expect(byId['Foo.notPartitioned'].refreshKey.sql).toEqual(expect.any(String));
    });

    test('does not compile pre-aggregations without refresh SQL', async () => {
      process.env.CUBEJS_EXTERNAL_DEFAULT = 'false';
      const { refreshScheduler, compilerApi } = setupScheduler({ repository: repositoryWithPreAggregations });
      const query = await listQuery(compilerApi, true);
      const getSql = jest.spyOn(compilerApi, 'getSql');

      const actual = await refreshScheduler.preAggregationsWithRefreshSql(ctx, query);

      expect(getSql).not.toHaveBeenCalled();
      expect(json(actual)).toEqual(json(await compilerApi.preAggregations()));
    });

    test('returns metaOnly pre-aggregations as they are', async () => {
      const { refreshScheduler, compilerApi } = setupScheduler({ repository: repositoryWithRefreshSql });
      const query = await listQuery(compilerApi, true);
      const getSql = jest.spyOn(compilerApi, 'getSql');

      const actual = await refreshScheduler.preAggregationsWithRefreshSql(ctx, {
        ...query,
        preAggregations: query.preAggregations.map(p => ({ ...p, metaOnly: true })),
      });

      expect(getSql).not.toHaveBeenCalled();
      expect(actual).toEqual(await compilerApi.preAggregations());
    });
  });
});
