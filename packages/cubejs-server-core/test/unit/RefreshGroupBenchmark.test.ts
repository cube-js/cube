/**
 * Costs of a refresh group of many partitioned pre-aggregations, against the same pre-aggregations
 * without a group. Skipped unless CUBEJS_REFRESH_GROUP_BENCHMARK is set:
 *
 *   CUBEJS_REFRESH_GROUP_BENCHMARK=1 yarn jest --runInBand dist/test/unit/RefreshGroupBenchmark.test.js
 *
 * CUBEJS_REFRESH_GROUP_BENCHMARK_PRE_AGGREGATIONS sets the number of pre-aggregations (100 by
 * default), each with 36 monthly partitions.
 */
import { performance } from 'perf_hooks';
import { BaseDriver, PreAggregations } from '@cubejs-backend/query-orchestrator';
import { SchemaFileRepository, testLogger } from '@cubejs-backend/shared';
import type { NormalizedQuery } from '@cubejs-backend/api-gateway';
import { CubejsServerCore, CompilerApi, RefreshScheduler } from '../../src';

const PRE_AGGREGATIONS = parseInt(process.env.CUBEJS_REFRESH_GROUP_BENCHMARK_PRE_AGGREGATIONS || '100', 10);
const PARTITIONS = 36;
const QUERIES = 50;

const repository = (withGroup: boolean): SchemaFileRepository => ({
  localPath: () => __dirname,
  dataSchemaFiles: () => Promise.resolve([{
    fileName: 'bench.yml',
    content: `
cubes:
  - name: Bench
    sql_table: bench
${withGroup ? `    refresh_groups:
      - name: etl
        watermark:
          sql: SELECT group_version
          every: 1 second
` : ''}    measures:
${Array.from({ length: PRE_AGGREGATIONS }, (_, i) => `      - name: m${i}
        sql: x${i}
        type: sum
`).join('')}    dimensions:
      - name: time
        sql: timestamp
        type: time
    pre_aggregations:
${Array.from({ length: PRE_AGGREGATIONS }, (_, i) => `      - name: p${i}
        measures:
          - m${i}
        time_dimension: time
        granularity: day
        partition_granularity: month
        scheduled_refresh: true
${withGroup ? '        refresh_group: etl\n' : ''}        refresh_key:
          sql: SELECT pa_version
          every: 1 second
`).join('')}`,
  }]),
});

class BenchDriver extends BaseDriver {
  public tables: string[] = [];

  public builds = 0;

  public refreshKeyValues: Record<string, unknown> = { group_version: 'w1', pa_version: 1 };

  // eslint-disable-next-line @typescript-eslint/no-empty-function
  public async testConnection() {}

  public async query(query: string): Promise<any> {
    const refreshKey = Object.keys(this.refreshKeyValues).find(name => query.includes(`SELECT ${name}`));
    if (refreshKey) {
      return [{ refresh_key: this.refreshKeyValues[refreshKey] }];
    }
    if (query.includes('min(')) {
      return [{ min: '2018-01-01T00:00:00.000' }];
    }
    if (query.includes('max(')) {
      return [{ max: '2020-12-31T23:00:00.000' }];
    }
    return [];
  }

  public async getTablesQuery(schema: string) {
    return this.tables.map(t => ({ table_name: t.replace(`${schema}.`, '') }));
  }

  public delay(timeout: number) {
    return new Promise(resolve => setTimeout(resolve, timeout));
  }

  public async createSchemaIfNotExists(): Promise<null> {
    return null;
  }

  public async loadPreAggregationIntoTable(preAggregationTableName: string): Promise<any> {
    this.builds++;
    this.tables.push(preAggregationTableName.substring(0, 100));
    return [];
  }

  public async dropTable(tableName: string): Promise<any> {
    this.tables = this.tables.filter(t => t !== tableName);
    return [];
  }

  public async tableColumnTypes() {
    return [{ name: 'foo', type: 'int' }];
  }
}

class BenchRefreshScheduler extends RefreshScheduler {
  public snapshotUpdates: number[] = [];

  protected async updateRefreshGroupSnapshots(...args: Parameters<RefreshScheduler['updateRefreshGroupSnapshots']>) {
    const start = performance.now();

    try {
      return await super.updateRefreshGroupSnapshots(...args);
    } finally {
      this.snapshotUpdates.push(performance.now() - start);
    }
  }
}

let counter = 1;

const setup = (withGroup: boolean) => {
  const driver = new BenchDriver();

  class Core extends CubejsServerCore {
    public startScheduledRefreshTimer(): null {
      return null;
    }
  }

  const serverCore = new Core({
    apiSecret: 'foo',
    logger: testLogger,
    driverFactory: async () => driver,
    orchestratorOptions: () => ({
      continueWaitTimeout: 10,
      queryCacheOptions: { queueOptions: () => ({ concurrency: 4 }) },
      preAggregationsOptions: { queueOptions: () => ({ executionTimeout: 60, concurrency: 4 }) },
      redisPrefix: `BENCH_${counter++}`,
    }),
  });
  const compilerApi = new CompilerApi(repository(withGroup), async () => 'postgres', { logger: testLogger });
  jest.spyOn(serverCore, 'getCompilerApi').mockImplementation(async () => compilerApi);

  return { serverCore, compilerApi, driver, scheduler: new BenchRefreshScheduler(serverCore) };
};

const ms = (value: number) => `${Math.round(value)} ms`;

const benchmark = process.env.CUBEJS_REFRESH_GROUP_BENCHMARK ? describe : describe.skip;

benchmark('Refresh group benchmark', () => {
  jest.setTimeout(30 * 60 * 1000);

  const results: Record<string, Record<string, string | number>> = {};

  afterAll(() => {
    // eslint-disable-next-line no-console
    console.log(`${PRE_AGGREGATIONS} pre-aggregations x ${PARTITIONS} partitions\n${JSON.stringify(results, null, 2)}`);
  });

  for (const withGroup of [false, true]) {
    test(withGroup ? 'with a refresh group' : 'without a refresh group', async () => {
      process.env.CUBEJS_EXTERNAL_DEFAULT = 'false';
      const { serverCore, compilerApi, driver, scheduler } = setup(withGroup);
      const ctx = { authInfo: {}, securityContext: {}, requestId: 'bench' };
      const result: Record<string, string | number> = {};
      results[withGroup ? 'group' : 'baseline'] = result;

      let start = performance.now();
      const scheduled = await compilerApi.scheduledPreAggregations();
      result.compile = ms(performance.now() - start);
      expect(scheduled).toHaveLength(PRE_AGGREGATIONS);

      const orchestratorApi = await serverCore.getOrchestratorApi(ctx);
      const preAggregations = orchestratorApi.getQueryOrchestrator().getPreAggregations();

      let pass = 0;
      // Runs refresh scheduler passes until one reaches the end, and returns their time
      const refresh = async () => {
        // `every: 1 second` refresh keys are renewed after a second
        await driver.delay(1100);
        scheduler.snapshotUpdates = [];
        const passStart = performance.now();

        for (let i = 0; i < 10000; i++) {
          const { finished } = await scheduler.runScheduledRefresh({ ...ctx, requestId: `bench-${pass++}` }, {
            concurrency: 4, workerIndices: [0, 1, 2, 3], timezones: ['UTC'],
          });
          if (finished) {
            return performance.now() - passStart;
          }
        }
        throw new Error('Scheduled refresh did not finish');
      };
      const snapshotUpdate = () => ms(scheduler.snapshotUpdates.reduce((a, b) => a + b, 0));
      const snapshot = async () => {
        const sqlQuery = await compilerApi.getSql(<NormalizedQuery>{ measures: ['Bench.m0'], timezone: 'UTC' });
        return preAggregations.getRefreshGroupSnapshot(PreAggregations.refreshGroupKeyDescriptions(sqlQuery.preAggregations[0])[0]);
      };

      // A pass can end while its last build is still running: the next one waits for it
      let initial = 0;
      let initialSnapshotUpdate = 0;

      for (let i = 0; i < 5 && driver.builds < PRE_AGGREGATIONS * PARTITIONS; i++) {
        initial += await refresh();
        initialSnapshotUpdate += scheduler.snapshotUpdates.reduce((a, b) => a + b, 0);
      }
      result.initialRefresh = ms(initial);
      result.initialRefreshSnapshotUpdate = ms(initialSnapshotUpdate);
      expect(driver.builds).toEqual(PRE_AGGREGATIONS * PARTITIONS);

      // Writes of the group key values a table was found current with, beyond the build's own
      const recordKeyValues = jest.spyOn(preAggregations, 'setRefreshGroupTableKeyValues');
      result.steadyRefresh = ms(await refresh());
      result.steadyRefreshSnapshotUpdate = snapshotUpdate();
      result.steadyRefreshKeyValueWrites = recordKeyValues.mock.calls.length;
      expect(driver.builds).toEqual(PRE_AGGREGATIONS * PARTITIONS);

      if (withGroup) {
        const first = (await snapshot())!;
        const partitions = Object.values(first.preAggregations).reduce((n, { tables }) => n + tables.length, 0);
        expect(partitions).toEqual(PRE_AGGREGATIONS * PARTITIONS);
        result.snapshotBytes = Buffer.byteLength(JSON.stringify(first));
        start = performance.now();

        for (let i = 0; i < QUERIES; i++) {
          JSON.parse(JSON.stringify(first));
        }
        result.snapshotSerializeAndParse = `${((performance.now() - start) / QUERIES).toFixed(2)} ms`;

        // A new watermark nothing reads: nothing is built, and the group moves to it in one pass
        driver.refreshKeyValues.group_version = 'w2';
        result.newWatermarkRefresh = ms(await refresh());
        result.newWatermarkSnapshotUpdate = snapshotUpdate();
        result.newWatermarkKeyValueWrites = recordKeyValues.mock.calls.length - (result.steadyRefreshKeyValueWrites as number);
        expect(driver.builds).toEqual(PRE_AGGREGATIONS * PARTITIONS);
        expect((await snapshot())!.refreshKeyValues).toEqual([[{ refresh_key: 'w2' }]]);
      }

      // Each query reads one pre-aggregation over all its partitions, as a fresh request does
      const queries = await Promise.all(Array.from({ length: QUERIES }, (_, i) => compilerApi.getSql(<NormalizedQuery>{
        measures: [`Bench.m${i % PRE_AGGREGATIONS}`],
        timeDimensions: [{ dimension: 'Bench.time', granularity: 'month', dateRange: ['2018-01-01', '2020-12-31'] }],
        timezone: 'UTC',
      })));
      start = performance.now();

      for (let i = 0; i < QUERIES; i++) {
        const { preAggregationsTablesToTempTables } = await preAggregations.loadAllPreAggregationsIfNeeded({
          preAggregations: queries[i].preAggregations,
          requestId: `bench-query-${i}`,
        });
        expect(preAggregationsTablesToTempTables).toHaveLength(1);
      }
      result.queryPreAggregationLoad = `${((performance.now() - start) / QUERIES).toFixed(2)} ms`;

      start = performance.now();

      for (let i = 0; i < QUERIES; i++) {
        await compilerApi.getSql(<NormalizedQuery>{
          measures: [`Bench.m${i % PRE_AGGREGATIONS}`],
          timeDimensions: [{ dimension: 'Bench.time', granularity: 'day', dateRange: ['2019-01-01', `2019-02-${10 + (i % 18)}`] }],
          timezone: 'UTC',
        });
      }
      result.queryCompile = `${((performance.now() - start) / QUERIES).toFixed(2)} ms`;

      // Each query comes from a security context no query had before, as a new user's first does
      start = performance.now();

      for (let i = 0; i < QUERIES; i++) {
        await compilerApi.getSql(<NormalizedQuery>{
          measures: [`Bench.m${i % PRE_AGGREGATIONS}`],
          timezone: 'UTC',
          contextSymbols: { securityContext: { userId: `user-${i}` } },
        });
      }
      result.queryCompileNewSecurityContext = `${((performance.now() - start) / QUERIES).toFixed(2)} ms`;
    });
  }
});
