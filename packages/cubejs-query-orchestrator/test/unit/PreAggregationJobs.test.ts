import type { DownloadTableData, IndexesSQL, TableStructure } from '@cubejs-backend/base-driver';
import { QueryOrchestrator, QueryOrchestratorOptions } from '../../src/orchestrator/QueryOrchestrator';
import { PreAggregationDescription, PreAggregationQueryKey } from '../../src/orchestrator/PreAggregations';
import { QueryWithParams } from '../../src/orchestrator/QueryCache';
import { asDriver } from './mocks';

class MockDriver {
  public tablesObj: { tableName: string }[] = [];

  public executedQueries: string[] = [];

  public droppedTables: string[] = [];

  public now: number = Date.now();

  public schema: string | undefined;

  public get tables(): string[] {
    return this.tablesObj.map(t => t.tableName);
  }

  public query(query: string, _params?: unknown[]): Promise<unknown[]> & { cancel?: () => void } {
    this.executedQueries.push(query);

    if (typeof query !== 'string') {
      return Promise.resolve([]);
    }

    let promise: Promise<unknown[]> & { cancel?: () => void } = Promise.resolve([query]);

    if (query.match(/^SELECT NOW\(\)$/)) {
      promise = promise.then(() => [{ now: new Date().toJSON() }]);
    }

    promise.cancel = (): void => undefined;
    return promise;
  }

  public async getTablesQuery(schema: string) {
    return this.tablesObj
      .filter(t => t.tableName.split('.')[0] === schema)
      .map(t => ({ table_name: t.tableName.replace(`${schema}.`, '') }));
  }

  public async createSchemaIfNotExists(schema: string): Promise<null> {
    this.schema = schema;
    return null;
  }

  public loadPreAggregationIntoTable(preAggregationTableName: string, loadSql: string) {
    this.tablesObj.push({ tableName: preAggregationTableName.substring(0, 100) });
    return this.query(loadSql);
  }

  public async dropTable(tableName: string) {
    this.droppedTables.push(tableName);
    this.tablesObj = this.tablesObj.filter(t => t.tableName !== tableName);
  }

  public async downloadTable(table: string) {
    return { rows: await this.query(`SELECT * FROM ${table}`) };
  }

  public async tableColumnTypes() {
    return [{ name: 'foo', type: 'int' }];
  }

  public nowTimestamp() {
    return this.now;
  }

  public capabilities() {
    return {};
  }
}

type ImportBehavior = 'ok' | 'fail' | 'hang' | 'fail-cleanup';

/**
 * Emulates Cube Store. `importBehavior` reproduces the shape from the incident:
 * `CREATE TABLE` lands (the versioned table becomes visible to `getTablesQuery`)
 * and only then rows are imported, so there is a window where an unfinished
 * build already looks like a complete one from the outside.
 */
class ExternalMockDriver extends MockDriver {
  public indexes: IndexesSQL = [];

  public importBehavior: ImportBehavior = 'ok';

  public failTableListingOnce: boolean = false;

  public importStarted: Promise<void> = Promise.resolve();

  private importStartedResolve: () => void = () => undefined;

  public constructor() {
    super();
    this.importStarted = new Promise(resolve => {
      this.importStartedResolve = resolve as () => void;
    });
  }

  public async uploadTableWithIndexes(table: string, columns: TableStructure, tableData: DownloadTableData, indexesSql: IndexesSQL) {
    // CREATE TABLE: the versioned table is registered and queryable from now on
    this.tablesObj.push({ tableName: table.substring(0, 100) });
    this.importStartedResolve();

    if (this.importBehavior === 'fail') {
      // INSERTs never land and the table is left behind as a `ready` 0-row ghost
      throw new Error('Import into Cube Store failed after CREATE TABLE');
    }

    if (this.importBehavior === 'hang') {
      // The import is still running: the process may be killed at any moment here
      await new Promise(() => undefined);
    }

    for (let i = 0; i < indexesSql.length; i++) {
      const [query, params] = indexesSql[i].sql;
      await this.query(query, params);
    }
    this.indexes = this.indexes.concat(indexesSql);

    if (this.importBehavior === 'fail-cleanup') {
      this.failTableListingOnce = true;
    }
  }

  public async getTablesQuery(schema: string) {
    if (this.failTableListingOnce) {
      this.failTableListingOnce = false;
      throw new Error('Transient error while listing tables');
    }

    return super.getTablesQuery(schema);
  }
}

const PRE_AGGREGATION: Partial<PreAggregationDescription> = {
  preAggregationsSchema: 'stb_pre_aggregations',
  tableName: 'stb_pre_aggregations.orders_month',
  preAggregationId: 'orders.month',
  loadSql: [
    'CREATE TABLE stb_pre_aggregations.orders_month AS SELECT * FROM public.orders',
    [],
  ],
  sql: ['SELECT * FROM public.orders', []],
  invalidateKeyQueries: [['SELECT NOW()', [], { renewalThreshold: 21600 }]],
  indexesSql: [{
    sql: ['CREATE INDEX orders_month_main ON stb_pre_aggregations.orders_month ("orders__created_at")', []],
    indexName: 'orders_month_main',
  }],
  external: true,
  dataSource: 'default',
  timezone: 'UTC',
};

const jobQuery = (
  requestId: string,
  { preAggregation = PRE_AGGREGATION, dependencies = [], force = true, dryRun = false }: {
    preAggregation?: Partial<PreAggregationDescription>,
    dependencies?: Partial<PreAggregationDescription>[],
    force?: boolean,
    dryRun?: boolean,
  } = {},
) => ({
  // The jobs API posts a build query without `query`
  values: [] as string[],
  cacheKeyQueries: { queries: [] as QueryWithParams[] },
  preAggregations: [...dependencies, preAggregation] as PreAggregationDescription[],
  continueWait: true,
  renewQuery: true,
  requestId,
  isJob: true,
  forceBuildPreAggregations: force && !dryRun,
  dryRun,
  external: true,
});

// The same pre-aggregation after its refresh key moved: the key query returns
// another value, so the content version changes while the structure does not.
const PRE_AGGREGATION_KEY_MOVED: Partial<PreAggregationDescription> = {
  ...PRE_AGGREGATION,
  invalidateKeyQueries: [['SELECT \'next refresh key\'', [], { renewalThreshold: 21600 }]],
};

// A rollupJoin-style pair: the target is built from its dependency's table.
const DEPENDENCY: Partial<PreAggregationDescription> = {
  ...PRE_AGGREGATION,
  tableName: 'stb_pre_aggregations.orders_dep',
  preAggregationId: 'orders.dep',
  loadSql: ['CREATE TABLE stb_pre_aggregations.orders_dep AS SELECT * FROM public.orders', []],
  indexesSql: [],
};

const DEPENDENCY_KEY_MOVED: Partial<PreAggregationDescription> = {
  ...DEPENDENCY,
  invalidateKeyQueries: [['SELECT \'next dependency key\'', [], { renewalThreshold: 21600 }]],
};

const DEPENDENT: Partial<PreAggregationDescription> = {
  ...PRE_AGGREGATION,
  tableName: 'stb_pre_aggregations.orders_joined',
  preAggregationId: 'orders.joined',
  loadSql: [
    'CREATE TABLE stb_pre_aggregations.orders_joined AS SELECT * FROM stb_pre_aggregations.orders_dep',
    [],
  ],
  indexesSql: [],
};

const delay = (ms: number) => new Promise(resolve => setTimeout(resolve, ms));

const waitFor = async (predicate: () => boolean | Promise<boolean>, timeout = 10000) => {
  const started = Date.now();
  // eslint-disable-next-line no-await-in-loop
  while (!(await predicate())) {
    if (Date.now() - started > timeout) {
      throw new Error('Timeout while waiting for a condition');
    }
    // eslint-disable-next-line no-await-in-loop
    await delay(20);
  }
};

describe('pre-aggregation build jobs', () => {
  jest.setTimeout(20000);

  let mockDriver: MockDriver;
  let externalMockDriver: ExternalMockDriver;
  let orchestrator: QueryOrchestrator;
  let orchestratorExternalRefresh: QueryOrchestrator;
  let testCount = 1;

  beforeEach(() => {
    mockDriver = new MockDriver();
    externalMockDriver = new ExternalMockDriver();

    const prefix = `PRE_AGG_JOBS_TEST_${testCount++}`;
    const driverFactory = () => asDriver(mockDriver);
    const logger = (): void => undefined;

    const options: QueryOrchestratorOptions = {
      externalDriverFactory: () => asDriver(externalMockDriver),
      queryCacheOptions: {
        queueOptions: () => ({ concurrency: 2, processUid: 'p1' }),
      },
      preAggregationsOptions: {
        maxPartitions: 100,
        queueOptions: () => ({ executionTimeout: 10, concurrency: 2, processUid: 'p1' }),
        usedTablePersistTime: 1,
      },
    };

    orchestrator = new QueryOrchestrator(prefix, driverFactory, logger, options);
    orchestratorExternalRefresh = new QueryOrchestrator(prefix, driverFactory, logger, {
      ...options,
      preAggregationsOptions: {
        ...options.preAggregationsOptions,
        externalRefresh: true,
      },
    });
  });

  afterEach(async () => {
    await orchestrator.cleanup();
    await orchestratorExternalRefresh.cleanup();
  });

  const pollUntilSettled = async (requestId: string, targetTableName: string, queryKey: PreAggregationQueryKey) => {
    let status = 'processing';

    await waitFor(async () => {
      [, status] = await orchestrator.isPartitionExist(
        requestId,
        true,
        'default',
        'stb_pre_aggregations',
        targetTableName,
        queryKey,
        'test-token',
      );
      // A build that imports files has neither a table nor a record until it's complete. The jobs
      // API asks the queue first, so while it runs this is what's left to tell it apart
      return status !== 'processing' && status !== 'missing_partition';
    });

    return status;
  };

  // `externalRefresh` stops a query from building a pre-aggregation as a side
  // effect. A build job is an explicit request to build, so it runs anyway —
  // posting jobs to an instance that serves queries only is a supported setup.
  test('jobs-API build runs on an externalRefresh instance', async () => {
    await expect(
      orchestratorExternalRefresh.fetchQuery({
        query: 'SELECT * FROM stb_pre_aggregations.orders_month',
        values: [],
        cacheKeyQueries: { queries: [] },
        preAggregations: [PRE_AGGREGATION as PreAggregationDescription],
        requestId: 'externalRefresh regular query',
        external: true,
      })
    ).rejects.toThrow(/refresh worker/);

    expect(externalMockDriver.tables.length).toEqual(0);

    await orchestratorExternalRefresh.fetchQuery(jobQuery('externalRefresh job query'));

    await waitFor(() => externalMockDriver.indexes.length > 0);
  });

  test('completed jobs-API build is reported as done', async () => {
    const result = await orchestrator.fetchQuery(jobQuery('successful job query'));
    const [{ targetTableName, queryKey }] = result;

    await waitFor(() => externalMockDriver.indexes.length > 0);

    const [, status] = await orchestrator.isPartitionExist(
      'successful job query',
      true,
      'default',
      'stb_pre_aggregations',
      targetTableName,
      queryKey,
      'test-token',
    );

    expect(status).toEqual('done');
  });

  // The queue de-duplicates on the query key, so a job regularly ends up
  // waiting on a build some other request enqueued. That build has to record
  // its outcome as well, or the job falls back to the bare table again.
  test('build started by a regular query records its outcome', async () => {
    externalMockDriver.importBehavior = 'hang';

    orchestrator.fetchQuery({
      query: 'SELECT * FROM stb_pre_aggregations.orders_month',
      values: [],
      cacheKeyQueries: { queries: [] },
      preAggregations: [PRE_AGGREGATION as PreAggregationDescription],
      requestId: 'regular query build',
      external: true,
    }).catch((): void => undefined);

    await externalMockDriver.importStarted;
    const [targetTableName] = externalMockDriver.tables;

    const [, status] = await orchestrator.isPartitionExist(
      'regular query build',
      true,
      'default',
      'stb_pre_aggregations',
      targetTableName,
      ['some key'],
      'test-token',
    );

    expect(status).toEqual('processing');
  });

  // A build that is still importing rows must not be reported as `done` just
  // because the versioned table is already visible.
  test('in-flight jobs-API build is not reported as done', async () => {
    externalMockDriver.importBehavior = 'hang';

    const result = await orchestrator.fetchQuery(jobQuery('in-flight job query'));
    const [{ targetTableName, queryKey }] = result;

    await externalMockDriver.importStarted;

    // The table is registered in Cube Store while the import is still running.
    expect(externalMockDriver.tables).toContain(targetTableName);

    const [, status] = await orchestrator.isPartitionExist(
      'in-flight job query',
      true,
      'default',
      'stb_pre_aggregations',
      targetTableName,
      queryKey,
      'test-token',
    );

    expect(status).not.toEqual('done');
  });

  // Orphaned tables cleanup runs once the rows are already in place. It can
  // fail on its own, and that says nothing about the partition it just built.
  test('cleanup failure after the rows landed is not reported as failure', async () => {
    externalMockDriver.importBehavior = 'fail-cleanup';

    const result = await orchestrator.fetchQuery(jobQuery('cleanup failure job query'));
    const [{ targetTableName, queryKey }] = result;

    // The listing that orphaned tables cleanup runs right after the upload fails
    await waitFor(() => externalMockDriver.indexes.length > 0 && !externalMockDriver.failTableListingOnce);

    const [, status] = await orchestrator.isPartitionExist(
      'cleanup failure job query',
      true,
      'default',
      'stb_pre_aggregations',
      targetTableName,
      queryKey,
      'test-token',
    );

    expect(status).toEqual('done');
  });

  // A failed jobs-API build must surface as `failure`, not as `done`.
  test('failed jobs-API build is reported as failure', async () => {
    externalMockDriver.importBehavior = 'fail';

    const result = await orchestrator.fetchQuery(jobQuery('failing job query'));
    const [{ targetTableName, queryKey }] = result;

    await externalMockDriver.importStarted;
    const status = await pollUntilSettled('failing job query', targetTableName, queryKey);

    expect(status).toMatch(/^failure/);
  });

  // A build error must win over the table existence even when the queue result
  // has already been consumed by an earlier status poll.
  test('failure status survives repeated status polls', async () => {
    externalMockDriver.importBehavior = 'fail';

    const result = await orchestrator.fetchQuery(jobQuery('repeated poll job query'));
    const [{ targetTableName, queryKey }] = result;

    await externalMockDriver.importStarted;
    await pollUntilSettled('repeated poll job query', targetTableName, queryKey);

    const [, status] = await orchestrator.isPartitionExist(
      'repeated poll job query',
      true,
      'default',
      'stb_pre_aggregations',
      targetTableName,
      queryKey,
      'test-token',
    );

    expect(status).toMatch(/^failure/);
  });

  // A build whose process is gone never reports an outcome of its own, and the
  // job must not be left waiting on it until the record expires.
  test('abandoned build is reported as failure', async () => {
    const result = await orchestrator.fetchQuery(jobQuery('abandoned job query'));
    const [{ targetTableName, queryKey }] = result;

    await waitFor(() => externalMockDriver.indexes.length > 0);

    // Past the abandoned window of this orchestrator, so the build can't still be running
    await orchestrator.getPreAggregations().setPreAggregationBuildStatus(targetTableName, {
      status: 'building',
      startedAt: new Date().getTime() - 120000,
    });

    const [, status] = await orchestrator.isPartitionExist(
      'abandoned job query',
      true,
      'default',
      'stb_pre_aggregations',
      targetTableName,
      queryKey,
      'test-token',
    );

    expect(status).toMatch(/^failure/);
  });

  // Only the last pre-aggregation of a job build query is force built, so a
  // dependency that is already up to date never runs a build and never records
  // an outcome. Its job still has to report the partition as built.
  test('partition that exists without a recorded build is reported as done', async () => {
    const result = await orchestrator.fetchQuery(jobQuery('dependency job query'));
    const [{ queryKey }] = result;

    await waitFor(() => externalMockDriver.indexes.length > 0);

    const dependencyTableName = 'stb_pre_aggregations.orders_day_wd2ap0ny_i2isylsi_1jr2sxb';
    externalMockDriver.tablesObj.push({ tableName: dependencyTableName });

    const [, status] = await orchestrator.isPartitionExist(
      'dependency job query',
      true,
      'default',
      'stb_pre_aggregations',
      dependencyTableName,
      queryKey,
      'test-token',
    );

    expect(status).toEqual('done');
  });

  // Cube Store publishes a table imported from files only once the import succeeds, so the
  // table speaks for itself and a successful build records nothing.
  test('a build that imports files records nothing when it succeeds', async () => {
    jest.spyOn(mockDriver, 'downloadTable').mockResolvedValue({ csvFile: ['s3://bucket/orders.csv.gz'] } as never);
    const setBuildStatus = jest.spyOn(orchestrator.getPreAggregations(), 'setPreAggregationBuildStatus');

    const [{ targetTableName, queryKey }] = await orchestrator.fetchQuery(jobQuery('file import job query'));

    expect(await pollUntilSettled('file import job query', targetTableName, queryKey)).toEqual('done');
    expect(setBuildStatus).not.toHaveBeenCalled();
  });

  // The queue result expires and another waiter on the same query key can consume it first,
  // so the failure is recorded for the jobs API too.
  test('a failed build that imports files records its failure', async () => {
    jest.spyOn(mockDriver, 'downloadTable').mockResolvedValue({ csvFile: ['s3://bucket/orders.csv.gz'] } as never);
    externalMockDriver.importBehavior = 'fail';

    const [{ targetTableName, queryKey }] = await orchestrator.fetchQuery(jobQuery('failed file import job query'));
    await waitFor(() => externalMockDriver.droppedTables.includes(targetTableName));

    let status = '';
    await waitFor(async () => {
      [, status] = await orchestrator.isPartitionExist(
        'failed file import job query',
        true,
        'default',
        'stb_pre_aggregations',
        targetTableName,
        queryKey,
        'test-token',
      );
      return status !== 'missing_partition';
    });

    expect(status).toEqual('failure: Import into Cube Store failed after CREATE TABLE');
    expect(await orchestrator.getPreAggregations().getPreAggregationBuildStatus(targetTableName)).toMatchObject({
      status: 'failure',
      error: 'Import into Cube Store failed after CREATE TABLE',
    });
  });

  test('a build that inserts rows records itself until they land', async () => {
    externalMockDriver.importBehavior = 'hang';

    const [{ targetTableName }] = await orchestrator.fetchQuery(jobQuery('insert job query'));
    await externalMockDriver.importStarted;

    expect(await orchestrator.getPreAggregations().getPreAggregationBuildStatus(targetTableName))
      .toMatchObject({ status: 'building' });
  });

  // `CREATE TABLE ... AS SELECT` isn't atomic in every data source, so a table that stays there,
  // as an `originalSql` one does, can be listed before its rows land
  test('a build that stays in the data source records itself until its rows land', async () => {
    const preAggregations = orchestrator.getPreAggregations();
    const setBuildStatus = jest.spyOn(preAggregations, 'setPreAggregationBuildStatus');
    const removeBuildStatus = jest.spyOn(preAggregations, 'removePreAggregationBuildStatus');

    const [{ targetTableName }] = await orchestrator.fetchQuery(
      jobQuery('in-source job query', { preAggregation: { ...PRE_AGGREGATION, external: false } })
    );

    await waitFor(() => removeBuildStatus.mock.calls.length > 0);
    expect(mockDriver.tables).toContain(targetTableName);
    expect(setBuildStatus).toHaveBeenCalledWith(targetTableName, expect.objectContaining({ status: 'building' }));
    expect(removeBuildStatus).toHaveBeenCalledWith(targetTableName);
    expect(await preAggregations.getPreAggregationBuildStatus(targetTableName)).toBeNull();
  });

  describe('without force', () => {
    const buildAndWait = async (requestId: string, preAggregation = PRE_AGGREGATION) => {
      const [{ targetTableName, queryKey }] = await orchestrator.fetchQuery(jobQuery(requestId, { preAggregation }));
      expect(await pollUntilSettled(requestId, targetTableName, queryKey)).toEqual('done');
      return targetTableName;
    };

    test('a dry run reports a partition that was never built and builds nothing', async () => {
      const [job] = await orchestrator.fetchQuery(jobQuery('dry run, nothing built', { dryRun: true }));

      expect(job.versionStatus).toEqual('missing_partition');
      expect(job.targetTableName).toMatch(/^stb_pre_aggregations\.orders_month_/);
      await delay(200);
      expect(externalMockDriver.tables).toEqual([]);
      expect(externalMockDriver.schema).toBeUndefined();
      // Nor marks its placeholder table as used
      expect(await orchestrator.getPreAggregations().tablesUsed()).toEqual([]);
    });

    test('a dry run reports the built target version as done', async () => {
      const built = await buildAndWait('build before dry run');

      const [job] = await orchestrator.fetchQuery(jobQuery('dry run, built', { dryRun: true }));

      expect(job.versionStatus).toEqual('done');
      expect(job.targetTableName).toEqual(built);
    });

    test('a dry run does not report a table whose build has not finished as done', async () => {
      const built = await buildAndWait('build before its record says building');
      // A build into this table started again, or was killed, and left its record
      await orchestrator.getPreAggregations().setPreAggregationBuildStatus(built, {
        status: 'building',
        startedAt: Date.now(),
      });

      const [job] = await orchestrator.fetchQuery(jobQuery('dry run, build in progress', { dryRun: true }));

      expect(job.versionStatus).toEqual('missing_partition');

      await orchestrator.getPreAggregations().setPreAggregationBuildStatus(built, { status: 'failure', error: 'killed' });
      const [failed] = await orchestrator.fetchQuery(jobQuery('dry run, build failed', { dryRun: true }));

      expect(failed.versionStatus).toEqual('missing_partition');
    });

    test('an unforced job builds again a table whose last build failed', async () => {
      const built = await buildAndWait('build before it fails');
      await orchestrator.getPreAggregations().setPreAggregationBuildStatus(built, { status: 'failure', error: 'killed' });
      // Table names carry the build time in seconds
      mockDriver.now += 10000;
      externalMockDriver.now += 10000;

      const [{ targetTableName, queryKey }] = await orchestrator.fetchQuery(
        jobQuery('unforced job after failure', { force: false })
      );

      expect(targetTableName).not.toEqual(built);
      expect(await pollUntilSettled('unforced job after failure', targetTableName, queryKey)).toEqual('done');
    });

    test('an unforced job does not start a second build of a table being built', async () => {
      const built = await buildAndWait('build before another one starts');
      await orchestrator.getPreAggregations().setPreAggregationBuildStatus(built, {
        status: 'building',
        startedAt: Date.now(),
      });

      const [{ targetTableName }] = await orchestrator.fetchQuery(
        jobQuery('unforced job during a build', { force: false })
      );

      expect(targetTableName).toEqual(built);
    });

    test('a dry run reports a partition as outdated once its refresh key moves', async () => {
      const built = await buildAndWait('build before key moves');

      const [job] = await orchestrator.fetchQuery(
        jobQuery('dry run, key moved', { preAggregation: PRE_AGGREGATION_KEY_MOVED, dryRun: true })
      );

      expect(job.versionStatus).toEqual('outdated');
      expect(job.targetTableName).not.toEqual(built);
      await delay(200);
      expect(externalMockDriver.tables).toEqual([built]);
    });

    test('a job for an up-to-date partition reports it without a rebuild', async () => {
      const built = await buildAndWait('build before unforced job');

      const [{ targetTableName, queryKey }] = await orchestrator.fetchQuery(
        jobQuery('unforced job, up to date', { force: false })
      );

      expect(targetTableName).toEqual(built);
      expect(await pollUntilSettled('unforced job, up to date', targetTableName, queryKey)).toEqual('done');
      await delay(200);
      expect(externalMockDriver.tables).toEqual([built]);
    });

    test('a job for an outdated partition builds its target version', async () => {
      const built = await buildAndWait('build before key moves for unforced job');

      const [{ targetTableName, queryKey }] = await orchestrator.fetchQuery(
        jobQuery('unforced job, key moved', { preAggregation: PRE_AGGREGATION_KEY_MOVED, force: false })
      );

      expect(targetTableName).not.toEqual(built);
      expect(await pollUntilSettled('unforced job, key moved', targetTableName, queryKey)).toEqual('done');

      const [dryRun] = await orchestrator.fetchQuery(
        jobQuery('dry run after unforced build', { preAggregation: PRE_AGGREGATION_KEY_MOVED, dryRun: true })
      );
      expect(dryRun.versionStatus).toEqual('done');
      expect(dryRun.targetTableName).toEqual(targetTableName);
    });

    test('a job loads an outdated dependency from a table that exists', async () => {
      const [builtDependency, first] = await orchestrator.fetchQuery(
        jobQuery('build with dependency', { preAggregation: DEPENDENT, dependencies: [DEPENDENCY] })
      );
      expect(await pollUntilSettled('build with dependency', first.targetTableName, first.queryKey)).toEqual('done');

      const [dependency] = await orchestrator.fetchQuery(
        jobQuery('dependency key moved', { preAggregation: DEPENDENT, dependencies: [DEPENDENCY_KEY_MOVED] })
      );

      // The target's build reads the dependency's table, so it gets the one already
      // built rather than the name of a build the job does not wait for.
      expect(dependency.targetTableName).toEqual(builtDependency.targetTableName);
      expect(externalMockDriver.tables).toContain(dependency.targetTableName);
    });

    test('a dry run builds no dependency either', async () => {
      const jobs = await orchestrator.fetchQuery(
        jobQuery('dry run with dependency', { preAggregation: DEPENDENT, dependencies: [DEPENDENCY], dryRun: true })
      );

      expect(jobs.map(({ versionStatus }: { versionStatus?: string }) => versionStatus)).toEqual(['missing_partition', 'missing_partition']);
      await delay(200);
      expect(externalMockDriver.tables).toEqual([]);
    });
  });

  // A partially built external table must not be left behind: it is the newest
  // version of the partition and would shadow the previous correct table forever.
  test('failed external import drops the partially built table', async () => {
    externalMockDriver.importBehavior = 'fail';

    const result = await orchestrator.fetchQuery(jobQuery('dropping job query'));
    const [{ targetTableName }] = result;

    await waitFor(() => externalMockDriver.droppedTables.includes(targetTableName));

    expect(externalMockDriver.tables).not.toContain(targetTableName);
  });
});
