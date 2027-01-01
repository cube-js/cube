import { Readable } from 'stream';
import type { QueryColumnsResult, QuerySchemasResult, QueryTablesResult, TableStructure } from '@cubejs-backend/base-driver';
import { pausePromise, testLogger, watermarkParam } from '@cubejs-backend/shared';
import type { OmitKnown } from '@cubejs-backend/shared';
import { QueryOrchestrator } from '../../src/orchestrator/QueryOrchestrator';
import { LocalCacheDriver } from '../../src/orchestrator/LocalCacheDriver';
import { ContinueWaitError } from '../../src/orchestrator/ContinueWaitError';
import { asDriver, partialMock } from './mocks';
import type { QueryBody, QueryWithParams } from '../../src/orchestrator/QueryCache';
import type { PreAggregationDescription, QueryDateRange } from '../../src/orchestrator/PreAggregations';

type TestQueryBody = OmitKnown<QueryBody, 'preAggregations'> & {
  preAggregations?: (Partial<PreAggregationDescription> & { streamOffset?: string, readOnly?: boolean })[];
};

class TestQueryOrchestrator extends QueryOrchestrator {
  public getPreAggregationsQueryCache() {
    return this.preAggregationsQueryCache;
  }

  public fetchQuery(queryBody: TestQueryBody) {
    return super.fetchQuery(queryBody as QueryBody);
  }

  public streamQuery(queryBody: TestQueryBody) {
    return super.streamQuery(queryBody as QueryBody);
  }

  public queryStage(queryBody: TestQueryBody) {
    return super.queryStage(queryBody as QueryBody);
  }

  public loadRefreshKeys(queryBody: TestQueryBody) {
    return super.loadRefreshKeys(queryBody as QueryBody);
  }

  public resultFromCacheIfExists(queryBody: TestQueryBody) {
    return super.resultFromCacheIfExists(queryBody as QueryBody);
  }
}

type MockTable = {
  tableName: string;
  buildRangeEnd?: string;
  sealAt?: string;
};

type MockQuery = string | [string, string[]?];

type CancelableQuery<T> = Promise<T> & { cancel?: () => void };

class MockDriver {
  public tablesObj: MockTable[] = [];

  public tablesReady: string[] = [];

  public executedQueries: MockQuery[] = [];

  public executedValues: { query: MockQuery, values?: unknown[] }[] = [];

  // What `SELECT max(loaded_at)` returns: the last load an ETL recorded
  public loadedAt: string = '2024-01-01T00:00:00.000Z';

  public cancelledQueries: MockQuery[] = [];

  public droppedTables: string[] = [];

  public csvImport: string | undefined;

  public now: number = new Date().getTime();

  public schemaData: Record<string, unknown> | undefined;

  public schema: string | undefined;

  public tablesQueryDelay: number | undefined;

  public tablesDropDelay: number | undefined;

  // Metadata operations are mocked per test with jest.fn().
  public getSchemas?: () => Promise<QuerySchemasResult[]>;

  public getTablesForSpecificSchemas?: (schemas: unknown[]) => Promise<QueryTablesResult[]>;

  public getColumnsForSpecificTables?: (tables: unknown[]) => Promise<QueryColumnsResult[]>;

  public constructor({ csvImport, schemaData }: { csvImport?: string, schemaData?: Record<string, unknown> } = {}) {
    this.csvImport = csvImport;
    this.schemaData = schemaData;
  }

  public get tables() {
    return this.tablesObj.map(t => t.tableName);
  }

  public resetTables() {
    this.tablesObj = [];
  }

  public query(query: MockQuery, values?: unknown[]): CancelableQuery<unknown[]> {
    this.executedQueries.push(query);
    this.executedValues.push({ query, values });

    // Handle metadata operations - check if query is an array with metadata operation
    if (Array.isArray(query) && query.length > 0 && typeof query[0] === 'string') {
      const operation = query[0];
      if (operation === 'METADATA:GET_SCHEMAS') {
        return this.getSchemas();
      } else if (operation === 'METADATA:GET_TABLES_FOR_SCHEMAS') {
        // Parse parameters from the query array
        let params: { schemas?: unknown[], tables?: unknown[] } = {};

        try {
          params = query[1] && query[1].length > 0 ? JSON.parse(query[1][0]) : {};
        } catch (error) {
          console.warn('Failed to parse JSON parameters for METADATA:GET_TABLES_FOR_SCHEMAS:', error);
        }
        return this.getTablesForSpecificSchemas(params.schemas || []);
      } else if (operation === 'METADATA:GET_COLUMNS_FOR_TABLES') {
        // Parse parameters from the query array
        let params: { schemas?: unknown[], tables?: unknown[] } = {};

        try {
          params = query[1] && query[1].length > 0 ? JSON.parse(query[1][0]) : {};
        } catch (error) {
          console.warn('Failed to parse JSON parameters for METADATA:GET_COLUMNS_FOR_TABLES:', error);
        }
        return this.getColumnsForSpecificTables(params.tables || []);
      }
    }

    // Handle regular SQL queries - ensure query is a string
    if (typeof query !== 'string') {
      return Promise.resolve([]);
    }

    let promise: CancelableQuery<unknown[]> = Promise.resolve([query]);
    if (query.match('orders_too_big')) {
      promise = promise.then((res) => new Promise<unknown[]>(resolve => setTimeout(() => resolve(res), 3000)));
    }

    if (query.match('orders_delay')) {
      promise = promise.then((res) => new Promise<unknown[]>(resolve => setTimeout(() => resolve(res), 800)));
    }

    if (query.match(/^SELECT NOW\(\)$/)) {
      promise = promise.then(() => [{ now: new Date().toJSON() }]);
    }

    if (query.match(/^SELECT '(\d+-\d+-\d+)'/)) {
      promise = promise.then(() => [{ date: new Date(`${query.match(/^SELECT '(\d+-\d+-\d+)'/)[1]}T00:00:00.000Z`).toJSON() }]);
    }

    if (query.match(/^SELECT MAX\(timestamp\)/)) {
      promise = promise.then(() => [{ max: new Date('2021-06-01T00:00:00.000Z').toJSON() }]);
    }

    if (query.match(/^SELECT MIN\(timestamp\)/)) {
      promise = promise.then(() => [{ min: new Date('2021-05-01T00:00:00.000Z').toJSON() }]);
    }

    if (query.match(/^SELECT max\(loaded_at\)/)) {
      promise = promise.then(() => [{ max: this.loadedAt }]);
    }

    if (query.match(/^SELECT MAX\(created_at\)/)) {
      promise = promise.then(() => [{ max: null as string | null }]);
    }

    if (query.match(/^SELECT MIN\(created_at\)/)) {
      promise = promise.then(() => [{ min: null as string | null }]);
    }

    if (this.tablesReady.find(t => query.indexOf(t) !== -1)) {
      promise = promise.then(res => res.concat({ tableReady: true }));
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
    return this.tablesObj.filter(t => t.tableName.split('.')[0] === schema)
      .map(t => ({
        table_name: t.tableName.replace(`${schema}.`, ''),
        build_range_end: t.buildRangeEnd
      }));
  }

  public delay(timeout: number) {
    return new Promise<void>(resolve => setTimeout(() => resolve(), timeout));
  }

  public async createSchemaIfNotExists(schema: string): Promise<null> {
    this.schema = schema;
    return null;
  }

  public loadPreAggregationIntoTable(preAggregationTableName: string, loadSql: string, _params?: unknown[], options?: { buildRangeEnd?: string; streamOffset?: string }) {
    this.tablesObj.push({ tableName: preAggregationTableName.substring(0, 100), buildRangeEnd: options?.buildRangeEnd });
    const promise = this.query(loadSql);
    const resPromise: CancelableQuery<number> = promise.then(() => this.tablesReady.push(preAggregationTableName.substring(0, 100)));
    resPromise.cancel = promise.cancel;
    return resPromise;
  }

  public async dropTable(tableName: string) {
    if (this.droppedTables.indexOf(tableName) !== -1) {
      throw new Error(`Can't drop table twice: ${tableName}`);
    }
    this.droppedTables.push(tableName);
    testLogger('Driver drops table', { tableName });
    if (!this.tablesObj.find(t => t.tableName === tableName)) {
      throw new Error(`Can't drop missing table: ${tableName}`);
    }
    await this.query(`DROP TABLE ${tableName}`);
    if (this.tablesDropDelay) {
      await this.delay(this.tablesDropDelay);
    }
    if (!this.tablesObj.find(t => t.tableName === tableName)) {
      throw new Error(`Can't drop missing table: ${tableName}`);
    }
    this.tablesObj = this.tablesObj.filter(t => t.tableName !== tableName);
  }

  public async downloadTable(table: string, { csvImport }: { csvImport?: boolean } = {}) {
    if (this.csvImport && csvImport) {
      return { csvFile: `${table}.csv` };
    }
    return { rows: await this.query(`SELECT * FROM ${table}`) };
  }

  public async tableColumnTypes() {
    return [{ name: 'foo', type: 'int' }];
  }

  public nowTimestamp() {
    return this.now;
  }

  public capabilities(): Record<string, boolean> {
    return {};
  }

  public async stream(sql: string) {
    return {
      rowStream: Readable.from((await this.query(sql)).map(r => (typeof r === 'string' ? { query: r } : r)))
    };
  }
}

type MockIndex = { sql: [string, unknown[]], indexName: string };

class ExternalMockDriver extends MockDriver {
  public indexes: MockIndex[] = [];

  public csvFiles: string[] = [];

  public async uploadTable(table: string) {
    this.tablesObj.push({ tableName: table.substring(0, 100) });
    throw new Error('uploadTable has been called instead of uploadTableWithIndexes');
  }

  public async uploadTableWithIndexes(
    table: string,
    _columns: unknown,
    tableData: { csvFile?: string },
    indexesSql: MockIndex[],
    _uniqueKeyColumns: unknown,
    queryTracingObj?: { buildRangeEnd?: string },
    externalOptions?: { sealAt?: string },
  ) {
    this.tablesObj.push({
      tableName: table.substring(0, 100),
      buildRangeEnd: queryTracingObj?.buildRangeEnd,
      sealAt: externalOptions?.sealAt
    });
    if (tableData.csvFile) {
      this.csvFiles.push(tableData.csvFile);
    }

    for (let i = 0; i < indexesSql.length; i++) {
      const [query, params] = indexesSql[i].sql;
      await this.query(query, params);
    }
    this.indexes = this.indexes.concat(indexesSql);
  }

  public capabilities() {
    return { csvImport: true };
  }
}

class MockDriverUnloadWithoutTempTableSupport extends MockDriver {
  public capabilities() {
    return { unloadWithoutTempTable: true };
  }

  public queryColumnTypes(): TableStructure {
    return [];
  }
}

class NoStreamMockDriver {
  public capabilities() {
    return {};
  }

  public async query(query: string) {
    return [{ query }];
  }

  public async tablesSchema() {
    return {};
  }

  public async getTablesQuery(): Promise<unknown[]> {
    return [];
  }

  public async release(): Promise<null> {
    return null;
  }

  public nowTimestamp() {
    return new Date().getTime();
  }
}

type StreamOffsetOptions = { streamOffset?: string };

class StreamingSourceMockDriver extends MockDriver {
  public loadPreAggregationIntoTableStreamOffset: string | undefined;

  public downloadTableStreamOffset: string | undefined;

  public capabilities() {
    return { streamingSource: true };
  }

  public loadPreAggregationIntoTable(preAggregationTableName: string, loadSql: string, params: unknown[], options: StreamOffsetOptions) {
    this.loadPreAggregationIntoTableStreamOffset = options.streamOffset;
    return super.loadPreAggregationIntoTable(preAggregationTableName, loadSql, params, options);
  }

  public async downloadTable(table: string, { csvImport, streamOffset }: { csvImport?: boolean } & StreamOffsetOptions = {}) {
    this.downloadTableStreamOffset = streamOffset;
    return super.downloadTable(table, { csvImport });
  }

  public async downloadQueryResults(query: string, _params: unknown[], options: StreamOffsetOptions) {
    this.downloadTableStreamOffset = options.streamOffset;
    return super.downloadTable(query);
  }
}

describe('QueryOrchestrator', () => {
  jest.setTimeout(15000);
  let mockDriver: MockDriver;
  let fooMockDriver: MockDriver;
  let barMockDriver: MockDriver;
  let mockDriverUnloadWithoutTempTableSupport: MockDriverUnloadWithoutTempTableSupport;
  let streamingSourceMockDriver: StreamingSourceMockDriver;
  let externalMockDriver: ExternalMockDriver;
  let queryOrchestrator: TestQueryOrchestrator;
  let queryOrchestratorExternalRefresh: TestQueryOrchestrator;
  let queryOrchestratorDropWithoutTouch: TestQueryOrchestrator;
  let queryOrchestratorRollupOnly: TestQueryOrchestrator;
  let testCount = 1;
  // Clients poll on `Continue wait`
  const fetchLongPolling = (orchestrator: TestQueryOrchestrator, q: TestQueryBody): ReturnType<TestQueryOrchestrator['fetchQuery']> => orchestrator.fetchQuery(q).catch(e => {
    if (e.toString().match(/Continue wait/)) {
      return fetchLongPolling(orchestrator, q);
    }
    throw e;
  });
  const schemaData = {
    public: {
      orders: [
        {
          name: 'id',
          type: 'integer',
          attributes: [] as string[],
        },
      ],
    },
  };

  beforeEach(() => {
    const mockDriverLocal = new MockDriver();
    const fooMockDriverLocal = new MockDriver({ schemaData });
    const barMockDriverLocal = new MockDriver();
    const csvMockDriverLocal = new MockDriver({ csvImport: 'true' });
    const mockDriverUnloadWithoutTempTableSupportLocal = new MockDriverUnloadWithoutTempTableSupport();
    const streamingSourceMockDriverLocal = new StreamingSourceMockDriver();
    const externalMockDriverLocal = new ExternalMockDriver();

    const redisPrefix = `ORCHESTRATOR_TEST_${testCount++}`;
    const mockDriverFor = (dataSource: string): MockDriver => {
      if (dataSource === 'foo') {
        return fooMockDriverLocal;
      } else if (dataSource === 'bar') {
        return barMockDriverLocal;
      } else if (dataSource === 'mockDriverUnloadWithoutTempTableSupport') {
        return mockDriverUnloadWithoutTempTableSupportLocal;
      } else if (dataSource === 'streaming') {
        return streamingSourceMockDriverLocal;
      } else if (dataSource === 'csv') {
        return csvMockDriverLocal;
      } else {
        return mockDriverLocal;
      }
    };
    const driverFactory = (dataSource: string) => asDriver(mockDriverFor(dataSource));
    const options = (processUid: string) => ({
      externalDriverFactory: () => asDriver(externalMockDriverLocal),
      queryCacheOptions: {
        queueOptions: () => ({
          concurrency: 2,
          processUid,
        }),
      },
      preAggregationsOptions: {
        maxPartitions: 100,
        queueOptions: () => ({
          executionTimeout: 2,
          concurrency: 2,
          processUid,
        }),
        usedTablePersistTime: 1
      },
    });

    queryOrchestrator =
      new TestQueryOrchestrator(redisPrefix, driverFactory, testLogger, options('p1'));
    queryOrchestratorExternalRefresh =
      new TestQueryOrchestrator(redisPrefix, driverFactory, testLogger, {
        ...options('p1'),
        preAggregationsOptions: {
          ...options('p1').preAggregationsOptions,
          externalRefresh: true,
        },
      });
    queryOrchestratorDropWithoutTouch =
      new TestQueryOrchestrator(redisPrefix, driverFactory, testLogger, {
        ...options('p1'),
        preAggregationsOptions: {
          ...options('p1').preAggregationsOptions,
          dropPreAggregationsWithoutTouch: true,
          touchTablePersistTime: 1,
        },
      });
    queryOrchestratorRollupOnly =
      new TestQueryOrchestrator(redisPrefix, driverFactory, testLogger, {
        ...options('p1'),
        rollupOnlyMode: true,
      });
    mockDriver = mockDriverLocal;
    fooMockDriver = fooMockDriverLocal;
    barMockDriver = barMockDriverLocal;
    externalMockDriver = externalMockDriverLocal;
    mockDriverUnloadWithoutTempTableSupport = mockDriverUnloadWithoutTempTableSupportLocal;
    streamingSourceMockDriver = streamingSourceMockDriverLocal;
  });

  afterEach(async () => {
    await queryOrchestrator.cleanup();
    await queryOrchestratorExternalRefresh.cleanup();
    await queryOrchestratorDropWithoutTouch.cleanup();
    await queryOrchestratorRollupOnly.cleanup();
  });

  test('basic', async () => {
    mockDriver.now = 12345000;
    const query: TestQueryBody = {
      query: 'SELECT "orders__created_at_week" "orders__created_at_week", sum("orders__count") "orders__count" FROM (SELECT * FROM stb_pre_aggregations.orders_number_and_count20191101) as partition_union  WHERE ("orders__created_at_week" >= ($1::timestamptz::timestamptz AT TIME ZONE \'UTC\') AND "orders__created_at_week" <= ($2::timestamptz::timestamptz AT TIME ZONE \'UTC\')) GROUP BY 1 ORDER BY 1 ASC LIMIT 10000',
      values: ['2019-11-01T00:00:00Z', '2019-11-30T23:59:59Z'],
      cacheKeyQueries: {
        renewalThreshold: 21600,
        queries: [['SELECT date_trunc(\'hour\', (NOW()::timestamptz AT TIME ZONE \'UTC\')) as current_hour', []]]
      },
      preAggregations: [{
        preAggregationsSchema: 'stb_pre_aggregations',
        tableName: 'stb_pre_aggregations.orders_number_and_count20191101',
        loadSql: ['CREATE TABLE stb_pre_aggregations.orders_number_and_count20191101 AS SELECT\n      date_trunc(\'week\', ("orders".created_at::timestamptz AT TIME ZONE \'UTC\')) "orders__created_at_week", count("orders".id) "orders__count", sum("orders".number) "orders__number"\n    FROM\n      public.orders AS "orders"\n  WHERE ("orders".created_at >= $1::timestamptz AND "orders".created_at <= $2::timestamptz) GROUP BY 1', ['2019-11-01T00:00:00Z', '2019-11-30T23:59:59Z']],
        invalidateKeyQueries: [['SELECT date_trunc(\'hour\', (NOW()::timestamptz AT TIME ZONE \'UTC\')) as current_hour', []]]
      }],
      cacheMode: 'must-revalidate',
      requestId: 'basic'
    };
    const promise = queryOrchestrator.fetchQuery(query);
    console.log(await queryOrchestrator.queryStage(query));
    const result = await promise;
    console.log(result.data[0]);
    expect(result.data[0]).toMatch(/orders_number_and_count20191101_kjypcoio_5yftl5il/);
    expect(result.lastRefreshTime.getTime()).toEqual(12345000);
  });

  test('indexes', async () => {
    const query: TestQueryBody = {
      query: 'SELECT "orders__created_at_week" "orders__created_at_week", sum("orders__count") "orders__count" FROM (SELECT * FROM stb_pre_aggregations.orders_number_and_count20191101) as partition_union  WHERE ("orders__created_at_week" >= ($1::timestamptz::timestamptz AT TIME ZONE \'UTC\') AND "orders__created_at_week" <= ($2::timestamptz::timestamptz AT TIME ZONE \'UTC\')) GROUP BY 1 ORDER BY 1 ASC LIMIT 10000',
      values: ['2019-11-01T00:00:00Z', '2019-11-30T23:59:59Z'],
      cacheKeyQueries: {
        renewalThreshold: 21600,
        queries: [['SELECT date_trunc(\'hour\', (NOW()::timestamptz AT TIME ZONE \'UTC\')) as current_hour', []]]
      },
      preAggregations: [{
        preAggregationsSchema: 'stb_pre_aggregations',
        tableName: 'stb_pre_aggregations.orders_number_and_count20191101',
        loadSql: ['CREATE TABLE stb_pre_aggregations.orders_number_and_count20191101 AS SELECT\n      date_trunc(\'week\', ("orders".created_at::timestamptz AT TIME ZONE \'UTC\')) "orders__created_at_week", count("orders".id) "orders__count", sum("orders".number) "orders__number"\n    FROM\n      public.orders AS "orders"\n  WHERE ("orders".created_at >= $1::timestamptz AND "orders".created_at <= $2::timestamptz) GROUP BY 1', ['2019-11-01T00:00:00Z', '2019-11-30T23:59:59Z']],
        invalidateKeyQueries: [['SELECT date_trunc(\'hour\', (NOW()::timestamptz AT TIME ZONE \'UTC\')) as current_hour', []]],
        indexesSql: [{
          sql: ['CREATE INDEX orders_number_and_count_week20191101 ON stb_pre_aggregations.orders_number_and_count20191101 ("orders__created_at_week")', []],
          indexName: 'orders_number_and_count_week20191101'
        }],
      }],
      cacheMode: 'must-revalidate',
      requestId: 'indexes'
    };
    const result = await queryOrchestrator.fetchQuery(query);
    console.log(result.data[0]);
    expect(result.data[0]).toMatch(/orders_number_and_count20191101_l3kvjcmu_khbemovd/);
    expect(mockDriver.executedQueries.join(',')).toMatch(/CREATE INDEX orders_number_and_count_week20191101_l3kvjcmu_khbemovd/);
  });

  test('index is part of query key', async () => {
    queryOrchestrator.fetchQuery({
      query: 'SELECT "orders__created_at_week" "orders__created_at_week", sum("orders__count") "orders__count" FROM (SELECT * FROM stb_pre_aggregations.orders_number_and_count20191102) as partition_union  WHERE ("orders__created_at_week" >= ($1::timestamptz::timestamptz AT TIME ZONE \'UTC\') AND "orders__created_at_week" <= ($2::timestamptz::timestamptz AT TIME ZONE \'UTC\')) GROUP BY 1 ORDER BY 1 ASC LIMIT 10000',
      values: ['2019-11-01T00:00:00Z', '2019-11-30T23:59:59Z'],
      cacheKeyQueries: {
        renewalThreshold: 21600,
        queries: [['SELECT date_trunc(\'hour\', (NOW()::timestamptz AT TIME ZONE \'UTC\')) as current_hour', []]]
      },
      preAggregations: [{
        preAggregationsSchema: 'stb_pre_aggregations',
        tableName: 'stb_pre_aggregations.orders_number_and_count20191102',
        loadSql: ['CREATE TABLE stb_pre_aggregations.orders_number_and_count20191102 AS SELECT\n      date_trunc(\'week\', ("orders".created_at::timestamptz AT TIME ZONE \'UTC\')) "orders__created_at_week", count("orders".id) "orders__count", sum("orders".number) "orders__number"\n    FROM\n      public.orders_delay AS "orders"\n  WHERE ("orders".created_at >= $1::timestamptz AND "orders".created_at <= $2::timestamptz) GROUP BY 1', ['2019-11-01T00:00:00Z', '2019-11-30T23:59:59Z']],
        invalidateKeyQueries: [['SELECT date_trunc(\'hour\', (NOW()::timestamptz AT TIME ZONE \'UTC\')) as current_hour', []]],
        indexesSql: [{
          sql: ['CREATE INDEX orders_number_and_count_week20191102 ON stb_pre_aggregations.orders_number_and_count20191102 ("orders__created_at_week")', []],
          indexName: 'orders_number_and_count_week20191102'
        }],
      }],
      cacheMode: 'must-revalidate',
      requestId: 'index is part of query key'
    });
    await new Promise<void>(resolve => setTimeout(() => resolve(), 400));
    const result = await queryOrchestrator.fetchQuery({
      query: 'SELECT "orders__created_at_week" "orders__created_at_week", sum("orders__count") "orders__count" FROM (SELECT * FROM stb_pre_aggregations.orders_number_and_count20191102) as partition_union  WHERE ("orders__created_at_week" >= ($1::timestamptz::timestamptz AT TIME ZONE \'UTC\') AND "orders__created_at_week" <= ($2::timestamptz::timestamptz AT TIME ZONE \'UTC\')) GROUP BY 1 ORDER BY 1 ASC LIMIT 10000',
      values: ['2019-11-01T00:00:00Z', '2019-11-30T23:59:59Z'],
      cacheKeyQueries: {
        renewalThreshold: 21600,
        queries: [['SELECT date_trunc(\'hour\', (NOW()::timestamptz AT TIME ZONE \'UTC\')) as current_hour', []]]
      },
      preAggregations: [{
        preAggregationsSchema: 'stb_pre_aggregations',
        tableName: 'stb_pre_aggregations.orders_number_and_count20191102',
        loadSql: ['CREATE TABLE stb_pre_aggregations.orders_number_and_count20191102 AS SELECT\n      date_trunc(\'week\', ("orders".created_at::timestamptz AT TIME ZONE \'UTC\')) "orders__created_at_week", count("orders".id) "orders__count", sum("orders".number) "orders__number"\n    FROM\n      public.orders_delay AS "orders"\n  WHERE ("orders".created_at >= $1::timestamptz AND "orders".created_at <= $2::timestamptz) GROUP BY 1', ['2019-11-01T00:00:00Z', '2019-11-30T23:59:59Z']],
        invalidateKeyQueries: [['SELECT date_trunc(\'hour\', (NOW()::timestamptz AT TIME ZONE \'UTC\')) as current_hour', []]],
        indexesSql: [],
      }],
      cacheMode: 'must-revalidate',
      requestId: 'index is part of query key'
    });
    console.log(result.data[0]);
    expect(result.data[0]).toMatch(/orders_number_and_count20191102_c2mipl2c_n0ns2o1y/);
  });

  test('external indexes', async () => {
    const query: TestQueryBody = {
      query: 'SELECT "orders__created_at_week" "orders__created_at_week", sum("orders__count") "orders__count" FROM (SELECT * FROM stb_pre_aggregations.orders_number_and_count20191101) as partition_union  WHERE ("orders__created_at_week" >= ($1::timestamptz::timestamptz AT TIME ZONE \'UTC\') AND "orders__created_at_week" <= ($2::timestamptz::timestamptz AT TIME ZONE \'UTC\')) GROUP BY 1 ORDER BY 1 ASC LIMIT 10000',
      values: ['2019-11-01T00:00:00Z', '2019-11-30T23:59:59Z'],
      cacheKeyQueries: {
        renewalThreshold: 21600,
        queries: [['SELECT date_trunc(\'hour\', (NOW()::timestamptz AT TIME ZONE \'UTC\')) as current_hour', []]]
      },
      preAggregations: [{
        preAggregationsSchema: 'stb_pre_aggregations',
        tableName: 'stb_pre_aggregations.orders_number_and_count20191101',
        loadSql: ['CREATE TABLE stb_pre_aggregations.orders_number_and_count20191101 AS SELECT\n      date_trunc(\'week\', ("orders".created_at::timestamptz AT TIME ZONE \'UTC\')) "orders__created_at_week", count("orders".id) "orders__count", sum("orders".number) "orders__number"\n    FROM\n      public.orders AS "orders"\n  WHERE ("orders".created_at >= $1::timestamptz AND "orders".created_at <= $2::timestamptz) GROUP BY 1', ['2019-11-01T00:00:00Z', '2019-11-30T23:59:59Z']],
        invalidateKeyQueries: [['SELECT date_trunc(\'hour\', (NOW()::timestamptz AT TIME ZONE \'UTC\')) as current_hour', []]],
        indexesSql: [{
          sql: ['CREATE INDEX orders_number_and_count_week20191101 ON stb_pre_aggregations.orders_number_and_count20191101 ("orders__created_at_week")', []],
          indexName: 'orders_number_and_count_week20191101'
        }],
        external: true
      }],
      cacheMode: 'must-revalidate',
      requestId: 'external indexes'
    };
    const result = await queryOrchestrator.fetchQuery(query);
    console.log(result.data[0]);
    expect(result.data[0]).toMatch(/orders_number_and_count20191101_l3kvjcmu_khbemovd/);
    expect(externalMockDriver.executedQueries.join(',')).toMatch(/CREATE INDEX orders_number_and_count_week20191101_l3kvjcmu_khbemovd/);
  });

  test('external join', async () => {
    const query: TestQueryBody = {
      query: 'SELECT * FROM stb_pre_aggregations.orders, stb_pre_aggregations.customers',
      values: [],
      cacheKeyQueries: {
        renewalThreshold: 21600,
        queries: [['SELECT date_trunc(\'hour\', (NOW()::timestamptz AT TIME ZONE \'UTC\')) as current_hour', []]]
      },
      preAggregations: [{
        preAggregationsSchema: 'stb_pre_aggregations',
        tableName: 'stb_pre_aggregations.orders',
        loadSql: ['CREATE TABLE stb_pre_aggregations.orders', []],
        invalidateKeyQueries: [['SELECT date_trunc(\'hour\', (NOW()::timestamptz AT TIME ZONE \'UTC\')) as current_hour', []]],
        external: true,
        dataSource: 'foo'
      }, {
        preAggregationsSchema: 'stb_pre_aggregations',
        tableName: 'stb_pre_aggregations.customers',
        loadSql: ['CREATE TABLE stb_pre_aggregations.customers', []],
        invalidateKeyQueries: [['SELECT date_trunc(\'hour\', (NOW()::timestamptz AT TIME ZONE \'UTC\')) as current_hour', []]],
        external: true,
        dataSource: 'bar'
      }],
      cacheMode: 'must-revalidate',
      requestId: 'external join',
      dataSource: 'foo',
      external: true
    };
    const result = await queryOrchestrator.fetchQuery(query);
    console.log(result.data[0]);
    expect(fooMockDriver.executedQueries.join(',')).toMatch(/CREATE TABLE stb_pre_aggregations.orders/);
    expect(barMockDriver.executedQueries.join(',')).toMatch(/CREATE TABLE stb_pre_aggregations.customers/);
    expect(externalMockDriver.tables).toContainEqual(expect.stringMatching(/stb_pre_aggregations.customers/));
    expect(externalMockDriver.tables).toContainEqual(expect.stringMatching(/stb_pre_aggregations.orders/));
    expect(externalMockDriver.executedQueries.join(',')).toMatch(/SELECT \* FROM stb_pre_aggregations\.orders.*, stb_pre_aggregations\.customers.*/);
  });

  test('csv import', async () => {
    const query: TestQueryBody = {
      query: 'SELECT "orders__created_at_week" "orders__created_at_week", sum("orders__count") "orders__count" FROM (SELECT * FROM stb_pre_aggregations.orders_number_and_count20191101) as partition_union  WHERE ("orders__created_at_week" >= ($1::timestamptz::timestamptz AT TIME ZONE \'UTC\') AND "orders__created_at_week" <= ($2::timestamptz::timestamptz AT TIME ZONE \'UTC\')) GROUP BY 1 ORDER BY 1 ASC LIMIT 10000',
      values: ['2019-11-01T00:00:00Z', '2019-11-30T23:59:59Z'],
      cacheKeyQueries: {
        renewalThreshold: 21600,
        queries: [['SELECT date_trunc(\'hour\', (NOW()::timestamptz AT TIME ZONE \'UTC\')) as current_hour', []]]
      },
      preAggregations: [{
        preAggregationsSchema: 'stb_pre_aggregations',
        tableName: 'stb_pre_aggregations.orders_number_and_count20191101',
        loadSql: ['CREATE TABLE stb_pre_aggregations.orders_number_and_count20191101 AS SELECT\n      date_trunc(\'week\', ("orders".created_at::timestamptz AT TIME ZONE \'UTC\')) "orders__created_at_week", count("orders".id) "orders__count", sum("orders".number) "orders__number"\n    FROM\n      public.orders AS "orders"\n  WHERE ("orders".created_at >= $1::timestamptz AND "orders".created_at <= $2::timestamptz) GROUP BY 1', ['2019-11-01T00:00:00Z', '2019-11-30T23:59:59Z']],
        invalidateKeyQueries: [['SELECT date_trunc(\'hour\', (NOW()::timestamptz AT TIME ZONE \'UTC\')) as current_hour', []]],
        indexesSql: [{
          sql: ['CREATE INDEX orders_number_and_count_week20191101 ON stb_pre_aggregations.orders_number_and_count20191101 ("orders__created_at_week")', []],
          indexName: 'orders_number_and_count_week20191101'
        }],
        external: true,
        dataSource: 'csv',
      }],
      cacheMode: 'must-revalidate',
      requestId: 'csv import'
    };
    const result = await queryOrchestrator.fetchQuery(query);
    console.log(result.data[0]);
    expect(externalMockDriver.csvFiles).toContainEqual(expect.stringMatching(/orders_number_and_count20191101.*\.csv$/));
  });

  test('non default data source pre-aggregation', async () => {
    const query: TestQueryBody = {
      query: 'SELECT * FROM stb_pre_aggregations.orders, stb_pre_aggregations.customers',
      values: [],
      cacheKeyQueries: {
        renewalThreshold: 21600,
        queries: [['SELECT date_trunc(\'hour\', (NOW()::timestamptz AT TIME ZONE \'UTC\')) as current_hour', []]]
      },
      preAggregations: [{
        preAggregationsSchema: 'stb_pre_aggregations',
        tableName: 'stb_pre_aggregations.orders',
        loadSql: ['CREATE TABLE stb_pre_aggregations.orders', []],
        invalidateKeyQueries: [['SELECT date_trunc(\'hour\', (NOW()::timestamptz AT TIME ZONE \'UTC\')) as current_hour', []]],
        dataSource: 'foo'
      }],
      cacheMode: 'must-revalidate',
      requestId: 'non default data source pre-aggregation',
      dataSource: 'foo',
    };
    const result = await queryOrchestrator.fetchQuery(query);
    console.log(result.data[0]);
    expect(fooMockDriver.executedQueries.join(',')).toMatch(/CREATE TABLE stb_pre_aggregations.orders/);
    expect(mockDriver.executedQueries.length).toEqual(0);
  });

  test('a query no pre-aggregation serves renders WATERMARKS with its refresh group\'s recorded watermark', async () => {
    // `every: 1 second`
    const watermarkQuery: QueryWithParams = ['SELECT max(loaded_at) FROM loads', [], { renewalThreshold: 1 }];
    const sourceQuery = 'SELECT * FROM orders FOR TIMESTAMP AS OF $1';
    const sourceQueryBody = (requestId: string, version: string): TestQueryBody => ({
      query: sourceQuery,
      values: [watermarkParam('orders.etl')],
      watermarks: { 'orders.etl': { query: watermarkQuery, version } },
      watermarkScope: { preAggregationsSchema: 'stb_pre_aggregations' },
      cacheMode: 'must-revalidate',
      // Past the result cache, which is keyed by the watermark the query reads
      forceNoCache: true,
      requestId,
    });
    // The value the source query ran with
    const sourceValues = async (requestId: string, version = 'v1') => {
      mockDriver.executedValues = [];
      await queryOrchestrator.fetchQuery(sourceQueryBody(requestId, version));
      return mockDriver.executedValues.filter(q => q.query === sourceQuery).map(q => q.values);
    };

    // Before the group has finished a refresh: the current watermark
    expect(await sourceValues('before')).toEqual([['2024-01-01T00:00:00.000Z']]);

    // The group finishes a refresh for it
    const preAggregation = partialMock<PreAggregationDescription>({
      preAggregationsSchema: 'stb_pre_aggregations',
      tableName: 'stb_pre_aggregations.orders_totals',
      loadSql: ['CREATE TABLE stb_pre_aggregations.orders_totals AS SELECT count(*) FROM orders', []],
      invalidateKeyQueries: [['SELECT 1', []]],
      refreshGroups: [{ id: 'orders.etl', invalidateKeyQueries: [watermarkQuery], version: 'v1' }],
    });
    await queryOrchestrator.getPreAggregations().loadAllPreAggregationsIfNeeded(partialMock<QueryBody>({
      query: 'SELECT 1', values: [], preAggregations: [preAggregation], requestId: 'build', scheduledRefresh: true,
    }));
    const snapshot = await queryOrchestrator.getPreAggregations().updateRefreshGroupSnapshot(
      preAggregation.refreshGroups![0],
      [{ preAggregation, partitions: [preAggregation] }],
      'record',
    );
    expect(snapshot?.refreshKeyValues).toEqual([[{ max: '2024-01-01T00:00:00.000Z' }]]);

    // A newer load is recorded, and the watermark's `every` passes
    mockDriver.loadedAt = '2024-02-01T00:00:00.000Z';
    await pausePromise(1100);

    // The group reads the newer load only once it's refreshed for it
    expect(await sourceValues('recorded')).toEqual([['2024-01-01T00:00:00.000Z']]);
    // A changed group has a new version, which has finished no refresh yet: the query reads the
    // current watermark
    expect(await sourceValues('new version', 'v2')).toEqual([['2024-02-01T00:00:00.000Z']]);
  });

  test('a query reads one version of a refresh group\'s snapshot for pre-aggregations in different schemas', async () => {
    const group = { id: 'orders.etl', invalidateKeyQueries: [['SELECT max(loaded_at) FROM loads', []] as QueryWithParams], version: 'v1' };
    // `cubeStorePreAggregationsSchema` moves a pre-aggregation to its own schema, keeping the source one
    const preAggregation = (schema: string, name: string) => partialMock<PreAggregationDescription>({
      preAggregationsSchema: schema,
      sourcePreAggregationsSchema: 'stb_pre_aggregations',
      tableName: `${schema}.${name}`,
      loadSql: [`CREATE TABLE ${schema}.${name} AS SELECT count(*) FROM orders`, []],
      invalidateKeyQueries: [['SELECT 1', []]],
      refreshGroups: [group],
    });
    const preAggregations = queryOrchestrator.getPreAggregations();
    const getRefreshGroupSnapshot = jest.spyOn(preAggregations, 'getRefreshGroupSnapshot');

    try {
      await preAggregations.loadAllPreAggregationsIfNeeded(partialMock<QueryBody>({
        query: 'SELECT 1',
        values: [],
        preAggregations: [preAggregation('stb_pre_aggregations', 'orders_totals'), preAggregation('cube_store_schema', 'orders_counts')],
        requestId: 'two schemas',
      }));
      // A second read could see the snapshot switch in between
      expect(getRefreshGroupSnapshot).toHaveBeenCalledTimes(1);
    } finally {
      getRefreshGroupSnapshot.mockRestore();
    }
  });

  test('a query that reads WATERMARKS finds its cached result when it is too slow to renew', async () => {
    const queryBody: TestQueryBody = {
      query: 'SELECT * FROM orders FOR TIMESTAMP AS OF $1',
      values: [watermarkParam('orders.etl')],
      watermarks: { 'orders.etl': { query: ['SELECT max(loaded_at) FROM loads', [], { renewalThreshold: 1 }], version: 'v1' } },
      cacheMode: 'stale-if-slow',
      requestId: 'slow',
    };
    await queryOrchestrator.fetchQuery({ ...queryBody });
    // A later run times out before it has replaced its params, e.g. while a pre-aggregation builds:
    // its fallback reads the result the previous run cached
    expect(queryBody.values).toEqual([watermarkParam('orders.etl')]);
    expect(await queryOrchestrator.resultFromCacheIfExists(queryBody)).not.toBeNull();

    const set = jest.spyOn(queryOrchestrator.getQueryCache().getCacheDriver(), 'set');

    try {
      await queryOrchestrator.fetchQuery(queryBody);
      // A run with the values the last one remembered writes nothing
      expect(set.mock.calls.filter(([key]) => key.includes('SQL_QUERY_WATERMARK_VALUES'))).toEqual([]);
    } finally {
      set.mockRestore();
    }

    // The watermark moves, and a run times out while it queries the source with the new value
    mockDriver.loadedAt = '2024-02-01T00:00:00.000Z';
    await pausePromise(1100);
    const cachedQueryResult = jest.spyOn(queryOrchestrator.getQueryCache(), 'cachedQueryResult')
      .mockRejectedValue(new ContinueWaitError());

    try {
      await expect(queryOrchestrator.fetchQuery(queryBody)).rejects.toThrow(ContinueWaitError);
    } finally {
      cachedQueryResult.mockRestore();
    }
    // Its fallback still reads the result of the last run that finished
    expect(queryBody.values).toEqual([watermarkParam('orders.etl')]);
    expect(await queryOrchestrator.resultFromCacheIfExists(queryBody)).not.toBeNull();
  });

  test('a query that reads WATERMARKS falls back only to values remembered for its own scope', async () => {
    const queryBody = (preAggregationsSchema: string): TestQueryBody => ({
      query: 'SELECT * FROM orders FOR TIMESTAMP AS OF $1',
      values: [watermarkParam('orders.etl')],
      watermarks: { 'orders.etl': { query: ['SELECT max(loaded_at) FROM loads', [], { renewalThreshold: 1 }], version: 'v1' } },
      watermarkScope: { preAggregationsSchema },
      cacheMode: 'stale-if-slow',
      requestId: preAggregationsSchema,
    });
    await queryOrchestrator.fetchQuery(queryBody('tenant_b_pre_aggregations'));

    // Another tenant's record can hold another watermark
    expect(await queryOrchestrator.resultFromCacheIfExists(queryBody('tenant_a_pre_aggregations'))).toBeNull();
    expect(await queryOrchestrator.resultFromCacheIfExists(queryBody('tenant_b_pre_aggregations'))).not.toBeNull();
  });

  test('a query whose SQL reads no WATERMARKS runs no watermark query', async () => {
    mockDriver.executedQueries = [];
    await queryOrchestrator.fetchQuery({
      query: 'SELECT * FROM customers',
      values: [],
      // As the SQL API sends for one scan of a statement whose other scan reads the group
      watermarks: { 'orders.etl': { query: ['SELECT max(loaded_at) FROM loads', [], { renewalThreshold: 1 }], version: 'v1' } },
      watermarkScope: { preAggregationsSchema: 'stb_pre_aggregations' },
      cacheMode: 'must-revalidate',
      requestId: 'no watermark params',
    });
    expect(mockDriver.executedQueries).not.toContainEqual(expect.stringMatching(/max\(loaded_at\)/));
  });

  test('a query that reads WATERMARKS has no fallback before any run of it has finished', async () => {
    const queryBody: TestQueryBody = {
      query: 'SELECT * FROM orders FOR TIMESTAMP AS OF $1',
      values: [watermarkParam('orders.etl')],
      watermarks: { 'orders.etl': { query: ['SELECT max(loaded_at) FROM loads', [], { renewalThreshold: 1 }], version: 'v1' } },
      cacheMode: 'stale-if-slow',
      requestId: 'first run',
    };
    expect(await queryOrchestrator.resultFromCacheIfExists(queryBody)).toBeNull();
  });

  test('a build that fails to record its refresh group key values fails, drops its touch key and records its failure', async () => {
    const preAggregations = queryOrchestrator.getPreAggregations();
    const preAggregation = partialMock<PreAggregationDescription>({
      preAggregationsSchema: 'stb_pre_aggregations',
      tableName: 'stb_pre_aggregations.orders_group_key_failure',
      loadSql: ['CREATE TABLE stb_pre_aggregations.orders_group_key_failure AS SELECT count(*) FROM orders', []],
      invalidateKeyQueries: [['SELECT 1', []]],
      refreshGroups: [{ id: 'orders.etl', invalidateKeyQueries: [['SELECT 2', []]], version: 'v1' }],
    });
    const setKeyValues = jest.spyOn(preAggregations, 'setRefreshGroupTableKeyValues').mockRejectedValue(new Error('cache write failed'));

    try {
      await expect(preAggregations.loadAllPreAggregationsIfNeeded(partialMock<QueryBody>({
        query: 'SELECT 1', values: [], preAggregations: [preAggregation], requestId: 'group key failure', scheduledRefresh: true,
      }))).rejects.toThrow('cache write failed');

      const [table] = setKeyValues.mock.calls[0];
      expect(await preAggregations.getPreAggregationBuildStatus(table)).toMatchObject({ status: 'failure', error: 'cache write failed' });
      expect(await preAggregations.tablesTouched()).not.toContain(table);
    } finally {
      setKeyValues.mockRestore();
    }
  });

  test('non default data source query', async () => {
    const query: TestQueryBody = {
      query: 'SELECT * FROM orders',
      values: [],
      cacheKeyQueries: {
        renewalThreshold: 21600,
        queries: [['SELECT date_trunc(\'hour\', (NOW()::timestamptz AT TIME ZONE \'UTC\')) as current_hour', []]]
      },
      cacheMode: 'must-revalidate',
      requestId: 'non default data source query',
      dataSource: 'foo',
    };
    const result = await queryOrchestrator.fetchQuery(query);
    console.log(result.data[0]);
    expect(fooMockDriver.executedQueries.join(',')).toMatch(/orders/);
    expect(mockDriver.executedQueries.length).toEqual(0);
  });

  test('silent truncate', async () => {
    const query: TestQueryBody = {
      query: 'SELECT "orders__created_at_week" "orders__created_at_week", sum("orders__count") "orders__count" FROM (SELECT * FROM stb_pre_aggregations.orders_number_and_count_and_very_very_very_very_very_very_long20191101) as partition_union  WHERE ("orders__created_at_week" >= ($1::timestamptz::timestamptz AT TIME ZONE \'UTC\') AND "orders__created_at_week" <= ($2::timestamptz::timestamptz AT TIME ZONE \'UTC\')) GROUP BY 1 ORDER BY 1 ASC LIMIT 10000',
      values: ['2019-11-01T00:00:00Z', '2019-11-30T23:59:59Z'],
      cacheKeyQueries: {
        renewalThreshold: 21600,
        queries: [['SELECT date_trunc(\'hour\', (NOW()::timestamptz AT TIME ZONE \'UTC\')) as current_hour', []]]
      },
      preAggregations: [{
        preAggregationsSchema: 'stb_pre_aggregations',
        tableName: 'stb_pre_aggregations.orders_number_and_count_and_very_very_very_very_very_very_long20191101',
        loadSql: ['CREATE TABLE stb_pre_aggregations.orders_number_and_count_and_very_very_very_very_very_very_long20191101 AS SELECT\n      date_trunc(\'week\', ("orders".created_at::timestamptz AT TIME ZONE \'UTC\')) "orders__created_at_week", count("orders".id) "orders__count", sum("orders".number) "orders__number"\n    FROM\n      public.orders AS "orders"\n  WHERE ("orders".created_at >= $1::timestamptz AND "orders".created_at <= $2::timestamptz) GROUP BY 1', ['2019-11-01T00:00:00Z', '2019-11-30T23:59:59Z']],
        invalidateKeyQueries: [['SELECT date_trunc(\'hour\', (NOW()::timestamptz AT TIME ZONE \'UTC\')) as current_hour', []]],
      }],
      cacheMode: 'must-revalidate',
      requestId: 'silent truncate'
    };
    await expect(queryOrchestrator.fetchQuery(query)).rejects.toThrow(/Pre-aggregation table is not found/);
  });

  test('cancel pre-aggregation', async () => {
    const query: TestQueryBody = {
      query: 'SELECT "orders__created_at_week" "orders__created_at_week", sum("orders__count") "orders__count" FROM (SELECT * FROM stb_pre_aggregations.orders_number_and_count20181101) as partition_union  WHERE ("orders__created_at_week" >= ($1::timestamptz::timestamptz AT TIME ZONE \'UTC\') AND "orders__created_at_week" <= ($2::timestamptz::timestamptz AT TIME ZONE \'UTC\')) GROUP BY 1 ORDER BY 1 ASC LIMIT 10000',
      values: ['2018-11-01T00:00:00Z', '2018-11-30T23:59:59Z'],
      cacheKeyQueries: {
        renewalThreshold: 21600,
        queries: [['SELECT date_trunc(\'hour\', (NOW()::timestamptz AT TIME ZONE \'UTC\')) as current_hour', []]]
      },
      preAggregations: [{
        preAggregationsSchema: 'stb_pre_aggregations',
        tableName: 'stb_pre_aggregations.orders_number_and_count20181101',
        loadSql: ['CREATE TABLE stb_pre_aggregations.orders_number_and_count20181101 AS SELECT\n      date_trunc(\'week\', ("orders".created_at::timestamptz AT TIME ZONE \'UTC\')) "orders__created_at_week", count("orders".id) "orders__count", sum("orders".number) "orders__number"\n    FROM\n      public.orders_too_big AS "orders"\n  WHERE ("orders".created_at >= $1::timestamptz AND "orders".created_at <= $2::timestamptz) GROUP BY 1', ['2018-11-01T00:00:00Z', '2018-11-30T23:59:59Z']],
        invalidateKeyQueries: [['SELECT date_trunc(\'hour\', (NOW()::timestamptz AT TIME ZONE \'UTC\')) as current_hour', []]]
      }],
      cacheMode: 'must-revalidate',
      requestId: 'cancel pre-aggregation'
    };

    try {
      await queryOrchestrator.fetchQuery(query);
    } catch (e) {
      expect(e.toString()).toMatch(/timeout/);
    }
    expect(mockDriver.cancelledQueries[0]).toMatch(/orders_too_big/);
  });

  test('save structure versions', async () => {
    mockDriver.resetTables();
    await queryOrchestrator.fetchQuery({
      query: 'SELECT * FROM stb_pre_aggregations.orders',
      values: [],
      cacheKeyQueries: {
        renewalThreshold: 21600,
        queries: []
      },
      preAggregations: [{
        preAggregationsSchema: 'stb_pre_aggregations',
        tableName: 'stb_pre_aggregations.orders',
        loadSql: ['CREATE TABLE stb_pre_aggregations.orders AS SELECT * FROM public.orders', []],
        invalidateKeyQueries: [['SELECT 1', []]]
      }],
      cacheMode: 'must-revalidate',
      requestId: 'save structure versions'
    });

    await queryOrchestrator.fetchQuery({
      query: 'SELECT * FROM stb_pre_aggregations.orders',
      values: [],
      cacheKeyQueries: {
        renewalThreshold: 21600,
        queries: []
      },
      preAggregations: [{
        preAggregationsSchema: 'stb_pre_aggregations',
        tableName: 'stb_pre_aggregations.orders',
        loadSql: ['CREATE TABLE stb_pre_aggregations.orders AS SELECT * FROM public.orders1', []],
        invalidateKeyQueries: [['SELECT 1', []]]
      }],
      cacheMode: 'must-revalidate',
      requestId: 'save structure versions'
    });

    await new Promise<void>(resolve => setTimeout(() => resolve(), 1000));

    for (let i = 0; i < 5; i++) {
      await queryOrchestrator.fetchQuery({
        query: 'SELECT * FROM stb_pre_aggregations.orders',
        values: [],
        cacheKeyQueries: {
          renewalThreshold: 21600,
          queries: []
        },
        preAggregations: [{
          preAggregationsSchema: 'stb_pre_aggregations',
          tableName: 'stb_pre_aggregations.orders',
          loadSql: ['CREATE TABLE stb_pre_aggregations.orders AS SELECT * FROM public.orders', []],
          invalidateKeyQueries: [['SELECT 2', []]]
        }],
        cacheMode: 'must-revalidate',
        requestId: 'save structure versions'
      });
    }
    expect(mockDriver.tables).toContainEqual(expect.stringMatching(/orders_f5v4jw3p_4eysppzt/));
    expect(mockDriver.tables).toContainEqual(expect.stringMatching(/orders_mjooke4_ezlvkhjl/));
  });

  test('intermittent empty rollup', async () => {
    const firstQuery = queryOrchestrator.fetchQuery({
      query: 'SELECT * FROM stb_pre_aggregations.orders_d20181102',
      values: [],
      cacheKeyQueries: {
        renewalThreshold: 21600,
        queries: []
      },
      preAggregations: [{
        preAggregationsSchema: 'stb_pre_aggregations',
        tableName: 'stb_pre_aggregations.orders_d20181102',
        loadSql: ['CREATE TABLE stb_pre_aggregations.orders_d20181102 AS SELECT * FROM public.orders_delay', []],
        invalidateKeyQueries: [['SELECT 2', []]]
      }],
      requestId: 'intermittent empty rollup'
    });

    queryOrchestrator.fetchQuery({
      query: 'SELECT "orders__created_at_week" "orders__created_at_week", sum("orders__count") "orders__count" FROM (SELECT * FROM stb_pre_aggregations.orders_d20181101) as partition_union  WHERE ("orders__created_at_week" >= ($1::timestamptz::timestamptz AT TIME ZONE \'UTC\') AND "orders__created_at_week" <= ($2::timestamptz::timestamptz AT TIME ZONE \'UTC\')) GROUP BY 1 ORDER BY 1 ASC LIMIT 10000',
      values: ['2018-11-01T00:00:00Z', '2018-11-30T23:59:59Z'],
      cacheKeyQueries: {
        renewalThreshold: 21600,
        queries: [['SELECT date_trunc(\'hour\', (NOW()::timestamptz AT TIME ZONE \'UTC\')) as current_hour', []]]
      },
      preAggregations: [{
        preAggregationsSchema: 'stb_pre_aggregations',
        tableName: 'stb_pre_aggregations.orders_d20181101',
        loadSql: [
          'CREATE TABLE stb_pre_aggregations.orders_d20181101 AS SELECT\n      date_trunc(\'week\', ("orders".created_at::timestamptz AT TIME ZONE \'UTC\')) "orders__created_at_week", count("orders".id) "orders__count", sum("orders".number) "orders__number"\n    FROM\n      public.orders_delay AS "orders"\n  WHERE ("orders".created_at >= $1::timestamptz AND "orders".created_at <= $2::timestamptz) GROUP BY 1',
          ['2018-11-01T00:00:00Z', '2018-11-30T23:59:59Z']
        ],
        invalidateKeyQueries: [['SELECT date_trunc(\'hour\', (NOW()::timestamptz AT TIME ZONE \'UTC\')) as current_hour', []]]
      }],
      requestId: 'intermittent empty rollup'
    });

    await firstQuery;

    const res = await queryOrchestrator.fetchQuery({
      query: 'SELECT "orders__created_at_week" "orders__created_at_week", sum("orders__count") "orders__count" FROM (SELECT * FROM stb_pre_aggregations.orders_d20181101) as partition_union  WHERE ("orders__created_at_week" >= ($1::timestamptz::timestamptz AT TIME ZONE \'UTC\') AND "orders__created_at_week" <= ($2::timestamptz::timestamptz AT TIME ZONE \'UTC\')) GROUP BY 1 ORDER BY 1 ASC LIMIT 10000',
      values: ['2018-11-01T00:00:00Z', '2018-11-30T23:59:59Z'],
      cacheKeyQueries: {
        renewalThreshold: 21600,
        queries: [['SELECT date_trunc(\'hour\', (NOW()::timestamptz AT TIME ZONE \'UTC\')) as current_hour', []]]
      },
      preAggregations: [{
        preAggregationsSchema: 'stb_pre_aggregations',
        tableName: 'stb_pre_aggregations.orders_d20181101',
        loadSql: [
          'CREATE TABLE stb_pre_aggregations.orders_d20181101 AS SELECT\n      date_trunc(\'week\', ("orders".created_at::timestamptz AT TIME ZONE \'UTC\')) "orders__created_at_week", count("orders".id) "orders__count", sum("orders".number) "orders__number"\n    FROM\n      public.orders_delay AS "orders"\n  WHERE ("orders".created_at >= $1::timestamptz AND "orders".created_at <= $2::timestamptz) GROUP BY 1',
          ['2018-11-01T00:00:00Z', '2018-11-30T23:59:59Z']
        ],
        invalidateKeyQueries: [['SELECT date_trunc(\'hour\', (NOW()::timestamptz AT TIME ZONE \'UTC\')) as current_hour', []]]
      }],
      requestId: 'intermittent empty rollup'
    });

    console.log(res);

    expect(res.data).toContainEqual(expect.objectContaining({ tableReady: true }));
  });

  test('continue serve old tables cache without resetting it', async () => {
    mockDriver.tablesQueryDelay = 600;
    const requestId = 'continue serve old tables cache without resetting it';
    const baseQuery: TestQueryBody = {
      query: 'SELECT * FROM stb_pre_aggregations.orders_d20181103',
      values: [],
      cacheKeyQueries: {
        renewalThreshold: 1,
        queries: []
      },
      preAggregations: [{
        preAggregationsSchema: 'stb_pre_aggregations',
        tableName: 'stb_pre_aggregations.orders_d20181103',
        loadSql: ['CREATE TABLE stb_pre_aggregations.orders_d20181103 AS SELECT * FROM public.orders', []],
        invalidateKeyQueries: [['SELECT NOW()', [], {
          renewalThreshold: 0.001
        }]],
      }]
    };

    // create from scratch
    await queryOrchestrator.fetchQuery({
      ...baseQuery,
      requestId: `${requestId}: create from scratch`
    });

    // start renew refresh as scheduled refresh does
    const refresh = queryOrchestrator.fetchQuery({
      ...baseQuery,
      cacheMode: 'must-revalidate',
      requestId: `${requestId}: start refresh`
    });

    await mockDriver.delay(200);

    let firstResolve: string | null = null;

    console.log('Starting race');

    // If database has a significant delay for pre-aggregations tables fetch we should continue serve rollup cache
    // instead of waiting tables fetch query to complete.
    await Promise.all([
      queryOrchestrator.fetchQuery({
        ...baseQuery,
        requestId: `${requestId}: race`
      }).then(() => {
        if (!firstResolve) {
          firstResolve = 'query';
        }
      }),
      mockDriver.delay(300).then(() => {
        if (!firstResolve) {
          firstResolve = 'delay';
        }
      })
    ]);

    await refresh;

    expect(firstResolve).toBe('query');
  });

  test('in memory cache', async () => {
    const cacheKeyQueries: QueryWithParams[] = [
      ['SELECT NOW()', [], {
        renewalThreshold: 21600,
      }],
      ['SELECT date_trunc(\'hour\', (NOW()::timestamptz AT TIME ZONE \'UTC\'))', [], {
        renewalThreshold: 120,
      }]
    ];
    const query: TestQueryBody = {
      query: 'SELECT * FROM orders',
      values: [],
      cacheKeyQueries: {
        queries: cacheKeyQueries,
      },
      preAggregations: [{
        preAggregationsSchema: 'stb_pre_aggregations',
        tableName: 'stb_pre_aggregations.orders_d20201103',
        loadSql: ['CREATE TABLE stb_pre_aggregations.orders_d20201103 AS SELECT * FROM public.orders', []],
        invalidateKeyQueries: [['SELECT NOW() as now', [], {
          renewalThreshold: 86400,
        }]]
      }],
      requestId: 'in memory cache',
    };
    await queryOrchestrator.fetchQuery(query);
    await queryOrchestrator.fetchQuery(query);
    await queryOrchestrator.fetchQuery(query);
    expect(
      queryOrchestrator.getQueryCache().hasMemoryCacheEntry(
        queryOrchestrator.getQueryCache().refreshKeyCacheKey(cacheKeyQueries[0], 'default')
      )
    ).toBe(true);
    expect(
      queryOrchestrator.getQueryCache().hasMemoryCacheEntry(
        queryOrchestrator.getQueryCache().refreshKeyCacheKey(cacheKeyQueries[1], 'default')
      )
    ).toBe(false);
    expect(
      queryOrchestrator.getQueryCache().hasMemoryCacheEntry(
        queryOrchestrator.getQueryCache().refreshKeyCacheKey(query.preAggregations[0].invalidateKeyQueries[0], 'default')
      )
    ).toBe(true);
  });

  test('expireSecs expires the result, but not a refresh key before its renewal threshold', async () => {
    const query = (id: number): TestQueryBody => ({
      query: 'SELECT * FROM orders',
      values: [],
      cacheKeyQueries: {
        queries: [
          ['SELECT NOW()', [], {
            renewalThreshold: 21600,
          }],
          ['SELECT date_trunc(\'hour\', (NOW()::timestamptz AT TIME ZONE \'UTC\'))', [], {
            renewalThreshold: 21600,
          }]
        ]
      },
      preAggregations: [{
        preAggregationsSchema: 'stb_pre_aggregations',
        tableName: 'stb_pre_aggregations.orders_d20201103',
        loadSql: ['CREATE TABLE stb_pre_aggregations.orders_d20201103 AS SELECT * FROM public.orders', []],
        invalidateKeyQueries: [['SELECT NOW() as now', [], {
          renewalThreshold: 86400,
        }]]
      }],
      expireSecs: 2,
      requestId: `in memory expire ${id}`,
    });
    await queryOrchestrator.fetchQuery(query(0));
    await queryOrchestrator.fetchQuery(query(1));
    // An entry exactly expireSecs old is still served, and a timer can fire a millisecond
    // early by the clock, so wait past the expiry rather than up to it
    await mockDriver.delay(2100);
    await queryOrchestrator.fetchQuery(query(2));
    const runs = (pattern: RegExp) => mockDriver.executedQueries.filter(q => typeof q === 'string' && q.match(pattern)).length;
    expect(runs(/^SELECT \* FROM orders$/)).toBe(2);
    expect(runs(/timestamptz/)).toBe(1);
  });

  test('load cache should respect external flag', async () => {
    const preAggregationsLoadCacheByDataSource = {};
    const externalPreAggregation: TestQueryBody = {
      preAggregationsLoadCacheByDataSource,
      query: 'SELECT "orders__created_at_week" "orders__created_at_week", sum("orders__count") "orders__count" FROM (SELECT * FROM stb_pre_aggregations.orders_number_and_count20191101) as partition_union  WHERE ("orders__created_at_week" >= ($1::timestamptz::timestamptz AT TIME ZONE \'UTC\') AND "orders__created_at_week" <= ($2::timestamptz::timestamptz AT TIME ZONE \'UTC\')) GROUP BY 1 ORDER BY 1 ASC LIMIT 10000',
      values: ['2019-11-01T00:00:00Z', '2019-11-30T23:59:59Z'],
      cacheKeyQueries: {
        renewalThreshold: 21600,
        queries: [['SELECT date_trunc(\'hour\', (NOW()::timestamptz AT TIME ZONE \'UTC\')) as current_hour', []]]
      },
      preAggregations: [{
        preAggregationsSchema: 'stb_pre_aggregations',
        tableName: 'stb_pre_aggregations.orders_number_and_count20191101',
        loadSql: ['CREATE TABLE stb_pre_aggregations.orders_number_and_count20191101 AS SELECT\n      date_trunc(\'week\', ("orders".created_at::timestamptz AT TIME ZONE \'UTC\')) "orders__created_at_week", count("orders".id) "orders__count", sum("orders".number) "orders__number"\n    FROM\n      public.orders AS "orders"\n  WHERE ("orders".created_at >= $1::timestamptz AND "orders".created_at <= $2::timestamptz) GROUP BY 1', ['2019-11-01T00:00:00Z', '2019-11-30T23:59:59Z']],
        invalidateKeyQueries: [['SELECT date_trunc(\'hour\', (NOW()::timestamptz AT TIME ZONE \'UTC\')) as current_hour', []]],
        external: true,
      }],
      cacheMode: 'must-revalidate',
      requestId: 'load cache should respect external flag'
    };
    const internalPreAggregation: TestQueryBody = {
      preAggregationsLoadCacheByDataSource,
      query: 'SELECT "orders__created_at_week" "orders__created_at_week", sum("orders__count") "orders__count" FROM (SELECT * FROM stb_pre_aggregations.orders_number_and_count20191101) as partition_union  WHERE ("orders__created_at_week" >= ($1::timestamptz::timestamptz AT TIME ZONE \'UTC\') AND "orders__created_at_week" <= ($2::timestamptz::timestamptz AT TIME ZONE \'UTC\')) GROUP BY 1 ORDER BY 1 ASC LIMIT 10000',
      values: ['2019-11-01T00:00:00Z', '2019-11-30T23:59:59Z'],
      cacheKeyQueries: {
        renewalThreshold: 21600,
        queries: [['SELECT date_trunc(\'hour\', (NOW()::timestamptz AT TIME ZONE \'UTC\')) as current_hour', []]]
      },
      preAggregations: [{
        preAggregationsSchema: 'stb_pre_aggregations',
        tableName: 'stb_pre_aggregations.internal',
        loadSql: ['CREATE TABLE stb_pre_aggregations.internal AS SELECT\n      date_trunc(\'week\', ("orders".created_at::timestamptz AT TIME ZONE \'UTC\')) "orders__created_at_week", count("orders".id) "orders__count", sum("orders".number) "orders__number"\n    FROM\n      public.orders AS "orders"\n  WHERE ("orders".created_at >= $1::timestamptz AND "orders".created_at <= $2::timestamptz) GROUP BY 1', ['2019-11-01T00:00:00Z', '2019-11-30T23:59:59Z']],
        invalidateKeyQueries: [['SELECT date_trunc(\'hour\', (NOW()::timestamptz AT TIME ZONE \'UTC\')) as current_hour', []]],
      }],
      cacheMode: 'must-revalidate',
      requestId: 'load cache should respect external flag'
    };
    await queryOrchestrator.fetchQuery(internalPreAggregation);
    await queryOrchestrator.fetchQuery(externalPreAggregation);
    await queryOrchestrator.fetchQuery(internalPreAggregation);
    await queryOrchestrator.fetchQuery(externalPreAggregation);
    console.log(mockDriver.tables);
    expect(mockDriver.tables.length).toBe(1);
  });

  test('pre-aggregation version entries', async () => {
    await queryOrchestrator.fetchQuery({
      query: 'SELECT * FROM stb_pre_aggregations.orders',
      values: [],
      cacheKeyQueries: {
        renewalThreshold: 21600,
        queries: []
      },
      preAggregations: [{
        preAggregationsSchema: 'stb_pre_aggregations',
        tableName: 'stb_pre_aggregations.orders',
        loadSql: ['CREATE TABLE stb_pre_aggregations.orders AS SELECT * FROM public.orders', []],
        invalidateKeyQueries: [['SELECT 2', []]]
      }],
      cacheMode: 'must-revalidate',
      requestId: 'pre-aggregation version entries'
    });

    await queryOrchestrator.fetchQuery({
      query: 'SELECT * FROM stb_pre_aggregations_2.orders',
      values: [],
      cacheKeyQueries: {
        renewalThreshold: 21600,
        queries: []
      },
      preAggregations: [{
        preAggregationsSchema: 'stb_pre_aggregations_2',
        tableName: 'stb_pre_aggregations_2.orders',
        loadSql: ['CREATE TABLE stb_pre_aggregations_2.orders AS SELECT * FROM public.orders', []],
        invalidateKeyQueries: [['SELECT 3', []]]
      }],
      cacheMode: 'must-revalidate',
      requestId: 'pre-aggregation version entries'
    });

    const partition: Partial<PreAggregationDescription> = {
      preAggregationsSchema: 'stb_pre_aggregations',
      tableName: 'stb_pre_aggregations.orders',
      loadSql: ['CREATE TABLE stb_pre_aggregations.orders AS SELECT * FROM public.orders', []],
      invalidateKeyQueries: [['SELECT 2', []]]
    };
    const {
      versionEntriesByTableName,
      structureVersionsByTableName
    } = await queryOrchestrator.getPreAggregationVersionEntries(
      [
        {
          preAggregation: {
            preAggregation: {
              external: false
            }
          },
          partitions: [partition as PreAggregationDescription]
        }
      ],
      'stb_pre_aggregations',
      'request-id'
    );

    expect(Object.keys(versionEntriesByTableName).length).toBe(1);
    expect(versionEntriesByTableName).toMatchObject({
      'stb_pre_aggregations.orders': [{
        table_name: 'stb_pre_aggregations.orders',
        content_version: 'mjooke4',
        structure_version: 'ezlvkhjl',
        naming_version: 2
      }]
    });

    expect(Object.keys(structureVersionsByTableName).length).toBe(1);
    expect(structureVersionsByTableName).toMatchObject({
      'stb_pre_aggregations.orders': 'ezlvkhjl'
    });
  });

  test('pre-aggregation schema cache', async () => {
    await queryOrchestrator.fetchQuery({
      query: 'SELECT * FROM pre_aggregations_1.orders',
      values: [],
      cacheKeyQueries: {
        renewalThreshold: 21600,
        queries: []
      },
      preAggregations: [{
        preAggregationsSchema: 'pre_aggregations_1',
        tableName: 'pre_aggregations_1.orders',
        loadSql: ['CREATE TABLE pre_aggregations_1.orders AS SELECT * FROM public.orders WHERE tenant_id = 1', []],
        invalidateKeyQueries: [['SELECT 1', []]]
      }],
      cacheMode: 'must-revalidate',
      requestId: 'pre-aggregation schema cache'
    });

    await queryOrchestrator.fetchQuery({
      query: 'SELECT * FROM pre_aggregations_2.orders',
      values: [],
      cacheKeyQueries: {
        renewalThreshold: 21600,
        queries: []
      },
      preAggregations: [{
        preAggregationsSchema: 'pre_aggregations_2',
        tableName: 'pre_aggregations_2.orders',
        loadSql: ['CREATE TABLE pre_aggregations_2.orders AS SELECT * FROM public.orders WHERE tenant_id = 2', []],
        invalidateKeyQueries: [['SELECT 2', []]]
      }],
      cacheMode: 'must-revalidate',
      requestId: 'pre-aggregation schema cache'
    });

    await queryOrchestrator.fetchQuery({
      query: 'SELECT * FROM pre_aggregations_1.orders',
      values: [],
      cacheKeyQueries: {
        renewalThreshold: 21600,
        queries: []
      },
      preAggregations: [{
        preAggregationsSchema: 'pre_aggregations_1',
        tableName: 'pre_aggregations_1.orders',
        loadSql: ['CREATE TABLE pre_aggregations_1.orders AS SELECT * FROM public.orders WHERE tenant_id = 1', []],
        invalidateKeyQueries: [['SELECT 1', []]]
      }],
      cacheMode: 'must-revalidate',
      requestId: 'pre-aggregation schema cache'
    });

    console.log(mockDriver.tables);
    expect(mockDriver.tables.length).toEqual(2);
  });

  test('range partitions', async () => {
    const query: TestQueryBody = {
      query: 'SELECT * FROM stb_pre_aggregations.orders_d',
      values: [],
      cacheKeyQueries: {
        queries: []
      },
      preAggregations: [{
        preAggregationsSchema: 'stb_pre_aggregations',
        tableName: 'stb_pre_aggregations.orders_d',
        loadSql: [
          'CREATE TABLE stb_pre_aggregations.orders_d AS SELECT * FROM public.orders WHERE timestamp >= ? AND timestamp <= ?',
          ['__FROM_PARTITION_RANGE', '__TO_PARTITION_RANGE']
        ],
        invalidateKeyQueries: [['SELECT CASE WHEN NOW() > ? THEN NOW() END as now', ['__TO_PARTITION_RANGE'], {
          renewalThreshold: 1,
          updateWindowSeconds: 86400,
          renewalThresholdOutsideUpdateWindow: 86400,
          incremental: true
        }]],
        indexesSql: [{
          sql: ['CREATE INDEX orders_d_main ON stb_pre_aggregations.orders_d ("orders__created_at")', []],
          indexName: 'orders_d_main'
        }],
        preAggregationStartEndQueries: [
          ['SELECT MIN(timestamp) FROM orders', []],
          ['SELECT MAX(timestamp) FROM orders', []],
        ],
        partitionGranularity: 'day',
        timestampPrecision: 3,
        timezone: 'UTC'
      }],
      requestId: 'range partitions',
    };
    await queryOrchestrator.fetchQuery(query);
    console.log(JSON.stringify(mockDriver.executedQueries));
    const nowQueries = mockDriver.executedQueries.filter(q => typeof q === 'string' && q.match(/NOW/)).length;
    await mockDriver.delay(2000);
    await queryOrchestrator.fetchQuery(query);
    console.log(JSON.stringify(mockDriver.executedQueries));
    expect(mockDriver.executedQueries.filter(q => typeof q === 'string' && q.match(/NOW/)).length).toEqual(nowQueries);
  });

  test('range partitions exceed maximum number', async () => {
    const query: TestQueryBody = {
      query: 'SELECT * FROM stb_pre_aggregations.orders_d',
      values: [],
      cacheKeyQueries: {
        queries: []
      },
      preAggregations: [{
        preAggregationsSchema: 'stb_pre_aggregations',
        tableName: 'stb_pre_aggregations.orders_d',
        loadSql: [
          'CREATE TABLE stb_pre_aggregations.orders_d AS SELECT * FROM public.orders WHERE timestamp >= ? AND timestamp <= ?',
          ['__FROM_PARTITION_RANGE', '__TO_PARTITION_RANGE']
        ],
        invalidateKeyQueries: [['SELECT CASE WHEN NOW() > ? THEN NOW() END as now', ['__TO_PARTITION_RANGE'], {
          renewalThreshold: 1,
          updateWindowSeconds: 86400,
          renewalThresholdOutsideUpdateWindow: 86400,
          incremental: true
        }]],
        indexesSql: [{
          sql: ['CREATE INDEX orders_d_main ON stb_pre_aggregations.orders_d ("orders__created_at")', []],
          indexName: 'orders_d_main'
        }],
        preAggregationStartEndQueries: [
          ['SELECT MIN(timestamp) FROM orders', []],
          ['SELECT MAX(timestamp) FROM orders', []],
        ],
        partitionGranularity: 'hour',
        timestampPrecision: 3,
        timezone: 'UTC'
      }],
      requestId: 'range partitions',
    };
    await expect(async () => {
      await queryOrchestrator.fetchQuery(query);
    }).rejects.toThrow(
      'Pre-aggregation \'stb_pre_aggregations.orders_d\' requested to build 745 partitions which exceeds the maximum number of partitions per pre-aggregation of 100'
    );
  });

  test('empty partitions', async () => {
    const query: TestQueryBody = {
      query: 'SELECT * FROM stb_pre_aggregations.orders_d',
      values: [],
      cacheKeyQueries: {
        queries: []
      },
      preAggregations: [{
        preAggregationsSchema: 'stb_pre_aggregations',
        tableName: 'stb_pre_aggregations.orders_empty',
        loadSql: [
          'CREATE TABLE stb_pre_aggregations.orders_empty AS SELECT * FROM public.orders WHERE created_at >= ? AND created_at <= ?',
          ['__FROM_PARTITION_RANGE', '__TO_PARTITION_RANGE']
        ],
        invalidateKeyQueries: [['SELECT CASE WHEN NOW() > ? THEN NOW() END as now', ['__TO_PARTITION_RANGE'], {
          renewalThreshold: 1,
          updateWindowSeconds: 86400,
          renewalThresholdOutsideUpdateWindow: 86400,
          incremental: true
        }]],
        indexesSql: [{
          sql: ['CREATE INDEX orders_d_main ON stb_pre_aggregations.orders_d ("orders__created_at")', []],
          indexName: 'orders_d_main'
        }],
        preAggregationStartEndQueries: [
          ['SELECT MIN(created_at) FROM orders', []],
          ['SELECT MAX(created_at) FROM orders', []],
        ],
        partitionGranularity: 'day',
        timestampPrecision: 3,
        timezone: 'UTC'
      }],
      requestId: 'empty partitions',
    };
    await queryOrchestrator.fetchQuery(query);
    console.log(JSON.stringify(mockDriver.executedQueries));
    expect(mockDriver.tables.length).toEqual(1);
  });

  test('empty partitions with externalRefresh', async () => {
    const query = ({ startQuery, endQuery, matchedTimeDimensionDateRange }: {
      startQuery?: string,
      endQuery?: string,
      matchedTimeDimensionDateRange?: QueryDateRange,
    }): TestQueryBody => ({
      query: 'SELECT * FROM stb_pre_aggregations.orders_empty',
      values: [],
      cacheKeyQueries: {
        queries: []
      },
      preAggregations: [{
        preAggregationsSchema: 'stb_pre_aggregations',
        tableName: 'stb_pre_aggregations.orders_empty',
        loadSql: [
          'CREATE TABLE stb_pre_aggregations.orders_empty AS SELECT * FROM public.orders WHERE created_at >= ? AND created_at <= ?',
          ['__FROM_PARTITION_RANGE', '__TO_PARTITION_RANGE']
        ],
        invalidateKeyQueries: [['SELECT CASE WHEN NOW() > ? THEN NOW() END as now', ['__TO_PARTITION_RANGE'], {
          renewalThreshold: 1,
          updateWindowSeconds: 86400,
          renewalThresholdOutsideUpdateWindow: 86400,
          incremental: true
        }]],
        indexesSql: [{
          sql: ['CREATE INDEX orders_d_main ON stb_pre_aggregations.orders_d ("orders__created_at")', []],
          indexName: 'orders_d_main'
        }],
        preAggregationStartEndQueries: [
          [startQuery || 'SELECT MIN(created_at) FROM orders', []],
          [endQuery || 'SELECT MAX(created_at) FROM orders', []],
        ],
        partitionGranularity: 'day',
        timestampPrecision: 3,
        timezone: 'UTC',
        matchedTimeDimensionDateRange
      }],
      requestId: 'empty partitions with externalRefresh',
    });
    await expect(async () => {
      await queryOrchestratorExternalRefresh.fetchQuery(query({}));
    }).rejects.toThrow(
      /refresh worker/
    );
    await queryOrchestrator.fetchQuery(query({ startQuery: 'SELECT \'2021-05-01\'', endQuery: 'SELECT \'2021-05-15\'' }));
    const result = await queryOrchestratorExternalRefresh.fetchQuery(query({
      startQuery: 'SELECT \'2021-05-01\'',
      endQuery: 'SELECT \'2021-05-15\'',
      matchedTimeDimensionDateRange: ['2021-05-31T00:00:00.000', '2021-05-31T23:59:59.999']
    }));
    console.log(JSON.stringify(result, null, 2));
    expect(result.data[0]).toMatch(/orders_empty20210515/);
  });

  test('empty intersection', async () => {
    const query: TestQueryBody = {
      query: 'SELECT * FROM stb_pre_aggregations.orders_d',
      values: [],
      cacheKeyQueries: {
        queries: []
      },
      preAggregations: [{
        preAggregationsSchema: 'stb_pre_aggregations',
        tableName: 'stb_pre_aggregations.orders_d',
        loadSql: [
          'CREATE TABLE stb_pre_aggregations.orders_d AS SELECT * FROM public.orders WHERE timestamp >= ? AND timestamp <= ?',
          ['__FROM_PARTITION_RANGE', '__TO_PARTITION_RANGE']
        ],
        invalidateKeyQueries: [['SELECT CASE WHEN NOW() > ? THEN NOW() END as now', ['__TO_PARTITION_RANGE'], {
          renewalThreshold: 1,
          updateWindowSeconds: 86400,
          renewalThresholdOutsideUpdateWindow: 86400,
          incremental: true
        }]],
        indexesSql: [{
          sql: ['CREATE INDEX orders_d_main ON stb_pre_aggregations.orders_d ("orders__created_at")', []],
          indexName: 'orders_d_main'
        }],
        preAggregationStartEndQueries: [
          ['SELECT MIN(timestamp) FROM orders', []],
          ['SELECT MAX(timestamp) FROM orders', []],
        ],
        matchedTimeDimensionDateRange: ['2021-08-01T00:00:00.000', '2021-08-30T00:00:00.000'],
        partitionGranularity: 'day',
        timestampPrecision: 3,
        timezone: 'UTC'
      }],
      requestId: 'empty intersection',
    };
    const result = await queryOrchestrator.fetchQuery(query);
    expect(result.data[0]).toMatch(/orders_d20210601/);
  });

  describe('fallback to source outside build range', () => {
    // The build range is [2021-05-01, 2021-06-01], see MockDriver
    const query = ({ fallback = true, matchedTimeDimensionDateRange, dateRangeUnresolved, requestId, monthlyUntil }: {
      fallback?: boolean,
      matchedTimeDimensionDateRange?: QueryDateRange,
      dateRangeUnresolved?: boolean,
      requestId: string,
      // Monthly partitions, with the build range ending on this date
      monthlyUntil?: string,
    }): TestQueryBody => ({
      query: 'SELECT * FROM stb_pre_aggregations.orders_fallback',
      values: [],
      cacheKeyQueries: {
        queries: []
      },
      preAggregations: [{
        preAggregationId: 'orders.fallback',
        preAggregationsSchema: 'stb_pre_aggregations',
        tableName: 'stb_pre_aggregations.orders_fallback',
        loadSql: [
          'CREATE TABLE stb_pre_aggregations.orders_fallback AS SELECT * FROM public.orders WHERE timestamp >= ? AND timestamp <= ?',
          ['__FROM_PARTITION_RANGE', '__TO_PARTITION_RANGE']
        ],
        invalidateKeyQueries: [['SELECT 1', []]],
        indexesSql: [],
        preAggregationStartEndQueries: [
          ['SELECT MIN(timestamp) FROM orders', []],
          [monthlyUntil ? `SELECT '${monthlyUntil}'` : 'SELECT MAX(timestamp) FROM orders', []],
        ],
        matchedTimeDimensionDateRange,
        dateRangeUnresolved,
        partitionGranularity: monthlyUntil ? 'month' : 'day',
        timestampPrecision: 3,
        timezone: 'UTC',
        fallbackToSourceOutsideBuildRange: fallback,
      }],
      sourceFallbackQuery: {
        sql: ['SELECT * FROM public.orders WHERE timestamp >= ?', ['2021-05-25T00:00:00.000Z']],
        external: false,
        preAggregations: [],
        cacheKeyQueries: { queries: [] },
      },
      requestId,
    });

    const builtFallbackPartitions = () => mockDriver.tables.filter(t => t.match(/orders_fallback/));

    test('a query within the build range reads the pre-aggregation', async () => {
      const result = await queryOrchestrator.fetchQuery(query({
        matchedTimeDimensionDateRange: ['2021-05-10T00:00:00.000', '2021-05-11T23:59:59.999'],
        requestId: 'within the build range',
      }));
      expect(result.data[0]).toMatch(/orders_fallback20210510/);
      expect(Object.keys(result.usedPreAggregations)).toEqual(['stb_pre_aggregations.orders_fallback']);
    });

    test('a query that can\'t run on the data source reads the pre-aggregation within the build range', async () => {
      const result = await queryOrchestrator.fetchQuery({
        ...query({
          matchedTimeDimensionDateRange: ['2021-05-10T00:00:00.000', '2021-05-11T23:59:59.999'],
          requestId: 'no source query within the build range',
        }),
        sourceFallbackQuery: undefined,
        sourceFallbackError: 'The query failed to plan without rollups',
      });
      expect(result.data[0]).toMatch(/orders_fallback20210510/);
    });

    test('a query that can\'t run on the data source fails outside the build range', async () => {
      await expect(queryOrchestrator.fetchQuery({
        ...query({
          matchedTimeDimensionDateRange: ['2021-05-25T00:00:00.000', '2021-06-07T23:59:59.999'],
          requestId: 'no source query past the end of the build range',
        }),
        sourceFallbackQuery: undefined,
        sourceFallbackError: 'The query failed to plan without rollups',
      })).rejects.toThrow(/can't run on the data source: The query failed to plan without rollups/);
    });

    test('a query reaching past the end of the build range runs on the data source, building nothing', async () => {
      const result = await queryOrchestrator.fetchQuery(query({
        matchedTimeDimensionDateRange: ['2021-05-25T00:00:00.000', '2021-06-07T23:59:59.999'],
        requestId: 'past the end of the build range',
      }));
      expect(result.data[0]).toEqual('SELECT * FROM public.orders WHERE timestamp >= ?');
      expect(result.usedPreAggregations).toEqual({});
      expect(result.external).toBe(false);
      expect(builtFallbackPartitions()).toEqual([]);
      expect(mockDriver.executedValues.find(({ query: q }) => q === 'SELECT * FROM public.orders WHERE timestamp >= ?')?.values)
        .toEqual(['2021-05-25T00:00:00.000Z']);
    });

    test('a query that fell back finds its cached result when it is too slow to renew', async () => {
      const body = {
        ...query({
          matchedTimeDimensionDateRange: ['2021-05-25T00:00:00.000', '2021-06-07T23:59:59.999'],
          requestId: 'slow fallback',
        }),
        cacheMode: 'stale-if-slow' as const,
      };
      expect(await queryOrchestrator.resultFromCacheIfExists(body)).toBeNull();
      await queryOrchestrator.fetchQuery(body);

      const cached = await queryOrchestrator.resultFromCacheIfExists(body);
      expect(cached?.data[0]).toEqual('SELECT * FROM public.orders WHERE timestamp >= ?');
    });

    test('a query reaching before the start of the build range runs on the data source', async () => {
      const result = await queryOrchestrator.fetchQuery(query({
        matchedTimeDimensionDateRange: ['2021-04-25T00:00:00.000', '2021-05-07T23:59:59.999'],
        requestId: 'before the start of the build range',
      }));
      expect(result.data[0]).toEqual('SELECT * FROM public.orders WHERE timestamp >= ?');
    });

    test('a query whose dates the compiler couldn\'t resolve to a range runs on the data source', async () => {
      const result = await queryOrchestrator.fetchQuery(query({
        dateRangeUnresolved: true,
        requestId: 'unresolved date range',
      }));
      expect(result.data[0]).toEqual('SELECT * FROM public.orders WHERE timestamp >= ?');
      expect(builtFallbackPartitions()).toEqual([]);
    });

    test('a query without a date range reads the pre-aggregation', async () => {
      const result = await queryOrchestrator.fetchQuery(query({ requestId: 'no date range' }));
      expect(result.data[0]).toMatch(/orders_fallback/);
    });

    test('a pre-aggregation that doesn\'t set the option serves the query outside its build range', async () => {
      const result = await queryOrchestrator.fetchQuery(query({
        fallback: false,
        matchedTimeDimensionDateRange: ['2021-05-25T00:00:00.000', '2021-06-07T23:59:59.999'],
        requestId: 'option not set',
      }));
      expect(result.data[0]).toMatch(/orders_fallback20210525/);
    });

    test('rollup only mode lets the pre-aggregation fall back', async () => {
      const result = await queryOrchestratorRollupOnly.fetchQuery(query({
        matchedTimeDimensionDateRange: ['2021-05-25T00:00:00.000', '2021-06-07T23:59:59.999'],
        requestId: 'rollup only mode',
      }));
      expect(result.data[0]).toEqual('SELECT * FROM public.orders WHERE timestamp >= ?');
    });

    const streamOutsideBuildRange = async (orchestrator: TestQueryOrchestrator) => {
      const stream = await orchestrator.streamQuery({
        ...query({
          matchedTimeDimensionDateRange: ['2021-05-25T00:00:00.000', '2021-06-07T23:59:59.999'],
          requestId: 'streamed outside the build range',
        }),
        persistent: true,
        aliasNameToMember: { query: 'Foo.query' },
      });
      const row = await new Promise<Record<string, unknown>>((resolve, reject) => {
        stream.on('data', resolve);
        stream.on('error', reject);
      });
      expect(row['Foo.query']).toEqual('SELECT * FROM public.orders WHERE timestamp >= ?');
      expect(builtFallbackPartitions()).toEqual([]);
    };

    test('a streamed query outside the build range streams from the data source', async () => {
      await streamOutsideBuildRange(queryOrchestrator);
    });

    test('rollup only mode lets a streamed query fall back', async () => {
      await streamOutsideBuildRange(queryOrchestratorRollupOnly);
    });

    test('with an external refresh, a partition of the range not built yet runs the query on the data source', async () => {
      // Builds only the partition of May 10th
      await queryOrchestrator.fetchQuery(query({
        matchedTimeDimensionDateRange: ['2021-05-10T00:00:00.000', '2021-05-10T23:59:59.999'],
        requestId: 'build one partition',
      }));

      const built = await queryOrchestratorExternalRefresh.fetchQuery(query({
        matchedTimeDimensionDateRange: ['2021-05-10T00:00:00.000', '2021-05-10T23:59:59.999'],
        requestId: 'built partition',
      }));
      expect(built.data[0]).toMatch(/orders_fallback20210510/);

      const result = await queryOrchestratorExternalRefresh.fetchQuery(query({
        matchedTimeDimensionDateRange: ['2021-05-10T00:00:00.000', '2021-05-11T23:59:59.999'],
        requestId: 'a partition not built',
      }));
      expect(result.data[0]).toEqual('SELECT * FROM public.orders WHERE timestamp >= ?');
    });

    test('with an external refresh, a partition built before the build range moved past the query\'s end runs the query on the data source', async () => {
      // Builds the May partition up to May 15th
      await queryOrchestrator.fetchQuery(query({
        monthlyUntil: '2021-05-15',
        matchedTimeDimensionDateRange: ['2021-05-01T00:00:00.000', '2021-05-14T23:59:59.999'],
        requestId: 'build May up to the 15th',
      }));

      // The build range now ends on May 20th, but the refresh worker hasn't rebuilt May yet
      const within = await queryOrchestratorExternalRefresh.fetchQuery(query({
        monthlyUntil: '2021-05-20',
        matchedTimeDimensionDateRange: ['2021-05-01T00:00:00.000', '2021-05-14T23:59:59.999'],
        requestId: 'within what May holds',
      }));
      expect(within.data[0]).toMatch(/orders_fallback202105/);

      const result = await queryOrchestratorExternalRefresh.fetchQuery(query({
        monthlyUntil: '2021-05-20',
        matchedTimeDimensionDateRange: ['2021-05-01T00:00:00.000', '2021-05-17T23:59:59.999'],
        requestId: 'past what May holds',
      }));
      expect(result.data[0]).toEqual('SELECT * FROM public.orders WHERE timestamp >= ?');
    });

    test('with an external refresh, a query without a date range reads the partitions built so far', async () => {
      // Builds only the partition of May 10th
      await queryOrchestrator.fetchQuery(query({
        matchedTimeDimensionDateRange: ['2021-05-10T00:00:00.000', '2021-05-10T23:59:59.999'],
        requestId: 'build one partition',
      }));

      const result = await queryOrchestratorExternalRefresh.fetchQuery(query({ requestId: 'no date range, partitions not built' }));
      expect(result.data[0]).toMatch(/orders_fallback20210510/);
      expect(result.data[0]).not.toMatch(/public\.orders/);
    });
  });

  test('lambda partitions', async () => {
    const query = (requestId: string, matchedTimeDimensionDateRange?: QueryDateRange): TestQueryBody => ({
      query: 'SELECT * FROM stb_pre_aggregations.orders_d UNION ALL SELECT * FROM stb_pre_aggregations.orders_h',
      values: [],
      cacheKeyQueries: {
        queries: []
      },
      preAggregations: [{
        preAggregationsSchema: 'stb_pre_aggregations',
        tableName: 'stb_pre_aggregations.orders_d',
        loadSql: [
          'CREATE TABLE stb_pre_aggregations.orders_d AS SELECT * FROM public.orders WHERE timestamp >= ? AND timestamp <= ?',
          ['__FROM_PARTITION_RANGE', '__TO_PARTITION_RANGE']
        ],
        invalidateKeyQueries: [['SELECT CASE WHEN NOW() > ? THEN NOW() END as now', ['__TO_PARTITION_RANGE'], {
          renewalThreshold: 1,
          updateWindowSeconds: 86400,
          renewalThresholdOutsideUpdateWindow: 86400,
          incremental: true
        }]],
        preAggregationStartEndQueries: [
          ['SELECT MIN(timestamp) FROM orders', []],
          ['SELECT \'2021-05-31\'', []],
        ],
        external: true,
        partitionGranularity: 'day',
        timestampPrecision: 3,
        timezone: 'UTC',
        rollupLambdaId: 'orders.d_lambda',
        matchedTimeDimensionDateRange
      }, {
        preAggregationsSchema: 'stb_pre_aggregations',
        tableName: 'stb_pre_aggregations.orders_h',
        loadSql: [
          'CREATE TABLE stb_pre_aggregations.orders_h AS SELECT * FROM public.orders WHERE timestamp >= ? AND timestamp <= ?',
          ['__FROM_PARTITION_RANGE', '__TO_PARTITION_RANGE']
        ],
        invalidateKeyQueries: [['SELECT CASE WHEN NOW() > ? THEN NOW() END as now', ['__TO_PARTITION_RANGE'], {
          renewalThreshold: 1,
          updateWindowSeconds: 86400,
          renewalThresholdOutsideUpdateWindow: 86400,
          incremental: true
        }]],
        preAggregationStartEndQueries: [
          ['SELECT \'2021-05-30\'', []],
          ['SELECT MAX(timestamp) FROM orders', []],
        ],
        external: true,
        partitionGranularity: 'hour',
        timestampPrecision: 3,
        timezone: 'UTC',
        rollupLambdaId: 'orders.d_lambda',
        lastRollupLambda: true,
        matchedTimeDimensionDateRange
      }],
      requestId,
      external: true,
    });
    let result = await queryOrchestrator.fetchQuery(query('lambda partitions'));
    console.log(JSON.stringify(result, null, 2));
    expect(result.data[0]).toMatch(/orders_d20210501/);
    expect(result.data[0]).not.toMatch(/orders_h2021053000/);
    expect(result.data[0]).toMatch(/orders_h2021053100/);
    expect(result.data[0]).toMatch(/orders_h2021060100_uozkyaur_d004iq51/);

    result = await queryOrchestrator.fetchQuery(query('lambda partitions', ['2021-05-31T00:00:00.000', '2021-05-31T23:59:59.999']));
    console.log(JSON.stringify(result, null, 2));
    expect(result.data[0]).toMatch(/orders_h2021053100/);

    result = await queryOrchestratorExternalRefresh.fetchQuery(query('lambda partitions'));
    console.log(JSON.stringify(result, null, 2));
    expect(result.data[0]).toMatch(/orders_d20210501/);
    expect(result.data[0]).not.toMatch(/orders_h2021053000/);
    expect(result.data[0]).toMatch(/orders_h2021053100/);
    expect(result.data[0]).toMatch(/orders_h2021060100_uozkyaur_d004iq51/);
  });

  test('lambda partitions week', async () => {
    const query = (matchedTimeDimensionDateRange?: QueryDateRange): TestQueryBody => ({
      query: 'SELECT * FROM stb_pre_aggregations.orders_w UNION ALL SELECT * FROM stb_pre_aggregations.orders_d UNION ALL SELECT * FROM stb_pre_aggregations.orders_h',
      values: [],
      cacheKeyQueries: {
        queries: []
      },
      preAggregations: [{
        preAggregationsSchema: 'stb_pre_aggregations',
        tableName: 'stb_pre_aggregations.orders_w',
        loadSql: [
          'CREATE TABLE stb_pre_aggregations.orders_w AS SELECT * FROM public.orders WHERE timestamp >= ? AND timestamp <= ?',
          ['__FROM_PARTITION_RANGE', '__TO_PARTITION_RANGE']
        ],
        invalidateKeyQueries: [['SELECT CASE WHEN NOW() > ? THEN NOW() END as now', ['__TO_PARTITION_RANGE'], {
          renewalThreshold: 1,
          updateWindowSeconds: 86400,
          renewalThresholdOutsideUpdateWindow: 86400,
          incremental: true
        }]],
        preAggregationStartEndQueries: [
          ['SELECT MIN(timestamp) FROM orders', []],
          ['SELECT \'2021-05-31\'', []],
        ],
        external: true,
        partitionGranularity: 'week',
        timestampPrecision: 3,
        timezone: 'UTC',
        rollupLambdaId: 'orders.d_lambda',
        matchedTimeDimensionDateRange
      }, {
        preAggregationsSchema: 'stb_pre_aggregations',
        tableName: 'stb_pre_aggregations.orders_d',
        loadSql: [
          'CREATE TABLE stb_pre_aggregations.orders_d AS SELECT * FROM public.orders WHERE timestamp >= ? AND timestamp <= ?',
          ['__FROM_PARTITION_RANGE', '__TO_PARTITION_RANGE']
        ],
        invalidateKeyQueries: [['SELECT CASE WHEN NOW() > ? THEN NOW() END as now', ['__TO_PARTITION_RANGE'], {
          renewalThreshold: 1,
          updateWindowSeconds: 86400,
          renewalThresholdOutsideUpdateWindow: 86400,
          incremental: true
        }]],
        preAggregationStartEndQueries: [
          ['SELECT MIN(timestamp) FROM orders', []],
          ['SELECT \'2021-05-31\'', []],
        ],
        external: true,
        partitionGranularity: 'day',
        timestampPrecision: 3,
        timezone: 'UTC',
        rollupLambdaId: 'orders.d_lambda',
        matchedTimeDimensionDateRange
      }, {
        preAggregationsSchema: 'stb_pre_aggregations',
        tableName: 'stb_pre_aggregations.orders_h',
        loadSql: [
          'CREATE TABLE stb_pre_aggregations.orders_h AS SELECT * FROM public.orders WHERE timestamp >= ? AND timestamp <= ?',
          ['__FROM_PARTITION_RANGE', '__TO_PARTITION_RANGE']
        ],
        invalidateKeyQueries: [['SELECT CASE WHEN NOW() > ? THEN NOW() END as now', ['__TO_PARTITION_RANGE'], {
          renewalThreshold: 1,
          updateWindowSeconds: 86400,
          renewalThresholdOutsideUpdateWindow: 86400,
          incremental: true
        }]],
        preAggregationStartEndQueries: [
          ['SELECT \'2021-05-30\'', []],
          ['SELECT MAX(timestamp) FROM orders', []],
        ],
        external: true,
        partitionGranularity: 'hour',
        timestampPrecision: 3,
        timezone: 'UTC',
        rollupLambdaId: 'orders.d_lambda',
        lastRollupLambda: true,
        matchedTimeDimensionDateRange
      }],
      requestId: 'lambda partitions',
      external: true,
    });
    const result = await queryOrchestrator.fetchQuery(query());
    console.log(JSON.stringify(result, null, 2));
    expect(result.data[0]).not.toMatch(/orders_h2021053000/);
    expect(result.data[0]).toMatch(/orders_h2021053100/);
    expect(result.data[0]).toMatch(/orders_h2021060100_uozkyaur_d004iq51/);
  });

  test('real-time sealing partitions', async () => {
    const query = (matchedTimeDimensionDateRange?: QueryDateRange): TestQueryBody => ({
      query: 'SELECT * FROM stb_pre_aggregations.orders_d',
      values: [],
      cacheKeyQueries: {
        queries: []
      },
      preAggregations: [{
        preAggregationsSchema: 'stb_pre_aggregations',
        tableName: 'stb_pre_aggregations.orders_d',
        loadSql: [
          'CREATE TABLE stb_pre_aggregations.orders_d AS SELECT * FROM public.orders WHERE timestamp >= ? AND timestamp <= ?',
          ['__FROM_PARTITION_RANGE', '__TO_PARTITION_RANGE']
        ],
        invalidateKeyQueries: [['SELECT CASE WHEN NOW() > ? THEN NOW() END as now', ['__TO_PARTITION_RANGE'], {
          renewalThreshold: 1,
          updateWindowSeconds: 86400,
          renewalThresholdOutsideUpdateWindow: 86400,
          incremental: true
        }]],
        partitionInvalidateKeyQueries: [],
        preAggregationStartEndQueries: [
          ['SELECT MIN(timestamp) FROM orders', []],
          ['SELECT \'2021-05-31\'', []],
        ],
        external: true,
        partitionGranularity: 'day',
        timestampPrecision: 3,
        timezone: 'UTC',
        matchedTimeDimensionDateRange
      }],
      requestId: 'real-time sealing partitions',
      external: true,
    });
    const result = await queryOrchestrator.fetchQuery(query());
    console.log(JSON.stringify(result, null, 2));
    expect(externalMockDriver.tablesObj.find(t => t.tableName.indexOf('stb_pre_aggregations.orders_d20210531') !== -1).sealAt).toBe('2021-05-31T23:59:59.999Z');
  });

  test('loadRefreshKeys', async () => {
    const preAggregationsLoadCacheByDataSource = {};
    const preAggregationExternalRefreshKey: TestQueryBody = {
      preAggregationsLoadCacheByDataSource,
      cacheKeyQueries: {
        renewalThreshold: 21600,
        queries: [
          ['SELECT refreshKey in source database', [], {
            renewalThreshold: 21600,
            external: false,
          }],
          ['SELECT refreshKey in external database', [], {
            renewalThreshold: 21600,
            external: true,
          }]
        ]
      },
      preAggregations: [],
      cacheMode: 'must-revalidate',
      requestId: 'loadRefreshKeys should respect external flag'
    };

    const driverQueryMock = jest.spyOn(mockDriver, 'query').mockImplementation(async () => []);
    const externalDriverQueryMock = jest.spyOn(externalMockDriver, 'query').mockImplementation(async () => []);

    const refreshKeys = await queryOrchestrator.loadRefreshKeys(preAggregationExternalRefreshKey);
    console.log(refreshKeys);

    expect(driverQueryMock.mock.calls.length).toEqual(1);
    expect(driverQueryMock.mock.calls[0]).toEqual([
      'SELECT refreshKey in source database',
      [],
      {
        queryKey: [
          'SELECT refreshKey in source database',
          [],
          false,
          'default',
        ],
        query: 'SELECT refreshKey in source database',
        values: [],
        requestId: preAggregationExternalRefreshKey.requestId,
        useCsvQuery: undefined,
        inlineTables: undefined,
      }
    ]);

    expect(externalDriverQueryMock.mock.calls.length).toEqual(1);
    expect(externalDriverQueryMock.mock.calls[0]).toEqual([
      'SELECT refreshKey in external database',
      [],
      {
        queryKey: [
          'SELECT refreshKey in external database',
          [],
          true,
          'default',
        ],
        query: 'SELECT refreshKey in external database',
        values: [],
        requestId: preAggregationExternalRefreshKey.requestId,
        useCsvQuery: undefined,
        inlineTables: undefined,
      }
    ]);
  });

  test('preaggregation without temp table', async () => {
    mockDriverUnloadWithoutTempTableSupport.now = 12345000;
    const query: TestQueryBody = {
      query: 'SELECT "orders__created_at_week" "orders__created_at_week", sum("orders__count") "orders__count" FROM (SELECT * FROM stb_pre_aggregations.orders_number_and_count20191101) as partition_union  WHERE ("orders__created_at_week" >= ($1::timestamptz::timestamptz AT TIME ZONE \'UTC\') AND "orders__created_at_week" <= ($2::timestamptz::timestamptz AT TIME ZONE \'UTC\')) GROUP BY 1 ORDER BY 1 ASC LIMIT 10000',
      values: ['2019-11-01T00:00:00Z', '2019-11-30T23:59:59Z'],
      cacheKeyQueries: {
        renewalThreshold: 21600,
        queries: [['SELECT date_trunc(\'hour\', (NOW()::timestamptz AT TIME ZONE \'UTC\')) as current_hour', []]]
      },
      preAggregations: [{
        preAggregationsSchema: 'stb_pre_aggregations',
        tableName: 'stb_pre_aggregations.orders_number_and_count20191101',
        sql: ['SELECT\n      date_trunc(\'week\', ("orders".created_at::timestamptz AT TIME ZONE \'UTC\')) "orders__created_at_week", count("orders".id) "orders__count", sum("orders".number) "orders__number"\n    FROM\n      public.orders AS "orders"\n  WHERE ("orders".created_at >= $1::timestamptz AND "orders".created_at <= $2::timestamptz) GROUP BY 1', ['2019-11-01T00:00:00Z', '2019-11-30T23:59:59Z']],
        loadSql: ['CREATE TABLE stb_pre_aggregations.orders_number_and_count20191101 AS SELECT\n      date_trunc(\'week\', ("orders".created_at::timestamptz AT TIME ZONE \'UTC\')) "orders__created_at_week", count("orders".id) "orders__count", sum("orders".number) "orders__number"\n    FROM\n      public.orders AS "orders"\n  WHERE ("orders".created_at >= $1::timestamptz AND "orders".created_at <= $2::timestamptz) GROUP BY 1', ['2019-11-01T00:00:00Z', '2019-11-30T23:59:59Z']],
        invalidateKeyQueries: [['SELECT date_trunc(\'hour\', (NOW()::timestamptz AT TIME ZONE \'UTC\')) as current_hour', []]],
        dataSource: 'mockDriverUnloadWithoutTempTableSupport',
        external: true,
      }],
      cacheMode: 'must-revalidate',

      requestId: 'basic'
    };
    const promise = queryOrchestrator.fetchQuery(query);
    const result = await promise;
    expect(result.data[0]).toMatch(/orders_number_and_count20191101_kjypcoio_5yftl5il/);
  });

  test('streaming source tables are not dropped', async () => {
    streamingSourceMockDriver.now = 12345000;
    const query: TestQueryBody = {
      query: 'SELECT "orders__created_at_week" "orders__created_at_week", sum("orders__count") "orders__count" FROM (SELECT * FROM stb_pre_aggregations.orders_number_and_count20191101) as partition_union  WHERE ("orders__created_at_week" >= ($1::timestamptz::timestamptz AT TIME ZONE \'UTC\') AND "orders__created_at_week" <= ($2::timestamptz::timestamptz AT TIME ZONE \'UTC\')) GROUP BY 1 ORDER BY 1 ASC LIMIT 10000',
      values: ['2019-11-01T00:00:00Z', '2019-11-30T23:59:59Z'],
      cacheKeyQueries: {
        renewalThreshold: 21600,
        queries: [['SELECT date_trunc(\'hour\', (NOW()::timestamptz AT TIME ZONE \'UTC\')) as current_hour', []]]
      },
      preAggregations: [{
        preAggregationsSchema: 'stb_pre_aggregations',
        tableName: 'stb_pre_aggregations.orders_number_and_count20191101',
        sql: ['SELECT\n      date_trunc(\'week\', ("orders".created_at::timestamptz AT TIME ZONE \'UTC\')) "orders__created_at_week", count("orders".id) "orders__count", sum("orders".number) "orders__number"\n    FROM\n      public.orders AS "orders"\n  WHERE ("orders".created_at >= $1::timestamptz AND "orders".created_at <= $2::timestamptz) GROUP BY 1', ['2019-11-01T00:00:00Z', '2019-11-30T23:59:59Z']],
        loadSql: ['CREATE TABLE stb_pre_aggregations.orders_number_and_count20191101 AS SELECT\n      date_trunc(\'week\', ("orders".created_at::timestamptz AT TIME ZONE \'UTC\')) "orders__created_at_week", count("orders".id) "orders__count", sum("orders".number) "orders__number"\n    FROM\n      public.orders AS "orders"\n  WHERE ("orders".created_at >= $1::timestamptz AND "orders".created_at <= $2::timestamptz) GROUP BY 1', ['2019-11-01T00:00:00Z', '2019-11-30T23:59:59Z']],
        invalidateKeyQueries: [['SELECT date_trunc(\'hour\', (NOW()::timestamptz AT TIME ZONE \'UTC\')) as current_hour', []]],
        dataSource: 'streaming',
        external: true,
      }],
      cacheMode: 'must-revalidate',

      requestId: 'basic'
    };
    await queryOrchestrator.fetchQuery(query);
    expect(streamingSourceMockDriver.tables[0]).toMatch(/orders_number_and_count20191101_kjypcoio_5yftl5il/);
  });

  test('streaming receives stream offset', async () => {
    streamingSourceMockDriver.now = 12345000;
    const query: TestQueryBody = {
      query: 'SELECT "orders__created_at_week" "orders__created_at_week", sum("orders__count") "orders__count" FROM (SELECT * FROM stb_pre_aggregations.orders_number_and_count20191101) as partition_union  WHERE ("orders__created_at_week" >= ($1::timestamptz::timestamptz AT TIME ZONE \'UTC\') AND "orders__created_at_week" <= ($2::timestamptz::timestamptz AT TIME ZONE \'UTC\')) GROUP BY 1 ORDER BY 1 ASC LIMIT 10000',
      values: ['2019-11-01T00:00:00Z', '2019-11-30T23:59:59Z'],
      cacheKeyQueries: {
        renewalThreshold: 21600,
        queries: [['SELECT date_trunc(\'hour\', (NOW()::timestamptz AT TIME ZONE \'UTC\')) as current_hour', []]]
      },
      preAggregations: [{
        preAggregationsSchema: 'stb_pre_aggregations',
        tableName: 'stb_pre_aggregations.orders_number_and_count20191101',
        sql: ['SELECT\n      date_trunc(\'week\', ("orders".created_at::timestamptz AT TIME ZONE \'UTC\')) "orders__created_at_week", count("orders".id) "orders__count", sum("orders".number) "orders__number"\n    FROM\n      public.orders AS "orders"\n  WHERE ("orders".created_at >= $1::timestamptz AND "orders".created_at <= $2::timestamptz) GROUP BY 1', ['2019-11-01T00:00:00Z', '2019-11-30T23:59:59Z']],
        loadSql: ['CREATE TABLE stb_pre_aggregations.orders_number_and_count20191101 AS SELECT\n      date_trunc(\'week\', ("orders".created_at::timestamptz AT TIME ZONE \'UTC\')) "orders__created_at_week", count("orders".id) "orders__count", sum("orders".number) "orders__number"\n    FROM\n      public.orders AS "orders"\n  WHERE ("orders".created_at >= $1::timestamptz AND "orders".created_at <= $2::timestamptz) GROUP BY 1', ['2019-11-01T00:00:00Z', '2019-11-30T23:59:59Z']],
        invalidateKeyQueries: [['SELECT date_trunc(\'hour\', (NOW()::timestamptz AT TIME ZONE \'UTC\')) as current_hour', []]],
        dataSource: 'streaming',
        external: true,
        streamOffset: 'earliest'
      }],
      cacheMode: 'must-revalidate',

      requestId: 'basic'
    };
    await queryOrchestrator.fetchQuery(query);

    expect(streamingSourceMockDriver.loadPreAggregationIntoTableStreamOffset).toBe('earliest');
    expect(streamingSourceMockDriver.downloadTableStreamOffset).toBe('earliest');
  });

  test('streaming receives stream offset readOnly', async () => {
    streamingSourceMockDriver.now = 12345000;
    const query: TestQueryBody = {
      query: 'SELECT "orders__created_at_week" "orders__created_at_week", sum("orders__count") "orders__count" FROM (SELECT * FROM stb_pre_aggregations.orders_number_and_count20191101) as partition_union  WHERE ("orders__created_at_week" >= ($1::timestamptz::timestamptz AT TIME ZONE \'UTC\') AND "orders__created_at_week" <= ($2::timestamptz::timestamptz AT TIME ZONE \'UTC\')) GROUP BY 1 ORDER BY 1 ASC LIMIT 10000',
      values: ['2019-11-01T00:00:00Z', '2019-11-30T23:59:59Z'],
      cacheKeyQueries: {
        renewalThreshold: 21600,
        queries: [['SELECT date_trunc(\'hour\', (NOW()::timestamptz AT TIME ZONE \'UTC\')) as current_hour', []]]
      },
      preAggregations: [{
        preAggregationsSchema: 'stb_pre_aggregations',
        tableName: 'stb_pre_aggregations.orders_number_and_count20191101',
        sql: ['SELECT\n      date_trunc(\'week\', ("orders".created_at::timestamptz AT TIME ZONE \'UTC\')) "orders__created_at_week", count("orders".id) "orders__count", sum("orders".number) "orders__number"\n    FROM\n      public.orders AS "orders"\n  WHERE ("orders".created_at >= $1::timestamptz AND "orders".created_at <= $2::timestamptz) GROUP BY 1', ['2019-11-01T00:00:00Z', '2019-11-30T23:59:59Z']],
        loadSql: ['CREATE TABLE stb_pre_aggregations.orders_number_and_count20191101 AS SELECT\n      date_trunc(\'week\', ("orders".created_at::timestamptz AT TIME ZONE \'UTC\')) "orders__created_at_week", count("orders".id) "orders__count", sum("orders".number) "orders__number"\n    FROM\n      public.orders AS "orders"\n  WHERE ("orders".created_at >= $1::timestamptz AND "orders".created_at <= $2::timestamptz) GROUP BY 1', ['2019-11-01T00:00:00Z', '2019-11-30T23:59:59Z']],
        invalidateKeyQueries: [['SELECT date_trunc(\'hour\', (NOW()::timestamptz AT TIME ZONE \'UTC\')) as current_hour', []]],
        dataSource: 'streaming',
        external: true,
        streamOffset: 'earliest',
        readOnly: true
      }],
      cacheMode: 'must-revalidate',

      requestId: 'basic'
    };
    await queryOrchestrator.fetchQuery(query);

    expect(streamingSourceMockDriver.downloadTableStreamOffset).toBe('earliest');
  });

  test('drop without touch does not affect tables in progress', async () => {
    const firstQuery = queryOrchestratorDropWithoutTouch.fetchQuery({
      query: 'SELECT * FROM stb_pre_aggregations.orders_delay_d20181102',
      values: [],
      cacheKeyQueries: {
        renewalThreshold: 21600,
        queries: []
      },
      preAggregations: [{
        preAggregationsSchema: 'stb_pre_aggregations',
        tableName: 'stb_pre_aggregations.orders_delay_d20181102',
        loadSql: ['CREATE TABLE stb_pre_aggregations.orders_d20181102 AS SELECT * FROM public.orders_delay', []],
        invalidateKeyQueries: [['SELECT 2', []]]
      }],
      requestId: 'drop without touch does not affect tables in progress'
    });
    const promises = [firstQuery];

    for (let i = 0; i < 10; i++) {
      promises.push(queryOrchestratorDropWithoutTouch.fetchQuery({
        query: `SELECT * FROM stb_pre_aggregations.orders_d201811${i}`,
        values: [],
        cacheKeyQueries: {
          renewalThreshold: 21600,
          queries: []
        },
        preAggregations: [{
          preAggregationsSchema: 'stb_pre_aggregations',
          tableName: `stb_pre_aggregations.orders_d201811${i}`,
          loadSql: [`CREATE TABLE stb_pre_aggregations.orders_d201811${i} AS SELECT * FROM public.orders`, []],
          invalidateKeyQueries: [['SELECT 2', []]]
        }],
        requestId: 'drop without touch does not affect tables in progress'
      }));
    }
    await Promise.all(promises);
    expect(mockDriver.tables).toContainEqual(expect.stringMatching(/orders_delay/));
  });

  test('streaming simple', async () => {
    const query = (id: number): TestQueryBody => ({
      query: `SELECT * FROM stb_pre_aggregations.orders_d WHERE id = ${id}`,
      values: [],
      cacheKeyQueries: {
        queries: []
      },
      preAggregations: [],
      requestId: 'streaming simple',
      persistent: true,
      aliasNameToMember: {
        query: 'Foo.query'
      }
    });
    await Promise.all([
      queryOrchestrator.fetchQuery(query(1)),
      queryOrchestrator.fetchQuery(query(2)),
      queryOrchestrator.fetchQuery(query(3)),
      queryOrchestrator.fetchQuery(query(4)),
    ].map(async streamPromise => {
      const stream = await streamPromise;
      const data = await new Promise<Record<string, unknown>>((resolve, reject) => {
        stream.on('data', (row: Record<string, unknown>) => {
          resolve(row);
        });
        stream.on('error', (err: Error) => {
          reject(err);
        });
      });
      expect(data['Foo.query']).toMatch(/orders_d/);
    }));
  });

  test('streaming two nodes', async () => {
    // A persistent stream on a node which didn't free the slot starts on its `Continue wait` retry,
    // so a short timeout keeps the test fast.
    const redisPrefix = `ORCHESTRATOR_TEST_${testCount++}`;
    const streamingNode = (processUid: string) => new TestQueryOrchestrator(
      redisPrefix,
      () => asDriver(mockDriver),
      testLogger,
      {
        continueWaitTimeout: 1,
        queryCacheOptions: {
          queueOptions: () => ({
            concurrency: 2,
            processUid,
          }),
        },
      }
    );
    const streamingNode1 = streamingNode('p1');
    const streamingNode2 = streamingNode('p2');
    const query = (id: number): TestQueryBody => ({
      query: `SELECT * FROM stb_pre_aggregations.orders_d WHERE id = ${id}`,
      values: [],
      cacheKeyQueries: {
        queries: []
      },
      preAggregations: [],
      requestId: 'streaming simple',
      persistent: true,
      aliasNameToMember: {
        query: 'Foo.query'
      }
    });
    await Promise.all([
      fetchLongPolling(streamingNode1, query(1)),
      fetchLongPolling(streamingNode1, query(2)),
      fetchLongPolling(streamingNode2, query(3)),
      fetchLongPolling(streamingNode2, query(4)),
    ].map(async streamPromise => {
      const stream = await streamPromise;
      const data = await new Promise<Record<string, unknown>>((resolve, reject) => {
        stream.on('data', (row: Record<string, unknown>) => {
          resolve(row);
        });
        stream.on('error', (err: Error) => {
          reject(err);
        });
      });
      expect(data['Foo.query']).toMatch(/orders_d/);
    }));
  }, 5000);

  test('streaming with a driver without stream()', async () => {
    const orchestrator = new TestQueryOrchestrator(
      `ORCHESTRATOR_TEST_${testCount++}`,
      // The handler reports the failure as an `error` event on the returned stream, so the client
      // must not be ready before the caller has subscribed, as with a real connection.
      async () => {
        await pausePromise(100);
        return asDriver(new NoStreamMockDriver());
      },
      testLogger,
      {
        queryCacheOptions: {
          queueOptions: () => ({
            concurrency: 1,
          }),
        },
      }
    );

    try {
      const stream = await orchestrator.fetchQuery({
        query: 'SELECT 1',
        values: [],
        cacheKeyQueries: {
          queries: []
        },
        preAggregations: [],
        requestId: 'streaming without stream()',
        persistent: true,
      });

      await expect(new Promise((resolve, reject) => {
        stream.on('data', resolve);
        stream.on('error', reject);
      })).rejects.toThrow('NoStreamMockDriver does not implement streaming: stream() method is missing');
    } finally {
      await orchestrator.cleanup();
    }
  });

  test('drop lock', async () => {
    mockDriver.tablesDropDelay = 300;

    for (let i = 0; i < 10; i++) {
      const promises = [];

      for (let j = 0; j < 10; j++) {
        // eslint-disable-next-line no-loop-func
        promises.push((async () => {
          await mockDriver.delay(100 * j);
          await queryOrchestratorDropWithoutTouch.fetchQuery({
            query: `SELECT * FROM stb_pre_aggregations.orders_d2018110${j}`,
            values: [],
            cacheKeyQueries: {
              renewalThreshold: 21600,
              queries: []
            },
            preAggregations: [{
              preAggregationsSchema: 'stb_pre_aggregations',
              tableName: `stb_pre_aggregations.orders_d2018110${j}`,
              loadSql: [`CREATE TABLE stb_pre_aggregations.orders_d2018110${j} AS SELECT * FROM public.orders_d`, []],
              invalidateKeyQueries: [['SELECT NOW()', [], {
                renewalThreshold: 0.001
              }]],
              external: true,
            }],
            requestId: `drop lock ${i}-${j}`
          });
        })());
      }

      await Promise.all(promises);

      await mockDriver.delay(200);
    }
    // expect(mockDriver.tables).toContainEqual(expect.stringMatching(/orders_delay/));
  });

  describe('shared pre-aggregation orchestrator id', () => {
    let sharedTestCount = 1;

    const preAggregation = (name: string, refreshKeySql: string = 'SELECT 1'): TestQueryBody['preAggregations'][number] => ({
      preAggregationsSchema: 'stb_pre_aggregations',
      tableName: `stb_pre_aggregations.${name}`,
      loadSql: [`CREATE TABLE stb_pre_aggregations.${name} AS SELECT * FROM public.orders`, []],
      invalidateKeyQueries: [[refreshKeySql, []]],
    });

    const query = (name: string, refreshKeySql?: string): TestQueryBody => ({
      query: `SELECT * FROM stb_pre_aggregations.${name}`,
      values: [],
      cacheKeyQueries: {
        renewalThreshold: 21600,
        queries: [],
      },
      preAggregations: [preAggregation(name, refreshKeySql)],
      requestId: `shared pre-aggregation orchestrator id ${name}`,
    });

    // Each app has its own orchestrator id, so its own query cache and queue, and only the
    // pre-aggregation id is shared, as `contextToPreAggregationOrchestratorId` sets it up
    const createApp = (orchestratorId: string, preAggregationsRedisPrefix?: string, touchTablePersistTime = 3600) => new TestQueryOrchestrator(
      orchestratorId,
      () => asDriver(mockDriver),
      testLogger,
      {
        preAggregationsRedisPrefix,
        queryCacheOptions: {
          queueOptions: () => ({ concurrency: 2 }),
        },
        preAggregationsOptions: {
          queueOptions: () => ({ executionTimeout: 2, concurrency: 2 }),
          dropPreAggregationsWithoutTouch: true,
          touchTablePersistTime,
          usedTablePersistTime: 1,
        },
      },
    );

    let apps: TestQueryOrchestrator[] = [];

    const createApps = (shared: boolean) => {
      const id = sharedTestCount++;
      const preAggregationsRedisPrefix = shared ? `SHARED_PRE_AGG_${id}` : undefined;
      apps = [
        createApp(`APP_A_${id}`, preAggregationsRedisPrefix),
        createApp(`APP_B_${id}`, preAggregationsRedisPrefix),
      ];
      return apps;
    };

    afterEach(async () => {
      await Promise.all(apps.map(app => app.cleanup()));
      apps = [];
    });

    test('every pre-aggregation key but the refresh end is shared', async () => {
      const [appA, appB] = createApps(true);
      const tableName = 'stb_pre_aggregations.orders_shared_keys';

      await appA.getPreAggregations().addTableUsed(tableName);
      await appA.getPreAggregations().updateLastTouch(tableName);
      await appA.getPreAggregations().updatePreAggBackoff(tableName, { backoffMultiplier: 2, nextTimestamp: new Date(0) });
      await appA.getPreAggregations().setPreAggregationBuildStatus(tableName, { status: 'building', startedAt: 1 } as never);

      expect(await appB.getPreAggregations().tablesUsed()).toContain(tableName);
      expect(await appB.getPreAggregations().tablesTouched()).toContain(tableName);
      expect(await appB.getPreAggregations().getPreAggBackoff(tableName)).toMatchObject({ backoffMultiplier: 2 });
      expect(await appB.getPreAggregations().getPreAggregationBuildStatus(tableName)).toMatchObject({ status: 'building' });
    });

    test('the refresh end stays per orchestrator', async () => {
      const [appA, appB] = createApps(true);

      // App A's finished refresh says nothing about the tables app B's refresh still has to touch
      await appA.getPreAggregations().updateRefreshEndReached();

      expect(await appA.getPreAggregations().getRefreshEndReached()).toBeTruthy();
      expect(await appB.getPreAggregations().getRefreshEndReached()).toBeFalsy();
    });

    test('the refresh end waits for every orchestrator that refreshes', async () => {
      const [appA, appB] = createApps(true);

      await appB.markRefreshActive();
      await appA.markRefreshActive();
      await appA.updateRefreshEndReached();

      // App B refreshes but hasn't finished, so its tables may not be touched yet
      expect(await appA.getPreAggregations().getRefreshEndReached()).toBeFalsy();

      await appB.updateRefreshEndReached();

      expect(await appA.getPreAggregations().getRefreshEndReached()).toBeTruthy();
      expect(await appB.getPreAggregations().getRefreshEndReached()).toBeTruthy();
    });

    test('the refresh active mark outlives a touch timeout shorter than its interval', async () => {
      const sharedId = `SHARED_PRE_AGG_${sharedTestCount++}`;
      const appA = createApp(`APP_A_${sharedTestCount++}`, sharedId);
      // A one second touch timeout, so the mark lives one second
      const appB = createApp(`APP_B_${sharedTestCount++}`, sharedId, 1);
      apps.push(appA, appB);

      await appA.updateRefreshEndReached();

      for (let i = 0; i < 3; i++) {
        await appB.markRefreshActive();
        await mockDriver.delay(600);
      }

      // App B kept refreshing for longer than its mark lives, without finishing
      expect(await appA.getPreAggregations().getRefreshEndReached()).toBeFalsy();
    });

    test('an orchestrator id with a colon keeps a key Cube Store can list', async () => {
      const sharedId = `SHARED_PRE_AGG_${sharedTestCount++}`;
      const appA = createApp(`APP_A_${sharedTestCount++}`, sharedId);
      const appB = createApp(`tenant:v2_${sharedTestCount++}`, sharedId);
      apps.push(appA, appB);

      await appB.markRefreshActive();
      await appA.updateRefreshEndReached();

      expect(await appA.getPreAggregations().getRefreshEndReached()).toBeFalsy();

      // Cube Store lists a key under the part before its last `:`, which has to be the catalog's
      const activeKeys = await appB.getPreAggregationsQueryCache().getCacheDriver()
        .keysStartingWith(`${sharedId}#SQL_PRE_AGGREGATIONS_REFRESH_ACTIVE:`);
      expect(activeKeys).toHaveLength(1);
      expect(activeKeys[0].slice(activeKeys[0].lastIndexOf(':'))).toEqual(
        `:${encodeURIComponent(`tenant:v2_${sharedTestCount - 1}`)}`
      );

      await appB.updateRefreshEndReached();

      expect(await appA.getPreAggregations().getRefreshEndReached()).toBeTruthy();
    });

    test('an app whose orchestrator id is the shared id waits for the others too', async () => {
      const sharedId = `SHARED_PRE_AGG_${sharedTestCount++}`;
      const appA = createApp(sharedId, sharedId);
      const appB = createApp(`APP_B_${sharedTestCount++}`, sharedId);
      apps.push(appA, appB);

      // App A keeps one cache, as its pre-aggregation prefix is its own
      expect(appA.getPreAggregationsQueryCache()).toBe(appA.getQueryCache());

      await appB.markRefreshActive();
      await appA.markRefreshActive();
      await appA.updateRefreshEndReached();

      expect(await appA.getPreAggregations().getRefreshEndReached()).toBeFalsy();

      await appB.updateRefreshEndReached();

      expect(await appA.getPreAggregations().getRefreshEndReached()).toBeTruthy();
      expect(await appB.getPreAggregations().getRefreshEndReached()).toBeTruthy();
    });

    test('cleanup keeps untouched tables until every refreshing app finished its refresh', async () => {
      const [appA, appB] = createApps(true);
      const builder = createApp(`APP_BUILDER_${sharedTestCount++}`);
      apps.push(builder);

      // A table of app B that app B's refresh hasn't touched under the shared id yet
      await fetchLongPolling(builder, query('orders_of_b'));
      const tableOfB = mockDriver.tables.find(t => t.includes('orders_of_b'));

      await appB.markRefreshActive();
      await appA.updateRefreshEndReached();
      await fetchLongPolling(appA, query('orders_built_by_a'));

      expect(mockDriver.tables).toContain(tableOfB);

      await appB.updateRefreshEndReached();
      await fetchLongPolling(appA, query('orders_built_by_a_again'));

      expect(mockDriver.tables).not.toContain(tableOfB);
    });

    test('pre-aggregation keys stay per orchestrator by default', async () => {
      const [appA, appB] = createApps(false);
      const tableName = 'stb_pre_aggregations.orders_own_keys';

      const activeMarks = async () => (await appA.getQueryCache().getCacheDriver().keysStartingWith(''))
        .filter(key => key.includes('#SQL_PRE_AGGREGATIONS_REFRESH_ACTIVE:'));
      const activeMarksBefore = await activeMarks();

      await appA.getPreAggregations().updateLastTouch(tableName);
      await appA.markRefreshActive();
      await appA.getPreAggregations().updateRefreshEndReached();

      expect(await appB.getPreAggregations().tablesTouched()).not.toContain(tableName);
      expect(await appB.getPreAggregations().getRefreshEndReached()).toBeFalsy();
      // Nothing shares its cache, so nothing waits for it
      expect(await activeMarks()).toEqual(activeMarksBefore);
    });

    test('cleanup keeps a table that another app touched', async () => {
      const [appA, appB] = createApps(true);
      // Built by an app outside the shared id, so nothing but app A's touch keeps it
      const builder = createApp(`APP_BUILDER_${sharedTestCount++}`);
      apps.push(builder);

      await fetchLongPolling(builder, query('orders_touched_by_a'));
      await fetchLongPolling(builder, query('orders_touched_by_nobody'));

      const touchedByA = mockDriver.tables.find(t => t.includes('orders_touched_by_a'));
      expect(touchedByA).toBeDefined();
      expect(mockDriver.tables).toContainEqual(expect.stringMatching(/orders_touched_by_nobody/));

      await appA.getPreAggregations().updateLastTouch(touchedByA);
      await appB.updateRefreshEndReached();

      // App B's build drops the orphaned tables of the shared schema
      await fetchLongPolling(appB, query('orders_built_by_b'));

      expect(mockDriver.tables).toContain(touchedByA);
      expect(mockDriver.tables).toContainEqual(expect.stringMatching(/orders_built_by_b/));
      expect(mockDriver.tables).not.toContainEqual(expect.stringMatching(/orders_touched_by_nobody/));
    });

    test('the queues of the pre-aggregation cache are reconciled, cancelled and cleaned up', async () => {
      const [appA] = createApps(true);
      const preAggregationsQueryCache = appA.getPreAggregationsQueryCache();
      expect(preAggregationsQueryCache).not.toBe(appA.getQueryCache());

      const queue = await preAggregationsQueryCache.getQueue('default');
      const cancelledQuery = { requestId: 'shared-pre-aggregation-request' } as never;
      const reconcileQueue = jest.spyOn(queue, 'reconcileQueue');
      jest.spyOn(queue, 'cancelQueryByRequestId').mockResolvedValue([cancelledQuery]);
      const cleanup = jest.spyOn(preAggregationsQueryCache, 'cleanup');

      await appA.forceReconcile('default');
      expect(reconcileQueue).toHaveBeenCalled();

      expect(await appA.cancelQueryByRequestId('shared-pre-aggregation-request')).toContain(cancelledQuery);

      await appA.cleanup();
      expect(cleanup).toHaveBeenCalled();
    });

    test('pre-aggregations use the query cache without a separate id', async () => {
      const [appA] = createApps(false);

      expect(appA.getPreAggregationsQueryCache()).toBe(appA.getQueryCache());
    });

    test('refresh key results are shared', async () => {
      const [appA, appB] = createApps(true);
      const refreshKeySql = 'SELECT shared_refresh_key';
      const refreshKeyRuns = () => mockDriver.executedQueries.filter(q => JSON.stringify(q).includes(refreshKeySql)).length;

      await fetchLongPolling(appA, query('orders_shared_refresh_key', refreshKeySql));
      const runsAfterA = refreshKeyRuns();
      expect(runsAfterA).toBeGreaterThan(0);

      await fetchLongPolling(appB, query('orders_shared_refresh_key', refreshKeySql));

      expect(refreshKeyRuns()).toEqual(runsAfterA);
    });
  });

  describe('Data Source Metadata Methods', () => {
    let metadataOrchestrator: TestQueryOrchestrator;
    let metadataMockDriver: MockDriver;

    beforeEach(() => {
      metadataMockDriver = new MockDriver();

      // Mock metadata methods
      metadataMockDriver.getSchemas = jest.fn().mockResolvedValue([
        { schema_name: 'public' },
        { schema_name: 'analytics' },
        { schema_name: 'staging' }
      ]);

      metadataMockDriver.getTablesForSpecificSchemas = jest.fn().mockImplementation((schemas: QuerySchemasResult[]) => {
        const tables: QueryTablesResult[] = [];
        schemas.forEach(schema => {
          if (schema.schema_name === 'public') {
            tables.push(
              { schema_name: 'public', table_name: 'users' },
              { schema_name: 'public', table_name: 'orders' },
              { schema_name: 'public', table_name: 'products' }
            );
          } else if (schema.schema_name === 'analytics') {
            tables.push(
              { schema_name: 'analytics', table_name: 'user_metrics' },
              { schema_name: 'analytics', table_name: 'sales_summary' }
            );
          }
        });
        return Promise.resolve(tables);
      });

      metadataMockDriver.getColumnsForSpecificTables = jest.fn().mockImplementation((tables: QueryTablesResult[]) => {
        const columns: QueryColumnsResult[] = [];
        tables.forEach(table => {
          if (table.table_name === 'users') {
            columns.push(
              {
                schema_name: 'public',
                table_name: 'users',
                column_name: 'id',
                data_type: 'integer',
                attributes: ['PRIMARY_KEY']
              },
              {
                schema_name: 'public',
                table_name: 'users',
                column_name: 'name',
                data_type: 'varchar',
                attributes: []
              },
              {
                schema_name: 'public',
                table_name: 'users',
                column_name: 'email',
                data_type: 'varchar',
                attributes: ['UNIQUE']
              }
            );
          } else if (table.table_name === 'orders') {
            columns.push(
              {
                schema_name: 'public',
                table_name: 'orders',
                column_name: 'id',
                data_type: 'integer',
                attributes: ['PRIMARY_KEY']
              },
              {
                schema_name: 'public',
                table_name: 'orders',
                column_name: 'user_id',
                data_type: 'integer',
                attributes: [],
                foreign_keys: [{ target_table: 'users', target_column: 'id' }]
              },
              {
                schema_name: 'public',
                table_name: 'orders',
                column_name: 'total',
                data_type: 'decimal',
                attributes: []
              }
            );
          }
        });
        return Promise.resolve(columns);
      });

      const driverFactory = () => asDriver(metadataMockDriver);

      metadataOrchestrator = new TestQueryOrchestrator(
        'ORCHESTRATOR_TEST_METADATA',
        driverFactory,
        testLogger,
        {
          cacheAndQueueDriver: 'memory',
          continueWaitTimeout: 5,
          queryCacheOptions: {
            queueOptions: () => ({
              concurrency: 2,
              processUid: 'metadata_test',
            }),
          },
          preAggregationsOptions: {
            queueOptions: () => ({
              concurrency: 2,
              processUid: 'metadata_test',
            }),
          },
        }
      );

      jest.clearAllMocks();

      // The memory cache store is module-level, so it outlives the orchestrator.
      const cacheDriver = metadataOrchestrator.getQueryCache().getCacheDriver();
      if (!(cacheDriver instanceof LocalCacheDriver)) {
        throw new Error('Expected the memory cache driver');
      }
      cacheDriver.reset();
    });

    afterEach(async () => {
      await metadataOrchestrator.cleanup();
    });

    describe('queryDataSourceSchemas', () => {
      test('should query and cache schemas for default datasource', async () => {
        const result = await metadataOrchestrator.queryDataSourceSchemas();

        expect(result).toEqual([
          { schema_name: 'public' },
          { schema_name: 'analytics' },
          { schema_name: 'staging' }
        ]);
      });

      test('should query schemas for specific datasource', async () => {
        const result = await metadataOrchestrator.queryDataSourceSchemas('custom');

        expect(result).toEqual([
          { schema_name: 'public' },
          { schema_name: 'analytics' },
          { schema_name: 'staging' }
        ]);
      });

      test('should use cache when syncJobId is provided', async () => {
        // First call with syncJobId
        await metadataOrchestrator.queryDataSourceSchemas('default', { syncJobId: 'job-123' });

        // Clear the mock calls
        jest.mocked(metadataMockDriver.getSchemas).mockClear();

        // Second call with same syncJobId should use cache
        const result = await metadataOrchestrator.queryDataSourceSchemas('default', { syncJobId: 'job-123' });

        expect(result).toEqual([
          { schema_name: 'public' },
          { schema_name: 'analytics' },
          { schema_name: 'staging' }
        ]);

        // Verify driver wasn't called again
        expect(metadataMockDriver.getSchemas).not.toHaveBeenCalled();
      });

      test('should refresh when syncJobId is not provided', async () => {
        // First call
        await metadataOrchestrator.queryDataSourceSchemas();
        // Second call without syncJobId should refresh
        await metadataOrchestrator.queryDataSourceSchemas();

        // Driver should be called twice
        expect(metadataMockDriver.getSchemas).toHaveBeenCalledTimes(2);
      });

      test('should pass requestId option', async () => {
        const requestId = 'test-request-123';
        await metadataOrchestrator.queryDataSourceSchemas('default', { requestId });

        expect(metadataMockDriver.getSchemas).toHaveBeenCalledTimes(1);
      });
    });

    describe('queryTablesForSchemas', () => {
      test('should query tables for given schemas', async () => {
        const schemas = [
          { schema_name: 'public' },
          { schema_name: 'analytics' }
        ];

        const result = await metadataOrchestrator.queryTablesForSchemas(schemas);

        expect(result).toEqual([
          { schema_name: 'public', table_name: 'users' },
          { schema_name: 'public', table_name: 'orders' },
          { schema_name: 'public', table_name: 'products' },
          { schema_name: 'analytics', table_name: 'user_metrics' },
          { schema_name: 'analytics', table_name: 'sales_summary' }
        ]);
        expect(metadataMockDriver.getTablesForSpecificSchemas).toHaveBeenCalledWith(schemas);
      });

      test('should use cache when syncJobId is provided', async () => {
        const schemas = [{ schema_name: 'public' }];

        // First call with syncJobId - will execute and store in cache
        await metadataOrchestrator.queryTablesForSchemas(schemas, 'default', { syncJobId: 'job-123' });

        // Add a delay to ensure the first query has completed and cached its result
        await new Promise(resolve => setTimeout(resolve, 100));

        // Clear the mock calls
        jest.mocked(metadataMockDriver.getTablesForSpecificSchemas).mockClear();

        // Create equivalent but different object instance
        // Our hash function should handle this correctly
        const schemas2 = [{ schema_name: 'public' }];

        // Second call with same syncJobId should use cache
        const result = await metadataOrchestrator.queryTablesForSchemas(schemas2, 'default', { syncJobId: 'job-123' });

        expect(result).toEqual([
          { schema_name: 'public', table_name: 'users' },
          { schema_name: 'public', table_name: 'orders' },
          { schema_name: 'public', table_name: 'products' }
        ]);

        // Verify driver wasn't called again
        expect(metadataMockDriver.getTablesForSpecificSchemas).not.toHaveBeenCalled();
      });

      test('should handle empty schema list', async () => {
        const result = await metadataOrchestrator.queryTablesForSchemas([]);

        expect(result).toEqual([]);
        expect(metadataMockDriver.getTablesForSpecificSchemas).toHaveBeenCalledWith([]);
      });

      test('should refresh when syncJobId is not provided', async () => {
        const schemas = [{ schema_name: 'public' }];

        await metadataOrchestrator.queryTablesForSchemas(schemas);
        await metadataOrchestrator.queryTablesForSchemas(schemas);

        expect(metadataMockDriver.getTablesForSpecificSchemas).toHaveBeenCalledTimes(2);
      });
    });

    describe('queryColumnsForTables', () => {
      test('should query columns for given tables', async () => {
        const tables = [
          { schema_name: 'public', table_name: 'users' },
          { schema_name: 'public', table_name: 'orders' }
        ];

        const result = await metadataOrchestrator.queryColumnsForTables(tables);

        expect(result).toEqual([
          {
            schema_name: 'public',
            table_name: 'users',
            column_name: 'id',
            data_type: 'integer',
            attributes: ['PRIMARY_KEY']
          },
          {
            schema_name: 'public',
            table_name: 'users',
            column_name: 'name',
            data_type: 'varchar',
            attributes: []
          },
          {
            schema_name: 'public',
            table_name: 'users',
            column_name: 'email',
            data_type: 'varchar',
            attributes: ['UNIQUE']
          },
          {
            schema_name: 'public',
            table_name: 'orders',
            column_name: 'id',
            data_type: 'integer',
            attributes: ['PRIMARY_KEY']
          },
          {
            schema_name: 'public',
            table_name: 'orders',
            column_name: 'user_id',
            data_type: 'integer',
            attributes: [],
            foreign_keys: [{ target_table: 'users', target_column: 'id' }]
          },
          {
            schema_name: 'public',
            table_name: 'orders',
            column_name: 'total',
            data_type: 'decimal',
            attributes: []
          }
        ]);
        expect(metadataMockDriver.getColumnsForSpecificTables).toHaveBeenCalledWith(tables);
      });

      test('should use cache when syncJobId is provided', async () => {
        const tables = [{ schema_name: 'public', table_name: 'users' }];

        // First call with syncJobId - will execute and store in cache
        await metadataOrchestrator.queryColumnsForTables(tables, 'default', { syncJobId: 'job-123' });

        // Add a delay to ensure the first query has completed and cached its result
        await new Promise(resolve => setTimeout(resolve, 100));

        // Clear the mock calls
        jest.mocked(metadataMockDriver.getColumnsForSpecificTables).mockClear();

        // Create equivalent but different object instance
        // Our hash function should handle this correctly
        const tables2 = [{ schema_name: 'public', table_name: 'users' }];

        // Second call with same syncJobId should use cache
        const result = await metadataOrchestrator.queryColumnsForTables(tables2, 'default', { syncJobId: 'job-123' });

        expect(result).toEqual([
          {
            schema_name: 'public',
            table_name: 'users',
            column_name: 'id',
            data_type: 'integer',
            attributes: ['PRIMARY_KEY']
          },
          {
            schema_name: 'public',
            table_name: 'users',
            column_name: 'name',
            data_type: 'varchar',
            attributes: []
          },
          {
            schema_name: 'public',
            table_name: 'users',
            column_name: 'email',
            data_type: 'varchar',
            attributes: ['UNIQUE']
          }
        ]);

        // Verify driver wasn't called again
        expect(metadataMockDriver.getColumnsForSpecificTables).not.toHaveBeenCalled();
      });

      test('should handle empty table list', async () => {
        const result = await metadataOrchestrator.queryColumnsForTables([]);

        expect(result).toEqual([]);
        expect(metadataMockDriver.getColumnsForSpecificTables).toHaveBeenCalledWith([]);
      });

      test('should refresh when syncJobId is not provided', async () => {
        const tables = [{ schema_name: 'public', table_name: 'users' }];

        await metadataOrchestrator.queryColumnsForTables(tables);
        await metadataOrchestrator.queryColumnsForTables(tables);

        expect(metadataMockDriver.getColumnsForSpecificTables).toHaveBeenCalledTimes(2);
      });
    });

    describe('Integration Tests', () => {
      test('should handle full metadata workflow', async () => {
        // Query schemas
        const schemas = await metadataOrchestrator.queryDataSourceSchemas();
        expect(schemas).toHaveLength(3);

        // Query tables for specific schemas
        const publicSchema = schemas.filter(s => s.schema_name === 'public');
        const tables = await metadataOrchestrator.queryTablesForSchemas(publicSchema);
        expect(tables).toHaveLength(3);

        // Query columns for specific tables
        const userTable = tables.filter(t => t.table_name === 'users');
        const columns = await metadataOrchestrator.queryColumnsForTables(userTable);
        expect(columns).toHaveLength(3);
        expect(columns[0].column_name).toBe('id');
        expect(columns[0].data_type).toBe('integer');
        expect(columns[0].attributes).toContain('PRIMARY_KEY');
      });

      test('should handle concurrent metadata requests', async () => {
        const schemas = [{ schema_name: 'public' }];

        // Make concurrent requests
        const promises = [
          metadataOrchestrator.queryDataSourceSchemas(),
          metadataOrchestrator.queryDataSourceSchemas(),
          metadataOrchestrator.queryTablesForSchemas(schemas),
          metadataOrchestrator.queryTablesForSchemas(schemas)
        ];

        const results = await Promise.all(promises);

        // All requests should return the same data
        expect(results[0]).toEqual(results[1]);
        expect(results[2]).toEqual(results[3]);
      });

      test('should handle error scenarios gracefully', async () => {
        // Mock driver error
        jest.mocked(metadataMockDriver.getSchemas).mockRejectedValueOnce(new Error('Database connection failed'));

        await expect(metadataOrchestrator.queryDataSourceSchemas()).rejects.toThrow('Database connection failed');

        // Should retry on next call
        jest.mocked(metadataMockDriver.getSchemas).mockResolvedValueOnce([{ schema_name: 'recovered' }]);
        const result = await metadataOrchestrator.queryDataSourceSchemas();
        expect(result).toEqual([{ schema_name: 'recovered' }]);
      });
    });
  });
});
