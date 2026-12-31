import { BaseDriver, QueryKey, QueryStageStateResponse, QueuePriority, TableStructure } from '@cubejs-backend/base-driver';
import { DriverFactory } from './DriverFactory';
import { QueryQueue } from './QueryQueue';
import { QueryCache, QueryWithParams, REFRESH_KEY_CACHE_TTL_SECONDS } from './QueryCache';
import {
  PreAggregationDescription,
  PreAggregations,
  RefreshGroupKeyDescription,
  RefreshGroupSnapshot,
  TableCacheEntry,
  tablesToVersionEntries,
  VersionEntriesObj,
  VersionEntry
} from './PreAggregations';

type TablesClient = BaseDriver & {
  getPrefixTablesQuery?: (schemaName: string, tablePrefixes: string[]) => Promise<TableCacheEntry[]>,
};

type PreAggregationLoadCacheOptions = {
  requestId?: string,
  dataSource: string,
  tablePrefixes?: string[],
  // Shared by a query's load caches, so all of them read one version of a group's snapshot
  refreshGroupSnapshots?: { [redisKey: string]: Promise<RefreshGroupSnapshot | null> },
};

export class PreAggregationLoadCache {
  private readonly driverFactory: DriverFactory;

  private readonly queryCache: QueryCache;

  private readonly preAggregations: PreAggregations;

  private readonly queryResults: { [memoKey: string]: unknown };

  private readonly externalDriverFactory: DriverFactory;

  private readonly requestId: string;

  private versionEntries: { [redisKey: string]: Promise<VersionEntriesObj> };

  private tables: { [redisKey: string]: TableCacheEntry[] };

  private tableColumnTypes: { [cacheKey: string]: { [tableName: string]: TableStructure } };

  protected refreshGroupSnapshots: { [redisKey: string]: Promise<RefreshGroupSnapshot | null> };

  // TODO this is in memory cache structure as well however it depends on
  // data source only and load cache is per data source for now.
  // Make it per data source key in case load cache scope is broaden.
  private queryStageState: QueryStageStateResponse;

  private readonly dataSource: string;

  private readonly tablePrefixes: string[] | null;

  public constructor(
    clientFactory: DriverFactory,
    queryCache: QueryCache,
    preAggregations: PreAggregations,
    options: PreAggregationLoadCacheOptions = { dataSource: 'default' }
  ) {
    this.dataSource = options.dataSource;
    this.driverFactory = clientFactory;
    this.queryCache = queryCache;
    this.preAggregations = preAggregations;
    this.queryResults = {};
    this.externalDriverFactory = preAggregations.externalDriverFactory;
    this.requestId = options.requestId;
    this.tablePrefixes = options.tablePrefixes;
    this.versionEntries = {};
    this.tables = {};
    this.tableColumnTypes = {};
    this.refreshGroupSnapshots = options.refreshGroupSnapshots || {};
  }

  protected async tablesFromCache(preAggregation: PreAggregationDescription, forceRenew: boolean = false): Promise<TableCacheEntry[]> {
    let tables: TableCacheEntry[] = forceRenew ? null : await this.queryCache.getCacheDriver().get(this.tablesCachePrefixKey(preAggregation));
    if (!tables) {
      tables = await this.preAggregations.getLoadCacheQueue(this.dataSource).executeInQueue(
        'query',
        `Fetch tables for ${preAggregation.preAggregationsSchema}`,
        {
          preAggregation, requestId: this.requestId
        },
        0,
        { requestId: this.requestId }
      );
    }
    return tables;
  }

  public async fetchTables(preAggregation: PreAggregationDescription) {
    if (preAggregation.external && !this.externalDriverFactory) {
      throw new Error('externalDriverFactory is not provided. Please use CUBEJS_DEV_MODE=true or provide Cube Store connection env variables for production usage.');
    }

    const newTables = await this.fetchTablesNoCache(preAggregation);
    await this.queryCache.getCacheDriver().set(
      this.tablesCachePrefixKey(preAggregation),
      newTables,
      this.preAggregations.options.preAggregationsSchemaCacheExpire || 60 * 60
    );
    return newTables;
  }

  private async fetchTablesNoCache(preAggregation: PreAggregationDescription) {
    const client: TablesClient = preAggregation.external ?
      await this.externalDriverFactory() :
      await this.driverFactory();

    if (this.tablePrefixes && client.getPrefixTablesQuery && this.preAggregations.options.skipExternalCacheAndQueue) {
      return client.getPrefixTablesQuery(preAggregation.preAggregationsSchema, this.tablePrefixes);
    }

    return client.getTablesQuery(preAggregation.preAggregationsSchema);
  }

  public tablesCachePrefixKey(preAggregation: PreAggregationDescription) {
    return this.queryCache.getKey('SQL_PRE_AGGREGATIONS_TABLES', `${preAggregation.dataSource}${preAggregation.preAggregationsSchema}${preAggregation.external ? '_EXT' : ''}`);
  }

  protected async getTablesQuery(preAggregation: PreAggregationDescription) {
    const redisKey = this.tablesCachePrefixKey(preAggregation);
    if (!this.tables[redisKey]) {
      const tables = this.preAggregations.options.skipExternalCacheAndQueue && preAggregation.external ?
        await this.fetchTablesNoCache(preAggregation) :
        await this.tablesFromCache(preAggregation);
      if (tables === undefined) {
        throw new Error('Pre-aggregation tables are undefined.');
      }
      this.tables[redisKey] = tables;
    }
    return this.tables[redisKey];
  }

  public async getTableColumnTypes(preAggregation: PreAggregationDescription, tableName: string): Promise<TableStructure> {
    const prefixKey = this.tablesCachePrefixKey(preAggregation);
    if (!this.tableColumnTypes[prefixKey]?.[tableName]) {
      if (!this.preAggregations.options.skipExternalCacheAndQueue && preAggregation.external) {
        throw new Error(`Lambda union with source data feature is supported only by external rollups stored in Cube Store but was invoked for '${preAggregation.preAggregationId}'`);
      }
      const client = await this.externalDriverFactory();
      const columnTypes = await client.tableColumnTypes(tableName);
      if (!this.tableColumnTypes[prefixKey]) {
        this.tableColumnTypes[prefixKey] = {};
      }
      this.tableColumnTypes[prefixKey][tableName] = columnTypes;
    }
    return this.tableColumnTypes[prefixKey][tableName];
  }

  private async calculateVersionEntries(preAggregation: PreAggregationDescription): Promise<VersionEntriesObj> {
    let versionEntries = tablesToVersionEntries(
      preAggregation.preAggregationsSchema,
      await this.getTablesQuery(preAggregation)
    );
    // It presumes strong consistency guarantees for external pre-aggregation tables ingestion
    if (!preAggregation.external) {
      const [,, queries] = await this.fetchQueryStageState();
      const targetTableNamesInQueue = (Object.keys(queries))
        .map(q => PreAggregations.targetTableName(queries[q].query.newVersionEntry));

      versionEntries = versionEntries.filter(
        e => targetTableNamesInQueue.indexOf(PreAggregations.targetTableName(e)) === -1
      );
    }

    const byContent: { [key: string]: VersionEntry } = {};
    const byStructure: { [key: string]: VersionEntry } = {};
    const byTableName: { [key: string]: VersionEntry } = {};

    versionEntries.forEach(e => {
      const contentKey = `${e.table_name}_${e.content_version}`;
      if (!byContent[contentKey]) {
        byContent[contentKey] = e;
      }
      const structureKey = `${e.table_name}_${e.structure_version}`;
      if (!byStructure[structureKey]) {
        byStructure[structureKey] = e;
      }
      if (!byTableName[e.table_name]) {
        byTableName[e.table_name] = e;
      }
    });

    return { versionEntries, byContent, byStructure, byTableName };
  }

  public async getVersionEntries(preAggregation: PreAggregationDescription): Promise<VersionEntriesObj> {
    if (this.tablePrefixes && !this.tablePrefixes.find(p => preAggregation.tableName.split('.')[1].startsWith(p))) {
      throw new Error(`Load cache tries to load table ${preAggregation.tableName} outside of tablePrefixes filter: ${this.tablePrefixes.join(', ')}`);
    }
    const redisKey = this.tablesCachePrefixKey(preAggregation);
    if (!this.versionEntries[redisKey]) {
      this.versionEntries[redisKey] = this.calculateVersionEntries(preAggregation).catch(e => {
        delete this.versionEntries[redisKey];
        throw e;
      });
    }
    // No await before this return: a concurrent reset() would leave nothing to return
    return this.versionEntries[redisKey];
  }

  /**
   * The snapshot of a refresh group, read from the cache driver once per load cache, as the
   * tables are.
   */
  public async getRefreshGroupSnapshot(preAggregation: RefreshGroupKeyDescription): Promise<RefreshGroupSnapshot | null> {
    const redisKey = this.preAggregations.refreshGroupSnapshotKey(preAggregation, preAggregation.refreshGroup.version);
    if (!this.refreshGroupSnapshots[redisKey]) {
      this.refreshGroupSnapshots[redisKey] = this.preAggregations.getRefreshGroupSnapshot(preAggregation).catch(e => {
        delete this.refreshGroupSnapshots[redisKey];
        throw e;
      });
    }
    return this.refreshGroupSnapshots[redisKey];
  }

  public async keyQueryResult(sqlQuery: QueryWithParams, waitForRenew: boolean, priority: QueuePriority) {
    const memoKey = this.queryCache.refreshKeyCacheKey(sqlQuery, this.dataSource);

    if (!this.queryResults[memoKey]) {
      this.queryResults[memoKey] = await this.queryCache.cacheRefreshKeyResult(
        sqlQuery,
        REFRESH_KEY_CACHE_TTL_SECONDS,
        {
          waitForRenew,
          priority,
          requestId: this.requestId,
          dataSource: this.dataSource,
        }
      );
    }
    return this.queryResults[memoKey];
  }

  /**
   * The key query's result this load cache or the cache driver holds, without running the query.
   */
  public async cachedKeyQueryResult(sqlQuery: QueryWithParams): Promise<unknown | undefined> {
    const memoKey = this.queryCache.refreshKeyCacheKey(sqlQuery, this.dataSource);
    if (this.queryResults[memoKey]) {
      return this.queryResults[memoKey];
    }
    return this.queryCache.cachedRefreshKeyResult(sqlQuery, this.dataSource);
  }

  public hasKeyQueryResult(keyQuery: QueryWithParams) {
    return !!this.queryResults[this.queryCache.refreshKeyCacheKey(keyQuery, this.dataSource)];
  }

  public async getQueryStage(stageQueryKey: QueryKey) {
    const queue = await this.preAggregations.getQueue(this.dataSource);
    await this.fetchQueryStageState(queue);
    return queue.getQueryStage(stageQueryKey, undefined, this.queryStageState);
  }

  protected async fetchQueryStageState(queue?: QueryQueue) {
    queue = queue || await this.preAggregations.getQueue(this.dataSource);
    if (!this.queryStageState) {
      this.queryStageState = await queue.fetchQueryStageState();
    }
    return this.queryStageState;
  }

  public async reset(preAggregation: PreAggregationDescription) {
    await this.tablesFromCache(preAggregation, true);
    this.tables = {};
    this.tableColumnTypes = {};
    this.queryStageState = undefined;
    this.versionEntries = {};
    // Keeps refreshGroupSnapshots: a build doesn't change them, and the query's other load caches share them
  }
}
