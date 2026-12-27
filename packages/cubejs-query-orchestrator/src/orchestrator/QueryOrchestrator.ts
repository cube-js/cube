import * as stream from 'stream';
import R from 'ramda';
import { CacheMode, getEnv, LoggerFn } from '@cubejs-backend/shared';
import { CubeStoreDriver } from '@cubejs-backend/cubestore-driver';
import {
  QuerySchemasResult,
  QueryTablesResult,
  QueryColumnsResult,
  QueryKey,
  QueryStageStateResponse
} from '@cubejs-backend/base-driver';
import type { QueryDef } from '@cubejs-backend/base-driver';

import {
  QueryCache, Query, QueryBody, TempTable, QueryWithParams, CacheKey, QueryCacheOptions, SourceFallbackQuery,
} from './QueryCache';
import {
  PreAggregations,
  PreAggregationDescription,
  PreAggregationsOptions,
  VersionEntry,
  getLastUpdatedAtTimestamp,
  RefreshGroupPartition,
  RefreshGroupPartitionStatus,
} from './PreAggregations';
import { DriverFactory, DriverFactoryByDataSource } from './DriverFactory';
import { QueryStream } from './QueryStream';
import { hasWatermarkParams } from './Watermarks';

export type CacheAndQueryDriverType = 'memory' | 'cubestore' | /** removed, used for exception */ 'redis';

export enum DriverType {
  External = 'external',
  Internal = 'internal',
  Cache = 'cache',
}

export enum MetadataOperationType {
  GET_SCHEMAS = 'GET_SCHEMAS',
  GET_TABLES_FOR_SCHEMAS = 'GET_TABLES_FOR_SCHEMAS',
  GET_COLUMNS_FOR_TABLES = 'GET_COLUMNS_FOR_TABLES'
}

export interface QueryOrchestratorOptions {
  externalDriverFactory?: DriverFactory;
  cacheAndQueueDriver?: CacheAndQueryDriverType;
  queryCacheOptions?: Partial<QueryCacheOptions>;
  preAggregationsOptions?: Partial<PreAggregationsOptions>;
  rollupOnlyMode?: boolean;
  continueWaitTimeout?: number;
  skipExternalCacheAndQueue?: boolean;
  /**
   * Prefix of every pre-aggregation cache key and queue: builds, touches, versions and
   * refresh keys. Defaults to the orchestrator's own prefix. When set, even to that prefix,
   * the orchestrator waits for the others sharing it before it drops untouched tables.
   */
  preAggregationsRedisPrefix?: string;
}

function detectQueueAndCacheDriver(options: QueryOrchestratorOptions): CacheAndQueryDriverType {
  if (options.cacheAndQueueDriver) {
    return options.cacheAndQueueDriver;
  }

  const cacheAndQueueDriver = getEnv('cacheAndQueueDriver');
  if (cacheAndQueueDriver) {
    return cacheAndQueueDriver;
  }

  if (getEnv('redisUrl') || getEnv('redisUseIORedis')) {
    return 'redis';
  }

  // Deliberately NOT the dev mode decision: 'cubestore' throws without a
  // cubeStoreDriverFactory, so aligning this on getEnv('devMode') would fail startup
  // for instances that have no Cube Store configured
  if (getEnv('nodeEnv') === 'production') {
    return 'cubestore';
  }

  return 'memory';
}

export class QueryOrchestrator {
  protected queryCache: QueryCache;

  /**
   * The cache pre-aggregations keep their keys and queues in. It is `queryCache` unless
   * `preAggregationsRedisPrefix` sets another prefix.
   */
  protected readonly preAggregationsQueryCache: QueryCache;

  protected readonly preAggregations: PreAggregations;

  protected readonly rollupOnlyMode: boolean;

  protected readonly cacheAndQueueDriver: string;

  public constructor(
    protected readonly redisPrefix: string,
    protected readonly driverFactory: DriverFactoryByDataSource,
    protected readonly logger: LoggerFn,
    options: QueryOrchestratorOptions = {}
  ) {
    this.rollupOnlyMode = options.rollupOnlyMode;
    const cacheAndQueueDriver = detectQueueAndCacheDriver(options);

    if (!['memory', 'cubestore'].includes(cacheAndQueueDriver)) {
      throw new Error(
        `Only 'cubestore' or 'memory' are supported for cacheAndQueueDriver option, passed: ${cacheAndQueueDriver}`
      );
    }

    const { externalDriverFactory, continueWaitTimeout, skipExternalCacheAndQueue } = options;

    this.cacheAndQueueDriver = cacheAndQueueDriver;

    const cubeStoreDriverFactory = cacheAndQueueDriver === 'cubestore' ? async () => {
      if (externalDriverFactory) {
        const externalDriver = await externalDriverFactory();
        if (externalDriver instanceof CubeStoreDriver) {
          return externalDriver;
        }

        throw new Error('It`s not possible to use Cube Store as queue/cache driver without using it as external');
      }

      throw new Error('Cube Store was specified as queue/cache driver. Please set CUBEJS_CUBESTORE_HOST and CUBEJS_CUBESTORE_PORT variables. Please see https://docs.cube.dev/cube-core/deployment#set-up-cube-store to learn more.');
    } : undefined;

    const queryCacheOptions = {
      externalDriverFactory,
      cacheAndQueueDriver,
      cubeStoreDriverFactory,
      continueWaitTimeout,
      skipExternalCacheAndQueue,
      ...options.queryCacheOptions,
    };
    const preAggregationsRedisPrefix = options.preAggregationsRedisPrefix || this.redisPrefix;

    this.queryCache = new QueryCache(this.redisPrefix, driverFactory, this.logger, queryCacheOptions);
    // Orchestrators that share a pre-aggregation prefix share its touches, versions and
    // refresh keys, so one's cleanup sees the tables the others use
    this.preAggregationsQueryCache = preAggregationsRedisPrefix === this.redisPrefix
      ? this.queryCache
      : new QueryCache(preAggregationsRedisPrefix, driverFactory, this.logger, queryCacheOptions);
    this.preAggregations = new PreAggregations(
      preAggregationsRedisPrefix,
      this.driverFactory,
      this.logger,
      this.preAggregationsQueryCache,
      {
        externalDriverFactory,
        cacheAndQueueDriver,
        cubeStoreDriverFactory,
        continueWaitTimeout,
        skipExternalCacheAndQueue,
        ...options.preAggregationsOptions,
        sharedCacheOrchestratorId: options.preAggregationsRedisPrefix ? this.redisPrefix : undefined,
      }
    );
  }

  /**
   * Returns QueryCache instance.
   */
  public getQueryCache(): QueryCache {
    return this.queryCache;
  }

  /**
   * Returns PreAggregations instance.
   */
  public getPreAggregations(): PreAggregations {
    return this.preAggregations;
  }

  /**
   * Force reconcile queue logic to be executed.
   */
  public async forceReconcile(datasource = 'default') {
    // pre-aggregations queue reconcile
    const preaggsQueue = await this.preAggregations.getQueue(datasource);
    if (preaggsQueue) {
      await preaggsQueue.reconcileQueue();
    }

    // queries queue reconcile
    const queryQueue = await this.queryCache.getQueue(datasource);
    if (queryQueue) {
      await queryQueue.reconcileQueue();
    }

    if (this.preAggregationsQueryCache !== this.queryCache) {
      await (await this.preAggregationsQueryCache.getQueue(datasource)).reconcileQueue();
    }
  }

  /**
   * Determines whether the partition table is already exists or not.
   */
  public async isPartitionExist(
    request: string,
    external: boolean,
    dataSource = 'default',
    schema: string,
    table: string,
    key: any,
    token: string,
  ): Promise<[boolean, string]> {
    return this.preAggregations.isPartitionExist(
      request,
      external,
      dataSource,
      schema,
      table,
      key,
      token,
    );
  }

  /**
   * Returns stream object which will be used to stream results from
   * the data source if applicable. Throw otherwise.
   *
   * @throw Error
   */
  public async streamQuery(streamedQuery: QueryBody): Promise<stream.Transform> {
    const {
      preAggregationsTablesToTempTables,
      values,
      queryBody: query,
      sourceFallback,
    } = await this.loadPreAggregationsOrFallBack(streamedQuery);
    // A streamed query reads no Cube Store pre-aggregation, so without a rollup in the
    // data source it would query the source itself
    if (this.rollupOnlyMode && !sourceFallback && preAggregationsTablesToTempTables.length === 0) {
      throw new Error(
        'No pre-aggregation stored in the data source serves this streamed query, a streamed ' +
        'query can\'t read Cube Store pre-aggregations, and rollup only mode doesn\'t allow ' +
        'querying the data source. If a Cube Store pre-aggregation matches the query, add a ' +
        'LIMIT at or below CUBESQL_NON_STREAMING_QUERY_MAX_ROW_LIMIT to the outermost query, ' +
        'outside any join, or turn off CUBESQL_STREAM_MODE, which caps results at that limit.'
      );
    }
    query.values = values || query.values;
    const _stream = await this.queryCache.cachedQueryResult(
      query,
      preAggregationsTablesToTempTables,
    );
    return <stream.Transform>_stream;
  }

  /**
   * Push query to the queue, fetch and return result if query takes
   * less than `continueWaitTimeout` seconds, throw `ContinueWaitError`
   * error otherwise.
   *
   * @throw ContinueWaitError
   */
  public async fetchQuery(requestedQueryBody: QueryBody): Promise<any> {
    const loaded = await this.loadPreAggregationsOrFallBack(requestedQueryBody);
    const { preAggregationsTablesToTempTables, values, sourceFallback } = loaded;
    let { queryBody } = loaded;

    // The body as the caller built it, with the WATERMARKS params this run replaces
    const placeholderBody = values && hasWatermarkParams(queryBody.values) ? { ...queryBody } : null;
    if (values) {
      // A copy: a stale-if-slow fallback finds a WATERMARKS query's last result by the caller's params
      queryBody = { ...queryBody, values };
    }

    const usedPreAggregations: Record<string, unknown> = R.mapObjIndexed(
      (pa: TempTable) => ({
        targetTableName: pa.targetTableName,
        refreshKeyValues: pa.refreshKeyValues,
        lastUpdatedAt: pa.lastUpdatedAt,
        preAggregationId: pa.preAggregationId,
        type: pa.type,
      }),
      R.fromPairs(preAggregationsTablesToTempTables),
    );

    // The rollup the query would read opts in to the data source outside its build range
    if (this.rollupOnlyMode && !sourceFallback && Object.keys(usedPreAggregations).length === 0) {
      throw new Error(
        'No pre-aggregation table has been built for this query yet. ' +
        'Please check your refresh worker configuration if it persists.'
      );
    }

    let lastRefreshTimestamp = getLastUpdatedAtTimestamp(
      preAggregationsTablesToTempTables.map(pa => pa[1].lastUpdatedAt)
    );

    if (!queryBody.query) {
      // We want to return a more convenient and filled object for the following
      // processing for a jobed build query (initialized by the
      // /cubejs-system/v1/pre-aggregations/jobs endpoint).
      if (queryBody.isJob) {
        return preAggregationsTablesToTempTables.map((pa) => ({
          preAggregation: pa[1].preAggregationId || queryBody.preAggregations[0].preAggregationId,
          tableName: pa[0],
          ...pa[1],
        }));
      } else {
        return {
          usedPreAggregations,
          lastRefreshTime: lastRefreshTimestamp && new Date(lastRefreshTimestamp),
        };
      }
    }

    const result = await this.queryCache.cachedQueryResult(
      queryBody,
      preAggregationsTablesToTempTables
    );

    if (placeholderBody && !(result instanceof QueryStream)) {
      // For a fallback that times out before a later run has replaced its params
      await this.queryCache.rememberWatermarkValues(placeholderBody, queryBody.values);
    }

    lastRefreshTimestamp = getLastUpdatedAtTimestamp([
      lastRefreshTimestamp,
      result.lastRefreshTime?.getTime()
    ]);

    if (result instanceof QueryStream) {
      // TODO do some wrapper object to provide metadata?
      return result;
    }

    return {
      ...result,
      dataSource: queryBody.dataSource,
      external: queryBody.external,
      usedPreAggregations,
      lastRefreshTime: lastRefreshTimestamp && new Date(lastRefreshTimestamp),
    };
  }

  /**
   * Loads the query's pre-aggregations or, when it reads outside the build range of a rollup that
   * sets `fallback_to_source_outside_build_range`, those of its version without rollups, which
   * then runs instead.
   */
  protected async loadPreAggregationsOrFallBack(queryBody: QueryBody) {
    const loaded = await this.preAggregations.loadAllPreAggregationsIfNeeded(queryBody);
    if (loaded.sourceFallback && !queryBody.sourceFallbackQuery && queryBody.sourceFallbackError) {
      throw new Error(
        'The query reads outside the build range of a pre-aggregation that falls back to the data ' +
        `source, and it can't run on the data source: ${queryBody.sourceFallbackError}`
      );
    }
    if (!loaded.sourceFallback || !queryBody.sourceFallbackQuery) {
      return { ...loaded, queryBody, sourceFallback: false };
    }

    const sourceQueryBody = QueryOrchestrator.sourceFallbackBody(queryBody, queryBody.sourceFallbackQuery);
    this.logger('Pre-aggregation falls back to source', {
      requestId: queryBody.requestId,
      preAggregationIds: (queryBody.preAggregations || [])
        .filter(p => p.fallbackToSourceOutsideBuildRange)
        .map(p => p.preAggregationId),
    });
    return {
      ...await this.preAggregations.loadAllPreAggregationsIfNeeded(sourceQueryBody),
      queryBody: sourceQueryBody,
      sourceFallback: true,
    };
  }

  /**
   * The query as it runs on the data source in place of the rollup that it reads outside its build range
   */
  protected static sourceFallbackBody(queryBody: QueryBody, fallback: SourceFallbackQuery): QueryBody {
    const { sql: [query, values], ...sourceFallbackQuery } = fallback;
    return {
      ...queryBody,
      query,
      values,
      external: sourceFallbackQuery.external,
      preAggregations: sourceFallbackQuery.preAggregations,
      cacheKeyQueries: sourceFallbackQuery.cacheKeyQueries,
      watermarks: sourceFallbackQuery.watermarks,
      watermarkScope: sourceFallbackQuery.watermarkScope,
      lambdaQueries: undefined,
      sourceFallbackQuery: undefined,
    };
  }

  public async loadRefreshKeys(query: QueryBody) {
    return this.queryCache.loadRefreshKeysFromQuery(query);
  }

  public async queryStage(queryBody: QueryBody) {
    const preAggregationsQueryStageStateByDataSource: Record<string, Promise<QueryStageStateResponse>> = {};

    const preAggregationsQueryStageState = async (dataSource: string) => {
      if (!preAggregationsQueryStageStateByDataSource[dataSource]) {
        const queue = await this.preAggregations.getQueue(dataSource);
        preAggregationsQueryStageStateByDataSource[dataSource] = queue.fetchQueryStageState();
      }
      return preAggregationsQueryStageStateByDataSource[dataSource];
    };

    const pendingPreAggregationIndex =
      (await Promise.all(
        (queryBody.preAggregations || [])
          .map(async p => {
            const queue = await this.preAggregations.getQueue(p.dataSource);
            return queue.getQueryStage(
              PreAggregations.preAggregationQueryCacheKey(p),
              10,
              await preAggregationsQueryStageState(p.dataSource),
            );
          })
      )).findIndex(p => !!p);

    if (pendingPreAggregationIndex === -1) {
      const qcQueue = await this.queryCache.getQueue(queryBody.dataSource);
      return qcQueue.getQueryStage(QueryCache.queryCacheKey(queryBody) as QueryKey);
    }

    const preAggregation = queryBody.preAggregations[pendingPreAggregationIndex];
    const paQueue = await this.preAggregations.getQueue(preAggregation.dataSource);
    const preAggregationStage = await paQueue.getQueryStage(
      PreAggregations.preAggregationQueryCacheKey(preAggregation),
      undefined,
      await preAggregationsQueryStageState(preAggregation.dataSource)
    );
    if (!preAggregationStage) {
      return undefined;
    }
    const stageMessage =
      `Building pre-aggregation ${pendingPreAggregationIndex + 1}/${queryBody.preAggregations.length}`;
    if (preAggregationStage.stage.indexOf('queue') !== -1) {
      return { ...preAggregationStage, stage: `${stageMessage}: ${preAggregationStage.stage}` };
    } else {
      return { ...preAggregationStage, stage: stageMessage };
    }
  }

  public async resultFromCacheIfExists(queryBody: QueryBody) {
    const result = await this.queryCache.resultFromCacheIfExists(queryBody);
    if (result || !queryBody.sourceFallbackQuery) {
      return result;
    }
    // The last run may have fallen back to the data source, which caches under the source query
    return this.queryCache.resultFromCacheIfExists(
      QueryOrchestrator.sourceFallbackBody(queryBody, queryBody.sourceFallbackQuery)
    );
  }

  public async testConnections(): Promise<void> {
    // @todo Possible, We will allow to use different drivers for cache and queue, dont forget to add both
    try {
      await this.queryCache.testConnection();
    } catch (e: any) {
      e.driverType = DriverType.Cache;
      throw e;
    }
  }

  public async cleanup() {
    await this.queryCache.cleanup();

    if (this.preAggregationsQueryCache !== this.queryCache) {
      await this.preAggregationsQueryCache.cleanup();
    }
  }

  public async getPreAggregationVersionEntries(
    // any: schema-compiler's PreAggregationInfo, which this package cannot import
    preAggregations: { preAggregation: any, partitions: PreAggregationDescription[] }[],
    preAggregationsSchema: string,
    requestId: string,
  ) {
    const versionEntries = await this.preAggregations.getVersionEntries(
      preAggregations.map(p => {
        const { preAggregation } = p.preAggregation;
        const partition = p.partitions[0];
        preAggregation.dataSource = partition?.dataSource || 'default';
        // The compiler resolved the schema of its tables: Cube Store's, when it has one,
        // for an external pre-aggregation
        preAggregation.preAggregationsSchema = partition?.preAggregationsSchema || preAggregationsSchema;
        return preAggregation;
      }),
      requestId
    );

    const flatFn = <T>(arrResult: T[], arrItem: T[]): T[] => ([...arrResult, ...arrItem]);
    const structureVersionsByTableName = preAggregations
      .map(p => p.partitions)
      .reduce(flatFn, [])
      .reduce<Record<string, string>>((obj, partition) => {
        if (partition) {
          obj[partition.tableName] = PreAggregations.structureVersion(partition);
        }
        return obj;
      }, {});

    return {
      structureVersionsByTableName,
      versionEntriesByTableName: versionEntries
        .reduce(flatFn, [])
        .filter((versionEntry) => {
          const structureVersion = structureVersionsByTableName[versionEntry.table_name];
          return structureVersion && versionEntry.structure_version === structureVersion;
        })
        .reduce<Record<string, VersionEntry[]>>((obj, versionEntry) => {
          if (!obj[versionEntry.table_name]) {
            obj[versionEntry.table_name] = [];
          }
          obj[versionEntry.table_name].push(versionEntry);
          return obj;
        }, {})
    };
  }

  public getRefreshGroupPartitionStatuses(partitions: RefreshGroupPartition[]): Promise<RefreshGroupPartitionStatus[]> {
    return this.preAggregations.refreshGroupPartitionStatuses(partitions);
  }

  public async getPreAggregationPreview(requestId: string, preAggregation: PreAggregationDescription) {
    if (!preAggregation) {
      return [];
    }
    const [query] = preAggregation.previewSql;
    const { external } = preAggregation;

    const data = await this.fetchQuery({
      dataSource: preAggregation.dataSource,
      query,
      external,
      preAggregations: [
        preAggregation
      ],
      requestId,
    });

    return data || [];
  }

  public async expandPartitionsInPreAggregations(queryBody: Query) {
    return this.preAggregations.expandPartitionsInPreAggregations(queryBody);
  }

  public async checkPartitionsBuildRangeCache(queryBody: QueryBody) {
    return this.preAggregations.checkPartitionsBuildRangeCache(queryBody);
  }

  public async getPreAggregationQueueStates(dataSource = 'default') {
    return this.preAggregations.getQueueState(dataSource);
  }

  public async getPreAggregationQueueQueryDefs(dataSource = 'default') {
    return this.preAggregations.getQueueQueryDefs(dataSource);
  }

  public async cancelPreAggregationQueriesFromQueue(queryKeys: string[], dataSource = 'default') {
    return this.preAggregations.cancelQueriesFromQueue(queryKeys, dataSource);
  }

  public async cancelQueryByRequestId(requestId: string) {
    const cancelled: QueryDef[] = [];

    const queryCaches = this.preAggregationsQueryCache === this.queryCache
      ? [this.queryCache]
      : [this.queryCache, this.preAggregationsQueryCache];

    for (const queue of queryCaches.flatMap(queryCache => Object.values(queryCache.getQueues()))) {
      cancelled.push(...await queue.cancelQueryByRequestId(requestId));
    }

    for (const queue of Object.values(this.preAggregations.getQueues())) {
      cancelled.push(...await queue.cancelQueryByRequestId(requestId));
    }

    return cancelled;
  }

  public async updateRefreshEndReached() {
    return this.preAggregations.updateRefreshEndReached();
  }

  public async markRefreshActive() {
    return this.preAggregations.markRefreshActive();
  }

  private createMetadataQuery(operation: string, params: Record<string, unknown>): QueryWithParams {
    return [
      `METADATA:${operation}`,
      // TODO (@MikeNitsenko): Metadata queries need object params like [{ schema, table }]
      // but QueryWithParams expects string[]. This forces JSON.stringify workaround.
      [JSON.stringify(params)],
      { external: false }
    ];
  }

  private async queryDataSourceMetadata<T>(
    operation: MetadataOperationType,
    params: Record<string, unknown>,
    dataSource: string = 'default',
    options: {
      requestId?: string;
      syncJobId?: string;
      expiration?: number;
    } = {}
  ): Promise<T> {
    const {
      requestId,
      syncJobId,
      expiration = 30 * 24 * 60 * 60,
    } = options;

    const metadataQuery = this.createMetadataQuery(operation, params);
    const cacheKey: CacheKey = syncJobId
      ? [metadataQuery, dataSource, syncJobId]
      : [metadataQuery, dataSource];

    return this.queryCache.cacheQueryResult(
      metadataQuery,
      [],
      cacheKey,
      expiration,
      {
        requestId,
        dataSource,
        forceNoCache: !syncJobId,
        useInMemory: true,
      }
    );
  }

  /**
   * Query the data source for available schemas.
   */
  public async queryDataSourceSchemas(
    dataSource: string = 'default',
    options: {
      requestId?: string;
      syncJobId?: string;
      expiration?: number;
    } = {}
  ): Promise<QuerySchemasResult[]> {
    return this.queryDataSourceMetadata<QuerySchemasResult[]>(
      MetadataOperationType.GET_SCHEMAS,
      {},
      dataSource,
      options
    );
  }

  /**
   * Query the data source for tables within the specified schemas.
   */
  public async queryTablesForSchemas(
    schemas: QuerySchemasResult[],
    dataSource: string = 'default',
    options: {
      requestId?: string;
      syncJobId?: string;
      expiration?: number;
    } = {}
  ): Promise<QueryTablesResult[]> {
    return this.queryDataSourceMetadata<QueryTablesResult[]>(
      MetadataOperationType.GET_TABLES_FOR_SCHEMAS,
      { schemas },
      dataSource,
      options
    );
  }

  /**
   * Query the data source for columns within the specified tables.
   */
  public async queryColumnsForTables(
    tables: QueryTablesResult[],
    dataSource: string = 'default',
    options: {
      requestId?: string;
      syncJobId?: string;
      expiration?: number;
    } = {}
  ): Promise<QueryColumnsResult[]> {
    return this.queryDataSourceMetadata<QueryColumnsResult[]>(
      MetadataOperationType.GET_COLUMNS_FOR_TABLES,
      { tables },
      dataSource,
      options
    );
  }
}
