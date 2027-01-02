import R from 'ramda';
import crypto from 'crypto';
import { getEnv, LoggerFn, pausePromise, watermarkParamGroup, WatermarkScope } from '@cubejs-backend/shared';

import { BaseDriver, CreateTableIndex, InlineTable, QueuePriority, TableColumn, } from '@cubejs-backend/base-driver';
import type { QueryDef, QueryKeyHash, TableQueryResult } from '@cubejs-backend/base-driver';
import { CubeStoreDriver } from '@cubejs-backend/cubestore-driver';
import { LRUCache } from 'lru-cache';

import { DataSourceQueueOptions, PreAggTableToTempTable, Query, QueryBody, QueryCache, QueryWithParams, REFRESH_KEY_CACHE_TTL_SECONDS } from './QueryCache';
import { DriverFactory, DriverFactoryByDataSource } from './DriverFactory';
import { QueryQueue } from './QueryQueue';
import type { QueryQueueOptions } from './QueryQueue';
import { CacheAndQueryDriverType } from './QueryOrchestrator';
import { PreAggregationPartitionRangeLoader, SOURCE_FALLBACK_RESULT } from './PreAggregationPartitionRangeLoader';
import type { PreAggsPartitionRangeLoaderOpts } from './PreAggregationPartitionRangeLoader';
import { PreAggregationLoader } from './PreAggregationLoader';
import { PreAggregationLoadCache } from './PreAggregationLoadCache';
import {
  hasWatermarkParams,
  replaceWatermarkParams,
  replaceWatermarksInQuery,
  resolveWatermarks,
  watermarkValueFromResult,
} from './Watermarks';
import type { WatermarkQueries, WatermarkValues } from './Watermarks';

/// Name of the inline table containing the lambda rows.
export const LAMBDA_TABLE_PREFIX = 'lambda';

function encodeTimeStamp(time: number) {
  return Math.floor(time / 1000).toString(32);
}

function decodeTimeStamp(time: string) {
  return parseInt(time, 32) * 1000;
}

export function version(cacheKey: unknown) {
  let result = '';

  const hashCharset = 'abcdefghijklmnopqrstuvwxyz012345';
  const digestBuffer = crypto.createHash('md5').update(JSON.stringify(cacheKey)).digest();

  let residue = 0;
  let shiftCounter = 0;

  for (let i = 0; i < 5; i++) {
    const byte = digestBuffer.readUInt8(i);
    shiftCounter += 8;
    // eslint-disable-next-line operator-assignment,no-bitwise
    // Use >>> 0 to ensure unsigned 32-bit integer after the OR operation,
    // preventing negative values when high bits are set (byte >= 128 with shift >= 24)
    // eslint-disable-next-line operator-assignment,no-bitwise
    residue = ((byte << (shiftCounter - 8)) | residue) >>> 0;
    // eslint-disable-next-line no-bitwise
    // Use >>> (unsigned right shift) to ensure proper comparison and shifting
    // of unsigned values, preventing infinite loops with negative residues
    // eslint-disable-next-line operator-assignment,no-bitwise
    while (residue >>> 5) {
      result += hashCharset.charAt(residue % 32);
      shiftCounter -= 5;
      // eslint-disable-next-line operator-assignment,no-bitwise
      residue = residue >>> 5;
    }
  }

  result += hashCharset.charAt(residue % 32);

  return result;
}

// Returns the oldest timestamp, if any.
export function getLastUpdatedAtTimestamp(
  timestamps: (number | undefined)[]
): number | undefined {
  timestamps = timestamps.filter(t => t !== undefined);
  if (timestamps.length === 0) {
    return undefined;
  } else {
    return Math.min(...timestamps);
  }
}

export function getStructureVersion(
  preAggregation: Pick<PreAggregationDescription, 'structureVersionLoadSql' | 'loadSql' | 'indexesSql' | 'streamOffset' | 'outputColumnTypes'>
) {
  const versionArray: unknown[] = [preAggregation.structureVersionLoadSql || preAggregation.loadSql];
  if (preAggregation.indexesSql?.length) {
    versionArray.push(preAggregation.indexesSql);
  }
  if (preAggregation.streamOffset) {
    versionArray.push(preAggregation.streamOffset);
  }
  if (preAggregation.outputColumnTypes) {
    versionArray.push(preAggregation.outputColumnTypes);
  }

  return version(versionArray.length === 1 ? versionArray[0] : versionArray);
}

export type VersionEntry = {
  table_name: string,
  content_version: string,
  structure_version: string,
  last_updated_at: number,
  build_range_end?: string,
  naming_version?: number
};

/** Matches every build of a table: `'*'` stands for any version and build time. */
type VersionEntryPattern = Omit<VersionEntry, 'last_updated_at'> & { last_updated_at: '*' };

export type VersionEntriesObj = {
  versionEntries: VersionEntry[],
  byStructure: { [key: string]: VersionEntry },
  byContent: { [key: string]: VersionEntry },
  byTableName: { [key: string]: VersionEntry },
};

export type InvalidationKeys = unknown[];

export type TableCacheEntry = {
  // eslint-disable-next-line camelcase
  table_name?: string;
  TABLE_NAME?: string;
  // eslint-disable-next-line camelcase
  build_range_end?: string;
};

export type QueryDateRange = [string, string];

export type PartitionRanges = {
  buildRange: QueryDateRange,
  partitionRanges: QueryDateRange[],
};

export type IndexDescription = {
  sql: QueryWithParams;
  indexName: string;
};

export type PreAggregationQueryKey =
  | [QueryWithParams, IndexDescription[], InvalidationKeys]
  | [QueryWithParams, InvalidationKeys];

type PreAggJob = {
  request: string,
  context: { securityContext: unknown },
  preagg: string,
  table: string,
  target: string,
  structure: string,
  content: string,
  updated: string,
  key: PreAggregationQueryKey,
  status: string;
  timezone: string,
  dataSource: string,
};

/**
 * Types a pre-aggregation description can have by the time it reaches the
 * orchestrator. Narrower than the same-named type in `@cubejs-backend/client-core`,
 * which also lists `rollupJoin` and `rollupLambda`: the schema compiler expands
 * those into the rollups they reference (`preAggregationDescriptionsFor`), so no
 * description with either type is ever built or reported here.
 */
export type PreAggregationType = 'rollup' | 'originalSql';

/**
 * State of a build for a particular versioned partition table. The table becomes
 * visible to `getTablesQuery` as soon as it is created, long before the rows are
 * imported into it, so a finished build is recorded by the absence of a record
 * rather than by a status of its own.
 */
export type PreAggregationBuildStatus = {
  status: 'building' | 'failure',
  error?: string,
  startedAt?: number,
};

const PRE_AGG_BUILD_STATUS_PERSIST_TIME = 86400;

/**
 * How much longer than the queue execution timeout a build is still believed
 * to be running. The slack covers the queue writing the timeout failure down,
 * and the clock difference between the instance that started the build and the
 * one reading its status.
 */
const ABANDONED_BUILD_TIMEOUT_FACTOR = 2;

export type PreAggregationVersionStatus = 'done' | 'outdated' | 'missing_partition';

export type LoadPreAggregationResult = {
  targetTableName: string;
  refreshKeyValues: unknown[];
  lastUpdatedAt: number;
  buildRangeEnd: string;
  /** Nothing was loaded: the query runs its version without rollups on the data source */
  fallsBackToSource?: boolean;
  /**
   * Identity of the pre-aggregation this table belongs to, stamped by
   * `loadAllPreAggregationsIfNeeded` from the query's pre-aggregation
   * description rather than by the loaders. Reported to clients as part of
   * `usedPreAggregations` so they can match a result to a build.
   */
  preAggregationId?: string;
  type?: PreAggregationType;
  /**
   * Set by a dry-run build job only: whether the partition already has the
   * version its current refresh keys call for (`done`), only an older version
   * of the same structure (`outdated`), or nothing built (`missing_partition`).
   */
  versionStatus?: PreAggregationVersionStatus;
  /**
   * Set by a build job of a pre-aggregation in refresh groups: by group, the values of the group's
   * refresh keys its refresh keys were checked with
   */
  refreshGroupKeyValues?: Record<string, unknown[]>;
  /** Set by a dry-run build job that isn't `done`: the newest table built for the same structure */
  latestBuilt?: Pick<LoadPreAggregationResult, 'targetTableName' | 'lastUpdatedAt' | 'buildRangeEnd'>;
  lambdaTable?: InlineTable;
  queryKey?: PreAggregationQueryKey;
  rollupLambdaId?: string;
  partitionRange?: QueryDateRange;
  isMultiTableUnion?: boolean;
  usageTargetTableNames?: Record<string, string>;
  dataSource?: string;
  timezone?: string;
};

export type PreAggregationTableToTempTable = [string, LoadPreAggregationResult];

export type LambdaOptions = {
  maxSourceRows: number
};

export type LambdaQuery = {
  sqlAndParams: QueryWithParams,
  cacheKeyQueries: QueryWithParams[],
  /** Bounds the source query on both ends; undefined when it's unbounded. */
  sourceDateRange?: QueryDateRange,
};

/**
 * A refresh group, as each pre-aggregation of the group describes it.
 */
export type RefreshGroupDescription = {
  /** `cube.group` */
  id: string;
  /**
   * The group's refresh keys: its watermark query. Among the pre-aggregation's own
   * `invalidateKeyQueries` only when its SQL reads the watermark.
   */
  invalidateKeyQueries: QueryWithParams[];
  /**
   * The version the group's snapshot is kept by: the compiler hashes the watermark query and
   * what each pre-aggregation of the group is built as.
   */
  version: string;
};

/**
 * The tables a refresh group serves: the ones its pre-aggregations had when a refresh of all of
 * them last completed. Stored in the cache driver as the tables cache is.
 */
export type RefreshGroupSnapshot = {
  /** Values of the group's refresh key the tables were refreshed for */
  refreshKeyValues: unknown[];
  updatedAt: number;
  /** When the checks it is based on started */
  checkedAt: number;
  /** By the table name of each pre-aggregation, without partition suffix or version */
  preAggregations: Record<string, {
    /** Structure version of the pre-aggregation's description, before partitioning */
    structureVersion: string;
    /**
     * The table each partition is served from. Its version entry gives the rest, and its name
     * the partition's range.
     */
    tables: string[];
  }>;
};

const refreshGroupSnapshotTableNames = (snapshot: RefreshGroupSnapshot): string[] => Object.values(snapshot.preAggregations)
  .flatMap(({ tables }) => tables);

const partitionRangeCache = new LRUCache<string, QueryDateRange>({ max: 100000 });

// A table's name ends with its content version, structure version and build time
const tableStructureVersion = (targetTableName: string): string => {
  const items = targetTableName.split('_');
  return items[items.length - 2];
};

/** The partition a table is built for: its name without content, structure version and build time */
const partitionTableNameOf = (targetTableName: string): string => targetTableName.split('_').slice(0, -3).join('_');

const RefreshGroupKeyValues = {
  /**
   * The form Cube Store gives values back in, whatever the cache driver: values a driver returns
   * as objects, such as dates, then compare equal to the ones recorded for another table.
   */
  normalize: (values: unknown[]): unknown[] => JSON.parse(JSON.stringify(values)),
};

/** What names the snapshot of a refresh group */
export type RefreshGroupKeyDescription = Pick<PreAggregationDescription, 'timezone' | 'preAggregationsSchema' | 'sourcePreAggregationsSchema'> & {
  refreshGroup: RefreshGroupDescription;
};

/** A partition, by its table name without version, in the refresh groups of its pre-aggregation */
export type RefreshGroupPartition = WatermarkScope & {
  refreshGroups: RefreshGroupDescription[];
  partitionTableName: string;
  /** Structure version of the partition's tables now: a table of another one isn't served */
  structureVersion: string;
  /** The partition's tables of that structure version, to report what its newest one is built for */
  versionEntries?: VersionEntry[];
};

/** Which table of a partition its refresh groups' snapshots name, and which one queries read */
export type RefreshGroupPartitionStatus = {
  /** `null` while queries read the partition as usual, from its newest table */
  servedTable: string | null;
  refreshGroups: {
    id: string;
    /** Unset until the group has a snapshot */
    snapshot?: {
      /** The watermark of the snapshot's tables */
      watermark: string | null;
      updatedAt: number;
      /** The partition's table in the snapshot, if any */
      table: string | null;
    };
    /**
     * The partition's newest table of its current structure that isn't being built and whose build
     * didn't fail; unset when it has none. The snapshot check reads it unless the partition's
     * current refresh keys call for an older one.
     */
    newestTable?: {
      table: string;
      /**
       * The watermark the table was last found current with, which a snapshot needs every partition
       * to share. Unset when none is recorded for this group, or the record expired.
       */
      watermark?: string | null;
    };
  }[];
};

/**
 * A pre-aggregation of a refresh group, as the refresh scheduler expands it.
 */
export type RefreshGroupMember = {
  preAggregation: PreAggregationDescription;
  /**
   * Its partitions, without the pre-aggregations they are built from: a table's version comes
   * from its own SQL and refresh keys, not from the tables it's built from
   */
  partitions: PreAggregationDescription[];
};

export type PreAggregationDescription = {
  /** Schema of `tableName`: Cube Store's for an external pre-aggregation */
  preAggregationsSchema: string;
  /** Schema of the tables built in the data source; unset means `preAggregationsSchema` */
  sourcePreAggregationsSchema?: string;
  /** Set when Cube Store's tables use a schema of their own */
  cubeStorePreAggregationsSchema?: string;
  type: PreAggregationType;
  preAggregationId: string;
  priority: number;
  dataSource: string;
  external: boolean;
  previewSql: QueryWithParams;
  timezone: string;
  indexesSql: IndexDescription[];
  invalidateKeyQueries: QueryWithParams[];
  partitionInvalidateKeyQueries: QueryWithParams[];
  structureVersionLoadSql: QueryWithParams;
  sql: QueryWithParams;
  loadSql: QueryWithParams;
  tableName: string;
  matchedTimeDimensionDateRange: QueryDateRange;
  granularity: string;
  partitionGranularity: string;
  preAggregationStartEndQueries: [QueryWithParams, QueryWithParams];
  timestampFormat: string;
  timestampPrecision: number;
  expandedPartition: boolean;
  unionWithSourceData: boolean;
  /** A query whose date range isn't fully within the build range runs on the data source instead */
  fallbackToSourceOutsideBuildRange?: boolean;
  /**
   * The query limits the time dimension by dates without a `matchedTimeDimensionDateRange`, such as
   * a rolling window: set only with `fallbackToSourceOutsideBuildRange`, which then falls back
   */
  dateRangeUnresolved?: boolean;
  buildRangeStart?: string;
  buildRangeEnd?: string;
  updateWindowSeconds?: number;
  sealAt?: string;
  rollupLambdaId?: string;
  lastRollupLambda?: boolean;
  usageMapping?: Record<string, { dateRange?: QueryDateRange }>;
  readOnly?: boolean;
  streamOffset?: string;
  uniqueKeyColumns?: string[] | null;
  aggregationsColumns?: string[];
  createTableIndexes?: CreateTableIndex[];
  outputColumnTypes?: TableColumn[] | null;
  /** The refresh groups it's in: queries read it from their snapshots only when they all agree */
  refreshGroups?: RefreshGroupDescription[];
  /** The watermark query of each refresh group whose WATERMARKS the SQL reads */
  watermarks?: WatermarkQueries;
};

/**
 * The description with each `WATERMARKS` param replaced. The structure version stays the one of
 * the SQL as written, so a new watermark changes a table's content version, not its structure.
 */
export function replaceWatermarksInDescription(
  preAggregation: PreAggregationDescription,
  values: WatermarkValues,
): PreAggregationDescription {
  const replace = <T extends QueryWithParams | undefined>(query: T) => replaceWatermarksInQuery(query, values);
  return {
    ...preAggregation,
    // Only when the SQL changes: an unclipped partition reuses its SQL tuple otherwise
    ...(hasWatermarkParams(preAggregation.loadSql?.[1]) ?
      { structureVersionLoadSql: preAggregation.structureVersionLoadSql || preAggregation.loadSql } :
      {}),
    loadSql: replace(preAggregation.loadSql),
    sql: replace(preAggregation.sql),
    previewSql: replace(preAggregation.previewSql),
    invalidateKeyQueries: preAggregation.invalidateKeyQueries?.map(replace),
    partitionInvalidateKeyQueries: preAggregation.partitionInvalidateKeyQueries?.map(replace),
    preAggregationStartEndQueries: preAggregation.preAggregationStartEndQueries &&
      [replace(preAggregation.preAggregationStartEndQueries[0]), replace(preAggregation.preAggregationStartEndQueries[1])],
    indexesSql: preAggregation.indexesSql?.map(index => ({ ...index, sql: replace(index.sql) })),
  };
}

export const tablesToVersionEntries = (schema: string, tables: TableCacheEntry[]): VersionEntry[] => R.sortBy(
  table => -table.last_updated_at,
  tables.map(table => {
    const match = (table.table_name || table.TABLE_NAME).match(/(.+)_(.+)_(.+)_(.+)/);

    if (!match) {
      return null;
    }

    const entity: any = {
      table_name: `${schema}.${match[1]}`,
      content_version: match[2],
      structure_version: match[3],
    };

    if (match[4].length < 13) {
      entity.last_updated_at = decodeTimeStamp(match[4]);
      entity.naming_version = 2;
    } else {
      entity.last_updated_at = parseInt(match[4], 10);
    }

    if (table.build_range_end) {
      entity.build_range_end = table.build_range_end;
    }

    return entity;
  }).filter(R.identity)
);

// The refresh scheduler runs every few seconds, the active mark lives for the touch timeout
const REFRESH_ACTIVE_MARK_INTERVAL = 60 * 1000;

export type PreAggregationsOptions = {
  maxPartitions?: number;
  maxSourceRowLimit?: number;
  preAggregationsSchemaCacheExpire?: number;
  loadCacheQueueOptions?: Partial<Omit<QueryQueueOptions, 'queryHandlers' | 'cancelHandlers'>>;
  queueOptions?: (dataSource: string) => DataSourceQueueOptions | Promise<DataSourceQueueOptions>;
  cubeStoreDriverFactory?: () => Promise<CubeStoreDriver>;
  continueWaitTimeout?: number;
  cacheAndQueueDriver?: CacheAndQueryDriverType;
  skipExternalCacheAndQueue?: boolean;
  externalDriverFactory?: DriverFactory;
  structureVersionPersistTime?: number;
  touchTablePersistTime?: number;
  preAggBackoffMaxTime?: number;
  dropPreAggregationsWithoutTouch?: boolean;
  usedTablePersistTime?: number;
  externalRefresh?: boolean;
  /**
   * Set by `QueryOrchestrator` when other orchestrators share this pre-aggregation cache.
   * Each keeps its own refresh end, and drop without touch waits for every one refreshing.
   */
  sharedCacheOrchestratorId?: string;
};

export class PreAggregations {
  public readonly options: PreAggregationsOptions;

  public readonly externalDriverFactory: DriverFactory;

  public readonly structureVersionPersistTime: number;

  private readonly touchTablePersistTime: number;

  private readonly preAggBackoffMaxTime: number;

  public readonly dropPreAggregationsWithoutTouch: boolean;

  private readonly usedTablePersistTime: number;

  private readonly externalRefresh: boolean;

  private readonly loadCacheQueue: Record<string, QueryQueue> = {};

  private readonly queue: Record<string, QueryQueue> = {};

  private readonly usedCache: LRUCache<string, true>;

  private readonly touchCache: LRUCache<string, true>;

  // The values last written for a table, so each is written once per touch period
  protected readonly refreshGroupTableKeyTouchCache: LRUCache<string, string>;

  // The tables of snapshots, by the key that names them for good
  protected readonly refreshGroupTablesCache: LRUCache<string, string[]>;

  protected refreshActiveMarkedAt: number = 0;

  public constructor(
    private readonly redisPrefix: string,
    private readonly driverFactory: DriverFactoryByDataSource,
    private readonly logger: LoggerFn,
    protected readonly queryCache: QueryCache,
    options: PreAggregationsOptions,
  ) {
    this.options = options;

    this.externalDriverFactory = options.externalDriverFactory;
    this.structureVersionPersistTime = options.structureVersionPersistTime || 60 * 60 * 24 * 30;
    this.touchTablePersistTime = options.touchTablePersistTime || getEnv('touchPreAggregationTimeout');
    this.preAggBackoffMaxTime = options.preAggBackoffMaxTime || getEnv('preAggBackoffMaxTime');
    this.dropPreAggregationsWithoutTouch = options.dropPreAggregationsWithoutTouch || getEnv('dropPreAggregationsWithoutTouch');
    this.usedTablePersistTime = options.usedTablePersistTime || getEnv('dbQueryTimeout');
    this.externalRefresh = options.externalRefresh;

    /**
     * Comment for both caches: used and touch:
     *
     * Memory usage: By default, it defines max as 8096 keys,
     * let's assume that avg key size is 64 symbols, it's around 100 bytes
     * with V8's internal stuff:
     *
     * 100 x 8096 = 809 bytes, max 1Mb in memory.
     *
     * However, this is a theoretical limit. In practice, even a couple of thousand
     * is a very large number
     */
    this.usedCache = new LRUCache({
      max: getEnv('usedPreAggregationCacheMaxCount'),
      ttl: Math.round(this.usedTablePersistTime / 2) * 1000,
      allowStale: false,
      updateAgeOnGet: false
    });
    this.touchCache = new LRUCache({
      max: getEnv('touchPreAggregationCacheMaxCount'),
      ttl: getEnv('touchPreAggregationCacheMaxAge') * 1000,
      allowStale: false,
      updateAgeOnGet: false
    });
    this.refreshGroupTableKeyTouchCache = new LRUCache({
      max: getEnv('touchPreAggregationCacheMaxCount'),
      ttl: getEnv('touchPreAggregationCacheMaxAge') * 1000,
      allowStale: false,
      updateAgeOnGet: false
    });
    this.refreshGroupTablesCache = new LRUCache({ max: 1024 });
  }

  protected tablesUsedRedisKey(tableName: string): string {
    // TODO add dataSource?
    return this.queryCache.getKey('SQL_PRE_AGGREGATIONS_TABLES_USED', tableName);
  }

  protected tablesTouchRedisKey(tableName: string): string {
    // TODO add dataSource?
    return this.queryCache.getKey('SQL_PRE_AGGREGATIONS_TABLES_TOUCH', tableName);
  }

  protected preAggBackoffRedisKey(tableName: string): string {
    // TODO add dataSource?
    return this.queryCache.getKey('SQL_PRE_AGGREGATIONS_BACKOFF', tableName);
  }

  protected refreshEndReachedKey(orchestratorId: string = this.options.sharedCacheOrchestratorId || '') {
    // TODO add dataSource?
    return this.queryCache.getKey('SQL_PRE_AGGREGATIONS_REFRESH_END_REACHED', encodeURIComponent(orchestratorId));
  }

  // Encoded, as Cube Store lists keys by the part before their last `:`
  protected refreshActiveKey(orchestratorId: string) {
    return this.queryCache.getKey('SQL_PRE_AGGREGATIONS_REFRESH_ACTIVE', encodeURIComponent(orchestratorId));
  }

  public static refreshGroupKeyDescriptions(preAggregation: PreAggregationDescription): RefreshGroupKeyDescription[] {
    const { timezone, preAggregationsSchema, sourcePreAggregationsSchema } = preAggregation;
    return (preAggregation.refreshGroups || []).map(refreshGroup => ({
      refreshGroup, timezone, preAggregationsSchema, sourcePreAggregationsSchema,
    }));
  }

  /**
   * Snapshots are kept by group, time zone, schema and version: a change to the group starts it
   * anew. Partition bounds shift with the time zone without changing the group's version.
   */
  public refreshGroupSnapshotKey(preAggregation: RefreshGroupKeyDescription, groupVersion: string): string {
    return this.queryCache.getKey('SQL_PRE_AGGREGATIONS_REFRESH_GROUP', PreAggregations.refreshGroupKeyPart(preAggregation, groupVersion));
  }

  // The watermark of a snapshot, kept apart so a query that reads only the value skips the tables
  protected refreshGroupWatermarkKey(preAggregation: RefreshGroupKeyDescription, groupVersion: string): string {
    return this.queryCache.getKey('SQL_PRE_AGGREGATIONS_REFRESH_GROUP_WATERMARK', PreAggregations.refreshGroupKeyPart(preAggregation, groupVersion));
  }

  protected static refreshGroupKeyPart(preAggregation: RefreshGroupKeyDescription, groupVersion: string): string {
    const { refreshGroup, timezone, preAggregationsSchema, sourcePreAggregationsSchema } = preAggregation;
    return encodeURIComponent(`${refreshGroup.id}_${timezone || 'UTC'}_${sourcePreAggregationsSchema || preAggregationsSchema}_${groupVersion}`);
  }

  /**
   * The watermark each group last finished a refresh with, every table of its snapshot built for
   * it, read from the snapshot a query in `scope` would read. None for a group that hasn't
   * finished one yet.
   */
  public async refreshGroupWatermarks(queries: WatermarkQueries, scope: WatermarkScope): Promise<WatermarkValues> {
    const entries = await Promise.all(Object.entries(queries).map(async ([groupId, { query, version: groupVersion }]) => {
      // A group's invalidate key queries are its watermark query
      const group: RefreshGroupKeyDescription = {
        refreshGroup: { id: groupId, invalidateKeyQueries: [query], version: groupVersion },
        timezone: scope.timezone,
        preAggregationsSchema: scope.preAggregationsSchema,
      };
      return [
        groupId,
        await this.queryCache.getCacheDriver().get<unknown[]>(this.refreshGroupWatermarkKey(group, groupVersion)),
      ] as const;
    }));
    return Object.fromEntries(entries
      .filter(([, refreshKeyValues]) => refreshKeyValues)
      .map(([groupId, refreshKeyValues]) => [groupId, watermarkValueFromResult(refreshKeyValues![0])]));
  }

  // The snapshot of the group's version: none until the refresh worker checks the group with it
  public async getRefreshGroupSnapshot(preAggregation: RefreshGroupKeyDescription): Promise<RefreshGroupSnapshot | null> {
    return this.getRefreshGroupSnapshotAt(this.refreshGroupSnapshotKey(preAggregation, preAggregation.refreshGroup.version));
  }

  protected async getRefreshGroupSnapshotAt(key: string): Promise<RefreshGroupSnapshot | null> {
    return await this.queryCache.getCacheDriver().get(key) || null;
  }

  /**
   * Lives as long as a table that isn't touched: the refresh scheduler writes it again once half
   * of that has passed, and once it stops, the tables the snapshot names are no longer kept.
   */
  protected async setRefreshGroupSnapshot(
    preAggregation: RefreshGroupKeyDescription,
    groupVersion: string,
    snapshot: RefreshGroupSnapshot,
  ): Promise<void> {
    const cacheDriver = this.queryCache.getCacheDriver();
    const key = this.refreshGroupSnapshotKey(preAggregation, groupVersion);
    const tables = refreshGroupSnapshotTableNames(snapshot);
    // First and a minute longer, so a drop that can find the snapshot finds its tables
    await cacheDriver.set(this.refreshGroupTablesKey(key, tables), tables, this.touchTablePersistTime + 60);
    await cacheDriver.set(key, snapshot, this.touchTablePersistTime);
    await cacheDriver.set(this.refreshGroupWatermarkKey(preAggregation, groupVersion), snapshot.refreshKeyValues, this.touchTablePersistTime);
  }

  /**
   * Named by the snapshot and its tables, so the list a key holds never changes, and dropping
   * orphaned tables reads a snapshot's tables again only once they change.
   */
  protected refreshGroupTablesKey(snapshotKey: string, tables: string[]): string {
    const hash = crypto.createHash('md5').update(JSON.stringify([snapshotKey, tables])).digest('hex');
    return this.queryCache.getKey('SQL_PRE_AGGREGATIONS_REFRESH_GROUP_TABLES', hash);
  }

  protected refreshGroupTableKey(targetTableName: string, groupId: string): string {
    return this.queryCache.getKey('SQL_PRE_AGGREGATIONS_TABLE_REFRESH_GROUP_KEY', encodeURIComponent(`${groupId}_${targetTableName}`));
  }

  /**
   * The values of a group's refresh keys a table was last found current with: its own refresh
   * keys, as checked with them, call for it. A table's version can't tell them, as only a table
   * built with the watermark is versioned by it.
   */
  public async setRefreshGroupTableKeyValues(targetTableName: string, groupId: string, refreshKeyValues: unknown[]): Promise<void> {
    await this.queryCache.getCacheDriver().set(
      this.refreshGroupTableKey(targetTableName, groupId),
      RefreshGroupKeyValues.normalize(refreshKeyValues),
      this.touchTablePersistTime
    );
  }

  /**
   * Keeps the record of a table the group serves, or may switch to, as long as the table lasts:
   * written at build, it would otherwise expire while the table is still in use. A table found
   * current with newer values gets those.
   */
  protected async touchRefreshGroupTableKeyValues(targetTableName: string, groupId: string, refreshKeyValues: unknown[]): Promise<void> {
    const touchKey = JSON.stringify([groupId, targetTableName]);
    const serialized = JSON.stringify(refreshKeyValues);
    if (this.refreshGroupTableKeyTouchCache.get(touchKey) === serialized) {
      return;
    }
    this.refreshGroupTableKeyTouchCache.set(touchKey, serialized);

    try {
      await this.setRefreshGroupTableKeyValues(targetTableName, groupId, refreshKeyValues);
    } catch (e: unknown) {
      this.refreshGroupTableKeyTouchCache.delete(touchKey);

      throw e;
    }
  }

  public async getRefreshGroupTableKeyValues(targetTableName: string, groupId: string): Promise<unknown[] | null> {
    return await this.queryCache.getCacheDriver().get(this.refreshGroupTableKey(targetTableName, groupId)) || null;
  }

  /**
   * Tables of every refresh group snapshot. Dropping orphaned tables keeps them, as queries read
   * them for as long as the snapshot lasts, even after newer versions are built.
   */
  public async refreshGroupSnapshotTables(): Promise<string[]> {
    const cacheDriver = this.queryCache.getCacheDriver();
    const keys: string[] = await cacheDriver.keysStartingWith(this.queryCache.getKey('SQL_PRE_AGGREGATIONS_REFRESH_GROUP_TABLES', ''));
    const lists = await Promise.all(keys.map(async key => {
      const cached = this.refreshGroupTablesCache.get(key);
      if (cached) {
        return cached;
      }
      // A key that expired since it was listed is written again under the same name
      const tables = await cacheDriver.get<string[]>(key);
      if (tables) {
        this.refreshGroupTablesCache.set(key, tables);
      }
      return tables || [];
    }));
    // A key's list never changes, so only a key the store no longer lists leaves the cache
    const listed = new Set(keys);

    for (const key of [...this.refreshGroupTablesCache.keys()]) {
      if (!listed.has(key)) {
        this.refreshGroupTablesCache.delete(key);
      }
    }
    return lists.flat();
  }

  /**
   * A partition whose own refresh keys still call for its table is current with the group's
   * watermark as of the check, so a new watermark that changes no table moves the snapshot at once.
   * A pre-aggregation in several groups has its tables checked against each of them apart.
   */
  public async updateRefreshGroupSnapshot(
    group: RefreshGroupDescription,
    members: RefreshGroupMember[],
    requestId: string,
    // Bounds the partitions checked at once
    limit: <T>(check: () => Promise<T>) => Promise<T> = check => check(),
    // Waits up to the lock's lifetime for a worker holding it, for a caller that won't check again
    waitForLock = false,
  ): Promise<RefreshGroupSnapshot | null> {
    const { timezone, preAggregationsSchema, sourcePreAggregationsSchema } = members[0].preAggregation;
    const first: RefreshGroupKeyDescription = { refreshGroup: group, timezone, preAggregationsSchema, sourcePreAggregationsSchema };
    const groupVersion = group.version;
    const key = this.refreshGroupSnapshotKey(first, groupVersion);

    // Checks take a while: a snapshot written meanwhile from checks that started later is kept
    const checkedAt = new Date().getTime();
    // The group's watermark as of now, which every check then reads: a pass that builds nothing
    // with it doesn't renew it
    await Promise.all(R.uniq(members.map(({ preAggregation }) => preAggregation.dataSource || 'default')).flatMap(
      dataSource => group.invalidateKeyQueries.map(sqlQuery => this.queryCache.cacheRefreshKeyResult(
        sqlQuery,
        REFRESH_KEY_CACHE_TTL_SECONDS,
        { waitForRenew: true, priority: QueuePriority.Background, requestId, dataSource },
      ))
    ));
    const loadCacheByDataSource: Record<string, PreAggregationLoadCache> = {};
    const resolved = await Promise.all(members.map(async ({ preAggregation, partitions }) => ({
      preAggregation,
      partitions: await Promise.all(partitions.map(target => limit(async () => {
        const { preAggregationsTablesToTempTables } = await this.loadAllPreAggregationsIfNeeded({
          preAggregations: [target],
          preAggregationsLoadCacheByDataSource: loadCacheByDataSource,
          requestId,
          isJob: true,
          dryRun: true,
        });
        const [[, result]] = preAggregationsTablesToTempTables;
        if (result.versionStatus === 'done') {
          const groupKeyValues = RefreshGroupKeyValues.normalize(result.refreshGroupKeyValues?.[group.id] || []);
          await this.touchRefreshGroupTableKeyValues(result.targetTableName, group.id, groupKeyValues);
          return { tableName: target.tableName, built: { groupKeyValues, table: result.targetTableName } };
        }
        // Its own refresh keys have changed since the newest table was last current
        const builtGroupKeyValues = result.latestBuilt &&
          await this.getRefreshGroupTableKeyValues(result.latestBuilt.targetTableName, group.id);
        if (builtGroupKeyValues) {
          await this.touchRefreshGroupTableKeyValues(result.latestBuilt!.targetTableName, group.id, builtGroupKeyValues);
        }
        return {
          tableName: target.tableName,
          built: builtGroupKeyValues ? { groupKeyValues: builtGroupKeyValues, table: result.latestBuilt!.targetTableName } : null,
        };
      }))),
    })));

    let result: RefreshGroupSnapshot | null = null;
    // One worker at a time reads and writes a group's snapshot. A worker that finds it locked
    // leaves it to the one holding the lock, unless it waits.
    const write = async () => {
      const existing = await this.getRefreshGroupSnapshotAt(key);
      if (existing && existing.checkedAt > checkedAt) {
        result = existing;
        return;
      }

      const all = resolved.flatMap(member => member.partitions);
      // Every partition's newest table built for the same value, even one the group's refresh keys
      // have moved on from: a group rebuilt slower than its key changes still moves forward
      const complete = all.length > 0 && all.every(p => p.built && R.equals(p.built.groupKeyValues, all[0].built?.groupKeyValues));
      const refreshKeyValues = complete ? all[0].built!.groupKeyValues : existing?.refreshKeyValues;

      let snapshot: RefreshGroupSnapshot | null = existing;
      if (refreshKeyValues) {
        snapshot = {
          refreshKeyValues,
          updatedAt: new Date().getTime(),
          checkedAt,
          // The version holds every structure, so a previous entry is of the same one
          preAggregations: Object.fromEntries(resolved.map(({ preAggregation, partitions }) => {
            // Indexed once: a member can have thousands of partitions
            const previousByPartition = new Map<string, string>();

            for (const table of existing?.preAggregations[preAggregation.tableName]?.tables ?? []) {
              const partition = partitionTableNameOf(table);
              if (!previousByPartition.has(partition)) {
                previousByPartition.set(partition, table);
              }
            }
            const tables = partitions.map(({ tableName, built }) => (
              built && R.equals(built.groupKeyValues, refreshKeyValues)
                ? built.table
                : previousByPartition.get(tableName)
            ));
            return [preAggregation.tableName, {
              structureVersion: getStructureVersion(preAggregation),
              tables: tables.filter(Boolean) as string[],
            }];
          })),
        };
      }

      // An unchanged snapshot is written again only to renew it, once half of its lifetime has passed
      const keepExisting = !!existing && !!snapshot && snapshot !== existing &&
        R.equals([existing.refreshKeyValues, existing.preAggregations], [snapshot.refreshKeyValues, snapshot.preAggregations]) &&
        checkedAt - existing.updatedAt < this.touchTablePersistTime * 1000 / 2;
      if (keepExisting) {
        snapshot = existing;
      } else if (snapshot) {
        await this.setRefreshGroupSnapshot(first, groupVersion, snapshot);
        // The replaced snapshot's tables are kept only as long as a query that read it can use them
        const previousTables = existing && refreshGroupSnapshotTableNames(existing);
        const previousTablesKey = previousTables && this.refreshGroupTablesKey(key, previousTables);
        if (previousTablesKey && previousTablesKey !== this.refreshGroupTablesKey(key, refreshGroupSnapshotTableNames(snapshot))) {
          await this.queryCache.getCacheDriver().set(previousTablesKey, previousTables, this.usedTablePersistTime);
        }
      }

      result = snapshot;
    };
    const deadline = Date.now() + 60 * 1000;
    while (!(await this.queryCache.withLock(key, 60, write)) && waitForLock && Date.now() < deadline) {
      await pausePromise(1000);
    }

    return result;
  }

  /**
   * What the refresh groups of each partition serve, as queries would read it: every group's
   * snapshot names the same tables of the pre-aggregation, built for its current structure.
   */
  public async refreshGroupPartitionStatuses(partitions: RefreshGroupPartition[]): Promise<RefreshGroupPartitionStatus[]> {
    type IndexedSnapshot = {
      snapshot: RefreshGroupSnapshot;
      // By partition: the pre-aggregation whose entry has its table, that entry's tables and the table
      byPartition: Map<string, { preAggregation: string, tables: string, table: string }>;
    };
    // Each snapshot is read and indexed once, as a jobs poll can ask for thousands of its partitions
    const snapshots = new Map<string, Promise<IndexedSnapshot | null>>();
    const snapshotOf = (group: RefreshGroupKeyDescription) => {
      const key = this.refreshGroupSnapshotKey(group, group.refreshGroup.version);
      if (!snapshots.has(key)) {
        snapshots.set(key, this.getRefreshGroupSnapshot(group).then(snapshot => {
          if (!snapshot) {
            return null;
          }
          const byPartition = new Map<string, { preAggregation: string, tables: string, table: string }>();
          Object.entries(snapshot.preAggregations).forEach(([preAggregation, { tables }]) => {
            const sorted = JSON.stringify([...tables].sort());
            tables.forEach(table => {
              const partition = partitionTableNameOf(table);
              if (!byPartition.has(partition)) {
                byPartition.set(partition, { preAggregation, tables: sorted, table });
              }
            });
          });
          return { snapshot, byPartition };
        }));
      }
      return snapshots.get(key)!;
    };

    // Cache reads per partition and group: run in batches, as a request can cover thousands of them
    const inBatches = async <T, Result>(items: T[], read: (item: T) => Promise<Result>): Promise<Result[]> => {
      const results: Result[] = [];

      for (const batch of R.splitEvery(PreAggregations.refreshGroupTableReadBatch, items)) {
        results.push(...await Promise.all(batch.map(read)));
      }

      return results;
    };
    const newestTables = await inBatches(partitions, async ({ structureVersion, versionEntries }) => {
      const newest = await this.newestEntryWithoutBuildRecord(
        (versionEntries || []).filter(entry => entry.structure_version === structureVersion),
      );
      return newest ? PreAggregations.targetTableName(newest) : null;
    });
    const reads = R.uniq(partitions.flatMap(({ refreshGroups }, i) => {
      const table = newestTables[i];
      return table ? refreshGroups.map(({ id }) => JSON.stringify([table, id])) : [];
    }));
    const recordedKeyValues = new Map(R.zip(reads, await inBatches(reads, key => {
      const [table, id] = JSON.parse(key);
      return this.getRefreshGroupTableKeyValues(table, id);
    })));

    return Promise.all(partitions.map(async ({ refreshGroups, partitionTableName, structureVersion, timezone, preAggregationsSchema }, i) => {
      const newestTable = newestTables[i];
      const groups = await Promise.all(refreshGroups.map(async refreshGroup => {
        const { id } = refreshGroup;
        const indexed = await snapshotOf({ refreshGroup, timezone, preAggregationsSchema });
        const entry = indexed?.byPartition.get(partitionTableName);
        return {
          id,
          snapshot: indexed?.snapshot || null,
          entry,
          table: entry?.table || null,
          newestKeyValues: newestTable ? recordedKeyValues.get(JSON.stringify([newestTable, id])) : null,
        };
      }));

      const [first] = groups;
      const served = !!first?.table && tableStructureVersion(first.table) === structureVersion &&
        groups.every(({ entry }) => entry && entry.preAggregation === first.entry!.preAggregation && entry.tables === first.entry!.tables);

      return {
        servedTable: served ? first.table : null,
        refreshGroups: groups.map(({ id, snapshot, table, newestKeyValues }) => ({
          id,
          ...(snapshot ? {
            snapshot: { watermark: watermarkValueFromResult(snapshot.refreshKeyValues[0]), updatedAt: snapshot.updatedAt, table },
          } : {}),
          ...(newestTable ? {
            newestTable: {
              table: newestTable,
              ...(newestKeyValues ? { watermark: watermarkValueFromResult(newestKeyValues[0]) } : {}),
            },
          } : {}),
        })),
      };
    }));
  }

  /**
   * The watermarks a query or build renders WATERMARKS with, beyond the `known` ones. An instance
   * that leaves refreshes to a refresh worker reads the values that worker cached, and runs a
   * watermark query itself only when none is cached yet.
   */
  protected async resolveWatermarks(
    queries: WatermarkQueries | undefined,
    loadCache: PreAggregationLoadCache,
    queryBody: QueryBody,
    known: WatermarkValues,
  ): Promise<WatermarkValues> {
    let values = known;
    if (this.externalRefresh && !queryBody.isJob) {
      const missing = Object.fromEntries(Object.entries(queries || {}).filter(([groupId]) => !(groupId in values)));
      values = { ...values, ...await PreAggregations.cachedWatermarkValues(missing, query => loadCache.cachedKeyQueryResult(query)) };
    }
    return resolveWatermarks(queries, loadCache, queryBody.cacheMode === 'must-revalidate', QueuePriority.Interactive, values);
  }

  /**
   * The range of a partition, from the date its table name ends with: `20240101`, `2024010112`
   * or `202401011230`. None for a pre-aggregation without partitions.
   */
  protected static partitionRange(preAggregation: PreAggregationDescription, partitionTableName: string): QueryDateRange | undefined {
    const { partitionGranularity, timestampPrecision } = preAggregation;
    const suffix = partitionTableName.substring(preAggregation.tableName.length);
    const match = partitionGranularity && suffix.match(/^(\d{4})(\d{2})(\d{2})(\d{2})?(\d{2})?$/);
    if (!match) {
      return undefined;
    }
    // Every query reads the ranges of the partitions it may union
    const key = `${partitionGranularity}_${timestampPrecision}_${suffix}`;
    let range = partitionRangeCache.get(key);
    if (!range) {
      const [, year, month, day, hour = '00', minute = '00'] = match;
      const start = `${year}-${month}-${day}T${hour}:${minute}:00.000`;
      [range] = PreAggregationPartitionRangeLoader.timeSeries(partitionGranularity, [start, start], timestampPrecision);
      partitionRangeCache.set(key, range);
    }
    return range;
  }

  /**
   * `null` when the snapshots can't serve the pre-aggregation, so it loads as usual: one of its
   * groups has none for it, or its groups name different tables. A partition the snapshots lack,
   * or whose table is gone, holds no data.
   */
  protected async loadFromRefreshGroupSnapshot(
    preAggregation: PreAggregationDescription,
    loadCache: PreAggregationLoadCache,
  ): Promise<(LoadPreAggregationResult & { partitionStarts?: string[] }) | null> {
    const snapshots = await Promise.all(
      PreAggregations.refreshGroupKeyDescriptions(preAggregation).map(group => loadCache.getRefreshGroupSnapshot(group))
    );
    const structureVersion = getStructureVersion(preAggregation);
    const entries = snapshots.map(snapshot => snapshot?.preAggregations[preAggregation.tableName]);
    const [entry] = entries;
    if (!entry || entries.some(e => !e || e.structureVersion !== structureVersion)) {
      return null;
    }
    const tables = [...entry.tables].sort();
    if (entries.some(e => !R.equals([...e!.tables].sort(), tables))) {
      return null;
    }

    const { versionEntries } = await loadCache.getVersionEntries(preAggregation);
    const versionEntryByTable = new Map(versionEntries.map(e => [PreAggregations.targetTableName(e), e]));
    const partitions = entry.tables.flatMap(targetTableName => {
      const versionEntry = versionEntryByTable.get(targetTableName);
      return versionEntry ? [{ targetTableName, versionEntry }] : [];
    });
    if (!partitions.length) {
      return null;
    }

    type Partition = typeof partitions[number];
    const partitionsFor = (dateRange?: QueryDateRange) => (
      preAggregation.partitionGranularity && dateRange
        ? partitions.filter(({ versionEntry }) => {
          const range = PreAggregations.partitionRange(preAggregation, versionEntry.table_name);
          return !range || (range[0] <= dateRange[1] && range[1] >= dateRange[0]);
        })
        : partitions
    );
    const targetTableNameFor = (selected: Partition[]) => {
      if (!selected.length) {
        // A table of the same structure, so the query still runs
        return `(SELECT * FROM ${partitions[partitions.length - 1].targetTableName} WHERE 1 = 0)`;
      }
      if (selected.length === 1) {
        return selected[0].targetTableName;
      }
      return `(${selected.map(p => `SELECT * FROM ${p.targetTableName}`).join(' UNION ALL ')})`;
    };

    const selected = partitionsFor(preAggregation.matchedTimeDimensionDateRange);
    const usageTargetTableNames = preAggregation.usageMapping && Object.fromEntries(
      Object.entries(preAggregation.usageMapping).map(([suffix, usage]) => [
        suffix,
        targetTableNameFor(usage.dateRange ? partitionsFor(usage.dateRange) : selected),
      ])
    );

    return {
      targetTableName: targetTableNameFor(selected),
      refreshKeyValues: [],
      lastUpdatedAt: getLastUpdatedAtTimestamp(selected.map(p => p.versionEntry.last_updated_at)),
      buildRangeEnd: selected.length ? selected[selected.length - 1].versionEntry.build_range_end : undefined,
      isMultiTableUnion: selected.length !== 1,
      usageTargetTableNames,
      // The query's partitions the snapshot holds
      partitionStarts: selected.flatMap(({ versionEntry }) => {
        const range = PreAggregations.partitionRange(preAggregation, versionEntry.table_name);
        return range ? [range[0]] : [];
      }),
    };
  }

  protected static readsTable(sql: string, tableName: string): boolean {
    for (let at = sql.indexOf(tableName); at !== -1; at = sql.indexOf(tableName, at + 1)) {
      // Not a table whose name only starts with this one
      if (!/\w/.test(sql.charAt(at + tableName.length))) {
        return true;
      }
    }
    return false;
  }

  /**
   * Whether a later pre-aggregation of the list is built from this one. A false match only keeps
   * the pre-aggregation off the snapshot.
   */
  protected isBuildDependency(preAggregations: PreAggregationDescription[], index: number): boolean {
    return this.dependents(preAggregations, index).length > 0;
  }

  /**
   * The later pre-aggregations of the list that are built from this one, as a rollup is from
   * an `original_sql` it uses.
   */
  protected dependents(preAggregations: PreAggregationDescription[], index: number): PreAggregationDescription[] {
    const { tableName } = preAggregations[index];
    return preAggregations.slice(index + 1).filter(({ loadSql }) => PreAggregations.readsTable(loadSql?.[0] || '', tableName));
  }

  protected preAggBuildStatusRedisKey(tableName: string): string {
    // TODO add dataSource?
    return this.queryCache.getKey('SQL_PRE_AGGREGATIONS_BUILD_STATUS', tableName);
  }

  public async setPreAggregationBuildStatus(tableName: string, status: PreAggregationBuildStatus): Promise<void> {
    await this.queryCache.getCacheDriver().set(
      this.preAggBuildStatusRedisKey(tableName),
      status,
      PRE_AGG_BUILD_STATUS_PERSIST_TIME
    );
  }

  public async getPreAggregationBuildStatus(tableName: string): Promise<PreAggregationBuildStatus | null> {
    return await this.queryCache.getCacheDriver().get(this.preAggBuildStatusRedisKey(tableName)) || null;
  }

  public async removePreAggregationBuildStatus(tableName: string): Promise<void> {
    await this.queryCache.getCacheDriver().remove(this.preAggBuildStatusRedisKey(tableName));
  }

  /**
   * The queue times a build out on its own and records the failure, so a build
   * that is still marked as running long past that timeout is one whose process
   * is gone and will never report an outcome.
   */
  protected async isBuildAbandoned(dataSource: string, buildStatus: PreAggregationBuildStatus): Promise<boolean> {
    if (!buildStatus.startedAt) {
      return false;
    }

    const { executionTimeout } = await this.options.queueOptions?.(dataSource) || {};
    const limit = (executionTimeout || getEnv('dbQueryTimeout')) * 1000 * ABANDONED_BUILD_TIMEOUT_FACTOR;

    return new Date().getTime() - buildStatus.startedAt > limit;
  }

  /**
   * The table's last build failed or was abandoned, so the table may hold
   * partial data. A build that is still running doesn't count.
   */
  public async isBuildFailed(dataSource: string, tableName: string): Promise<boolean> {
    const buildStatus = await this.getPreAggregationBuildStatus(tableName);
    if (buildStatus?.status === 'failure') {
      return true;
    }

    return buildStatus?.status === 'building' && this.isBuildAbandoned(dataSource, buildStatus);
  }

  public async addTableUsed(tableName: string): Promise<void> {
    if (this.usedCache.has(tableName)) {
      return;
    }

    try {
      this.usedCache.set(tableName, true);

      await this.queryCache.getCacheDriver().set(
        this.tablesUsedRedisKey(tableName),
        true,
        this.usedTablePersistTime
      );
    } catch (e: unknown) {
      this.usedCache.delete(tableName);

      throw e;
    }
  }

  public async tablesUsed() {
    return (await this.queryCache.getCacheDriver().keysStartingWith(this.tablesUsedRedisKey('')))
      .map(k => k.replace(this.tablesUsedRedisKey(''), ''));
  }

  public async removeTableUsed(tableName: string): Promise<void> {
    this.usedCache.delete(tableName);

    await this.queryCache.getCacheDriver().remove(this.tablesUsedRedisKey(tableName));
  }

  public async updateLastTouch(tableName: string): Promise<void> {
    if (this.touchCache.has(tableName)) {
      return;
    }

    try {
      this.touchCache.set(tableName, true);

      await this.queryCache.getCacheDriver().set(
        this.tablesTouchRedisKey(tableName),
        new Date().getTime(),
        this.touchTablePersistTime
      );
    } catch (e: unknown) {
      this.touchCache.delete(tableName);

      throw e;
    }
  }

  public async tablesTouched() {
    return (await this.queryCache.getCacheDriver().keysStartingWith(this.tablesTouchRedisKey('')))
      .map(k => k.replace(this.tablesTouchRedisKey(''), ''));
  }

  public async removeTableTouched(tableName: string): Promise<void> {
    this.touchCache.delete(tableName);

    await this.queryCache.getCacheDriver().remove(this.tablesTouchRedisKey(tableName));
  }

  public async updatePreAggBackoff(tableName: string, backoffData: { backoffMultiplier: number, nextTimestamp: Date }): Promise<void> {
    await this.queryCache.getCacheDriver().set(
      this.preAggBackoffRedisKey(tableName),
      JSON.stringify(backoffData),
      this.preAggBackoffMaxTime
    );
  }

  public async removePreAggBackoff(tableName: string): Promise<void> {
    await this.queryCache.getCacheDriver().remove(this.preAggBackoffRedisKey(tableName));
  }

  public getPreAggBackoffMaxTime(): number {
    return this.preAggBackoffMaxTime;
  }

  public async getPreAggBackoff(tableName: string): Promise<{ backoffMultiplier: number, nextTimestamp: Date } | null> {
    const res = await this.queryCache.getCacheDriver().get(this.preAggBackoffRedisKey(tableName));

    if (!res) {
      return null;
    }

    const parsed = JSON.parse(res);
    return {
      backoffMultiplier: parsed.backoffMultiplier,
      nextTimestamp: new Date(parsed.nextTimestamp),
    };
  }

  public async updateRefreshEndReached() {
    return this.queryCache.getCacheDriver().set(this.refreshEndReachedKey(), new Date().getTime(), this.touchTablePersistTime);
  }

  /**
   * Records that this orchestrator refreshes pre-aggregations, so the others that share its
   * cache wait for its refresh end before they drop tables without touch.
   */
  public async markRefreshActive(): Promise<void> {
    const { sharedCacheOrchestratorId } = this.options;

    // Rewritten before it expires, even with a touch timeout shorter than the interval
    const markInterval = Math.min(REFRESH_ACTIVE_MARK_INTERVAL, this.touchTablePersistTime * 1000 / 2);

    if (!sharedCacheOrchestratorId || Date.now() - this.refreshActiveMarkedAt < markInterval) {
      return;
    }

    await this.queryCache.getCacheDriver().set(
      this.refreshActiveKey(sharedCacheOrchestratorId),
      new Date().getTime(),
      this.touchTablePersistTime
    );
    this.refreshActiveMarkedAt = Date.now();
  }

  public async getRefreshEndReached(): Promise<number | null> {
    const cacheDriver = this.queryCache.getCacheDriver();
    const refreshEndReached: number = await cacheDriver.get(this.refreshEndReachedKey());

    if (!refreshEndReached || !this.options.sharedCacheOrchestratorId) {
      return refreshEndReached;
    }

    // Tables of an orchestrator whose refresh hasn't ended may not be touched yet
    const activePrefix = this.refreshActiveKey('');
    const activeOrchestratorIds = (await cacheDriver.keysStartingWith(activePrefix))
      .map(key => decodeURIComponent(key.replace(activePrefix, '')));
    const refreshEnds = await Promise.all(
      activeOrchestratorIds.map(orchestratorId => cacheDriver.get(this.refreshEndReachedKey(orchestratorId)))
    );

    return refreshEnds.every(Boolean) ? refreshEndReached : null;
  }

  /**
   * Determines whether the partition table already exists or not.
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
    // fetching tables
    const loadCache = new PreAggregationLoadCache(
      () => this.driverFactory(dataSource, true),
      this.queryCache,
      this,
      {
        requestId: request,
        dataSource,
        tablePrefixes: external ? null : [schema],
      }
    );
    let tables: TableQueryResult[] = await loadCache.fetchTables(<PreAggregationDescription>{
      external,
      preAggregationsSchema: schema,
    });
    tables = tables.filter(row => `${schema}.${row.table_name}` === table);

    // fetching query result
    const queue = await this.getQueue(dataSource);
    const conn = await queue.getQueueDriver().createConnection();
    const result = await conn.getResult(key);
    queue.getQueueDriver().release(conn);

    // Every build records its failure, which outlives the queue result: that expires and can be
    // consumed first by another waiter on the same query key.
    const buildStatus = await this.getPreAggregationBuildStatus(table);

    // A build record outranks the table: a build that inserts its rows or stays in the data
    // source can list its table early, and leaves it behind when it fails or is killed.
    let status: string;
    if (buildStatus?.status === 'failure') {
      status = `failure: ${buildStatus.error}`;
    } else if (buildStatus?.status === 'building') {
      status = await this.isBuildAbandoned(dataSource, buildStatus)
        ? 'failure: the build has not completed'
        : 'processing';
    } else if (tables.length === 1) {
      status = 'done';
    } else if (result?.error) {
      status = `failure: ${result.error}`;
    } else {
      status = 'missing_partition';
    }

    // updating jobs cache if needed
    const preAggJob: PreAggJob = await this
      .queryCache
      .getCacheDriver()
      .get(`PRE_AGG_JOB_${token}`);

    // clients poll in a loop, so rewriting an unchanged status would both add a
    // write per token per poll and keep pushing the record's expiry forward
    if (preAggJob && preAggJob.status !== status) {
      await this
        .queryCache
        .getCacheDriver()
        .set(
          `PRE_AGG_JOB_${token}`,
          {
            ...preAggJob,
            status,
          },
          86400,
        );
    }

    // returning response
    return [true, status];
  }

  public async loadAllPreAggregationsIfNeeded(
    queryBody: QueryBody,
  ): Promise<{
    preAggregationsTablesToTempTables: PreAggTableToTempTable[],
    values: null | string[],
    /** The query reads outside the build range of a rollup that then runs it on the data source */
    sourceFallback?: boolean,
  }> {
    const preAggregations = queryBody.preAggregations || [];

    const loadCacheByDataSource = queryBody.preAggregationsLoadCacheByDataSource || {};
    const refreshGroupSnapshots = {};

    const getLoadCacheByDataSource = (
      dataSource = 'default',
      preAggregationSchema: string,
    ) => {
      if (!loadCacheByDataSource[`${dataSource}_${preAggregationSchema}`]) {
        loadCacheByDataSource[`${dataSource}_${preAggregationSchema}`] =
          new PreAggregationLoadCache(
            () => this.driverFactory(dataSource, true),
            this.queryCache,
            this,
            {
              requestId: queryBody.requestId,
              dataSource,
              tablePrefixes:
                // Can't reuse tablePrefixes for shared refresh scheduler cache
                !queryBody.preAggregationsLoadCacheByDataSource ?
                  preAggregations
                    .filter(p => (p.dataSource || 'default') === dataSource)
                    .map(p => p.tableName.split('.')[1]) : null,
              refreshGroupSnapshots,
            }
          );
      }
      return loadCacheByDataSource[`${dataSource}_${preAggregationSchema}`];
    };

    let queryParamsReplacement: string[] | null = null;
    const waitForRenew = queryBody.cacheMode === 'must-revalidate';
    // Watermarks of the groups whose snapshot served the query: its own WATERMARKS reads them too
    const servedWatermarks: WatermarkValues = {};

    const preAggregationsTablesToTempTablesPromise =
      preAggregations.map((_, i) => async (preAggregationsTablesToTempTables: PreAggregationTableToTempTable[]) => {
        // The query runs on the data source, so the rest isn't loaded
        if (preAggregationsTablesToTempTables.some(([, result]) => result.fallsBackToSource)) {
          return preAggregationsTablesToTempTables;
        }
        const p = await this.withDateRangeOfDependents(preAggregations, i, queryBody, getLoadCacheByDataSource);
        const loadCache = getLoadCacheByDataSource(p.dataSource, p.preAggregationsSchema);

        // Builds, and pre-aggregations a later one is built from, never read snapshot tables.
        // A function, so that only grouped pre-aggregations scan the later ones' SQL.
        const readsForBuild = () => queryBody.scheduledRefresh || queryBody.isJob || queryBody.forceBuildPreAggregations ||
          this.isBuildDependency(preAggregations, i);
        const servedFromRefreshGroup = p.refreshGroups?.length && !p.expandedPartition && !p.rollupLambdaId && !readsForBuild();

        const snapshotResult = servedFromRefreshGroup && await this.loadFromRefreshGroupSnapshot(p, loadCache);
        if (snapshotResult) {
          for (const group of PreAggregations.refreshGroupKeyDescriptions(p)) {
            const snapshot = await loadCache.getRefreshGroupSnapshot(group);
            if (snapshot) {
              servedWatermarks[group.refreshGroup.id] = watermarkValueFromResult(snapshot.refreshKeyValues[0]);
            }
          }
        }

        // A build reads the watermark its group key, the same query in the same load cache, versions it with,
        // so only a pre-aggregation the snapshot serves, which builds nothing, reads the served watermarks
        const loaded = p.watermarks
          ? replaceWatermarksInDescription(
            p,
            await this.resolveWatermarks(p.watermarks, loadCache, queryBody, snapshotResult ? servedWatermarks : {}),
          )
          : p;
        const loader = new PreAggregationPartitionRangeLoader(
          () => this.driverFactory(p.dataSource || 'default', true),
          this.logger,
          this.queryCache,
          this,
          loaded,
          preAggregationsTablesToTempTables,
          loadCache,
          {
            maxPartitions: this.options.maxPartitions,
            maxSourceRowLimit: this.options.maxSourceRowLimit,
            isJob: queryBody.isJob,
            dryRun: queryBody.dryRun,
            // Dependencies (rollupJoin, rollupLambda) come first, the job's target last
            buildsJobTarget: i === preAggregations.length - 1,
            waitForRenew,
            // TODO workaround to avoid continuous waiting on building pre-aggregation dependencies
            forceBuild: i === preAggregations.length - 1 ? queryBody.forceBuildPreAggregations : false,
            requestId: queryBody.requestId,
            metadata: queryBody.metadata,
            orphanedTimeout: queryBody.orphanedTimeout,
            lambdaQuery: (queryBody.lambdaQueries ?? {})[p.preAggregationId],
            externalRefresh: this.externalRefresh,
            sourceFallback: Boolean(queryBody.sourceFallbackQuery || queryBody.sourceFallbackError),
          },
        );

        const preAggregationPromise = async () => {
          // Checked before loading, so that no partition is built for a query the data source serves
          if (await loader.outsideBuildRange()) {
            return [p.tableName, SOURCE_FALLBACK_RESULT] as PreAggregationTableToTempTable;
          }
          let loadResult: LoadPreAggregationResult;
          if (snapshotResult) {
            const { partitionStarts, ...snapshotLoadResult } = snapshotResult;
            // A snapshot taken before the build range moved may lack a partition, or rows, of the query's date range
            if (await loader.snapshotMissesPartitions(partitionStarts, snapshotLoadResult.buildRangeEnd)) {
              return [p.tableName, SOURCE_FALLBACK_RESULT] as PreAggregationTableToTempTable;
            }
            loadResult = snapshotLoadResult;
          } else {
            loadResult = await loader.loadPreAggregations();
          }
          if (loadResult.fallsBackToSource) {
            return [p.tableName, loadResult] as PreAggregationTableToTempTable;
          }
          const usedPreAggregation = {
            ...loadResult,
            preAggregationId: p.preAggregationId,
            type: p.type,
            dataSource: p.dataSource || 'default',
            timezone: p.timezone,
          };
          // A dry run touches nothing, and its unbuilt tables are placeholders
          if (!usedPreAggregation.isMultiTableUnion && !queryBody.dryRun) {
            await this.addTableUsed(usedPreAggregation.targetTableName);
          }

          if (i === preAggregations.length - 1 && queryBody.values) {
            queryParamsReplacement = await loader.replaceQueryBuildRangeParams(
              queryBody.values,
            );
          }

          return [p.tableName, usedPreAggregation] as PreAggregationTableToTempTable;
        };

        return preAggregationPromise().then(([tableName, result]) => {
          const { usageTargetTableNames } = result;
          if (usageTargetTableNames && Object.keys(usageTargetTableNames).length > 0) {
            const entries = Object.entries(usageTargetTableNames).map<PreAggregationTableToTempTable>(
              ([suffix, usageTarget]) => [
                `${tableName}${suffix}`,
                { ...result, targetTableName: usageTarget, usageTargetTableNames: undefined },
              ]
            );
            return preAggregationsTablesToTempTables.concat(entries);
          }
          return preAggregationsTablesToTempTables.concat([[tableName, result]]);
        });
      }).reduce((promise, fn) => promise.then(fn), Promise.resolve<PreAggregationTableToTempTable[]>([]));

    const preAggregationsTablesToTempTables = await preAggregationsTablesToTempTablesPromise;
    if (preAggregationsTablesToTempTables.some(([, result]) => result.fallsBackToSource)) {
      return { preAggregationsTablesToTempTables: [], values: null, sourceFallback: true };
    }

    const values = queryParamsReplacement || queryBody.values;
    // `watermarks` can list groups the SQL doesn't read: the SQL API merges them across a statement's scans
    if (hasWatermarkParams(values)) {
      // A group whose snapshot served no table of the query reads the watermark it last finished a
      // refresh with, and its current one only until it has finished one. Builds read the current one.
      const forBuild = queryBody.scheduledRefresh || queryBody.isJob || queryBody.forceBuildPreAggregations;
      const finished = forBuild || !queryBody.watermarkScope ? {} : await this.refreshGroupWatermarks(
        Object.fromEntries(Object.entries(queryBody.watermarks || {}).filter(([groupId]) => !(groupId in servedWatermarks))),
        queryBody.watermarkScope,
      );
      const watermarkValues = await this.resolveWatermarks(
        queryBody.watermarks,
        getLoadCacheByDataSource(queryBody.dataSource, preAggregations[0]?.preAggregationsSchema || ''),
        queryBody,
        { ...finished, ...servedWatermarks },
      );
      queryParamsReplacement = replaceWatermarkParams(values, watermarkValues) || null;
    }

    return {
      preAggregationsTablesToTempTables,
      values: queryParamsReplacement,
    };
  }

  /**
   * A loader that only resolves the partitions of a pre-aggregation, and builds nothing.
   */
  protected async partitionPlanLoader(
    preAggregation: PreAggregationDescription,
    loadCache: PreAggregationLoadCache,
    queryBody: Query,
    options: Partial<PreAggsPartitionRangeLoaderOpts> = {},
  ): Promise<PreAggregationPartitionRangeLoader> {
    return new PreAggregationPartitionRangeLoader(
      () => this.driverFactory(preAggregation.dataSource || 'default', true),
      this.logger,
      this.queryCache,
      this,
      preAggregation,
      [],
      loadCache,
      {
        maxPartitions: this.options.maxPartitions,
        maxSourceRowLimit: this.options.maxSourceRowLimit,
        waitForRenew: queryBody.cacheMode === 'must-revalidate',
        requestId: queryBody.requestId,
        externalRefresh: this.externalRefresh,
        compilerCacheFn: queryBody.compilerCacheFn,
        watermarkValues: preAggregation.watermarks && await this.resolveWatermarks(preAggregation.watermarks, loadCache, queryBody, {}),
        ...options,
      },
    );
  }

  /**
   * An `original_sql` pre-aggregation, as the rollups of the query built from it need it loaded. They
   * load whole partitions, which can cover more than the query's dates, or other dates when these are
   * outside the rollup's build range. Built from the query's dates only, such a partition would stay
   * incomplete for later queries.
   */
  protected async withDateRangeOfDependents(
    preAggregations: PreAggregationDescription[],
    index: number,
    queryBody: QueryBody,
    loadCacheFor: (dataSource: string, preAggregationsSchema: string) => PreAggregationLoadCache,
  ): Promise<PreAggregationDescription> {
    const preAggregation = preAggregations[index];
    const { type, tableName, expandedPartition, matchedTimeDimensionDateRange: queryRange } = preAggregation;
    // An instance that leaves builds to a refresh worker only reads what's built
    const dependents = type === 'originalSql' && !expandedPartition && !this.externalRefresh ? this.dependents(preAggregations, index) : [];
    if (!dependents.length) {
      return preAggregation;
    }
    // The usages are the query's reads of the rollup: a build reads every partition loaded here
    const description: PreAggregationDescription = { ...preAggregation, usageMapping: undefined };
    if (!queryRange || dependents.some(dependent => !dependent.partitionGranularity)) {
      return { ...description, matchedTimeDimensionDateRange: undefined };
    }

    const ranges = (await Promise.all(dependents.map(async dependent => {
      const loader = await this.partitionPlanLoader(dependent, loadCacheFor(dependent.dataSource, dependent.preAggregationsSchema), queryBody, {
        sourceFallback: Boolean(queryBody.sourceFallbackQuery || queryBody.sourceFallbackError),
      });
      // The query runs on the data source then, so the rollup isn't built
      return await loader.outsideBuildRange() ? [] : [await loader.partitionsLoadRange()];
    }))).flat();
    if (!ranges.length || PreAggregations.readsTable(queryBody.query || '', tableName)) {
      ranges.push(queryRange);
    }
    return {
      ...description,
      matchedTimeDimensionDateRange: ranges.reduce(([from, to], range) => [
        range[0] < from ? range[0] : from,
        range[1] > to ? range[1] : to,
      ]),
    };
  }

  /**
   * The watermarks the refresh worker cached, without running their queries: `undefined` when one
   * isn't cached yet.
   */
  protected async cachedWatermarks(queries: WatermarkQueries, dataSource: string): Promise<WatermarkValues | undefined> {
    const values = await PreAggregations.cachedWatermarkValues(queries, query => this.queryCache.cachedRefreshKeyResult(query, dataSource));
    return Object.keys(queries).every(groupId => groupId in values) ? values : undefined;
  }

  /**
   * The watermarks of `queries` whose results `cached` holds, without running a query. A query
   * and a build range check must read a cached watermark the same way to agree on its value.
   */
  protected static async cachedWatermarkValues(
    queries: WatermarkQueries,
    cached: (query: QueryWithParams) => Promise<unknown | undefined>,
  ): Promise<WatermarkValues> {
    const results = await Promise.all(Object.entries(queries).map(async ([groupId, { query }]) => [groupId, await cached(query)] as const));
    return Object.fromEntries(results
      .filter(([, result]) => result !== undefined)
      .map(([groupId, result]) => [groupId, watermarkValueFromResult(result)]));
  }

  /**
   * Determines whether range queries for the preAggregations from the
   * queryBody were cached or not.
   */
  public async checkPartitionsBuildRangeCache(queryBody: QueryBody) {
    const preAggregations = queryBody.preAggregations || [];
    return Promise.all(
      preAggregations.map(async (preAggregation) => {
        const { preAggregationStartEndQueries } = preAggregation;
        // A range query that reads WATERMARKS is cached with the watermark it ran with. Only the
        // groups the range queries read count: the others may have no cached watermark.
        const rangeGroups = new Set((preAggregationStartEndQueries || [])
          .flatMap(([, params]) => (params || []).map(param => watermarkParamGroup(param))));
        const rangeWatermarks: WatermarkQueries = Object.fromEntries(
          Object.entries(preAggregation.watermarks || {}).filter(([groupId]) => rangeGroups.has(groupId))
        );
        const watermarkValues = preAggregation.partitionGranularity && Object.keys(rangeWatermarks).length
          ? await this.cachedWatermarks(rangeWatermarks, preAggregation.dataSource || 'default')
          : {};
        const isCached = preAggregation.partitionGranularity
          ? !!watermarkValues && (
            await Promise.all(
              preAggregationStartEndQueries.map(rangeQuery => {
                const [query, values] = replaceWatermarksInQuery(rangeQuery, watermarkValues);
                return this.queryCache.resultFromCacheIfExists({
                  query,
                  values,
                  invalidate: QueryCache.buildRangeInvalidateKey(preAggregation),
                });
              })
            )
          ).every((res) => res?.data)
          : true;
        return {
          preAggregation,
          isCached,
        };
      })
    );
  }

  public async expandPartitionsInPreAggregations(queryBody: Query): Promise<Query> {
    const preAggregations = queryBody.preAggregations || [];

    const loadCacheByDataSource = queryBody.preAggregationsLoadCacheByDataSource || {};

    const getLoadCacheByDataSource = (dataSource = 'default', preAggregationSchema: string) => {
      if (!loadCacheByDataSource[`${dataSource}_${preAggregationSchema}`]) {
        loadCacheByDataSource[`${dataSource}_${preAggregationSchema}`] =
          new PreAggregationLoadCache(
            () => this.driverFactory(dataSource, true),
            this.queryCache,
            this,
            {
              requestId: queryBody.requestId,
              dataSource,
            }
          );
      }

      return loadCacheByDataSource[`${dataSource}_${preAggregationSchema}`];
    };

    const expandedPreAggregations: PreAggregationDescription[][] = await Promise.all(preAggregations.map(async p => {
      const loadCache = getLoadCacheByDataSource(p.dataSource, p.preAggregationsSchema);
      const loader = await this.partitionPlanLoader(p, loadCache, queryBody);

      return loader.partitionPreAggregations();
    }));

    expandedPreAggregations.forEach((preAggs) => preAggs.forEach(p => {
      p.expandedPartition = true;
    }));

    return {
      ...queryBody,
      preAggregations: expandedPreAggregations.flat(),
      groupedPartitionPreAggregations: expandedPreAggregations
    };
  }

  public async getQueue(dataSource: string = 'default') {
    if (!this.queue[dataSource]) {
      const queueOptions = await this.options.queueOptions(dataSource);
      if (!this.queue[dataSource]) {
        this.queue[dataSource] = QueryCache.createQueue(
          `SQL_PRE_AGGREGATIONS_${this.redisPrefix}_${dataSource}`,
          () => this.driverFactory(dataSource, true),
          (client, q: {
            preAggregation: PreAggregationDescription,
            preAggregationsTablesToTempTables: PreAggregationTableToTempTable[],
            newVersionEntry: VersionEntry,
            requestId: string,
            invalidationKeys: InvalidationKeys,
            refreshGroupKeyValues?: Record<string, unknown[]>,
            buildRangeEnd?: string,
          }) => {
            const {
              preAggregation, preAggregationsTablesToTempTables, newVersionEntry, requestId, invalidationKeys, refreshGroupKeyValues, buildRangeEnd
            } = q;
            const loader = new PreAggregationLoader(
              () => this.driverFactory(dataSource, true),
              this.logger,
              this.queryCache,
              this,
              preAggregation,
              preAggregationsTablesToTempTables,
              new PreAggregationLoadCache(
                () => this.driverFactory(dataSource, true),
                this.queryCache,
                this,
                {
                  requestId,
                  dataSource,
                },
              ),
              { requestId, externalRefresh: this.externalRefresh, buildRangeEnd }
            );
            return loader.refresh(newVersionEntry, invalidationKeys, client, refreshGroupKeyValues);
          },
          {
            concurrency: 1,
            logger: this.logger,
            cacheAndQueueDriver: this.options.cacheAndQueueDriver,
            cubeStoreDriverFactory: this.options.cubeStoreDriverFactory,
            // Centralized continueWaitTimeout that can be overridden in queueOptions
            continueWaitTimeout: this.options.continueWaitTimeout,
            ...queueOptions,
          }
        );
      }
    }
    return this.queue[dataSource];
  }

  /**
   * Returns registered queries queues hash table.
   */
  public getQueues(): { [dataSource: string]: QueryQueue } {
    return this.queue;
  }

  public getLoadCacheQueue(dataSource: string = 'default') {
    if (!this.loadCacheQueue[dataSource]) {
      this.loadCacheQueue[dataSource] = QueryCache.createQueue(
        `SQL_PRE_AGGREGATIONS_CACHE_${this.redisPrefix}_${dataSource}`,
        // eslint-disable-next-line @typescript-eslint/no-empty-function
        () => <BaseDriver> {},
        (_, q: { preAggregation: PreAggregationDescription, requestId: string }) => {
          const {
            preAggregation,
            requestId
          } = q;
          const loadCache = new PreAggregationLoadCache(
            () => this.driverFactory(dataSource, true),
            this.queryCache,
            this,
            {
              requestId,
              dataSource,
            }
          );
          return loadCache.fetchTables(preAggregation);
        },
        {
          concurrency: 4,
          logger: this.logger,
          cacheAndQueueDriver: this.options.cacheAndQueueDriver,
          cubeStoreDriverFactory: this.options.cubeStoreDriverFactory,
          ...this.options.loadCacheQueueOptions
        }
      );
    }
    return this.loadCacheQueue[dataSource];
  }

  public static preAggregationQueryCacheKey(preAggregation: PreAggregationDescription) {
    return preAggregation.tableName;
  }

  /** How many tables' refresh group values and build statuses a status request reads at once */
  protected static refreshGroupTableReadBatch = 50;

  /**
   * The newest of these version entries whose table has no build record: the table the snapshot
   * check reads. A build whose table can be listed before its rows land, and stays when the build
   * fails, records itself (`PreAggregationLoader.reportRowsLoading`).
   */
  public async newestEntryWithoutBuildRecord(entries: VersionEntry[]): Promise<VersionEntry | undefined> {
    for (const entry of R.sortBy(e => -e.last_updated_at, entries)) {
      if (!await this.getPreAggregationBuildStatus(PreAggregations.targetTableName(entry))) {
        return entry;
      }
    }

    return undefined;
  }

  public static targetTableName(versionEntry: VersionEntry | VersionEntryPattern): string {
    if (versionEntry.naming_version === 2) {
      return `${versionEntry.table_name}_${versionEntry.content_version}_${versionEntry.structure_version}_${versionEntry.last_updated_at === '*' ? versionEntry.last_updated_at : encodeTimeStamp(versionEntry.last_updated_at)}`;
    }

    return `${versionEntry.table_name}_${versionEntry.content_version}_${versionEntry.structure_version}_${versionEntry.last_updated_at}`;
  }

  public static noPreAggregationPartitionsBuiltMessage(preAggregations: PreAggregationDescription[]): string {
    const expectedTableNames = preAggregations.map(p => PreAggregations.targetTableName({
      table_name: p.tableName,
      structure_version: getStructureVersion(p),
      content_version: '*',
      last_updated_at: '*',
      naming_version: 2,
    }));
    return 'No pre-aggregation partitions were built yet for the pre-aggregation serving this query and ' +
      'this API instance wasn\'t set up to build pre-aggregations. ' +
      'Please make sure your refresh worker is configured correctly, running, pre-aggregation tables are built and ' +
      'all pre-aggregation refresh settings like timezone match. ' +
      `Expected table name patterns: ${expectedTableNames.join(', ')}`;
  }

  public static structureVersion(preAggregation: PreAggregationDescription) {
    return getStructureVersion(preAggregation);
  }

  public async getVersionEntries(preAggregations: PreAggregationDescription[], requestId: string): Promise<VersionEntry[][]> {
    const loadCacheByDataSource: Record<string, PreAggregationLoadCache> = {};

    const getLoadCacheByDataSource = (preAggregationSchema: string, dataSource = 'default') => {
      if (!loadCacheByDataSource[`${dataSource}_${preAggregationSchema}`]) {
        loadCacheByDataSource[`${dataSource}_${preAggregationSchema}`] =
          new PreAggregationLoadCache(
            () => this.driverFactory(dataSource, true),
            this.queryCache,
            this,
            {
              requestId,
              dataSource,
            }
          );
      }

      return loadCacheByDataSource[`${dataSource}_${preAggregationSchema}`];
    };

    const firstByCacheKey: Record<string, Promise<VersionEntriesObj>> = {};
    const data: VersionEntry[][] = await Promise.all(
      preAggregations.map(
        async preAggregation => {
          const { dataSource, preAggregationsSchema } = preAggregation;
          const cacheKey = getLoadCacheByDataSource(preAggregationsSchema, dataSource).tablesCachePrefixKey(preAggregation);
          if (!firstByCacheKey[cacheKey]) {
            firstByCacheKey[cacheKey] = getLoadCacheByDataSource(preAggregationsSchema, dataSource).getVersionEntries(preAggregation);
            const res = await firstByCacheKey[cacheKey];
            return res.versionEntries;
          }

          return null;
        }
      )
    );
    return data.filter(res => res);
  }

  public async getQueueState(dataSource: string) {
    const queue = await this.getQueue(dataSource);
    return queue.getQueries();
  }

  /** As `getQueueState`, in one round trip rather than one per queued item */
  public async getQueueQueryDefs(dataSource: string): Promise<QueryDef[]> {
    const queue = await this.getQueue(dataSource);
    const [, , defs] = await queue.fetchQueryStageState();
    return Object.values(defs || {});
  }

  public async cancelQueriesFromQueue(queryKeys: string[], dataSource: string) {
    const queue = await this.getQueue(dataSource);
    return Promise.all(queryKeys.map(queryKey => queue.cancelQuery(queryKey as QueryKeyHash, null, 'cancelled_from_pre_aggregations_queue')));
  }
}
