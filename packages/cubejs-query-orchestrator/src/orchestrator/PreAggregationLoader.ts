import R from 'ramda';
import crypto from 'crypto';
import type { Readable } from 'stream';
import { getEnv, MaybeCancelablePromise, LoggerFn, LoggerFnParams } from '@cubejs-backend/shared';
import {
  cancelCombinator,
  DownloadQueryResultsResult,
  DownloadTableData,
  DriverCapabilities,
  DriverInterface,
  IndexesSQL,
  isDownloadTableCSVData,
  isDownloadTableMemoryData,
  QueuePriority,
  SaveCancelFn,
  StreamOptions,
  UnloadOptions
} from '@cubejs-backend/base-driver';
import { DriverFactory } from './DriverFactory';
import { PreAggTableToTempTableNames, QueryCache, QueryWithParams } from './QueryCache';
import { ContinueWaitError } from './ContinueWaitError';
import { withLargeStreamWarning } from './StreamObjectsCounter';
import {
  getStructureVersion,
  InvalidationKeys,
  LoadPreAggregationResult,
  PreAggregationDescription,
  PreAggregationBuildStatus,
  PreAggregationQueryKey,
  PreAggregations,
  PreAggregationTableToTempTable,
  tablesToVersionEntries,
  version,
  VersionEntriesObj,
  VersionEntry
} from './PreAggregations';
import { PreAggregationLoadCache } from './PreAggregationLoadCache';

export type RefreshClient = DriverInterface & {
  config?: { readOnly?: boolean },
  readOnly?: boolean | (() => boolean),
};

type QueryOptions = {
  queryKeyMd5: PreAggregationQueryKey | string;
  newVersionEntry: VersionEntry;
  values: unknown[];
  requestId: string;
  buildRangeEnd?: string;
};

export type PreAggregationLoaderOptions = {
  isJob?: boolean;
  /**
   * A build job that only reports whether the partition has its target version,
   * without building anything. Takes effect together with `isJob`.
   */
  dryRun?: boolean;
  /**
   * The pre-aggregation is the target of a build job rather than one of its
   * dependencies: it is built in the version its refresh keys call for, never
   * answered with an older one, and without waiting for the build.
   */
  buildsJobTarget?: boolean;
  waitForRenew?: boolean;
  forceBuild?: boolean;
  orphanedTimeout?: number;
  requestId?: string;
  metadata?: unknown;
  externalRefresh?: boolean;
  // Passed by PreAggregations but not read by the loader.
  buildRangeEnd?: string;
};

// There are community developed and custom drivers which not always up-to-date with latest BaseDriver.
// Extra defence for drivers that don't expose now() yet.
function nowTimestamp(client: DriverInterface) {
  return client.nowTimestamp?.() ?? new Date().getTime();
}

/**
 * Computes MD5 hash of the query key.
 * Special handling for FETCH_TABLES_FOR queries - returns the original string instead of hash.
 */
function queryKeyMd5(queryKey: PreAggregationQueryKey): string {
  const jsonStr = JSON.stringify(queryKey);

  // Special case: if query contains FETCH_TABLES_FOR, return the string representation
  if (jsonStr.includes('FETCH_TABLES_FOR')) {
    // Extract the SQL string from the query key if it's a string
    if (Array.isArray(queryKey) && queryKey.length > 0) {
      const firstElement = queryKey[0];
      if (Array.isArray(firstElement) && typeof firstElement[0] === 'string') {
        return firstElement[0];
      }
    }
    return jsonStr;
  }

  // Otherwise, return MD5 hash
  return crypto.createHash('md5').update(jsonStr).digest('hex');
}

export class PreAggregationLoader {
  private preAggregations: PreAggregations;

  public preAggregation: PreAggregationDescription;

  private readonly preAggregationsTablesToTempTables: PreAggregationTableToTempTable[];

  /**
   * Determines whether current instance instantiated for a jobbed build query
   * (initialized by the /cubejs-system/v1/pre-aggregations/jobs endpoint) or
   * not.
   */
  private readonly isJob: boolean;

  protected readonly dryRun: boolean;

  protected readonly buildsJobTarget: boolean;

  private readonly waitForRenew: boolean;

  private readonly forceBuild: boolean;

  private readonly orphanedTimeout: number;

  private readonly externalDriverFactory: DriverFactory;

  private readonly requestId: string;

  private readonly metadata: unknown;

  private readonly structureVersionPersistTime: number;

  private readonly externalRefresh: boolean;

  /** Whether this build has recorded itself as running and its rows haven't landed yet */
  protected buildRecorded: boolean = false;

  /** Whether this build's rows have landed in its table: a failure after that is post-build cleanup */
  protected rowsLanded: boolean = false;

  public constructor(
    private readonly driverFactory: DriverFactory,
    private readonly logger: LoggerFn,
    private readonly queryCache: QueryCache,
    preAggregations: PreAggregations,
    preAggregation: PreAggregationDescription,
    preAggregationsTablesToTempTables: PreAggregationTableToTempTable[],
    private readonly loadCache: PreAggregationLoadCache,
    options: PreAggregationLoaderOptions = {}
  ) {
    this.preAggregations = preAggregations;
    this.preAggregation = preAggregation;
    this.preAggregationsTablesToTempTables = preAggregationsTablesToTempTables;
    this.isJob = !!options.isJob;
    this.dryRun = this.isJob && !!options.dryRun;
    this.buildsJobTarget = this.isJob && !!options.buildsJobTarget;
    this.waitForRenew = options.waitForRenew;
    this.forceBuild = options.forceBuild;
    this.orphanedTimeout = options.orphanedTimeout;
    this.externalDriverFactory = preAggregations.externalDriverFactory;
    this.requestId = options.requestId;
    this.metadata = options.metadata;
    this.structureVersionPersistTime = preAggregations.structureVersionPersistTime;
    this.externalRefresh = options.externalRefresh;

    if (this.externalRefresh && this.waitForRenew) {
      this.waitForRenew = false;
    }
  }

  public async loadPreAggregation(
    throwOnMissingPartition: boolean,
  ): Promise<null | LoadPreAggregationResult> {
    // A thunk: hashing a cache key per invalidation key is wasted whenever the cheaper terms of
    // the condition below already decide it.
    const invalidationKeysLoaded = () => (this.preAggregation.invalidateKeyQueries || [])
      .every(keyQuery => this.loadCache.hasKeyQueryResult(keyQuery));

    // Outside of a build job, `externalRefresh` must reach the branch below: it owns the "partition
    // is not built yet" handling and may not enqueue a build here.
    if (this.isJob || (!this.externalRefresh && (this.waitForRenew || invalidationKeysLoaded()))) {
      const result = await this.loadPreAggregationWithKeys();
      const refreshKeyValues = await this.getInvalidationKeyValues();
      return {
        ...result,
        refreshKeyValues,
        ...(this.isJob && this.preAggregation.refreshGroups?.length ? { refreshGroupKeyValues: await this.getRefreshGroupKeyValues() } : {}),
        queryKey: this.isJob
          // We need to return a queryKey value for the jobed build query
          // (initialized by the /cubejs-system/v1/pre-aggregations/jobs
          // endpoint) as a part of the response to make it possible to get a
          // query result from the cache by the other API call.
          ? this.preAggregationQueryKey(refreshKeyValues)
          : undefined,
      };
    } else {
      // Serve whatever version already exists rather than making this request wait for a build
      const structureVersion = getStructureVersion(this.preAggregation);
      const getVersionsStarted = new Date();
      const { byStructure } = await this.loadCache.getVersionEntries(this.preAggregation);
      this.logger('Load PreAggregations Tables', {
        preAggregation: this.preAggregation,
        requestId: this.requestId,
        duration: (new Date().getTime() - getVersionsStarted.getTime())
      });

      const versionEntryByStructureVersion = byStructure[`${this.preAggregation.tableName}_${structureVersion}`];
      if (this.externalRefresh) {
        if (!versionEntryByStructureVersion && throwOnMissingPartition) {
          // eslint-disable-next-line no-use-before-define
          throw new Error(PreAggregations.noPreAggregationPartitionsBuiltMessage([this.preAggregation]));
        }
        if (!versionEntryByStructureVersion) {
          return null;
        } else {
          // the rollups are being maintained independently of this instance of cube.js
          // immediately return the latest rollup data that instance already has
          return {
            targetTableName: this.targetTableName(versionEntryByStructureVersion),
            refreshKeyValues: [],
            lastUpdatedAt: versionEntryByStructureVersion.last_updated_at,
            buildRangeEnd: versionEntryByStructureVersion.build_range_end,
          };
        }
      }

      if (versionEntryByStructureVersion) {
        // this triggers an asynchronous/background load of the pre-aggregation but immediately
        // returns the latest data it already has
        this.loadPreAggregationWithKeys().catch(e => {
          if (!(e instanceof ContinueWaitError)) {
            this.logger('Error loading pre-aggregation', {
              error: (e.stack || e),
              preAggregation: this.preAggregation,
              requestId: this.requestId
            });
          }
        });
        return {
          targetTableName: this.targetTableName(versionEntryByStructureVersion),
          refreshKeyValues: [],
          lastUpdatedAt: versionEntryByStructureVersion.last_updated_at,
          buildRangeEnd: versionEntryByStructureVersion.build_range_end,
        };
      } else {
        // no rollup has been built yet - build it synchronously as part of responding to this request
        return this.loadPreAggregationWithKeys();
      }
    }
  }

  protected async loadPreAggregationWithKeys(): Promise<LoadPreAggregationResult> {
    const invalidationKeys = await this.getPartitionInvalidationKeyValues();

    const contentVersion = this.contentVersion(invalidationKeys);
    const structureVersion = getStructureVersion(this.preAggregation);

    const versionEntries = await this.loadCache.getVersionEntries(this.preAggregation);

    const getVersionEntryByContentVersion = ({ byContent }: VersionEntriesObj) => byContent[`${this.preAggregation.tableName}_${contentVersion}`];

    const versionEntryByContentVersion = getVersionEntryByContentVersion(versionEntries);

    if (this.dryRun) {
      return this.dryRunResult(versionEntries, versionEntryByContentVersion, structureVersion, contentVersion);
    }

    // A job's target whose last build failed is built again, even unforced
    const builtTableFailed = async (entry: VersionEntry) => this.buildsJobTarget &&
      this.preAggregations.isBuildFailed(this.preAggregation.dataSource || 'default', this.targetTableName(entry));

    if (versionEntryByContentVersion && !this.forceBuild && !await builtTableFailed(versionEntryByContentVersion)) {
      const targetTableName = this.targetTableName(versionEntryByContentVersion);
      // No need to block here
      this.updateLastTouch(targetTableName);
      return {
        targetTableName,
        refreshKeyValues: [],
        lastUpdatedAt: versionEntryByContentVersion.last_updated_at,
        buildRangeEnd: versionEntryByContentVersion.build_range_end,
      };
    }

    // A job is asked for the version its refresh keys call for: never answer it
    // with an older version of the same structure. Its dependencies load as
    // for a query, so the target is built from tables that exist.
    if (!this.waitForRenew && !this.forceBuild && !this.buildsJobTarget) {
      const versionEntryByStructureVersion = versionEntries.byStructure[`${this.preAggregation.tableName}_${structureVersion}`];
      if (versionEntryByStructureVersion) {
        const targetTableName = this.targetTableName(versionEntryByStructureVersion);
        // No need to block here
        this.updateLastTouch(targetTableName);
        return {
          targetTableName,
          refreshKeyValues: [],
          lastUpdatedAt: versionEntryByStructureVersion.last_updated_at,
          buildRangeEnd: versionEntryByStructureVersion.build_range_end,
        };
      }
    }

    const client = this.preAggregation.external ?
      await this.externalDriverFactory() :
      await this.driverFactory();

    if (!versionEntries.versionEntries.length) {
      await client.createSchemaIfNotExists(this.preAggregation.preAggregationsSchema);
    }

    // ensure we find appropriate structure version before invalidating anything
    const versionEntry =
      versionEntries.byStructure[`${this.preAggregation.tableName}_${structureVersion}`] ||
      versionEntries.byTableName[this.preAggregation.tableName];

    const newVersionEntry: VersionEntry = {
      table_name: this.preAggregation.tableName,
      structure_version: structureVersion,
      content_version: contentVersion,
      last_updated_at: nowTimestamp(client),
      naming_version: 2,
    };

    const mostRecentResult: () => Promise<LoadPreAggregationResult> = async () => {
      await this.loadCache.reset(this.preAggregation);
      const lastVersion = getVersionEntryByContentVersion(
        await this.loadCache.getVersionEntries(this.preAggregation)
      );
      if (!lastVersion) {
        throw new Error(`Pre-aggregation table is not found for ${this.preAggregation.tableName} after it was successfully created`);
      }
      const targetTableName = this.targetTableName(lastVersion);
      this.updateLastTouch(targetTableName);
      return {
        targetTableName,
        refreshKeyValues: [],
        lastUpdatedAt: lastVersion.last_updated_at,
        buildRangeEnd: lastVersion.build_range_end,
      };
    };

    // A job builds its target version whether forced or not: without `forceBuild`
    // it only gets here when that version is not built yet.
    if (this.forceBuild || this.buildsJobTarget) {
      this.logger(this.forceBuild ? 'Force build pre-aggregation' : 'Build pre-aggregation for a job', {
        preAggregation: this.preAggregation,
        requestId: this.requestId,
        metadata: this.metadata,
        queryKey: this.preAggregationQueryKey(invalidationKeys),
        newVersionEntry
      });
      if (this.isJob) {
        // We don't want to wait for the jobed build query result. So we run the
        // executeInQueue method and immediately return the LoadPreAggregationResult object.
        this
          .executeInQueue(invalidationKeys, this.priority(QueuePriority.Interactive), newVersionEntry)
          .catch((e: any) => {
            this.logger('Pre-aggregations build job error', {
              preAggregation: this.preAggregation,
              requestId: this.requestId,
              newVersionEntry,
              error: (e.stack || e),
            });
          });
        const targetTableName = this.targetTableName(newVersionEntry);
        this.updateLastTouch(targetTableName);
        return {
          targetTableName,
          refreshKeyValues: [],
          lastUpdatedAt: newVersionEntry.last_updated_at,
          buildRangeEnd: this.preAggregation.buildRangeEnd,
        };
      } else {
        await this.executeInQueue(invalidationKeys, this.priority(QueuePriority.Interactive), newVersionEntry);
        return mostRecentResult();
      }
    }

    if (versionEntry) {
      if (versionEntry.structure_version !== newVersionEntry.structure_version) {
        this.logger('Invalidating pre-aggregation structure', {
          preAggregation: this.preAggregation,
          requestId: this.requestId,
          queryKey: this.preAggregationQueryKey(invalidationKeys),
          newVersionEntry
        });
        await this.executeInQueue(invalidationKeys, this.priority(QueuePriority.Interactive), newVersionEntry);
        return mostRecentResult();
      } else if (versionEntry.content_version !== newVersionEntry.content_version) {
        if (this.waitForRenew) {
          this.logger('Waiting for pre-aggregation renew', {
            preAggregation: this.preAggregation,
            requestId: this.requestId,
            queryKey: this.preAggregationQueryKey(invalidationKeys),
            newVersionEntry
          });
          await this.executeInQueue(invalidationKeys, this.priority(QueuePriority.Background), newVersionEntry);
          return mostRecentResult();
        } else {
          this.scheduleRefresh(invalidationKeys, newVersionEntry);
        }
      }
    } else {
      this.logger('Creating pre-aggregation from scratch', {
        preAggregation: this.preAggregation,
        requestId: this.requestId,
        queryKey: this.preAggregationQueryKey(invalidationKeys),
        newVersionEntry
      });
      await this.executeInQueue(invalidationKeys, this.priority(QueuePriority.Interactive), newVersionEntry);
      return mostRecentResult();
    }
    const targetTableName = this.targetTableName(versionEntry);
    this.updateLastTouch(targetTableName);
    return {
      targetTableName,
      refreshKeyValues: [],
      lastUpdatedAt: versionEntry.last_updated_at,
      buildRangeEnd: versionEntry.build_range_end,
    };
  }

  /**
   * A dry-run job's answer: the partition's target version, the one its current
   * refresh keys call for, and whether it is built. Nothing is built or touched.
   */
  protected async dryRunResult(
    versionEntries: VersionEntriesObj,
    versionEntryByContentVersion: VersionEntry | undefined,
    structureVersion: string,
    contentVersion: string,
  ): Promise<LoadPreAggregationResult> {
    const builtTableName = versionEntryByContentVersion && this.targetTableName(versionEntryByContentVersion);
    // As in `isPartitionExist`: a build whose table can be incomplete records itself, as
    // the table can be listed before the rows land and stays when the build fails.
    if (builtTableName && !await this.preAggregations.getPreAggregationBuildStatus(builtTableName)) {
      return {
        targetTableName: builtTableName,
        refreshKeyValues: [],
        lastUpdatedAt: versionEntryByContentVersion.last_updated_at,
        buildRangeEnd: versionEntryByContentVersion.build_range_end,
        versionStatus: 'done',
      };
    }

    // The table the target version would be built into, dated now
    const targetVersionEntry: VersionEntry = {
      table_name: this.preAggregation.tableName,
      structure_version: structureVersion,
      content_version: contentVersion,
      last_updated_at: new Date().getTime(),
      naming_version: 2,
    };
    const sameStructure = versionEntries.versionEntries.filter(entry => (
      entry.table_name === this.preAggregation.tableName &&
      entry.structure_version === structureVersion &&
      this.targetTableName(entry) !== builtTableName
    ));
    const latestBuilt = this.preAggregation.refreshGroups?.length
      ? await this.preAggregations.newestEntryWithoutBuildRecord(sameStructure)
      : undefined;

    return {
      targetTableName: this.targetTableName(targetVersionEntry),
      refreshKeyValues: [],
      lastUpdatedAt: targetVersionEntry.last_updated_at,
      buildRangeEnd: this.preAggregation.buildRangeEnd,
      versionStatus: sameStructure.length ? 'outdated' : 'missing_partition',
      latestBuilt: latestBuilt && {
        targetTableName: this.targetTableName(latestBuilt),
        lastUpdatedAt: latestBuilt.last_updated_at,
        buildRangeEnd: latestBuilt.build_range_end,
      },
    };
  }

  private updateLastTouch(tableName: string) {
    this.preAggregations.updateLastTouch(tableName).catch(e => {
      this.logger('Error on pre-aggregation touch', {
        error: (e.stack || e), preAggregation: this.preAggregation, requestId: this.requestId,
      });
    });
  }

  protected contentVersion(invalidationKeys: InvalidationKeys) {
    const versionArray: unknown[] = [this.preAggregation.structureVersionLoadSql || this.preAggregation.loadSql];
    if (this.preAggregation.indexesSql && this.preAggregation.indexesSql.length) {
      versionArray.push(this.preAggregation.indexesSql);
    }
    if (this.preAggregation.streamOffset) {
      versionArray.push(this.preAggregation.streamOffset);
    }
    if (this.preAggregation.outputColumnTypes) {
      versionArray.push(this.preAggregation.outputColumnTypes);
    }
    versionArray.push(invalidationKeys);
    return version(versionArray);
  }

  protected priority(defaultValue: QueuePriority): QueuePriority {
    return this.preAggregation.priority != null ? this.preAggregation.priority : defaultValue;
  }

  protected getInvalidationKeyValues() {
    return Promise.all(
      (this.preAggregation.invalidateKeyQueries || []).map(
        (sqlQuery) => this.loadCache.keyQueryResult(sqlQuery, this.waitForRenew, this.priority(QueuePriority.Interactive))
      )
    );
  }

  /**
   * Its refresh groups' refresh keys by group, from the same load cache as its own: the values the
   * table's own refresh keys are checked with, read from each group's watermark as of then.
   */
  protected async getRefreshGroupKeyValues(): Promise<Record<string, unknown[]>> {
    return Object.fromEntries(await Promise.all((this.preAggregation.refreshGroups || []).map(
      async ({ id, invalidateKeyQueries }) => [id, await Promise.all(invalidateKeyQueries.map(
        (sqlQuery) => this.loadCache.keyQueryResult(sqlQuery, this.waitForRenew, this.priority(QueuePriority.Interactive))
      ))]
    )));
  }

  protected getPartitionInvalidationKeyValues() {
    if (this.preAggregation.partitionInvalidateKeyQueries) {
      return Promise.all(
        (this.preAggregation.partitionInvalidateKeyQueries || []).map(
          (sqlQuery) => this.loadCache.keyQueryResult(sqlQuery, this.waitForRenew, this.priority(QueuePriority.Interactive))
        )
      );
    } else {
      return this.getInvalidationKeyValues();
    }
  }

  protected scheduleRefresh(invalidationKeys: InvalidationKeys, newVersionEntry: VersionEntry) {
    this.logger('Refreshing pre-aggregation content', {
      preAggregation: this.preAggregation,
      requestId: this.requestId,
      queryKey: this.preAggregationQueryKey(invalidationKeys),
      newVersionEntry
    });
    this.executeInQueue(invalidationKeys, this.priority(QueuePriority.Background), newVersionEntry)
      .catch(e => {
        if (!(e instanceof ContinueWaitError)) {
          this.logger('Error refreshing pre-aggregation', {
            error: (e.stack || e), preAggregation: this.preAggregation, requestId: this.requestId
          });
        }
      });
  }

  protected async executeInQueue(invalidationKeys: InvalidationKeys, priority: QueuePriority, newVersionEntry: VersionEntry) {
    const queue = await this.preAggregations.getQueue(this.preAggregation.dataSource);
    return queue.executeInQueue(
      'query',
      // TODO: Sync types
      this.preAggregationQueryKey(invalidationKeys) as any,
      {
        preAggregation: this.preAggregation,
        preAggregationsTablesToTempTables: this.preAggregationsTablesToTempTables,
        newVersionEntry,
        requestId: this.requestId,
        invalidationKeys,
        // Read when the version was: the same queries in the same load cache
        refreshGroupKeyValues: this.preAggregation.refreshGroups?.length ? await this.getRefreshGroupKeyValues() : undefined,
        forceBuild: this.forceBuild,
        // A job's dependency is waited for, as its table is read next: only the target's build isn't
        isJob: this.buildsJobTarget,
        metadata: this.metadata,
        orphanedTimeout: this.orphanedTimeout,
      },
      priority,
      // eslint-disable-next-line no-use-before-define
      { stageQueryKey: PreAggregations.preAggregationQueryCacheKey(this.preAggregation), requestId: this.requestId }
    );
  }

  protected preAggregationQueryKey(invalidationKeys: InvalidationKeys): PreAggregationQueryKey {
    return this.preAggregation.indexesSql && this.preAggregation.indexesSql.length ?
      [this.preAggregation.loadSql, this.preAggregation.indexesSql, invalidationKeys] :
      [this.preAggregation.loadSql, invalidationKeys];
  }

  protected targetTableName(versionEntry: VersionEntry): string {
    // eslint-disable-next-line no-use-before-define
    return PreAggregations.targetTableName(versionEntry);
  }

  /**
   * Schema of the tables this pre-aggregation builds in the data source: the temp table
   * an external one is unloaded from, or the table of one that stays there.
   */
  protected sourceSchema(): string {
    return this.preAggregation.sourcePreAggregationsSchema ?? this.preAggregation.preAggregationsSchema;
  }

  /**
   * Name of `tableName` in the data source. Table names carry the schema of the tables they
   * are queried from, Cube Store's for an external pre-aggregation, which a data source
   * table swaps for its own when `cubeStorePreAggregationsSchema` sets one apart.
   */
  protected toSourceTableName(tableName: string): string {
    const sourceSchema = this.sourceSchema();
    const cubeStoreSchema = this.preAggregation.cubeStorePreAggregationsSchema;
    if (!sourceSchema || !cubeStoreSchema || sourceSchema === cubeStoreSchema) {
      return tableName;
    }
    const prefix = `${cubeStoreSchema}.`;
    return tableName.startsWith(prefix)
      ? `${sourceSchema}.${tableName.substring(prefix.length)}`
      : tableName;
  }

  public refresh(
    newVersionEntry: VersionEntry,
    invalidationKeys: InvalidationKeys,
    client: RefreshClient,
    refreshGroupKeyValues?: Record<string, unknown[]>,
  ) {
    const targetTableName = this.targetTableName(newVersionEntry);
    this.updateLastTouch(targetTableName);

    let refreshStrategy = this.refreshStoreInSourceStrategy;
    let dropTableUsedKey = true;

    if (this.preAggregation.external) {
      const readOnly =
        this.preAggregation.readOnly ||
        client.config && client.config.readOnly ||
        client.readOnly && (typeof client.readOnly === 'boolean' ? client.readOnly : client.readOnly());

      if (readOnly) {
        refreshStrategy = this.refreshReadOnlyExternalStrategy;
        dropTableUsedKey = false;
      } else {
        refreshStrategy = this.refreshWriteStrategy;
        dropTableUsedKey = false;
      }
    }

    return cancelCombinator(
      async (saveCancelFn: SaveCancelFn) => {
        try {
          // Written by the build itself: queued callers share one build, each with its own table name.
          // A failed write fails the build, so the cleanup below runs for it too.
          for (const [groupId, values] of Object.entries(refreshGroupKeyValues || {})) {
            await this.preAggregations.setRefreshGroupTableKeyValues(targetTableName, groupId, values);
          }

          return await refreshStrategy.bind(this)(
            client,
            newVersionEntry,
            saveCancelFn,
            invalidationKeys
          );
        } catch (e: any) {
          // Every build records its failure, so the jobs API reports it after the queue result is gone.
          // Post-build cleanup runs after the rows have landed and can fail on its own: the partition
          // is complete either way.
          if (!this.rowsLanded) {
            await this.reportBuildStatus(targetTableName, {
              status: 'failure',
              error: (e.message || e).toString(),
            });
          }

          // It's required to remove touch keys, because they are unique per run/table, and it causes
          // a large number of touch keys in the cache store
          try {
            await this.preAggregations.removeTableTouched(targetTableName);
          } catch (ne: any) {
            this.logger('Error on dropping pre-aggregation touch key after failed build', {
              error: (ne.stack || ne), preAggregation: this.preAggregation, requestId: this.requestId,
            });
          }

          if (dropTableUsedKey) {
            try {
              await this.preAggregations.removeTableUsed(targetTableName);
            } catch (ne: any) {
              this.logger('Error on dropping pre-aggregation table used key after failed build', {
                error: (ne.stack || ne), preAggregation: this.preAggregation, requestId: this.requestId,
              });
            }
          }

          throw e;
        }
      }
    );
  }

  /**
   * Records a build whose table can be listed before its rows land and stays if it dies: a row insert
   * into Cube Store, or a build in the data source. An import from files or a stream publishes its
   * table at once, so it records only a failure.
   */
  protected async reportRowsLoading(targetTableName: string): Promise<void> {
    await this.reportBuildStatus(targetTableName, {
      status: 'building',
      startedAt: new Date().getTime(),
    });
    this.buildRecorded = true;
  }

  /**
   * Marks the rows as landed in the partition table. From here on the table
   * speaks for itself, so the record that a build is in flight goes away and
   * nothing but a live build is left behind in the cache store.
   */
  protected async reportBuildLanded(targetTableName: string): Promise<void> {
    this.rowsLanded = true;
    if (!this.buildRecorded) {
      return;
    }
    this.buildRecorded = false;

    try {
      await this.preAggregations.removePreAggregationBuildStatus(targetTableName);
    } catch (e: any) {
      this.logger('Error on dropping pre-aggregation build status', {
        error: (e.stack || e), preAggregation: this.preAggregation, requestId: this.requestId,
      });
    }
  }

  /**
   * Recorded whoever enqueued the build, not just a job: the queue de-duplicates on the query key,
   * so a job regularly ends up waiting on a build some other request enqueued.
   */
  private async reportBuildStatus(targetTableName: string, status: PreAggregationBuildStatus): Promise<void> {
    try {
      await this.preAggregations.setPreAggregationBuildStatus(targetTableName, status);
    } catch (e: any) {
      this.logger('Error on saving pre-aggregation build status', {
        error: (e.stack || e), preAggregation: this.preAggregation, requestId: this.requestId,
      });
    }
  }

  protected logExecutingSql(payload: LoggerFnParams) {
    this.logger(
      'Executing Load Pre Aggregation SQL',
      payload
    );
  }

  protected queryOptions(invalidationKeys: InvalidationKeys, _query: string, params: unknown[], targetTableName: string, newVersionEntry: VersionEntry) {
    return {
      queryKeyMd5: queryKeyMd5(this.preAggregationQueryKey(invalidationKeys)),
      values: params,
      targetTableName,
      requestId: this.requestId,
      newVersionEntry,
      buildRangeEnd: this.preAggregation.buildRangeEnd,
    };
  }

  protected async refreshStoreInSourceStrategy(
    client: DriverInterface,
    newVersionEntry: VersionEntry,
    saveCancelFn: SaveCancelFn,
    invalidationKeys: InvalidationKeys
  ) {
    const [loadSql, params] = this.preAggregation.loadSql;
    const targetTableName = this.targetTableName(newVersionEntry);
    const query = QueryCache.replacePreAggregationTableNamesInSql(
      loadSql,
      this.preAggregationsTablesToTempTables,
    ).replace(
      this.preAggregation.tableName,
      targetTableName
    );
    const queryOptions = this.queryOptions(invalidationKeys, query, params, targetTableName, newVersionEntry);
    this.logExecutingSql(queryOptions);

    try {
      // `CREATE TABLE ... AS SELECT` isn't atomic in every data source (e.g. ClickHouse), and
      // the indexes come after it
      await this.reportRowsLoading(targetTableName);
      // TODO move index creation to the driver
      await saveCancelFn(client.loadPreAggregationIntoTable(
        targetTableName,
        query,
        params,
        {
          streamOffset: this.preAggregation.streamOffset,
          outputColumnTypes: this.preAggregation.outputColumnTypes,
          ...queryOptions
        }
      ))
        .then(() => this.createIndexes(client, newVersionEntry, saveCancelFn, queryOptions))
        .catch(async (error: any) => {
          // A failed or cancelled `CREATE TABLE ... AS SELECT` can leave the table behind with part
          // of the rows (e.g. ClickHouse), and it would be served once the build leaves the queue
          await this.dropPartiallyBuiltTable(client, targetTableName, queryOptions);
          throw error;
        });

      await this.reportBuildLanded(targetTableName);
      await this.loadCache.fetchTables(this.preAggregation);
    } finally {
      // We must clean orphaned in any cases: success or exception
      await this.dropOrphanedTables(client, targetTableName, saveCancelFn, false, queryOptions);
      await this.loadCache.fetchTables(this.preAggregation);
    }
  }

  protected async refreshWriteStrategy(
    client: DriverInterface,
    newVersionEntry: VersionEntry,
    saveCancelFn: SaveCancelFn,
    invalidationKeys: InvalidationKeys,
  ) {
    const capabilities = client?.capabilities();

    const withTempTable = !(capabilities?.unloadWithoutTempTable);
    const dropSourceTempTable = !capabilities?.streamingSource;

    return this.runWriteStrategy(
      client,
      newVersionEntry,
      saveCancelFn,
      invalidationKeys,
      withTempTable,
      dropSourceTempTable
    );
  }

  /**
   * Runs export strategy with write access in data source
   */
  protected async runWriteStrategy(
    client: DriverInterface,
    newVersionEntry: VersionEntry,
    saveCancelFn: SaveCancelFn,
    invalidationKeys: InvalidationKeys,
    withTempTable: boolean,
    dropSourceTempTable: boolean,
  ) {
    if (withTempTable) {
      await client.createSchemaIfNotExists(this.sourceSchema());
    }
    const targetTableName = this.targetTableName(newVersionEntry);
    const queryOptions = await this.prepareWriteStrategy(
      client,
      targetTableName,
      newVersionEntry,
      saveCancelFn,
      invalidationKeys,
      withTempTable,
    );

    try {
      const tableData = await this.downloadExternalPreAggregation(
        client,
        newVersionEntry,
        saveCancelFn,
        queryOptions,
        withTempTable,
      );

      try {
        await this.uploadExternalPreAggregation(tableData, newVersionEntry, saveCancelFn, queryOptions);
      } finally {
        if (tableData) {
          await this.releaseTableData(tableData);
        }
      }
    } finally {
      await this.cleanupWriteStrategy(
        client,
        targetTableName,
        queryOptions,
        saveCancelFn,
        withTempTable,
        dropSourceTempTable,
      );
    }
  }

  /**
   * Cleanup tables after write strategy
   */
  protected async cleanupWriteStrategy(
    client: DriverInterface,
    targetTableName: string,
    queryOptions: QueryOptions,
    saveCancelFn: SaveCancelFn,
    withTempTable: boolean,
    dropSourceTempTable: boolean,
  ) {
    if (withTempTable && dropSourceTempTable) {
      await this.withDropLock(`drop-temp-table:${this.preAggregation.dataSource}:${targetTableName}`, async () => {
        this.logger('Dropping source temp table', queryOptions);

        const sourceSchema = this.sourceSchema();
        const sourceTableName = this.toSourceTableName(targetTableName);
        const actualTables = await client.getTablesQuery(sourceSchema);
        const mappedActualTables = actualTables.map(t => `${sourceSchema}.${t.table_name || t.TABLE_NAME}`);
        if (mappedActualTables.includes(sourceTableName)) {
          await client.dropTable(sourceTableName, queryOptions);
        }
      });
    }

    // We must clean orphaned in any cases: success or exception
    await this.loadCache.fetchTables(this.preAggregation);
    await this.dropOrphanedTables(client, targetTableName, saveCancelFn, false, queryOptions);
  }

  /**
   * Create table (if required) and prepares query options object
   */
  protected async prepareWriteStrategy(
    client: DriverInterface,
    targetTableName: string,
    newVersionEntry: VersionEntry,
    saveCancelFn: SaveCancelFn,
    invalidationKeys: InvalidationKeys,
    withTempTable: boolean
  ): Promise<QueryOptions> {
    if (withTempTable) {
      const [loadSql, params] = this.preAggregation.loadSql;
      const sourceTableName = this.toSourceTableName(targetTableName);

      const query = QueryCache.replacePreAggregationTableNamesInSql(
        loadSql,
        this.preAggregationsTablesToTempTables,
      ).replace(
        this.preAggregation.tableName,
        sourceTableName
      );
      const queryOptions = this.queryOptions(invalidationKeys, query, params, targetTableName, newVersionEntry);
      this.logExecutingSql(queryOptions);
      await saveCancelFn(client.loadPreAggregationIntoTable(
        sourceTableName,
        query,
        params,
        {
          streamOffset: this.preAggregation.streamOffset,
          outputColumnTypes: this.preAggregation.outputColumnTypes,
          ...queryOptions
        }
      ));

      return queryOptions;
    } else {
      const [sql, params] = this.preAggregation.sql;
      const queryOptions = this.queryOptions(invalidationKeys, sql, params, targetTableName, newVersionEntry);
      this.logExecutingSql(queryOptions);
      return queryOptions;
    }
  }

  /**
   * The pre-aggregation's SELECT, reading the pre-aggregations it is built from
   * by their versioned table names. Its SQL names them unversioned, as `loadSql`
   * does, and no table by that name exists.
   */
  protected preAggregationSql(): QueryWithParams {
    const [sql, params] = this.preAggregation.sql;
    return [
      QueryCache.replacePreAggregationTableNamesInSql(sql, this.preAggregationsTablesToTempTables),
      params,
    ];
  }

  /**
   * Strategy to copy pre-aggregation from source db (for read-only permissions) to external data
   */
  protected async refreshReadOnlyExternalStrategy(
    client: DriverInterface,
    newVersionEntry: VersionEntry,
    saveCancelFn: SaveCancelFn,
    invalidationKeys: InvalidationKeys
  ) {
    const [sql, params] = this.preAggregationSql();
    const targetTableName = this.targetTableName(newVersionEntry);

    const queryOptions = this.queryOptions(invalidationKeys, sql, params, targetTableName, newVersionEntry);
    this.logExecutingSql(queryOptions);
    const externalDriver = await this.externalDriverFactory();

    if (await this.buildInExternalDriver(client, externalDriver, newVersionEntry, saveCancelFn, queryOptions)) {
      return;
    }

    this.logger('Downloading external pre-aggregation via query', queryOptions);
    const capabilities = externalDriver.capabilities && externalDriver.capabilities();

    let tableData: DownloadQueryResultsResult;

    if (capabilities.csvImport && client.unloadFromQuery && await client.isUnloadSupported(this.getUnloadOptions())) {
      tableData = await saveCancelFn(
        client.unloadFromQuery(
          sql,
          params,
          { ...this.getUnloadOptions(), prefix: targetTableName },
        )
      ).catch((error: any) => {
        this.logger('Downloading external pre-aggregation via query error', {
          ...queryOptions,
          error: error.stack || error.message
        });
        throw error;
      });
    } else {
      tableData = await saveCancelFn(client.downloadQueryResults(
        sql,
        params, {
          streamOffset: this.preAggregation.streamOffset,
          outputColumnTypes: this.preAggregation.outputColumnTypes,
          ...queryOptions,
          ...capabilities,
          ...this.getStreamingOptions(),
        }
      )).catch((error: any) => {
        this.logger('Downloading external pre-aggregation via query error', {
          ...queryOptions,
          error: error.stack || error.message
        });
        throw error;
      });
    }

    this.logger('Downloading external pre-aggregation via query completed', {
      ...queryOptions,
      isUnloadSupported: isDownloadTableCSVData(tableData)
    });

    try {
      await this.uploadExternalPreAggregation(tableData, newVersionEntry, saveCancelFn, queryOptions);
    } finally {
      await this.releaseTableData(tableData);
    }

    await this.loadCache.fetchTables(this.preAggregation);
  }

  /**
   * Builds the table inside the database that keeps it, if that is the data source too: its rows
   * don't pass through this process. Returns `false` if they have to.
   */
  protected async buildInExternalDriver(
    client: DriverInterface,
    externalDriver: DriverInterface,
    newVersionEntry: VersionEntry,
    saveCancelFn: SaveCancelFn,
    queryOptions: QueryOptions
  ): Promise<boolean> {
    // A stream is read from its offset on, which a query can't do
    if (!externalDriver.createTableFromQuery || this.preAggregation.streamOffset) {
      return false;
    }

    const [sql, params] = this.preAggregationSql();
    const table = this.targetTableName(newVersionEntry);
    const isBuilt = await saveCancelFn(
      externalDriver.createTableFromQuery(client, table, sql, params, queryOptions, {
        aggregationsColumns: this.preAggregation.aggregationsColumns,
        createTableIndexes: this.prepareCreateTableIndexes(newVersionEntry),
      })
    ).catch(async (error: any) => {
      this.logger('Building external pre-aggregation in place error', {
        ...queryOptions,
        error: error?.stack || error?.message
      });
      await this.dropPartiallyBuiltTable(externalDriver, table, queryOptions);
      throw error;
    });

    if (!isBuilt) {
      return false;
    }

    this.logger('Building external pre-aggregation in place completed', queryOptions);
    await this.finishExternalBuild(externalDriver, table, saveCancelFn, queryOptions);
    // Again, as the cached list still has the orphaned tables that were dropped
    await this.loadCache.fetchTables(this.preAggregation);
    return true;
  }

  protected getUnloadOptions(): UnloadOptions {
    return {
      // Default: 16mb for Snowflake, Should be specified in MBs, because drivers convert it
      maxFileSize: 64,
      requestId: this.requestId,
    };
  }

  protected getStreamingOptions(): StreamOptions {
    return {
      // Default: 16384 (16KB), or 16 for objectMode streams. PostgreSQL/MySQL use object streams
      highWaterMark: 10000,
      requestId: this.requestId,
    };
  }

  /**
   * prepares download data for future cube store usage
   */
  protected async downloadExternalPreAggregation(
    client: DriverInterface,
    newVersionEntry: VersionEntry,
    saveCancelFn: SaveCancelFn,
    queryOptions: QueryOptions,
    withTempTable: boolean
  ) {
    const table = this.toSourceTableName(this.targetTableName(newVersionEntry));
    this.logger('Downloading external pre-aggregation', queryOptions);

    try {
      const externalDriver = await this.externalDriverFactory();
      const capabilities = externalDriver.capabilities && externalDriver.capabilities();

      let tableData: DownloadTableData;
      if (withTempTable) {
        tableData = await this.getTableDataWithTempTable(client, table, saveCancelFn, queryOptions, capabilities);
      } else {
        tableData = await this.getTableDataWithoutTempTable(client, table, saveCancelFn, queryOptions, capabilities);
      }

      this.logger('Downloading external pre-aggregation completed', {
        ...queryOptions,
        isUnloadSupported: isDownloadTableCSVData(tableData)
      });

      return tableData;
    } catch (error: any) {
      this.logger('Downloading external pre-aggregation error', {
        ...queryOptions,
        error: error?.stack || error?.message
      });
      throw error;
    }
  }

  /**
   * A stream which was not read to its end still holds its query. Once its connection is back
   * in the pool, whoever takes it next waits behind that query forever.
   */
  protected async releaseTableData(tableData: DownloadTableData | DownloadQueryResultsResult) {
    if ('rowStream' in tableData && tableData.rowStream) {
      const rowStream = tableData.rowStream as Readable;

      if (!rowStream.destroyed) {
        // Tearing a query down can fail too, and nothing reads this stream any more
        rowStream.on('error', () => undefined);
        rowStream.destroy();
      }
    }

    if (tableData.release) {
      await tableData.release();
    }
  }

  /**
   * The caller releases table data only once it has it, so a step which fails after the data
   * was obtained has to give it back itself.
   */
  protected async discardTableDataOnFailure<T>(tableData: DownloadTableData, step: Promise<T>): Promise<T> {
    try {
      return await step;
    } catch (error) {
      try {
        await this.releaseTableData(tableData);
      } catch (releaseError: any) {
        this.logger('Downloading external pre-aggregation release error', {
          requestId: this.requestId,
          error: releaseError?.stack || releaseError?.message
        });
      }

      throw error;
    }
  }

  /**
   * prepares download data when temp table = true
   */
  protected async getTableDataWithTempTable(client: DriverInterface, table: string, saveCancelFn: SaveCancelFn, queryOptions: QueryOptions, externalDriverCapabilities: DriverCapabilities) {
    let tableData: DownloadTableData;

    if (externalDriverCapabilities.csvImport && client.unload && await client.isUnloadSupported(this.getUnloadOptions())) {
      tableData = await saveCancelFn(
        client.unload(table, this.getUnloadOptions()),
      );
    } else if (externalDriverCapabilities.streamImport && client.stream) {
      tableData = await saveCancelFn(
        client.stream(`SELECT * FROM ${table}`, [], this.getStreamingOptions())
      );

      if (client.unload) {
        tableData.rowStream = withLargeStreamWarning(tableData.rowStream, this.preAggregation.preAggregationId, (msg) => {
          this.logger('Downloading external pre-aggregation warning', {
            ...queryOptions,
            error: msg
          });
        });
      }
    } else {
      tableData = await saveCancelFn(client.downloadTable(table, {
        streamOffset: this.preAggregation.streamOffset,
        outputColumnTypes: this.preAggregation.outputColumnTypes,
        ...externalDriverCapabilities
      }));
    }

    if (!tableData.types) {
      tableData.types = await this.discardTableDataOnFailure(tableData, saveCancelFn(client.tableColumnTypes(table)));
    }

    return tableData;
  }

  /**
   * prepares download data when temp table = false
   */
  protected async getTableDataWithoutTempTable(client: DriverInterface, table: string, saveCancelFn: SaveCancelFn, queryOptions: QueryOptions, externalDriverCapabilities: DriverCapabilities) {
    const [sql, params] = this.preAggregationSql();

    let tableData: DownloadTableData;

    if (externalDriverCapabilities.csvImport && client.unload && await client.isUnloadSupported(this.getUnloadOptions())) {
      return saveCancelFn(
        client.unload(
          table,
          { ...this.getUnloadOptions(), query: { sql, params } },
        )
      );
    } else if (externalDriverCapabilities.streamImport && client.stream) {
      tableData = await saveCancelFn(
        client.stream(sql, params, this.getStreamingOptions())
      );

      if (client.unload) {
        tableData.rowStream = withLargeStreamWarning(tableData.rowStream, this.preAggregation.preAggregationId, (msg) => {
          this.logger('Downloading external pre-aggregation warning', {
            ...queryOptions,
            error: msg
          });
        });
      }
    } else {
      tableData = { rows: await saveCancelFn(client.query(sql, params, queryOptions)) };
    }

    if (!tableData.types && client.queryColumnTypes) {
      tableData.types = await this.discardTableDataOnFailure(tableData, saveCancelFn(client.queryColumnTypes(sql, params, queryOptions)));
    }

    return tableData;
  }

  protected async uploadExternalPreAggregation(
    tableData: DownloadTableData,
    newVersionEntry: VersionEntry,
    saveCancelFn: SaveCancelFn,
    queryOptions: QueryOptions
  ) {
    const externalDriver: DriverInterface = await this.externalDriverFactory();
    const table = this.targetTableName(newVersionEntry);

    this.logger('Uploading external pre-aggregation', queryOptions);
    if (isDownloadTableMemoryData(tableData)) {
      await this.reportRowsLoading(table);
    }
    await saveCancelFn(
      externalDriver.uploadTableWithIndexes(
        table,
        tableData.types,
        tableData,
        this.prepareIndexesSql(newVersionEntry, queryOptions),
        this.preAggregation.uniqueKeyColumns,
        queryOptions,
        {
          aggregationsColumns: this.preAggregation.aggregationsColumns,
          createTableIndexes: this.prepareCreateTableIndexes(newVersionEntry),
          sealAt: this.preAggregation.sealAt
        }
      )
    ).catch(async (error: any) => {
      this.logger('Uploading external pre-aggregation error', {
        ...queryOptions,
        error: error?.stack || error?.message
      });
      // A half-built table is the newest version of the partition, so it shadows
      // the previous correct one and orphaned tables cleanup always keeps it.
      await this.dropPartiallyBuiltTable(externalDriver, table, queryOptions);
      throw error;
    });
    this.logger('Uploading external pre-aggregation completed', queryOptions);
    await this.finishExternalBuild(externalDriver, table, saveCancelFn, queryOptions);
  }

  protected async finishExternalBuild(
    externalDriver: DriverInterface,
    table: string,
    saveCancelFn: SaveCancelFn,
    queryOptions: QueryOptions
  ) {
    await this.reportBuildLanded(table);

    await this.loadCache.fetchTables(this.preAggregation);
    await this.dropOrphanedTables(externalDriver, table, saveCancelFn, true, queryOptions);
  }

  private async dropPartiallyBuiltTable(driver: DriverInterface, table: string, queryOptions: QueryOptions) {
    this.logger('Dropping partially built pre-aggregation', queryOptions);

    try {
      // Dropped without checking that it is there: `CREATE TABLE` carries no
      // `IF NOT EXISTS`, so a leftover table fails every later attempt at this
      // version until it is gone
      await driver.dropTable(table);
    } catch (e: any) {
      this.logger('Dropping partially built pre-aggregation error', {
        ...queryOptions,
        error: e?.stack || e?.message
      });
    }
  }

  protected async createIndexes(driver: DriverInterface, newVersionEntry: VersionEntry, saveCancelFn: SaveCancelFn, queryOptions: QueryOptions) {
    const indexesSql = this.prepareIndexesSql(newVersionEntry, queryOptions);

    for (let i = 0; i < indexesSql.length; i++) {
      const [query, params] = indexesSql[i].sql;
      await saveCancelFn(driver.query(query, params, queryOptions));
    }
  }

  protected prepareIndexesSql(newVersionEntry: VersionEntry, queryOptions: QueryOptions): IndexesSQL {
    if (!this.preAggregation.indexesSql || !this.preAggregation.indexesSql.length) {
      return [];
    }
    return this.preAggregation.indexesSql.map(({ sql, indexName }) => {
      const [query, params] = sql;
      const indexVersionEntry = {
        ...newVersionEntry,
        table_name: indexName
      };
      this.logger('Creating pre-aggregation index', queryOptions);
      const preAggTableToTempTableNames = this.preAggregationsTablesToTempTables as PreAggTableToTempTableNames[];
      const resultingSql = QueryCache.replacePreAggregationTableNamesInSql(
        query,
        preAggTableToTempTableNames.concat([
          [this.preAggregation.tableName, { targetTableName: this.targetTableName(newVersionEntry) }],
          [indexName, { targetTableName: this.targetTableName(indexVersionEntry) }]
        ])
      );
      return { sql: [resultingSql, params] };
    });
  }

  protected prepareCreateTableIndexes(newVersionEntry: VersionEntry) {
    if (!this.preAggregation.createTableIndexes || !this.preAggregation.createTableIndexes.length) {
      return [];
    }
    return this.preAggregation.createTableIndexes.map(({ indexName, type, columns }) => {
      const indexVersionEntry = {
        ...newVersionEntry,
        table_name: indexName
      };
      return { indexName: this.targetTableName(indexVersionEntry), type, columns };
    });
  }

  private async withDropLock<T>(lockKey: string, lockFn: () => MaybeCancelablePromise<T>): Promise<boolean> {
    return this.queryCache.withLock(lockKey, 60 * 5, lockFn);
  }

  protected async dropOrphanedTables(
    client: DriverInterface,
    justCreatedTable: string,
    saveCancelFn: SaveCancelFn,
    external: boolean,
    queryOptions: QueryOptions
  ) {
    await this.preAggregations.addTableUsed(justCreatedTable);

    // `external` tells the client is Cube Store's. Every other one is the data source's,
    // whose schema can differ: names to keep are matched in that schema
    const schema = external ? this.preAggregation.preAggregationsSchema : this.sourceSchema();
    const inClientSchema = (table: string) => (external ? table : this.toSourceTableName(table));

    return this.withDropLock(this.dropOrphanedLockKey(external), async () => {
      this.logger('Dropping orphaned tables', { ...queryOptions, external });
      const actualTables = await client.getTablesQuery(schema);
      const versionEntries = tablesToVersionEntries(schema, actualTables);
      const versionEntriesToSave = R.uniqBy(v => v.table_name, versionEntries);
      const structureVersionCutoff = Date.now() - this.structureVersionPersistTime * 1000;
      const structureVersionsToSave = R.uniqBy(
        v => `${v.table_name}_${v.structure_version}`,
        versionEntries.filter(v => v.last_updated_at > structureVersionCutoff)
      );

      const refreshEndReached = this.preAggregations.dropPreAggregationsWithoutTouch &&
        await this.preAggregations.getRefreshEndReached();
      const toSave = new Set((
        refreshEndReached
          ? (await this.preAggregations.tablesUsed())
            .concat(await this.preAggregations.tablesTouched())
            .concat([justCreatedTable])
          : (await this.preAggregations.tablesUsed())
            .concat(structureVersionsToSave.map(v => this.targetTableName(v)))
            .concat(versionEntriesToSave.map(v => this.targetTableName(v)))
            .concat([justCreatedTable])
      )
        // Queries read them until the refresh group moves on, newer versions or not
        .concat(await this.preAggregations.refreshGroupSnapshotTables())
        .map(inClientSchema));
      const toDrop = actualTables
        .map(t => `${schema}.${t.table_name || t.TABLE_NAME}`)
        .filter(t => !toSave.has(t));

      await Promise.all(toDrop.map(table => saveCancelFn(client.dropTable(table, queryOptions))));
      this.logger('Dropping orphaned tables completed', {
        ...queryOptions,
        external,
        tablesToDrop: JSON.stringify(toDrop),
      });
    });
  }

  private dropOrphanedLockKey(external: boolean) {
    return external
      ? 'drop-orphaned-tables-external'
      : `drop-orphaned-tables:${this.preAggregation.dataSource}`;
  }
}
