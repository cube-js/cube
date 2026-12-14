import { LRUCache } from 'lru-cache';
import R from 'ramda';
import pLimit from 'p-limit';
import { v4 as uuidv4 } from 'uuid';
import crypto from 'crypto';
import { pausePromise, Required } from '@cubejs-backend/shared';
import type { PreAggregationInfo } from '@cubejs-backend/schema-compiler';
import type { NormalizedQuery } from '@cubejs-backend/api-gateway';
import {
  ContinueWaitError,
  PreAggregationDescription,
  PreAggregationPartitionRangeLoader,
  PreAggregationVersionStatus,
  PreAggregations,
  PreAggregationLoadCache,
  QueuePriority,
  RefreshGroupDescription,
  RefreshGroupMember,
} from '@cubejs-backend/query-orchestrator';

import { CubejsServerCore } from './server';
import { CompilerApi } from './CompilerApi';
import type { OrchestratorApi } from './OrchestratorApi';
import { RequestContext } from './types';

export interface ScheduledRefreshOptions {
  timezone?: string,
  timezones?: string[],
  throwErrors?: boolean;
  preAggregationsWarmup?: boolean;
  concurrency?: number,
  queryIteratorState?: any;
  workerIndices?: number[];
}

type ScheduledRefreshQueryingOptions = Required<ScheduledRefreshOptions, 'concurrency' | 'workerIndices'> & {
  contextSymbols: {
    securityContext: object,
  };
  cacheOnly?: boolean,
  timezones: string[]
};

type PreAggregationsQueryingOptions = {
  metadata?: any,
  timezones: string[],
  dateRange?: [string, string],
  preAggregations: {
    id: string,
    cacheOnly?: boolean,
    metaOnly?: boolean,
    partitions?: string[]
  }[],
  forceBuildPreAggregations?: boolean,
  throwErrors?: boolean,
  preAggregationLoadConcurrency?: number,
};

type BuildJobsOptions = {
  /** Report each partition's version status instead of building anything. */
  dryRun?: boolean,
};

type RefreshQueries = {
  error?: string,
  /** The description of the pre-aggregation itself, before partitioning */
  preAggregation?: PreAggregationDescription,
  partitions: PreAggregationDescription[],
  groupedPartitions: PreAggregationDescription[][],
};

/** A pass's refresh queries by pre-aggregation and time zone, kept for the refresh group step */
type RefreshQueriesCache = { [key: string]: Promise<RefreshQueries> };

/** Caches the refresh and touch flows of a run share, so each expands partitions and lists tables once */
type ScheduledRefreshCaches = {
  queriesCache: RefreshQueriesCache,
  preAggregationsLoadCacheByDataSource: Record<string, PreAggregationLoadCache>,
};

const REFRESH_SQL_FIELDS = ['refreshKey', 'refreshRangeStart', 'refreshRangeEnd'] as const;

type RefreshQueryBody = {
  preAggregations: PreAggregationDescription[],
  preAggregationsLoadCacheByDataSource: {},
  requestId: string,
  compilerCacheFn: (subKey: string[], cacheFn: () => any) => any,
};

type PartitionsWithDependencies = {
  dependencies: PreAggregationDescription[],
  partitions: PreAggregationDescription[],
};

type ManualBuildPreAggregation = {
  preAggregation: { preAggregation?: { refreshGroup?: string | string[] } },
  partitionsWithDependencies: PartitionsWithDependencies[],
};

type JobedPreAggregation = {
  preAggregation: string,
  tableName: string,
  targetTableName: string,
  // eslint-disable-next-line camelcase
  refreshKeyValues: { refresh_key: string }[][],
  queryKey: any[],
  lastUpdatedAt: string,
  type: string,
  timezone: string,
  dataSource: string,
  /** Set on a dry run only */
  versionStatus?: PreAggregationVersionStatus,
  /** Of the partition's description, as rendered for the job's security context */
  refreshGroups?: RefreshGroupDescription[],
  /** The schema the refresh groups' snapshots are keyed by, set with `refreshGroups` */
  refreshGroupsSchema?: string,
};

type PreAggJob = {
  request: string,
  context: { securityContext: any },
  preagg: string,
  table: string,
  target: string,
  structure: string,
  content: string,
  updated: string,
  key: any[],
  status: string;
  timezone: string,
  dataSource: string,
  refreshGroups?: RefreshGroupDescription[],
  refreshGroupsSchema?: string,
};

/**
 * Fetch `structure` and `content` segments from the table (partition) name and
 * returns an object contained these segments.
 */
function getPreAggJobHashes(table: string) {
  const items = table.split('_');
  return {
    structure: items[items.length - 2],
    content: items[items.length - 3],
  };
}

/**
 * Convert posted build pre-aggs jobs results structure to the jobs list format.
 */
function getPreAggsJobsList(
  context: RequestContext,
  jobContext: PreAggJob['context'],
  jobedPA: JobedPreAggregation[][][][]
): PreAggJob[] {
  const jobs: PreAggJob[] = [];
  jobedPA.forEach((l1) => {
    l1.forEach((l2) => {
      l2.forEach((l3) => {
        l3.forEach((pa) => {
          jobs.push({
            request: context.requestId,
            context: jobContext,
            preagg: pa.preAggregation,
            table: pa.tableName,
            target: pa.targetTableName,
            ...getPreAggJobHashes(pa.targetTableName),
            updated: pa.lastUpdatedAt,
            key: pa.queryKey,
            status: pa.versionStatus || 'posted',
            timezone: pa.timezone,
            dataSource: pa.dataSource,
            ...(pa.refreshGroups?.length ? {
              refreshGroups: pa.refreshGroups,
              refreshGroupsSchema: pa.refreshGroupsSchema,
            } : {}),
          });
        });
      });
    });
  });
  return jobs;
}

/**
 * Returns MD5 hash token of the job object.
 */
function getPreAggJobToken(job: PreAggJob) {
  return crypto
    .createHash('md5')
    .update(JSON.stringify(job))
    .digest('hex');
}

export class RefreshScheduler {
  /**
   * How often a pass that doesn't reach its end, such as one that stops to wait for a build,
   * updates the refresh group snapshots. A pass that reaches its end always does.
   */
  protected readonly refreshGroupSnapshotInterval: number = 60 * 1000;

  // When each context and set of time zones last updated its snapshots
  protected readonly refreshGroupSnapshotUpdatedAt = new LRUCache<string, number>({ max: 10000 });

  // Snapshot updates build jobs ask for, by app, security context, time zones and groups
  protected readonly refreshGroupJobUpdates = new Map<string, { again: boolean, done: Promise<void> }>();

  // One server core serves several apps, which can share a security context: keys name the
  // app's compiler and orchestrator too
  protected readonly instanceIds = new WeakMap<object, number>();

  protected nextInstanceId = 0;

  protected instanceId(instance: object): number {
    let id = this.instanceIds.get(instance);
    if (id === undefined) {
      id = this.nextInstanceId++;
      this.instanceIds.set(instance, id);
    }
    return id;
  }

  public constructor(
    protected readonly serverCore: CubejsServerCore,
  ) {
  }

  protected async refreshQueriesForPreAggregation(
    context: RequestContext,
    compilerApi: CompilerApi,
    preAggregation: PreAggregationInfo,
    queryingOptions: ScheduledRefreshQueryingOptions
  ): Promise<RefreshQueries> {
    const { error, queryBody } = await this.refreshQueryBodyForPreAggregation(context, compilerApi, preAggregation, queryingOptions);
    if (!queryBody) {
      return {
        error,
        partitions: [],
        groupedPartitions: []
      };
    }

    const orchestratorApi = await this.serverCore.getOrchestratorApi(context);
    const partitions = await orchestratorApi.expandPartitionsInPreAggregations(queryBody);

    return {
      error: null,
      preAggregation: queryBody.preAggregations.find(p => p.preAggregationId === preAggregation.id),
      partitions: partitions.preAggregations,
      groupedPartitions: partitions.groupedPartitionPreAggregations,
    };
  }

  protected cachedRefreshQueries(
    context: RequestContext,
    compilerApi: CompilerApi,
    preAggregation: PreAggregationInfo,
    queryingOptions: ScheduledRefreshQueryingOptions,
    queriesCache: RefreshQueriesCache,
  ): Promise<RefreshQueries> {
    const key = JSON.stringify([preAggregation.id, queryingOptions.timezone]);
    if (!queriesCache[key]) {
      queriesCache[key] = this.refreshQueriesForPreAggregation(context, compilerApi, preAggregation, queryingOptions)
        .catch(e => {
          delete queriesCache[key];
          throw e;
        });
    }
    return queriesCache[key];
  }

  // Built once per RefreshQueries: the round-robin reads them on every step
  protected static partitionChainsCache = new WeakMap<RefreshQueries, PreAggregationDescription[][]>();

  /** Each partition of the pre-aggregation, after the partitions of the ones it is built from */
  protected static partitionChains(refreshQueries: RefreshQueries): PreAggregationDescription[][] {
    let chains = RefreshScheduler.partitionChainsCache.get(refreshQueries);
    if (!chains) {
      const { groupedPartitions } = refreshQueries;
      const dependencies = groupedPartitions.slice(0, -1).flat();
      chains = (groupedPartitions[groupedPartitions.length - 1] || []).map(partition => dependencies.concat([partition]));
      RefreshScheduler.partitionChainsCache.set(refreshQueries, chains);
    }
    return chains;
  }

  /**
   * Compiles the descriptions `refreshQueriesForPreAggregation` expands into partitions.
   */
  protected async refreshQueryBodyForPreAggregation(
    context: RequestContext,
    compilerApi: CompilerApi,
    preAggregation: PreAggregationInfo,
    queryingOptions: ScheduledRefreshQueryingOptions
  ): Promise<{ error: string, queryBody?: undefined } | { error: null, queryBody: RefreshQueryBody }> {
    const baseQuery = await this.baseQueryForPreAggregation(compilerApi, preAggregation, queryingOptions);
    const baseQuerySql = await compilerApi.getSql(baseQuery, { preAggregationsOnly: true });
    const preAggregationDescriptionList = baseQuerySql.preAggregations;
    const preAggregationDescription = preAggregationDescriptionList.find((p: PreAggregationDescription) => p.preAggregationId === preAggregation.id);

    // Return an empty array for cases with 2 same pre-aggregations but with different partitionGranularity
    // Only the most detailed pre-aggregations will be use
    if (!preAggregationDescription) {
      return { error: 'Unused pre-aggregation' };
    }

    const queryBody = {
      preAggregations: preAggregationDescriptionList,
      preAggregationsLoadCacheByDataSource: {},
      requestId: context.requestId,
      compilerCacheFn: await compilerApi.compilerCacheFn(context.requestId, baseQuery, ['expandPartitions']),
    };

    if (queryingOptions.cacheOnly) {
      const orchestratorApi = await this.serverCore.getOrchestratorApi(context);
      const [{ isCached }]: any = await orchestratorApi.checkPartitionsBuildRangeCache(queryBody);
      if (!isCached) {
        return { error: 'Waiting for cache' };
      }
    }

    return { error: null, queryBody };
  }

  protected cubeHasMembers(cubeEvaluator: Awaited<ReturnType<CompilerApi['getCompilers']>>['cubeEvaluator'], cube: string): boolean {
    const cubeFromPath = cubeEvaluator.cubeFromPath(cube);
    return Object.keys(cubeFromPath.measures || {}).length > 0 ||
      Object.keys(cubeFromPath.dimensions || {}).length > 0;
  }

  protected async baseQueryForPreAggregation(
    compilerApi: CompilerApi,
    preAggregation: PreAggregationInfo,
    queryingOptions: ScheduledRefreshQueryingOptions
  ): Promise<NormalizedQuery> {
    const { cubeEvaluator } = await compilerApi.getCompilers();
    if (preAggregation.preAggregation.partitionGranularity || preAggregation.preAggregation.type === 'rollup') {
      // References carry custom granularity names, which QueryTimeDimensionGranularity doesn't list
      return <NormalizedQuery>{ ...queryingOptions, ...preAggregation.references, preAggregationId: preAggregation.id };
    } else if (preAggregation.preAggregation.type === 'originalSql') {
      const cubeFromPath = cubeEvaluator.cubeFromPath(preAggregation.cube);
      const measuresCount = Object.keys(cubeFromPath.measures || {}).length;
      const dimensionsCount = Object.keys(cubeFromPath.dimensions || {}).length;
      if (measuresCount === 0 && dimensionsCount === 0) {
        throw new Error(
          `Can't refresh pre-aggregation without measures and dimensions: ${preAggregation.preAggregationName}`
        );
      }
      return {
        ...queryingOptions,
        ...(
          measuresCount &&
            { measures: [`${preAggregation.cube}.${Object.keys(cubeFromPath.measures)[0]}`] }
        ),
        ...(
          dimensionsCount &&
            { dimensions: [`${preAggregation.cube}.${Object.keys(cubeFromPath.dimensions)[0]}`] }
        )
      };
    } else {
      throw new Error(
        `Scheduled refresh is unsupported for ${preAggregation.preAggregation.type} of ${preAggregation.preAggregationName}`
      );
    }
  }

  /**
   * Evaluate and returns minimal QueryQueue concurrency value.
   */
  protected async getSchedulerConcurrency(
    core: CubejsServerCore,
    context: RequestContext,
  ): Promise<null | number> {
    const orchestratorApi = await core
      .getOrchestratorApi(context);
    const preaggsQueues = orchestratorApi.getQueryOrchestrator()
      .getPreAggregations()
      .getQueues();

    let concurrency: null | number;

    if (Object.keys(preaggsQueues).length === 0) {
      // first execution - no queues
      concurrency = null;
    } else {
      // further executions - queues ready
      const concurrencies: number[] = [];
      Object.keys(preaggsQueues).forEach((name) => {
        concurrencies.push(preaggsQueues[name].getConcurrency());
      });
      concurrency = Math.min(...concurrencies);
    }
    return concurrency;
  }

  public async runScheduledRefresh(ctx: RequestContext | null, options: Readonly<ScheduledRefreshOptions>) {
    const context: RequestContext = {
      authInfo: null,
      ...ctx,
      securityContext: ctx?.securityContext ? ctx.securityContext : {},
      requestId: `scheduler-${ctx?.requestId || uuidv4()}`,
    };

    const concurrency =
      options.concurrency ||
      (await this.getSchedulerConcurrency(this.serverCore, context)) ||
      1;

    const queryingOptions: ScheduledRefreshQueryingOptions = {
      timezones: [options.timezone || 'UTC'],
      ...options,
      concurrency,
      workerIndices: options.workerIndices || R.range(0, concurrency),
      contextSymbols: {
        securityContext: context.securityContext,
      },
    };

    this.serverCore.logger('Refresh Scheduler Run', {
      securityContext: context.securityContext,
      requestId: context.requestId
    });

    try {
      const compilerApi = await this.serverCore.getCompilerApi(context);
      const caches: ScheduledRefreshCaches = {
        queriesCache: this.refreshQueriesCacheFor(context, queryingOptions),
        preAggregationsLoadCacheByDataSource: {},
      };
      if (queryingOptions.preAggregationsWarmup) {
        await this.refreshPreAggregations(context, compilerApi, queryingOptions, caches);
      } else {
        // Never throws, so awaiting it can't hide a refresh error. A run that stops at `Continue wait`
        // still ends only once its touch does, so the next run doesn't overlap it.
        const touch = this.touchPreAggregationPartitionsIfDue(context, compilerApi, queryingOptions, caches);

        try {
          await Promise.all([
            this.refreshCubesRefreshKey(context, compilerApi, queryingOptions),
            this.refreshPreAggregations(context, compilerApi, queryingOptions, caches)
          ]);
        } finally {
          await touch;
        }
      }
      await this.forceReconcile(context, compilerApi);
      return {
        finished: true
      };
    } catch (e: any) {
      if (e.error !== 'Continue wait') {
        this.serverCore.logger('Refresh Scheduler Error', {
          error: e.stack || e.error || e.toString(),
          securityContext: context.securityContext,
          requestId: context.requestId
        });
      }

      if (options.throwErrors) {
        throw e;
      }
    }
    return { finished: false };
  }

  /**
   * Runs `touchPreAggregationPartitions` at most once per touch pass interval of this data model, security context,
   * time zones and worker split: touches only have to land before they expire, not on every run. Never throws.
   */
  protected async touchPreAggregationPartitionsIfDue(
    context: RequestContext,
    compilerApi: CompilerApi,
    queryingOptions: ScheduledRefreshQueryingOptions,
    caches: ScheduledRefreshCaches
  ): Promise<void> {
    try {
      const orchestratorApi = await this.serverCore.getOrchestratorApi(context);
      const preAggsInstance = orchestratorApi.getQueryOrchestrator().getPreAggregations();
      // Touches only keep tables from being dropped when this is on
      if (!preAggsInstance.dropPreAggregationsWithoutTouch) {
        return;
      }

      const { concurrency, workerIndices } = queryingOptions;
      // A worker that covers every index touches everything, whatever its concurrency: only a split narrows it
      const split = R.range(0, concurrency).every(index => workerIndices.includes(index))
        ? null
        : { concurrency, workerIndices };
      // Workers on other data model versions sharing this cache store keep their own passes
      const scope = crypto.createHash('md5').update(JSON.stringify({
        dataModelHash: await compilerApi.dataModelHash({ requestId: context.requestId }),
        securityContext: context.securityContext,
        timezones: queryingOptions.timezones,
        split,
      })).digest('hex');
      if (!(await preAggsInstance.isTouchPassDue(scope))) {
        return;
      }

      // A pass still waiting for partitions is retried on the next run instead of the next interval, and the retry
      // skips what it already touched. Touches older than an interval may be due again, so its progress expires.
      // Apps sharing this server core can share a scope but not their tables, so progress is kept per app.
      const pendingKey = JSON.stringify([this.instanceId(compilerApi), this.instanceId(orchestratorApi), scope]);
      let touched = this.pendingTouchPasses.get(pendingKey);
      if (!touched) {
        touched = new Set();
        this.pendingTouchPasses.set(pendingKey, touched, { ttl: preAggsInstance.touchPassInterval() * 1000 });
      }
      if (await this.touchPreAggregationPartitions(context, compilerApi, queryingOptions, caches, touched)) {
        this.pendingTouchPasses.delete(pendingKey);
        await preAggsInstance.touchPassCompleted(scope);
      }
    } catch (e: any) {
      this.logTouchError(context, e);
    }
  }

  protected logTouchError(context: RequestContext, e: any) {
    this.serverCore.logger('Refresh Scheduler Touch Error', {
      error: e?.stack || e?.error || String(e),
      securityContext: context.securityContext,
      requestId: context.requestId
    });
  }

  /**
   * Touches the built partitions of every rollup/originalSql pre-aggregation, `scheduledRefresh: false` included.
   * False only while one waits for its partitions (`Continue wait`): other errors are logged and count as complete.
   */
  protected async touchPreAggregationPartitions(
    context: RequestContext,
    compilerApi: CompilerApi,
    queryingOptions: ScheduledRefreshQueryingOptions,
    { queriesCache, preAggregationsLoadCacheByDataSource }: ScheduledRefreshCaches = {
      queriesCache: {},
      preAggregationsLoadCacheByDataSource: {},
    },
    touched: Set<string> = new Set()
  ): Promise<boolean> {
    let complete = true;
    const logError = (e: any) => {
      // Only a pending build range or table list is retried on the next run: other errors wait for the next
      // interval. Orchestrator API calls turn `ContinueWaitError` into `{ error }`, direct calls don't.
      if (e instanceof ContinueWaitError || e?.error === 'Continue wait') {
        complete = false;
      } else {
        this.logTouchError(context, e);
      }
    };

    try {
      const orchestratorApi = await this.serverCore.getOrchestratorApi(context);
      const preAggsInstance = orchestratorApi.getQueryOrchestrator().getPreAggregations();
      const { concurrency, workerIndices } = queryingOptions;
      // Only these have tables of their own: see `baseQueryForPreAggregation`. Workers that split
      // the refresh by `workerIndices` split the touch by pre-aggregation too.
      const { cubeEvaluator } = await compilerApi.getCompilers();
      const preAggregations = (await compilerApi.preAggregations())
        .filter(p => p.preAggregation?.type === 'rollup' ||
          p.preAggregation?.type === 'originalSql' && this.cubeHasMembers(cubeEvaluator, p.cube))
        .filter(p => workerIndices.includes(
          crypto.createHash('md5').update(p.id).digest().readUInt32BE(0) % concurrency
        ));
      // Expanding partitions may run build range queries: don't enqueue them all at once
      const limit = pLimit(concurrency);

      await Promise.all(preAggregations.flatMap(
        preAggregation => queryingOptions.timezones.map(timezone => limit(async () => {
          const touchedKey = JSON.stringify([preAggregation.id, timezone]);
          // Each pending build range query holds its expansion for the queue's continue wait timeout, and the run
          // waits for the pass: once one is pending, leave the rest to the retry instead of waiting for each
          if (!complete || touched.has(touchedKey)) {
            return;
          }

          try {
            const refreshQueries = await this.cachedRefreshQueries(
              context, compilerApi, preAggregation, { ...queryingOptions, timezone }, queriesCache
            );
            // The dependencies' partitions, then its own: chains would repeat the dependencies for each partition
            const partitions = R.uniqBy(p => p.tableName, refreshQueries.groupedPartitions.flat());
            await preAggsInstance.touchPartitions(partitions, context.requestId, preAggregationsLoadCacheByDataSource);
            touched.add(touchedKey);
          } catch (e: any) {
            logError(e);
          }
        }))
      ));
    } catch (e: any) {
      logError(e);
    }
    return complete;
  }

  /**
   * Force reconcile queue logic to be executed.
   */
  protected async forceReconcile(
    context: RequestContext,
    compilerApi: CompilerApi,
  ) {
    const orchestratorApi = await this.serverCore.getOrchestratorApi(context);
    const compilers = await compilerApi.getCompilers();

    const { cubeEvaluator } = compilers;
    const processed: string[] = [];

    await Promise.all(cubeEvaluator.cubeNames().map(async (name) => {
      const ds = cubeEvaluator.cubeDataSource(name);
      if (processed.indexOf(ds) === -1) {
        processed.push(ds);
        await orchestratorApi.forceReconcile(ds);
      }
    }));
  }

  protected async refreshCubesRefreshKey(
    context: RequestContext,
    compilerApi: CompilerApi,
    queryingOptions: ScheduledRefreshQueryingOptions
  ) {
    const { cubeEvaluator } = await compilerApi.getCompilers();

    const orchestratorApi = await this.serverCore.getOrchestratorApi(context);
    const queryCache = orchestratorApi.getQueryOrchestrator().getQueryCache();
    const uncachedLocalRefreshKey = queryCache.usesUncachedLocalRefreshKey();

    await Promise.all(cubeEvaluator.cubeNames().map(async cube => {
      const cubeFromPath = cubeEvaluator.cubeFromPath(cube);
      // A query on a view runs the refresh keys of the cubes it reads, which those cubes warm
      // here themselves; a view's own refresh_key isn't one of them.
      if (cubeFromPath.isView) {
        return;
      }

      const measuresCount = Object.keys(cubeFromPath.measures || {}).length;
      const dimensionsCount = Object.keys(cubeFromPath.dimensions || {}).length;
      if (measuresCount === 0 && dimensionsCount === 0) {
        return;
      }

      // Without a threshold, local keys have no entry to warm. With a threshold, warm the
      // shared entry as for SQL keys; its value is computed locally without the queue.
      const sqlRefreshKey = !!cubeFromPath.refreshKey && 'sql' in cubeFromPath.refreshKey;
      if (uncachedLocalRefreshKey && !sqlRefreshKey) {
        return;
      }

      await Promise.all(queryingOptions.timezones.map(async timezone => {
        const query = {
          ...queryingOptions,
          ...(
            measuresCount &&
            { measures: [`${cube}.${Object.keys(cubeFromPath.measures)[0]}`] }
          ),
          ...(
            dimensionsCount &&
            { dimensions: [`${cube}.${Object.keys(cubeFromPath.dimensions)[0]}`] }
          ),
          timezone
        };
        const sqlQuery = await compilerApi.getSql(query);
        await orchestratorApi.executeQuery({
          ...sqlQuery,
          preAggregations: [],
          cacheMode: 'must-revalidate',
          requestId: context.requestId,
          scheduledRefresh: true,
          loadRefreshKeysOnly: true,
        });
      }));
    }));
  }

  public async preAggregationPartitions(
    context: RequestContext,
    queryingOptions: PreAggregationsQueryingOptions
  ) {
    const compilerApi = await this.serverCore.getCompilerApi(context);
    const preAggregationsQueryingOptions = queryingOptions.preAggregations.reduce((obj, p) => {
      obj[p.id] = p;
      return obj;
    }, {} as Record<string, PreAggregationsQueryingOptions['preAggregations'][number]>);

    const preAggregations = await compilerApi.preAggregations({
      preAggregationIds: Object.keys(preAggregationsQueryingOptions)
    });

    const loadConcurrency = pLimit(queryingOptions.preAggregationLoadConcurrency || 1);

    return Promise.all(preAggregations.map(preAggregation => async () => {
      const { timezones } = queryingOptions;
      const { partitions: partitionsFilter, cacheOnly, metaOnly } = preAggregationsQueryingOptions[preAggregation.id] || {};

      if (metaOnly) {
        return {
          timezones,
          preAggregation,
          partitions: <PreAggregationDescription[]>[],
          errors: <string[]>[],
          partitionsWithDependencies: <PartitionsWithDependencies[]>[]
        };
      }

      const type = preAggregation?.preAggregation?.type;
      const isEphemeralPreAggregation = type === 'rollupJoin' || type === 'rollupLambda';

      const queriesForPreAggregation: RefreshQueries[] = !isEphemeralPreAggregation && (await Promise.all(
        timezones.map(async timezone => this.refreshQueriesForPreAggregation(
          context,
          compilerApi,
          preAggregation,
          // TODO: timezones, concurrency, workerIndices???
          {
            timezones: undefined,
            concurrency: undefined,
            workerIndices: undefined,
            timezone,
            cacheOnly,
            contextSymbols: {
              securityContext: context.securityContext || {},
            }
          }
        ))
      )) || [];

      const partitionsWithDependencies = queriesForPreAggregation
        .map((query): PartitionsWithDependencies => {
          let dependencies: PreAggregationDescription[] = [];

          for (let i = 0; i < query.groupedPartitions.length - 1; i++) {
            dependencies = dependencies.concat(query.groupedPartitions[i]);
          }
          return {
            dependencies,
            partitions: query.groupedPartitions.length && query.groupedPartitions[query.groupedPartitions.length - 1]
              .filter(p => !partitionsFilter?.length || partitionsFilter.includes(p?.tableName)) || []
          };
        });

      const partitions = partitionsWithDependencies.map(p => p.partitions).reduce((a, b) => a.concat(b), []);

      const firstPartition = partitionsWithDependencies[0]?.partitions[0];
      const { invalidateKeyQueries, preAggregationStartEndQueries } = firstPartition || {};

      const errors = [...new Set(queriesForPreAggregation.map(q => q?.error).filter(e => e))];

      return {
        timezones,
        invalidateKeyQueries,
        preAggregationStartEndQueries,
        preAggregation: this.withRefreshSql(preAggregation, firstPartition),
        partitions,
        errors,
        partitionsWithDependencies
      };
    }).map(loadConcurrency));
  }

  /**
   * The pre-aggregations of `preAggregationPartitions`, without their partitions. The refresh SQL is
   * read from the compiled description instead of its first partition: partitions differ only in
   * the table name and params, so the SQL is the same unless it names the pre-aggregation's own table.
   * Expanding every partition of every pre-aggregation is what made listing large data models time out.
   */
  public async preAggregationsWithRefreshSql(
    context: RequestContext,
    queryingOptions: Pick<PreAggregationsQueryingOptions, 'timezones' | 'preAggregationLoadConcurrency'> & {
      preAggregations: Omit<PreAggregationsQueryingOptions['preAggregations'][number], 'partitions'>[],
    }
  ): Promise<PreAggregationInfo[]> {
    const compilerApi = await this.serverCore.getCompilerApi(context);
    const queryingOptionsById = Object.fromEntries(queryingOptions.preAggregations.map(p => [p.id, p]));
    const preAggregations = await compilerApi.preAggregations({
      preAggregationIds: Object.keys(queryingOptionsById)
    });
    const loadConcurrency = pLimit(queryingOptions.preAggregationLoadConcurrency || 1);

    return Promise.all(preAggregations.map(preAggregation => async () => {
      const { cacheOnly, metaOnly } = queryingOptionsById[preAggregation.id] || {};
      if (metaOnly) {
        return preAggregation;
      }

      const type = preAggregation.preAggregation?.type;
      if (!REFRESH_SQL_FIELDS.some(field => preAggregation.preAggregation?.[field]?.sql) ||
        type === 'rollupJoin' || type === 'rollupLambda') {
        return this.withRefreshSql(preAggregation, undefined);
      }

      // Like `preAggregationPartitions`, which reads the SQL from the first time zone's queries
      const { queryBody } = await this.refreshQueryBodyForPreAggregation(context, compilerApi, preAggregation, {
        timezones: undefined,
        concurrency: undefined,
        workerIndices: undefined,
        timezone: queryingOptions.timezones[0],
        cacheOnly,
        contextSymbols: {
          securityContext: context.securityContext || {},
        }
      });
      if (!queryBody) {
        return this.withRefreshSql(preAggregation, undefined);
      }

      // `preAggregationPartitions` reads the partitions of the last description
      const description = queryBody.preAggregations[queryBody.preAggregations.length - 1];
      const [[refreshKeySql] = []] = description.invalidateKeyQueries || [];
      const partitioned = description.partitionGranularity && !description.expandedPartition;
      if (!partitioned || !refreshKeySql?.includes(description.tableName)) {
        return this.withRefreshSql(preAggregation, description);
      }

      // Each partition replaces the table name with its own, so the SQL comes from the first one
      const orchestratorApi = await this.serverCore.getOrchestratorApi(context);
      const { groupedPartitionPreAggregations } = await orchestratorApi.expandPartitionsInPreAggregations(queryBody);
      return this.withRefreshSql(preAggregation, groupedPartitionPreAggregations[groupedPartitionPreAggregations.length - 1]?.[0]);
    }).map(loadConcurrency));
  }

  /**
   * Replaces the refresh key and build range `sql` functions of the pre-aggregation with the SQL of
   * the description, or with `undefined` when there is none.
   */
  protected withRefreshSql(
    preAggregation: PreAggregationInfo,
    description: Pick<PreAggregationDescription, 'invalidateKeyQueries' | 'preAggregationStartEndQueries'> | undefined
  ): PreAggregationInfo {
    const { invalidateKeyQueries, preAggregationStartEndQueries } = description || {};
    const [[refreshRangeStart], [refreshRangeEnd]] = preAggregationStartEndQueries || [[], []];
    const [[refreshKey]] = invalidateKeyQueries?.length ? invalidateKeyQueries : [[]];

    const refreshesSqlMap = {
      refreshKey,
      refreshRangeStart,
      refreshRangeEnd
    };
    const preAggRefreshesWithSql: Record<string, any> = {};
    REFRESH_SQL_FIELDS.forEach((field) => {
      if (preAggregation?.preAggregation[field]?.sql) {
        preAggRefreshesWithSql[field] = {
          ...preAggregation.preAggregation[field],
          sql: refreshesSqlMap[field]
        };
      }
    });

    return {
      ...preAggregation,
      preAggregation: {
        ...preAggregation?.preAggregation,
        ...preAggRefreshesWithSql
      }
    };
  }

  protected async roundRobinRefreshPreAggregationsQueryIterator(context: RequestContext, compilerApi: CompilerApi, queryingOptions: ScheduledRefreshQueryingOptions, queriesCache: RefreshQueriesCache) {
    const { timezones, preAggregationsWarmup } = queryingOptions;
    const scheduledPreAggregations = await compilerApi.scheduledPreAggregations();

    let preAggregationCursor = 0;
    let timezoneCursor = 0;
    let partitionCursor = 0;
    let partitionCounter = 0;

    const finishedPartitions: Record<string, boolean> = {};
    scheduledPreAggregations.forEach((p, pi) => {
      timezones.forEach((t, ti) => {
        finishedPartitions[`${pi}_${ti}`] = false;
      });
    });
    const queriesForPreAggregation = async (preAggregationIndex: number, timezone: string) => RefreshScheduler.partitionChains(
      await this.cachedRefreshQueries(
        context, compilerApi, scheduledPreAggregations[preAggregationIndex], { ...queryingOptions, timezone }, queriesCache
      )
    );

    const advance = async () => {
      const initialPreAggregationCursor = preAggregationCursor;
      const initialTimezoneCursor = timezoneCursor;
      const initialPartitionCursor = partitionCursor;
      const initialPartitionCounter = partitionCounter;

      try {
        preAggregationCursor += 1;
        if (preAggregationCursor >= scheduledPreAggregations.length) {
          preAggregationCursor = 0;
          timezoneCursor += 1;
        }

        if (timezoneCursor >= timezones.length) {
          timezoneCursor = 0;
          partitionCursor += 1;
        }

        const queries = await queriesForPreAggregation(preAggregationCursor, timezones[timezoneCursor]);
        if (partitionCursor < queries.length) {
          partitionCounter += 1;
          return true;
        } else {
          finishedPartitions[`${preAggregationCursor}_${timezoneCursor}`] = true;
          return false;
        }
      } catch (e) {
        preAggregationCursor = initialPreAggregationCursor;
        timezoneCursor = initialTimezoneCursor;
        partitionCursor = initialPartitionCursor;
        partitionCounter = initialPartitionCounter;
        throw e;
      }
    };

    return {
      partitionCounter: () => partitionCounter,
      advance: async () => {
        while (Object.keys(finishedPartitions).find(k => !finishedPartitions[k])) {
          if (await advance()) {
            return true;
          }
        }
        return false;
      },
      current: async () => {
        if (!scheduledPreAggregations[preAggregationCursor]) {
          return null;
        }
        const queries = await queriesForPreAggregation(preAggregationCursor, timezones[timezoneCursor]);
        if (partitionCursor < queries.length) {
          const queryCursor = queries.length - 1 - partitionCursor;
          const partitions = queries[queryCursor];
          return {
            preAggregations: partitions.map(partition => ({
              ...partition,
              priority: preAggregationsWarmup
                ? QueuePriority.Warmup
                : QueuePriority.Scheduled - (queries.length - 1 - queryCursor)
            })),
            cacheMode: 'must-revalidate',
            requestId: context.requestId,
            timezone: timezones[timezoneCursor],
            scheduledRefresh: true,
          };
        } else {
          return null;
        }
      }
    };
  }

  // How many times a check after build jobs runs before it gives up on a group that fails
  protected refreshGroupJobAttempts = 3;

  // Pre-aggregation and time zone pairs that a touch pass still waiting for partitions already touched, by app and scope
  protected readonly pendingTouchPasses = new LRUCache<string, Set<string>>({ max: 1000 });

  // Kept with the stored iterators, so the refresh group step reuses the partitions they expanded
  protected refreshQueriesCaches = new WeakMap<object, Map<string, RefreshQueriesCache>>();

  protected refreshQueriesCacheFor(context: RequestContext, { queryIteratorState }: ScheduledRefreshQueryingOptions): RefreshQueriesCache {
    if (!queryIteratorState) {
      return {};
    }
    let caches = this.refreshQueriesCaches.get(queryIteratorState);
    if (!caches) {
      caches = new Map();
      this.refreshQueriesCaches.set(queryIteratorState, caches);
    }
    const key = JSON.stringify(context.securityContext);
    let cache = caches.get(key);
    if (!cache) {
      cache = {};
      caches.set(key, cache);
    }
    return cache;
  }

  protected async refreshPreAggregations(
    context: RequestContext,
    compilerApi: CompilerApi,
    queryingOptions: ScheduledRefreshQueryingOptions,
    { queriesCache, preAggregationsLoadCacheByDataSource }: ScheduledRefreshCaches = {
      queriesCache: this.refreshQueriesCacheFor(context, queryingOptions),
      preAggregationsLoadCacheByDataSource: {},
    }
  ) {
    const orchestratorApi = await this.serverCore.getOrchestratorApi(context);
    await orchestratorApi.markRefreshActive();

    let endReached = false;

    try {
      await this.refreshPreAggregationsWithWorkers(
        context, compilerApi, queryingOptions, queriesCache, preAggregationsLoadCacheByDataSource
      );
      endReached = true;
    } finally {
      // Workers split the partitions but each one checks every partition of a group, so one does it
      if (queryingOptions.workerIndices.includes(0)) {
        const key = JSON.stringify([
          this.instanceId(compilerApi),
          this.instanceId(orchestratorApi),
          context.securityContext,
          queryingOptions.timezones,
        ]);
        const updatedAt = this.refreshGroupSnapshotUpdatedAt.get(key);
        const now = Date.now();
        // A pass that stops to wait for a build updates at most once per interval, not to delay the build
        const snapshotDue = endReached || updatedAt === undefined || now - updatedAt >= this.refreshGroupSnapshotInterval;
        if (snapshotDue) {
          this.refreshGroupSnapshotUpdatedAt.set(key, now);
          await this.updateRefreshGroupSnapshots(context, compilerApi, queryingOptions, queriesCache);
        }
      }
    }
  }

  protected async refreshPreAggregationsWithWorkers(
    context: RequestContext,
    compilerApi: CompilerApi,
    queryingOptions: ScheduledRefreshQueryingOptions,
    queriesCache: RefreshQueriesCache,
    preAggregationsLoadCacheByDataSource: Record<string, PreAggregationLoadCache> = {},
  ) {
    const { securityContext } = context;
    const { queryIteratorState, concurrency, workerIndices } = queryingOptions;
    await Promise.all(R.range(0, concurrency)
      .filter(workerIndex => workerIndices.indexOf(workerIndex) !== -1)
      .map(async workerIndex => {
        const queryIteratorStateKey = JSON.stringify({ ...securityContext, workerIndex });
        const queryIterator = queryIteratorState?.[queryIteratorStateKey] ||
          (await this.roundRobinRefreshPreAggregationsQueryIterator(
            context, compilerApi, queryingOptions, queriesCache
          ));
        if (queryIteratorState) {
          queryIteratorState[queryIteratorStateKey] = queryIterator;
        }

        for (;;) {
          const currentQuery = await queryIterator.current();
          if (currentQuery && queryIterator.partitionCounter() % concurrency === workerIndex) {
            const orchestratorApi = await this.serverCore.getOrchestratorApi(context);
            const preAggsInstance = orchestratorApi.getQueryOrchestrator().getPreAggregations();
            const now = new Date();

            const backoffChecks = await Promise.all(
              currentQuery.preAggregations.map((p: PreAggregationDescription) => preAggsInstance.getPreAggBackoff(p.tableName))
            );

            // Skip execution if any pre-aggregation is still in backoff window
            const shouldSkip = backoffChecks.some(backoffData => backoffData && now < backoffData.nextTimestamp);

            if (!shouldSkip) {
              try {
                await orchestratorApi.executeQuery({ ...currentQuery, preAggregationsLoadCacheByDataSource });
              } catch (e: any) {
                // Check if this is a "Continue wait" error - these are normal queue signals
                // For Continue wait errors, re-throw to handle them in the normal flow
                if (e.error === 'Continue wait') {
                  throw e;
                }

                // Real datasource error - apply exponential backoff
                for (const p of currentQuery.preAggregations) {
                  let backoffData = await preAggsInstance.getPreAggBackoff(p.tableName);

                  if (backoffData && backoffData.backoffMultiplier > 0) {
                    const newMultiplier = backoffData.backoffMultiplier * 2;
                    const delaySeconds = Math.min(newMultiplier, preAggsInstance.getPreAggBackoffMaxTime());

                    backoffData = {
                      backoffMultiplier: newMultiplier,
                      nextTimestamp: new Date(now.valueOf() + delaySeconds * 1000),
                    };
                  } else {
                    backoffData = {
                      backoffMultiplier: 1,
                      nextTimestamp: new Date(now.valueOf() + 1000),
                    };
                  }

                  await preAggsInstance.updatePreAggBackoff(p.tableName, backoffData);
                }
              }
            }
          }
          const hasNext = await queryIterator.advance();
          if (!hasNext) {
            return;
          }
        }
      }));

    const orchestratorApi = await this.serverCore.getOrchestratorApi(context);
    await orchestratorApi.updateRefreshEndReached();
  }

  /**
   * Records the tables each refresh group serves. A group that fails is logged and left as it is,
   * without failing the pass.
   */
  protected async updateRefreshGroupSnapshots(
    context: RequestContext,
    compilerApi: CompilerApi,
    queryingOptions: ScheduledRefreshQueryingOptions,
    queriesCache: RefreshQueriesCache,
    // Only these groups, by path; every group when unset
    refreshGroups?: string[],
    // For a caller that won't check again: wait for a worker that holds a group's lock
    waitForLock = false,
  ): Promise<boolean> {
    let checked = true;
    const logError = (e: any, refreshGroup?: string) => {
      checked = false;
      if (e?.error !== 'Continue wait') {
        this.serverCore.logger('Refresh Group Snapshot Error', {
          refreshGroup,
          error: e?.stack || e?.error || e?.toString(),
          securityContext: context.securityContext,
          requestId: context.requestId,
        });
      }
    };

    // A pre-aggregation is in each of its groups; only the groups asked for are checked, as a
    // group is checked only with every pre-aggregation of it
    const groupsOf = (refreshGroup: string | string[] | undefined): string[] => ([] as string[])
      .concat(refreshGroup || [])
      .filter(group => !refreshGroups || refreshGroups.includes(group));

    try {
      const grouped = (await compilerApi.scheduledPreAggregations())
        .filter(p => groupsOf(p.preAggregation.refreshGroup).length);
      if (!grouped.length) {
        return true;
      }

      const orchestratorApi = await this.serverCore.getOrchestratorApi(context);
      const preAggregations = orchestratorApi.getQueryOrchestrator().getPreAggregations();
      const membersByGroup: Record<string, { group: RefreshGroupDescription, members: RefreshGroupMember[] }> = {};
      // A group with a member that can't be expanded can't be checked as a whole
      const failedGroups = new Set<string>();
      const groupKey = (refreshGroup: string, timezone: string) => JSON.stringify([refreshGroup, timezone]);

      // As many checks at once as the pass runs builds
      const limit = pLimit(queryingOptions.concurrency);

      await Promise.all(queryingOptions.timezones.map(timezone => Promise.all(grouped.map(preAggregation => limit(async () => {
        try {
          // The pass's own partitions, when it got to this pre-aggregation
          const refreshQueries = await this.cachedRefreshQueries(
            context, compilerApi, preAggregation, { ...queryingOptions, timezone }, queriesCache
          );
          // The refresh skips an unused pre-aggregation too
          if (refreshQueries.error === 'Unused pre-aggregation') {
            return;
          } else if (refreshQueries.error) {
            throw new Error(refreshQueries.error);
          }
          const description = refreshQueries.preAggregation;
          if (!description) {
            return;
          }

          const member = {
            preAggregation: description,
            partitions: refreshQueries.groupedPartitions[refreshQueries.groupedPartitions.length - 1] || [],
          };

          for (const group of PreAggregations.refreshGroupKeyDescriptions(description)) {
            if (groupsOf(group.refreshGroup.id).length) {
              const key = preAggregations.refreshGroupSnapshotKey(group, group.refreshGroup.version);
              membersByGroup[key] = {
                group: group.refreshGroup,
                members: (membersByGroup[key]?.members || []).concat([member]),
              };
            }
          }
        } catch (e) {
          for (const group of groupsOf(preAggregation.preAggregation.refreshGroup)) {
            logError(e, group);
            failedGroups.add(groupKey(group, timezone));
          }
        }
      })))));

      await Promise.all(Object.values(membersByGroup)
        .filter(({ group, members: [{ preAggregation }] }) => !failedGroups.has(groupKey(group.id, preAggregation.timezone)))
        .map(async ({ group, members }) => {
          try {
            await preAggregations.updateRefreshGroupSnapshot(group, members, context.requestId, limit, waitForLock);
          } catch (e) {
            logError(e, group.id);
          }
        }));
    } catch (e) {
      logError(e);
    }
    return checked;
  }

  /**
   * Records the tables of refresh groups once build jobs finish. A finished job asks only once, so
   * a check waits for a worker holding a group's lock and retries after an error.
   */
  public async updateRefreshGroupSnapshotsAfterJobs(
    context: RequestContext,
    timezones: string[],
    refreshGroups: string[],
  ): Promise<void> {
    const [compilerApi, orchestratorApi] = await Promise.all([
      this.serverCore.getCompilerApi(context),
      this.serverCore.getOrchestratorApi(context),
    ]);
    const key = JSON.stringify([
      this.instanceId(compilerApi),
      this.instanceId(orchestratorApi),
      context.securityContext,
      [...timezones].sort(),
      [...refreshGroups].sort(),
    ]);
    const running = this.refreshGroupJobUpdates.get(key);
    if (running) {
      running.again = true;
      return running.done;
    }

    const update = { again: false, done: Promise.resolve() };
    update.done = (async () => {
      try {
        const concurrency = (await this.getSchedulerConcurrency(this.serverCore, context)) || 1;

        const check = () => this.updateRefreshGroupSnapshots(context, compilerApi, {
          concurrency,
          workerIndices: R.range(0, concurrency),
          timezones,
          contextSymbols: { securityContext: context.securityContext },
        }, {}, refreshGroups, true);

        do {
          update.again = false;

          for (let attempt = 1; !(await check()) && attempt < this.refreshGroupJobAttempts; attempt++) {
            await pausePromise(attempt * 1000);
          }
        } while (update.again);
      } finally {
        this.refreshGroupJobUpdates.delete(key);
      }
    })();
    this.refreshGroupJobUpdates.set(key, update);
    return update.done;
  }

  public async buildPreAggregations(
    context: RequestContext,
    queryingOptions: PreAggregationsQueryingOptions
  ) {
    const orchestratorApi = await this.serverCore.getOrchestratorApi(context);
    const preAggregations = await this.preAggregationPartitions(context, queryingOptions);
    const preAggregationsLoadCacheByDataSource = {};

    const builds = preAggregations.flatMap(({ partitionsWithDependencies }) => (
      partitionsWithDependencies.flatMap(({ partitions, dependencies }) => partitions.map(partition => (
        orchestratorApi.executeQuery({
          preAggregations: dependencies.concat([partition]),
          cacheMode: 'must-revalidate',
          forceBuildPreAggregations: queryingOptions.forceBuildPreAggregations ?? true,
          orphanedTimeout: 60 * 60,
          requestId: context.requestId,
          timezone: partition.timezone,
          scheduledRefresh: false,
          preAggregationsLoadCacheByDataSource,
          metadata: queryingOptions.metadata,
        })
      )))
    ));

    // Settles every build first: a failed partition leaves the groups of the others to check
    const promise = Promise.allSettled(builds).then((results) => {
      const errors = results.flatMap(result => (result.status === 'rejected' ? [result.reason] : []));
      const continueWait = errors.find(e => e?.error === 'Continue wait');
      const error = errors.find(e => e?.error !== 'Continue wait');

      if (continueWait) {
        // The builds go on in the queue, and nobody asks again: check the groups once they end
        this.updateRefreshGroupsAfterQueue(context, orchestratorApi, queryingOptions.timezones, preAggregations);
      } else {
        // Not awaited, as after build jobs: checking a whole group takes a while. A group with a
        // failed member stays unrecorded, as a check records only complete groups
        this.updateRefreshGroupsOfBuild(context, queryingOptions.timezones, preAggregations);
      }

      if (error) {
        this.serverCore.logger('Manual Build Pre-aggregations Error', {
          error: error.error || error.stack || error.toString(),
          securityContext: context.securityContext,
          requestId: context.requestId
        });
      }

      if (queryingOptions.throwErrors && (error || continueWait)) {
        throw error || continueWait;
      }
    });

    if (queryingOptions.throwErrors) {
      return promise;
    }

    return true;
  }

  protected manualBuildQueuePollInterval = 5000;

  protected manualBuildQueueTimeout = 60 * 60 * 1000;

  protected refreshGroupsOfBuild(preAggregations: ManualBuildPreAggregation[]): string[] {
    return R.uniq(preAggregations.flatMap(
      ({ preAggregation }) => ([] as string[]).concat(preAggregation.preAggregation?.refreshGroup || [])
    ));
  }

  /**
   * Records the tables of the refresh groups of manually built pre-aggregations, as finished build
   * jobs do: a deployment without a refresh worker builds them this way alone. Logs errors.
   */
  protected async updateRefreshGroupsOfBuild(
    context: RequestContext,
    timezones: string[],
    preAggregations: ManualBuildPreAggregation[],
  ): Promise<void> {
    const refreshGroups = this.refreshGroupsOfBuild(preAggregations);
    if (!refreshGroups.length) {
      return;
    }

    try {
      await this.updateRefreshGroupSnapshotsAfterJobs(context, timezones, refreshGroups);
    } catch (e: any) {
      this.serverCore.logger('Refresh Group Snapshot Error', {
        error: e.stack || e.toString(),
        securityContext: context.securityContext,
        requestId: context.requestId,
      });
    }
  }

  protected readonly manualBuildQueueWatches = new Map<string, {
    tableNames: Set<string>,
    preAggregations: ManualBuildPreAggregation[],
    deadline: number,
  }[]>();

  /**
   * Matches tables, not the request ID: the queue keeps one item per build, with the ID of the
   * request that queued it first.
   */
  protected async updateRefreshGroupsAfterQueue(
    context: RequestContext,
    orchestratorApi: OrchestratorApi,
    timezones: string[],
    preAggregations: ManualBuildPreAggregation[],
  ): Promise<void> {
    if (!this.refreshGroupsOfBuild(preAggregations).length) {
      return;
    }

    const descriptions = preAggregations.flatMap(({ partitionsWithDependencies }) => (
      partitionsWithDependencies.flatMap(({ partitions, dependencies }) => dependencies.concat(partitions))
    ));
    const dataSources = R.uniq(descriptions.map(({ dataSource }) => dataSource || 'default')).sort();
    let compilerApi: CompilerApi;

    try {
      compilerApi = await this.serverCore.getCompilerApi(context);
    } catch (e: any) {
      // Nobody awaits the watch, so its errors end here
      this.serverCore.logger('Refresh Group Snapshot Error', {
        error: e.stack || e.toString(),
        securityContext: context.securityContext,
        requestId: context.requestId,
      });
      return;
    }
    const key = JSON.stringify([
      this.instanceId(compilerApi),
      this.instanceId(orchestratorApi),
      context.securityContext,
      [...timezones].sort(),
      dataSources,
    ]);
    const build = {
      tableNames: new Set(descriptions.map(({ tableName }) => tableName)),
      preAggregations,
      deadline: Date.now() + this.manualBuildQueueTimeout,
    };

    // Builds with the same key share the queue reads, and each is checked once its own tables leave
    const running = this.manualBuildQueueWatches.get(key);
    if (running) {
      running.push(build);
      return;
    }

    const builds = [build];
    this.manualBuildQueueWatches.set(key, builds);

    try {
      while (builds.length) {
        await pausePromise(this.manualBuildQueuePollInterval);

        let queuedTableNames: Set<string> | null = null;

        try {
          const queues = await Promise.all(dataSources.map(dataSource => orchestratorApi.getPreAggregationQueueQueryDefs(dataSource)));
          queuedTableNames = new Set(queues.flat().map(({ query }) => query?.newVersionEntry?.table_name));
        } catch (e: any) {
          // A failed read says nothing about the builds: keep waiting, as this is their only check
          this.serverCore.logger('Refresh Group Snapshot Error', {
            error: e.stack || e.toString(),
            securityContext: context.securityContext,
            requestId: context.requestId,
          });
        }

        const now = Date.now();
        const ended = builds.filter(({ tableNames, deadline }) => now >= deadline || (
          queuedTableNames && ![...tableNames].some(tableName => queuedTableNames!.has(tableName))
        ));
        ended.forEach(endedBuild => builds.splice(builds.indexOf(endedBuild), 1));

        if (ended.length) {
          // Not awaited, so a check waiting for a group's lock doesn't hold up the other builds
          this.updateRefreshGroupsOfBuild(context, timezones, ended.flatMap(endedBuild => endedBuild.preAggregations));
        }
      }
    } finally {
      this.manualBuildQueueWatches.delete(key);
    }
  }

  /**
   * Post pre-aggregations build jobs and returns jobs identifier objects.
   * `jobContext` is what each job stores and reports back.
   */
  public async postBuildJobs(
    context: RequestContext,
    queryingOptions: PreAggregationsQueryingOptions,
    jobContext: PreAggJob['context'] = { securityContext: context.securityContext },
  ): Promise<string[]> {
    const orchestratorApi = await this.serverCore.getOrchestratorApi(context);
    const jobs = await this.buildJobs(context, queryingOptions, jobContext);

    return jobs.map((job: PreAggJob) => {
      const key = getPreAggJobToken(job);
      orchestratorApi
        .getQueryOrchestrator()
        .getQueryCache()
        .getCacheDriver()
        .set(`PRE_AGG_JOB_${key}`, job, 86400);
      return key;
    });
  }

  /**
   * The jobs `postBuildJobs` would post, each with the partition's version
   * status (`done`, `outdated` or `missing_partition`) for the version its
   * current refresh keys call for. Nothing is built or queued.
   */
  public async getBuildJobsStatus(
    context: RequestContext,
    queryingOptions: PreAggregationsQueryingOptions,
    jobContext: PreAggJob['context'] = { securityContext: context.securityContext },
  ): Promise<PreAggJob[]> {
    return this.buildJobs(context, queryingOptions, jobContext, { dryRun: true });
  }

  protected async buildJobs(
    context: RequestContext,
    queryingOptions: PreAggregationsQueryingOptions,
    jobContext: PreAggJob['context'],
    { dryRun = false }: BuildJobsOptions = {},
  ): Promise<PreAggJob[]> {
    const orchestratorApi = await this.serverCore.getOrchestratorApi(context);
    const preAggregations = await this.preAggregationPartitions(context, queryingOptions);
    if (queryingOptions.dateRange) {
      preAggregations.forEach(preAggregation => {
        preAggregation.partitions = preAggregation.partitions
          .filter(p => {
            if (!p.buildRangeStart && !p.buildRangeEnd) {
              return true; // If there is no range specified - we should include it like rebuild in anyway
            }

            return PreAggregationPartitionRangeLoader.intersectDateRanges(
              [p.buildRangeStart, p.buildRangeEnd],
              queryingOptions.dateRange,
            );
          });
        preAggregation.partitionsWithDependencies.forEach(pd => {
          pd.partitions = pd.partitions.filter(p => {
            if (!p.buildRangeStart && !p.buildRangeEnd) {
              return true; // If there is no range specified - we should include it like rebuild in any way
            }

            return PreAggregationPartitionRangeLoader.intersectDateRanges(
              [p.buildRangeStart, p.buildRangeEnd],
              queryingOptions.dateRange,
            );
          });

          pd.dependencies = pd.dependencies.filter(p => {
            if (!p.buildRangeStart && !p.buildRangeEnd) {
              return true; // If there is no range specified - we should include it like rebuild in any way
            }

            return PreAggregationPartitionRangeLoader.intersectDateRanges(
              [p.buildRangeStart, p.buildRangeEnd],
              queryingOptions.dateRange,
            );
          });
        });
      });
    }

    const preAggregationsLoadCacheByDataSource = {};
    const jobsPromise = Promise.all(
      preAggregations
        // Filter out pre-aggs without partitions
        .filter(p => p.partitions.length)
        .map(async (p) => {
          const { partitionsWithDependencies } = p;
          return Promise.all(
            partitionsWithDependencies.map(({ partitions, dependencies }) => (
              Promise.all(
                partitions.map(
                  async (partition): Promise<JobedPreAggregation[]> => {
                    const job = await orchestratorApi.executeQuery({
                      preAggregations: dependencies.concat([partition]),
                      cacheMode: 'stale-if-slow',
                      // Without force, a partition that already has its target version is not rebuilt
                      forceBuildPreAggregations: !dryRun && (queryingOptions.forceBuildPreAggregations ?? true),
                      dryRun,
                      orphanedTimeout: 60 * 60,
                      requestId: context.requestId,
                      timezone: partition.timezone,
                      scheduledRefresh: false,
                      preAggregationsLoadCacheByDataSource,
                      metadata: queryingOptions.metadata,
                      isJob: true,
                    });
                    const descriptions = dependencies.concat([partition]);
                    job.forEach((j: JobedPreAggregation) => {
                      j.dataSource = j.dataSource || partition.dataSource;
                      j.timezone = j.timezone || partition.timezone;
                      const description = descriptions.find(d => d.tableName === j.tableName);
                      j.refreshGroups = description?.refreshGroups;
                      j.refreshGroupsSchema = description &&
                        (description.sourcePreAggregationsSchema || description.preAggregationsSchema);
                    });

                    return job;
                  }
                )
              )
            ))
          );
        })
    );

    const jobedPAs = await jobsPromise;

    return getPreAggsJobsList(
      context,
      jobContext,
      <JobedPreAggregation[][][][]>jobedPAs,
    );
  }

  /**
   * Returns pre-aggregations build jobs from the cache.
   */
  public async getCachedBuildJobs(
    context: RequestContext,
    tokens: string[],
  ): Promise<{ job: PreAggJob | null, token: string }[]> {
    const orchestratorApi = await this.serverCore.getOrchestratorApi(context);
    const jobsPromise = Promise.all(
      tokens.map(async (token) => {
        const job = await orchestratorApi
          .getQueryOrchestrator()
          .getQueryCache()
          .getCacheDriver()
          .get<PreAggJob>(`PRE_AGG_JOB_${token}`);

        return {
          job,
          token
        };
      })
    );

    const jobs = await jobsPromise;
    return jobs;
  }
}
