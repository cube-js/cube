import crypto from 'crypto';
import vm from 'vm';
import {
  AccessPolicyDefinition,
  BaseQuery,
  BaseQueryOptions,
  compile,
  Compilers,
  createQuery,
  CubeDefinition,
  EvaluatedCube,
  PreAggregationFilters,
  PreAggregationInfo,
  PreAggregationReferences,
  PreAggregations,
  prepareCompiler,
  queryClass,
  QueryFactory,
  QueryPlan,
  QueryPlanner,
  SubQueryMemberAccesses,
  TransformedQuery,
  UserError,
  ViewIncludedMember,
} from '@cubejs-backend/schema-compiler';
import { GraphQLSchema } from 'graphql';
import { parse as uuidParse, v4 as uuidv4 } from 'uuid';
import { LRUCache } from 'lru-cache';
import { NativeInstance } from '@cubejs-backend/native';
import { disposedProxy, getEnv, memoizeByObject } from '@cubejs-backend/shared';
import type { SchemaFileRepository, WatermarkScope } from '@cubejs-backend/shared';
import { NormalizedQuery, MemberExpression } from '@cubejs-backend/api-gateway';
import { DriverCapabilities } from '@cubejs-backend/base-driver';
import type { SourceFallbackQuery } from '@cubejs-backend/query-orchestrator';
import { DbTypeInternalFn, DialectClassFn, LoggerFn } from './types';
import { getSharedCompilerCaches, SHARED_COMPILER_CACHES_MAX } from './SharedCompilerCaches';

type Context = any;

export interface CompilerApiOptions {
  dialectClass?: DialectClassFn;
  logger?: LoggerFn;
  preAggregationsSchema?: string;
  /** Schema of the tables Cube Store holds; unset means `preAggregationsSchema` */
  cubeStorePreAggregationsSchema?: string;
  allowUngroupedWithoutPrimaryKey?: boolean;
  convertTzForRawTimeDimension?: boolean;
  localRefreshKey?: boolean;
  schemaVersion?: () => string | object | Promise<string | object>;
  contextToGroups?: (context: Context) => string[] | Promise<string[]>;
  compileContext?: any;
  allowJsDuplicatePropsInSchema?: boolean;
  sqlCache?: boolean;
  standalone?: boolean;
  compilerCacheSize?: number;
  /** Called once a compile succeeds, so the owner can re-check its member budget. */
  onCompiled?: () => void;
  maxCompilerCacheKeepAlive?: number;
  updateCompilerCacheKeepAlive?: boolean;
  /**
   * Process-wide script and YAML caches, shared VM realm and string interning, resolved once here
   * for the caches and the compiler alike. Defaults to CUBEJS_COMPILER_MULTI_TENANT_SHARING.
   */
  multiTenantSharing?: boolean;
  externalDialectClass?: typeof BaseQuery;
  externalDbType?: string;
  devServer?: boolean;
  fastReload?: boolean;
  allowNodeRequire?: boolean;
}

export interface GetSqlOptions {
  includeDebugInfo?: boolean;
  exportAnnotatedSql?: boolean;
  requestId?: string;
  // Build only the pre-aggregation descriptions, skipping the outer query SQL.
  // Used by the refresh/metadata path, which consumes `preAggregations` but not `sql`.
  // Avoids building a rolling-window time series that would require a date range the
  // refresh path doesn't provide.
  preAggregationsOnly?: boolean;
  // `canUseTransformedQuery` walks every multi-stage member, so only callers that
  // return it ask for it.
  includeTransformedQuery?: boolean;
}

export interface SqlResult {
  external: any;
  sql: any;
  lambdaQueries: any;
  sourceFallbackQuery?: SourceFallbackQuery;
  /** Why the query can't run without rollups, when a rollup it reads falls back to the data source */
  sourceFallbackError?: string;
  timeDimensionAlias?: string;
  timeDimensionField?: string;
  order?: any;
  cacheKeyQueries: any;
  watermarks?: Record<string, any>;
  watermarkScope?: WatermarkScope;
  preAggregations: any;
  dataSource: string;
  aliasNameToMember: any;
  rollupMatchResults?: any;
  canUseTransformedQuery?: TransformedQuery;
  memberNames: string[];
}

export interface DataSourceInfo {
  dataSource: string;
  dbType: string;
  driverCapabilities?: DriverCapabilities;
}

type FilterNumber = { negative: boolean, int: string, frac: string };

export class CompilerApi {
  protected readonly repository: SchemaFileRepository;

  protected readonly dbType: DbTypeInternalFn;

  protected readonly dialectClass?: DialectClassFn;

  public readonly options: CompilerApiOptions;

  protected readonly allowNodeRequire: boolean;

  protected readonly logger: (msg: string, params: any) => void;

  protected readonly preAggregationsSchema?: string;

  protected readonly cubeStorePreAggregationsSchema?: string;

  protected readonly allowUngroupedWithoutPrimaryKey?: boolean;

  protected readonly convertTzForRawTimeDimension?: boolean;

  protected readonly localRefreshKey?: boolean;

  public schemaVersion?: () => string | object | Promise<string | object>;

  protected readonly contextToGroups?: (context: Context) => string[] | Promise<string[]>;

  protected readonly compileContext?: any;

  protected readonly allowJsDuplicatePropsInSchema?: boolean;

  protected readonly sqlCache?: boolean;

  protected readonly standalone?: boolean;

  protected readonly nativeInstance: NativeInstance;

  protected readonly compiledScriptCache: LRUCache<string, vm.Script>;

  protected readonly compiledYamlCache: LRUCache<string, string>;

  protected readonly compiledJinjaCache: LRUCache<string, string>;

  protected compiledScriptCacheInterval?: NodeJS.Timeout;

  protected readonly multiTenantSharing: boolean;

  /**
   * Keyed by the compiler id `metaConfig` returns, which mixes in the caller's visibility mask:
   * one schema per model version and set of members the access policies leave visible.
   */
  protected graphqlSchemas: LRUCache<string, GraphQLSchema> = new LRUCache({
    max: 64,
    ttl: 1000 * 60 * 5,
    updateAgeOnGet: true,
  });

  protected compilers?: Promise<Compilers>;

  protected compilerVersion?: string;

  protected queryFactory?: QueryFactory;

  /**
   * Each compile's own factory. A request holds `compilers` across awaits, and
   * reading `this.queryFactory` then could pair them with a newer model's
   * factory or, after eviction, with the disposed proxy.
   */
  private readonly queryFactories = new WeakMap<Compilers, QueryFactory>();

  protected memberCount: number = 0;

  public constructor(repository: SchemaFileRepository, dbType: DbTypeInternalFn, options: CompilerApiOptions) {
    this.repository = repository;
    this.dbType = dbType;
    this.dialectClass = options.dialectClass;
    this.options = options || {};
    this.allowNodeRequire = options.allowNodeRequire == null ? true : options.allowNodeRequire;
    // eslint-disable-next-line @typescript-eslint/no-empty-function
    this.logger = this.options.logger || (() => {});
    this.preAggregationsSchema = this.options.preAggregationsSchema;
    this.cubeStorePreAggregationsSchema = this.options.cubeStorePreAggregationsSchema;
    this.allowUngroupedWithoutPrimaryKey = this.options.allowUngroupedWithoutPrimaryKey;
    this.convertTzForRawTimeDimension = this.options.convertTzForRawTimeDimension;
    this.localRefreshKey = this.options.localRefreshKey;
    this.schemaVersion = this.options.schemaVersion;
    // A request checks the access policies of every cube it touches, and `contextToGroups`
    // can be costly user code, so it runs once per request context
    this.contextToGroups = this.options.contextToGroups && memoizeByObject(this.options.contextToGroups);
    this.compileContext = options.compileContext;
    this.allowJsDuplicatePropsInSchema = options.allowJsDuplicatePropsInSchema;
    this.sqlCache = options.sqlCache;
    this.standalone = options.standalone;
    this.nativeInstance = this.createNativeInstance();

    // Caching stuff
    const cacheOptions = {
      max: options.compilerCacheSize || 250,
      ttl: options.maxCompilerCacheKeepAlive,
      updateAgeOnGet: options.updateCompilerCacheKeepAlive
    };
    this.multiTenantSharing = options.multiTenantSharing ?? getEnv('compilerMultiTenantSharing');
    if (this.multiTenantSharing) {
      // Owned by the process (and purged by it), not by this app: dispose() leaves them alone
      ({ compiledScriptCache: this.compiledScriptCache, compiledYamlCache: this.compiledYamlCache } = getSharedCompilerCaches({
        max: Math.max(options.compilerCacheSize || 0, SHARED_COMPILER_CACHES_MAX),
        ttl: options.maxCompilerCacheKeepAlive,
        updateAgeOnGet: options.updateCompilerCacheKeepAlive,
      }));
    } else {
      this.compiledScriptCache = new LRUCache(cacheOptions);
      this.compiledYamlCache = new LRUCache(cacheOptions);
    }
    // Always per app: rendered Jinja depends on this app's COMPILE_CONTEXT and Python globals
    this.compiledJinjaCache = new LRUCache(cacheOptions);

    // proactively free up old cache values occasionally
    if (this.options.maxCompilerCacheKeepAlive) {
      this.compiledScriptCacheInterval = setInterval(
        () => {
          if (!this.multiTenantSharing) {
            this.compiledScriptCache.purgeStale();
            this.compiledYamlCache.purgeStale();
          }
          this.compiledJinjaCache.purgeStale();
        },
        this.options.maxCompilerCacheKeepAlive
      );
    }
  }

  public dispose(): void {
    if (this.compiledScriptCacheInterval) {
      clearInterval(this.compiledScriptCacheInterval);
      this.compiledScriptCacheInterval = null;
    }

    // freeing memory-heavy allocated instances
    // using safeguard for potential dangling references.
    this.compilers = disposedProxy('compilers', 'disposed CompilerApi instance');
    this.queryFactory = disposedProxy('queryFactory', 'disposed CompilerApi instance');
    this.graphqlSchemas.clear();

    // A request can still hold this instance -- the gateway keeps one across
    // several awaits. Clearing the version makes its next getCompilers()
    // recompile rather than hand back the proxy, which throws on `.then`.
    this.compilerVersion = undefined;
  }

  public setGraphQLSchema(compilerId: string, schema: GraphQLSchema): void {
    this.graphqlSchemas.set(compilerId, schema);
  }

  public getGraphQLSchema(compilerId: string): GraphQLSchema | undefined {
    return this.graphqlSchemas.get(compilerId);
  }

  public createNativeInstance(): NativeInstance {
    return new NativeInstance();
  }

  /**
   * Members (measures, dimensions, segments) of the model this entry holds, across
   * every cube and view. Zero while a compile is in flight or after one failed.
   */
  public get compiledMemberCount(): number {
    return this.memberCount;
  }

  public async getCompilers(options: { requestId?: string } = {}): Promise<Compilers> {
    let compilerVersion = (
      this.schemaVersion && await this.schemaVersion() ||
      'default_schema_version'
    );

    if (typeof compilerVersion === 'object') {
      compilerVersion = JSON.stringify(compilerVersion);
    }

    if (this.options.devServer || this.options.fastReload) {
      const files = await this.repository.dataSchemaFiles();
      compilerVersion += `_${crypto.createHash('md5').update(JSON.stringify(files)).digest('hex')}`;
    }

    if (!this.compilers || this.compilerVersion !== compilerVersion) {
      this.compilers = this.compileSchema(compilerVersion, options.requestId).catch(e => {
        this.compilers = undefined;
        throw e;
      });
      this.compilerVersion = compilerVersion;
    }

    return this.compilers;
  }

  /**
   * Creates the compilers instances without model compilation,
   * because it could fail and no compilers will be returned.
   */
  public createCompilerInstances(): Compilers {
    return prepareCompiler(this.repository, {
      allowNodeRequire: this.allowNodeRequire,
      compileContext: this.compileContext,
      allowJsDuplicatePropsInSchema: this.allowJsDuplicatePropsInSchema,
      standalone: this.standalone,
      nativeInstance: this.nativeInstance,
      compiledScriptCache: this.compiledScriptCache,
      multiTenantSharing: this.multiTenantSharing,
    });
  }

  /** Members across every cube and view, views included: that is where a wide model's usually are. */
  private static countMembers(compilers: Compilers): number {
    return compilers.cubeEvaluator.cubeList.reduce((total, cube) => total
      + Object.keys(cube.measures || {}).length
      + Object.keys(cube.dimensions || {}).length
      + Object.keys(cube.segments || {}).length, 0);
  }

  public async compileSchema(compilerVersion: string, requestId?: string): Promise<Compilers> {
    const startCompilingTime = new Date().getTime();

    // A recompile replaces `compilers` with the new promise, so the previous
    // model is no longer held here -- and counting it would let the budget walk
    // evict this entry while the compile it would throw away is still running.
    this.memberCount = 0;

    try {
      this.logger(this.compilers ? 'Recompiling schema' : 'Compiling schema', {
        version: compilerVersion,
        requestId
      });

      const compilers = await compile(this.repository, {
        allowNodeRequire: this.allowNodeRequire,
        compileContext: this.compileContext,
        allowJsDuplicatePropsInSchema: this.allowJsDuplicatePropsInSchema,
        standalone: this.standalone,
        nativeInstance: this.nativeInstance,
        compiledScriptCache: this.compiledScriptCache,
        multiTenantSharing: this.multiTenantSharing,
        compiledJinjaCache: this.compiledJinjaCache,
        compiledYamlCache: this.compiledYamlCache,
      });
      this.queryFactory = await this.createQueryFactory(compilers);
      this.queryFactories.set(compilers, this.queryFactory);
      // A compile that a newer version superseded, or that finished on an
      // evicted instance, no longer describes what this entry holds.
      if (this.compilerVersion === compilerVersion) {
        this.memberCount = CompilerApi.countMembers(compilers);

        // Housekeeping for other entries: if it fails, this compile still stands.
        try {
          this.options.onCompiled?.();
        } catch (e: any) {
          this.logger('Compiler cache member budget pass failed', {
            requestId,
            error: (e.stack || e).toString(),
          });
        }
      }

      this.logger('Compiling schema completed', {
        version: compilerVersion,
        requestId,
        duration: ((new Date()).getTime() - startCompilingTime),
      });

      return compilers;
    } catch (e: any) {
      this.logger('Compiling schema error', {
        version: compilerVersion,
        requestId,
        duration: ((new Date()).getTime() - startCompilingTime),
        error: (e.stack || e).toString()
      });
      throw e;
    }
  }

  public async createQueryFactory(compilers: Compilers): Promise<QueryFactory> {
    const { cubeEvaluator } = compilers;
    const dataSources = new Set(cubeEvaluator.cubeNames().map(cube => cubeEvaluator.cubeDataSource(cube)));

    const dataSourceToQueryClass = Object.fromEntries(
      await Promise.all(
        [...dataSources].map(async (dataSource) => {
          const dbType = await this.getDbType(dataSource);
          const dialectClass = this.getDialectClass(dataSource, dbType);
          return [dataSource, queryClass(dbType, dialectClass)];
        })
      )
    );
    return new QueryFactory(dataSourceToQueryClass);
  }

  public async getDbType(dataSource: string = 'default'): Promise<string> {
    return this.dbType({ dataSource });
  }

  public getDialectClass(dataSource: string = 'default', dbType: string): typeof BaseQuery | undefined {
    return this.dialectClass?.({ dataSource, dbType });
  }

  public async getSqlGenerator(query: NormalizedQuery): Promise<{ sqlGenerator: any; compilers: Compilers }> {
    const compilers = await this.getCompilers({ requestId: query.requestId });
    const sqlGenerator = await this.createSqlGenerator(compilers, query);
    return { sqlGenerator, compilers };
  }

  protected async createSqlGenerator(compilers: Compilers, query: NormalizedQuery): Promise<any> {
    const plan = this.planQuery(compilers, query);
    const dataSource = plan.dataSource ?? 'default';
    const dbType = await this.getDbType(dataSource);
    const sqlGenerator = await this.createQueryByDataSource(compilers, { ...query, plan }, dataSource, dbType);
    if (!sqlGenerator) {
      throw new Error(`Can't find dialect for '${dataSource}' data source: ${dbType}`);
    }
    return sqlGenerator;
  }

  /**
   * Plans the query without a dialect: the plan doesn't depend on it, and only the plan tells
   * which data source, and so which dialect, renders the query.
   */
  public planQuery(compilers: Compilers, query: NormalizedQuery): QueryPlan {
    const planner = this.createQuery(compilers, undefined, QueryPlanner, query);
    return compilers.compiler.withQuery(planner, () => planner.plan());
  }

  public async getSql(query: NormalizedQuery, options: GetSqlOptions = {}): Promise<SqlResult> {
    const compilers = await this.getCompilers({ requestId: query.requestId });

    // The query is planned only on a cache miss: planning is most of the cost of a hit otherwise
    const getSqlFn = async () => {
      const sqlGenerator = await this.createSqlGenerator(compilers, query);
      const sql = this.buildSql(compilers, sqlGenerator, options);
      if (!sql.sql || !sql.preAggregations.some((p: { fallbackToSourceOutsideBuildRange?: boolean }) => p.fallbackToSourceOutsideBuildRange)) {
        return sql;
      }
      const sourceQuery: NormalizedQuery & { disableRollupPreAggregations: boolean } = {
        ...query,
        disableRollupPreAggregations: true,
      };

      // A query that fails to plan without rollups still reads them inside their build ranges:
      // it fails, with the reason, only when it would fall back
      try {
        const sourceSqlGenerator = await this.createSqlGenerator(compilers, sourceQuery);
        return { ...sql, sourceFallbackQuery: this.buildSourceFallbackQuery(compilers, sourceSqlGenerator, options) };
      } catch (e) {
        return { ...sql, sourceFallbackError: (e as Error).message };
      }
    };

    if (this.sqlCache) {
      // The request id differs per request, so neither the query's nor the options' is part of the key
      // eslint-disable-next-line @typescript-eslint/no-unused-vars
      const { requestId, ...keyOptions } = query;
      // eslint-disable-next-line @typescript-eslint/no-unused-vars
      const { requestId: optionsRequestId, ...keyGetSqlOptions } = options;
      const key = { query: keyOptions, options: keyGetSqlOptions };
      const sql = await compilers.compilerCache.getQueryCache(key).cache(['sql'], getSqlFn);
      // Relative date ranges in the data model resolve to the current time, so
      // SQL reaching a cube with one is reused within the minute only.
      const { cubeEvaluator } = compilers;
      const { relativeDateFilterCubes } = cubeEvaluator;
      const isRelative = relativeDateFilterCubes.size > 0 &&
        sql.memberNames?.some((member: string) => relativeDateFilterCubes.has(
          cubeEvaluator.resolveMemberPath(member)?.targetCube ?? member.split('.')[0]
        ));
      if (!isRelative) {
        return sql;
      }
      return compilers.compilerCache
        .getQueryCache({ ...key, minute: Math.floor(Date.now() / 60000) })
        .cache(['sql'], getSqlFn);
    } else {
      return getSqlFn();
    }
  }

  protected buildSql(compilers: Compilers, sqlGenerator: any, options: GetSqlOptions): SqlResult {
    const { includeDebugInfo, exportAnnotatedSql, preAggregationsOnly, includeTransformedQuery = false } = options;
    return compilers.compiler.withQuery(sqlGenerator, () => {
      // Build first: Tesseract matches pre-aggregations during the build, so `external` and
      // the descriptions below reuse that match instead of running the planner again
      const sql = preAggregationsOnly ? null : sqlGenerator.buildSqlAndParams(exportAnnotatedSql);
      // The refresh groups whose WATERMARKS the query reads, by `cube.group`
      const watermarks = sql ? sqlGenerator.watermarkQueries(sql[1]) : undefined;
      return {
        external: sqlGenerator.externalPreAggregationQuery(),
        sql,
        lambdaQueries: preAggregationsOnly ? [] : sqlGenerator.buildLambdaQuery(),
        timeDimensionAlias: sqlGenerator.timeDimensions[0]?.unescapedAliasName(),
        timeDimensionField: sqlGenerator.timeDimensions[0]?.dimension,
        order: sqlGenerator.order,
        cacheKeyQueries: sqlGenerator.cacheKeyQueries(),
        preAggregations: sqlGenerator.preAggregations.preAggregationsDescription(),
        watermarks,
        watermarkScope: watermarks && sqlGenerator.watermarkScope(),
        dataSource: sqlGenerator.dataSource,
        aliasNameToMember: sqlGenerator.aliasNameToMember,
        rollupMatchResults: includeDebugInfo ?
          sqlGenerator.preAggregations.rollupMatchResultDescriptions() : undefined,
        canUseTransformedQuery: includeTransformedQuery ?
          sqlGenerator.preAggregations.canUseTransformedQuery() : undefined,
        memberNames: sqlGenerator.collectAllMemberNames(),
      };
    });
  }

  protected buildSourceFallbackQuery(compilers: Compilers, sqlGenerator: any, options: GetSqlOptions): SourceFallbackQuery {
    // The fields the orchestrator swaps in for the rollup query's, built the same way.
    // `preAggregations` holds the cubes' `original_sql` pre-aggregations, read as by any query without a rollup
    const { sql, external, preAggregations, cacheKeyQueries, watermarks, watermarkScope } = this.buildSql(
      compilers,
      sqlGenerator,
      { exportAnnotatedSql: options.exportAnnotatedSql }
    );
    return { sql, external, preAggregations, cacheKeyQueries, watermarks, watermarkScope };
  }

  /**
   * The members the query reads, for matching access policies: collected from the planned
   * query without rendering its SQL, and kept across requests.
   */
  public async getQueryMemberNames(query: NormalizedQuery, requestId?: string): Promise<string[]> {
    return this.getQueryMembers(query, requestId, 'memberNames', sqlGenerator => sqlGenerator.collectAllMemberNames());
  }

  protected async getQueryMembers<T>(
    query: NormalizedQuery,
    requestId: string | undefined,
    cacheKey: string,
    collect: (sqlGenerator: BaseQuery) => T
  ): Promise<T> {
    const compilers = await this.getCompilers({ requestId: requestId ?? query.requestId });
    const collectMembers = async () => {
      const sqlGenerator = await this.createSqlGenerator(compilers, query);
      return compilers.compiler.withQuery(sqlGenerator, () => collect(sqlGenerator));
    };

    if (!this.sqlCache) {
      return collectMembers();
    }
    // eslint-disable-next-line @typescript-eslint/no-unused-vars
    const { requestId: queryRequestId, ...keyQuery } = query;
    return compilers.compilerCache.getQueryCache({ query: keyQuery }).cache([cacheKey], collectMembers);
  }

  protected async getGroupsFromContext(context: Context): Promise<Set<string>> {
    if (!this.contextToGroups) {
      return new Set();
    }
    return new Set(await this.contextToGroups(context));
  }

  protected userHasGroup(userGroups: Set<string>, group: string | string[]): boolean {
    if (Array.isArray(group)) {
      return group.some(g => userGroups.has(g) || g === '*');
    }
    return userGroups.has(group) || group === '*';
  }

  protected policyMeetsConditions(evaluatedConditions?: any[]): boolean {
    if (evaluatedConditions?.length) {
      return evaluatedConditions.reduce((a, b) => {
        if (typeof b !== 'boolean') {
          throw new Error(`Access policy condition must return boolean, got ${JSON.stringify(b)}`);
        }
        return a && b;
      });
    }
    return true;
  }

  protected async getCubesFromQuery(query: NormalizedQuery, context?: Context): Promise<Set<string>> {
    const memberNames = await this.getQueryMemberNames(query, context?.requestId);
    return new Set(memberNames.map(memberName => memberName.split('.')[0]));
  }

  protected hashRequestContext(context: Context): string {
    if (!context.__hash) {
      context.__hash = crypto.createHash('md5').update(JSON.stringify(context)).digest('hex');
    }
    return context.__hash;
  }

  protected async getApplicablePolicies(cube: EvaluatedCube, context: Context, compilers: Compilers): Promise<any[]> {
    const cache = compilers.compilerCache.getRbacCacheInstance();
    const cacheKey = `${cube.name}_${this.hashRequestContext(context)}`;
    if (!cache.has(cacheKey)) {
      const userGroups = await this.getGroupsFromContext(context);
      const policies = cube.accessPolicy.filter((policy: AccessPolicyDefinition) => {
        // Validate that policy doesn't have both group and groups
        if (policy.group && policy.groups) {
          const groupDisplay = Array.isArray(policy.group) ? policy.group.join(', ') : policy.group;
          const groupsDisplay = Array.isArray(policy.groups) ? policy.groups.join(', ') : policy.groups;
          throw new Error(
            `Access policy cannot have both 'group' and 'groups' properties.\nPolicy in cube '${cube.name}' has group '${groupDisplay}' and groups '${groupsDisplay}'.\nUse either 'group' or 'groups', not both.`
          );
        }

        const evaluatedConditions = (policy.conditions || []).map(
          (condition: any) => compilers.cubeEvaluator.evaluateContextFunction(cube, condition.if, context)
        );

        // Check if policy matches by group or groups
        let hasAccess = false;

        if (policy.group) {
          hasAccess = this.userHasGroup(userGroups, policy.group);
        } else if (policy.groups) {
          hasAccess = this.userHasGroup(userGroups, policy.groups);
        } else {
          // A policy without group/groups applies to everyone
          hasAccess = this.userHasGroup(userGroups, '*');
        }

        return hasAccess && this.policyMeetsConditions(evaluatedConditions);
      });
      cache.set(cacheKey, policies);
    }
    return cache.get(cacheKey);
  }

  protected evaluateNestedFilter(filter: any, cube: any, context: Context, cubeEvaluator: any): any {
    const result: any = {};
    if (filter.memberReference) {
      const evaluatedValues = cubeEvaluator.evaluateContextFunction(
        cube,
        filter.values || ((): undefined => undefined),
        context
      );
      result.member = filter.memberReference;
      result.operator = filter.operator;
      result.values = evaluatedValues;
    }
    if (filter.or) {
      result.or = filter.or.map((f: any) => this.evaluateNestedFilter(f, cube, context, cubeEvaluator));
    }
    if (filter.and) {
      result.and = filter.and.map((f: any) => this.evaluateNestedFilter(f, cube, context, cubeEvaluator));
    }
    return result;
  }

  // Masks and row filters of another cube instance aren't enforced per leg, so such remaps are rejected.
  protected async rejectSharedDimensionsUnderPolicies(
    queryMemberNames: Set<string>,
    cubeEvaluator: any,
    context: Context,
    compilers: Compilers,
  ) {
    const members = [...queryMemberNames].map(memberName => {
      const [viewName, name, ...rest] = memberName.split('.');
      const view = rest.length ? undefined : cubeEvaluator.cubeFromPath(viewName);
      return { memberName, viewName, name, view: view?.isView ? view : undefined };
    });
    const hasMeasures = members.some(({ view, name }) => view?.measures?.[name]);

    const remapping = members.filter(({ view, name }) => view && (view.measures?.[name] || !hasMeasures));
    for (const { memberName, viewName, name, view } of remapping) {
      const type = view.measures?.[name] ? 'measures' : 'dimensions';
      const remap: Record<string, string> = view[type]?.[name]?.dimensionRemap || {};
      const used = Object.entries(remap)
        .filter(([dimension]) => queryMemberNames.has(`${viewName}.${dimension}`));

      for (const [dimension, target] of used) {
        const ownCube = (view.includedMembers || [])
          .find((m: ViewIncludedMember) => m.type === type && m.name === name)?.memberPath.split('.')[0];
        const resolvedTarget = cubeEvaluator.resolveMemberPath(target);
        const cubeName = resolvedTarget?.targetCube;
        // A cube instance reached through an alias is other rows than the
        // member's own, even when it is the same cube
        if (cubeName && await this.policiesConflictWithRemap(
          cubeEvaluator.cubeFromPath(cubeName),
          !resolvedTarget.aliased && cubeName === ownCube,
          context,
          compilers,
        )) {
          throw new UserError(
            `'${memberName}' remaps '${viewName}.${dimension}' to a cube that restricts rows or masks members by access policies, which shared dimensions don't support yet`
          );
        }
      }
    }
  }

  // No policy applying to the user leaves the cube unreadable, which the
  // remapped legs would not enforce either.
  protected async policiesConflictWithRemap(
    cube: any,
    ownRows: boolean,
    context: Context,
    compilers: Compilers,
  ): Promise<boolean> {
    if (!compilers.cubeEvaluator.isRbacEnabledForCube(cube)) {
      return false;
    }
    const policies = await this.getApplicablePolicies(cube, context, compilers);
    const filtersRows = (policy: any) => !!(
      policy.rowLevel && !policy.rowLevel.allowAll && policy.rowLevel.filters?.length > 0
    );
    return policies.length === 0 ||
      policies.some((policy: any) => !!policy.memberMasking || (!ownRows && filtersRows(policy)));
  }

  /**
   * This method rewrites the query according to RBAC row level security policies.
   *
   * If RBAC is enabled, it looks at all the Cubes from the query with accessPolicy defined.
   * It extracts all policies applicable to for the current user context (contextToGroups() + conditions).
   * It then generates a rls filter by
   * - combining each granting policy's filters with AND
   * - combining granting policies for each member and access path with OR
   * - combining constraints across members, access paths, cubes and views with AND
  */
  public async applyRowLevelSecurity(
    query: NormalizedQuery,
    evaluatedQuery: NormalizedQuery,
    context: Context
  ): Promise<{ query: NormalizedQuery; denied: boolean }> {
    const compilers = await this.getCompilers({ requestId: context.requestId });
    const { cubeEvaluator } = compilers;

    if (!cubeEvaluator.isRbacEnabled()) {
      return { query, denied: false };
    }

    // One generator serves both lists: building a second one would plan the query again
    const { memberAccesses, subQueryAccesses, cubeNames } = await this.getQueryMembers(
      evaluatedQuery,
      context?.requestId,
      'memberAccesses',
      sqlGenerator => {
        const accesses = sqlGenerator.collectAllMemberAccesses();
        return {
          memberAccesses: accesses,
          subQueryAccesses: sqlGenerator.collectSubQueryMemberAccesses(accesses),
          cubeNames: sqlGenerator.collectReadCubeNames(),
        };
      }
    );
    const queryMemberNames = cubeEvaluator.hasSharedDimensions() ?
      new Set(await this.getQueryMemberNames(evaluatedQuery, context?.requestId)) :
      null;
    if (queryMemberNames) {
      await this.rejectSharedDimensionsUnderPolicies(queryMemberNames, cubeEvaluator, context, compilers);
    }

    const denyAccess = (cubeName: string) => {
      query.segments = query.segments || [];
      query.segments.push({
        expression: () => '1 = 0',
        cubeName,
        name: 'rlsAccessDenied',
      } as unknown as MemberExpression);
      return { query, denied: true };
    };

    const evaluated = await this.evaluateMemberAccesses(memberAccesses, context, compilers, cubeNames);
    if ('deniedCube' in evaluated) {
      return denyAccess(evaluated.deniedCube);
    }
    const { rlsConstraints, maskedMembersSet, memberMaskFiltersMap } = evaluated;

    let subQueryFilters: { dimension: string; filter: any }[] = [];
    // Without `sub_query` dimensions in the model, neither the query nor a policy filter reaches one
    if (cubeEvaluator.hasSubQueryDimensions()) {
      const subQueries = await this.applySubQueryPolicies(memberAccesses, subQueryAccesses, evaluated, context, compilers);
      if ('deniedCube' in subQueries) {
        return denyAccess(subQueries.deniedCube);
      }
      subQueryFilters = subQueries.subQueryFilters;
    }

    // If the query already constrains rows to a subset of a conditionally-masked
    // member's row filter, every returned row would satisfy that filter anyway —
    // so the conditional `CASE WHEN {rowFilter} THEN value ELSE mask END` is
    // redundant and the member can be unmasked. This is evaluated against the
    // user-supplied query filters (before the RLS filter is appended below). It
    // also lets a conditionally-masked aggregate measure render its real value
    // (instead of being fully masked) when the query is already scoped to the
    // filter's rows.
    const targetPath = (member: string) => cubeEvaluator.resolveMemberPath(member)?.targetPath || member;
    const isNumberDimension = (member: string) => {
      const path = targetPath(member);
      return cubeEvaluator.isDimension(path) && cubeEvaluator.dimensionByPath(path).type === 'number';
    };
    // Query filters prove nothing about rows read outside them: time shifts move them,
    // and any exclude / keepOnly directive drops them — whatever it lists, since filters
    // on members that only reference a listed member are dropped too.
    const memberNames = Array.from(new Set(memberAccesses.map(({ name }) => name)));
    const readsRowsOutsideFilters = memberNames.some((member) => {
      const path = targetPath(member);
      if (cubeEvaluator.isMeasure(path)) {
        const measure = cubeEvaluator.measureByPath(path);
        return !!measure.timeShift?.length || !!measure.filter?.exclude || !!measure.filter?.keepOnly;
      }
      if (cubeEvaluator.isDimension(path)) {
        const dimension = cubeEvaluator.dimensionByPath(path);
        return !!dimension.filter?.exclude || !!dimension.filter?.keepOnly;
      }
      return false;
    });

    if (!readsRowsOutsideFilters) {
      for (const member of Array.from(maskedMembersSet)) {
        const maskFilter = memberMaskFiltersMap[member];
        if (maskFilter && this.queryFiltersImplyFilter(query.filters || [], maskFilter, isNumberDimension)) {
          maskedMembersSet.delete(member);
          delete memberMaskFiltersMap[member];
        }
      }
    }

    const rlsFilter = rlsConstraints.length > 0
      ? this.removeEmptyFilters({ and: rlsConstraints })
      : null;

    if (queryMemberNames) {
      const plannedMembers = this.withPlannerAddedFilterMembers(queryMemberNames, query, rlsFilter, cubeEvaluator);
      if (plannedMembers.size > queryMemberNames.size) {
        await this.rejectSharedDimensionsUnderPolicies(plannedMembers, cubeEvaluator, context, compilers);
      }
    }

    if (rlsFilter) {
      query.filters = query.filters || [];
      query.filters.push(rlsFilter);
    }
    if (maskedMembersSet.size > 0) {
      query.maskedMembers = Array.from(maskedMembersSet).map(member => ({
        member,
        filter: memberMaskFiltersMap[member],
      }));
    }
    if (subQueryFilters.length > 0) {
      query.subQueryFilters = subQueryFilters;
    }
    return { query, denied: false };
  }

  /**
   * The sub-query of a `sub_query` dimension reads its members apart from the
   * query: the policies of the cubes it reads apply inside it. Returns the row
   * filters each sub-query has to apply, and adds the dimensions whose sub-query
   * reads a masked member to the masks of `evaluated`.
   */
  protected async applySubQueryPolicies(
    memberAccesses: { name: string; viaView: boolean }[],
    subQueryAccesses: SubQueryMemberAccesses[],
    evaluated: { rlsConstraints: any[]; maskedMembersSet: Set<string>; memberMaskFiltersMap: Record<string, any> },
    context: Context,
    compilers: Compilers,
  ): Promise<{ subQueryFilters: { dimension: string; filter: any }[] } | { deniedCube: string }> {
    const { cubeEvaluator } = compilers;
    const { rlsConstraints, maskedMembersSet, memberMaskFiltersMap } = evaluated;

    const subQueryFilters: { dimension: string; filter: any }[] = [];
    const seenFilters = new Set<string>();
    // Filters of the policies read sub-query dimensions too, which the query may not
    const policySubQueryAccesses = [...subQueryAccesses];
    const knownDimensions = new Set(subQueryAccesses.map(({ dimension }) => dimension));
    const policyFilterMembers = new Set<string>();
    const addSubQueryAccessesOfFilters = async (filters: any[]) => {
      for (const member of this.filterMemberNames(filters)) {
        if (!policyFilterMembers.has(member)) {
          policyFilterMembers.add(member);

          for (const entry of await this.subQueryAccessesOfMember(member, context?.requestId, cubeEvaluator)) {
            if (!knownDimensions.has(entry.dimension)) {
              knownDimensions.add(entry.dimension);
              policySubQueryAccesses.push(entry);
            }
          }
        }
      }
    };
    await addSubQueryAccessesOfFilters(rlsConstraints.concat(Object.values(memberMaskFiltersMap)));

    // The list grows while a filter of a sub-query reads further sub-query dimensions
    for (let i = 0; i < policySubQueryAccesses.length; i++) {
      const { dimension, accesses, cubeNames } = policySubQueryAccesses[i];
      const subQuery = await this.evaluateMemberAccesses(accesses, context, compilers, cubeNames);
      if ('deniedCube' in subQuery) {
        return { deniedCube: dimension.split('.')[0] };
      }
      if (subQuery.rlsConstraints.length > 0) {
        const filter = this.removeEmptyFilters({ and: subQuery.rlsConstraints });
        // The same dimension is listed once per place it is read from
        const filterKey = JSON.stringify([dimension, filter]);
        if (filter && !seenFilters.has(filterKey)) {
          seenFilters.add(filterKey);
          subQueryFilters.push({ dimension, filter });
          await addSubQueryAccessesOfFilters([filter]);
        }
      }
      // The sub-query aggregates the masked member, so the mask can't be
      // rendered per row: the dimension is masked as a whole
      if (subQuery.maskedMembersSet.size > 0) {
        maskedMembersSet.add(dimension);
        delete memberMaskFiltersMap[dimension];
      }
    }

    // A sub-query computed inside another one isn't masked there, so the mask
    // is carried up to every dimension whose sub-query contains it
    for (const { dimension, nested } of policySubQueryAccesses) {
      if (nested.some(d => maskedMembersSet.has(d))) {
        maskedMembersSet.add(dimension);
        delete memberMaskFiltersMap[dimension];
      }
    }

    // The planners key these filters and masks by the dimension's own path, so
    // they can't tell apart the cube instances a join alias reaches
    const restrictedSubQueryDimensions = new Set(
      subQueryFilters.map(({ dimension }) => dimension)
        .concat([...knownDimensions].filter(d => maskedMembersSet.has(d)))
    );
    if (restrictedSubQueryDimensions.size > 0) {
      const readMembers = memberAccesses.concat(...policySubQueryAccesses.map(({ accesses }) => accesses))
        .map(({ name }) => name)
        // A policy filter moved onto a cube instance reads the dimension through the alias too
        .concat([...policyFilterMembers]);

      for (const name of readMembers) {
        const resolved = cubeEvaluator.resolveMemberPath(name);
        if (resolved?.aliased && restrictedSubQueryDimensions.has(resolved.targetPath)) {
          throw new UserError(
            `'${name}' reads a sub-query dimension through a join alias, which access policies of the cubes it reads don't support yet`
          );
        }
      }
    }

    return { subQueryFilters };
  }

  /**
   * Resolves the access policies for the members a query, or the sub-query of a
   * `sub_query` dimension, reads: `deniedCube` when some member is not granted,
   * otherwise the row constraints and the masked members.
   */
  protected async evaluateMemberAccesses(
    memberAccesses: { name: string; viaView: boolean }[],
    context: Context,
    compilers: Compilers,
    cubeNames: string[] = [],
  ): Promise<{
    rlsConstraints: any[];
    maskedMembersSet: Set<string>;
    memberMaskFiltersMap: Record<string, any>;
  } | { deniedCube: string }> {
    const { cubeEvaluator } = compilers;

    // A member reached through a join alias belongs to a cube instance: the
    // policies of the cube it instantiates apply to it, and they constrain that
    // instance alone. Every other member belongs to the cube it names.
    const instances = new Map<string, { cubeName: string, members: { name: string, policyName: string, viaView: boolean }[] }>();

    for (const { name: memberName, viaView } of memberAccesses) {
      const resolved = cubeEvaluator.resolveMemberPath(memberName);
      // A path through joins that resolves to no cube instance can't be held
      // to the policies of the cube it reads, so it is denied
      if (!resolved?.aliased && memberName.split('.').length > 2) {
        return { deniedCube: memberName.split('.')[0] };
      }
      const [instancePath, cubeName, policyName] = resolved?.aliased ?
        [resolved.instancePath, resolved.targetCube, resolved.targetPath] :
        [memberName.split('.')[0], memberName.split('.')[0], memberName];
      if (!instances.has(instancePath)) {
        instances.set(instancePath, { cubeName, members: [] });
      }
      instances.get(instancePath)!.members.push({ name: memberName, policyName, viaView });
    }

    // A cube read without naming any of its members still has its rows read.
    // An instance of the cube stands apart from it: the join of a query holds
    // no join alias, so a cube named here is read on its own.
    for (const cubeName of cubeNames) {
      if (!instances.has(cubeName)) {
        instances.set(cubeName, { cubeName, members: [] });
      }
    }

    // Per-cube row-level constraints, AND-ed together to form the final RLS
    // filter. Each cube/view contributes a single expression (see below).
    const rlsConstraints: any[] = [];
    const maskedMembersSet = new Set<string>();
    const memberMaskFiltersMap: Record<string, any> = {};

    for (const [instancePath, { cubeName, members: instanceMembers }] of instances) {
      const cube = cubeEvaluator.cubeFromPath(cubeName);
      // The policies name the cube's own members, which the query reads
      // through the instance
      const onInstance = (filter: any) => (instancePath === cubeName ?
        filter : this.rebaseFilterMembers(filter, cubeName, instancePath));

      if (cubeEvaluator.isRbacEnabledForCube(cube)) {
        const userPolicies = await this.getApplicablePolicies(cube, context, compilers);

        // Filter out policies that don't grant member-level access to query members
        //
        // Policies define access in two dimensions: Members (columns) and Rows.
        // We first filter by member access, then apply row-level filters.
        //
        // Example setup:
        //   - Policy 1 covers members: a, b (with row filter R1)
        //   - Policy 2 covers members: b, c (with row filter R2)
        //
        //   Members
        //     ^
        //     |       ┌─────────────────────────────┐
        //   c |       │          Policy 2           │
        //     |   ┌───┼─────────────┐               │
        //   b |   │   │  (overlap)  │               │
        //     |   │   └─────────────┼───────────────┘
        //   a |   │    Policy 1     │
        //     |   └─────────────────┘
        //     └──────────────────────────────────────────> Rows
        //              R1 rows        R2 rows
        //
        // Access is resolved PER MEMBER: a member is accessible if any policy
        // grants it (union), and visible rows are the intersection over queried
        // members of the union of each member's granting-policy row filters. An
        // allow-all (filter-less) policy imposes no row restriction.
        //
        // ═══════════════════════════════════════════════════════════════════
        // Case 1: Query members (a, b)
        //         a → R1, b → R1∪R2  ⇒  R1 ∩ (R1∪R2) = R1 rows visible
        //
        //   Members
        //     ^
        //     |       ┌─────────────────────────────┐
        //   c |       │          Policy 2           │
        //     |   ┌───┼─────────────┐               │
        //   b |   │░░░│░░(query)░░░░│               │
        //     |   │░░░└─────────────┼───────────────┘
        //   a |   │░░░░Policy 1░░░░░│
        //     |   └─────────────────┘
        //     └──────────────────────────────────────────> Rows
        //         ↑↑↑↑↑↑↑↑↑↑↑↑↑↑↑↑↑↑
        //         R1 rows visible
        //
        // ═══════════════════════════════════════════════════════════════════
        // Case 2: Query members (b, c)
        //         b → R1∪R2, c → R2  ⇒  (R1∪R2) ∩ R2 = R2 rows visible
        //
        //   Members
        //     ^
        //     |       ┌─────────────────────────────┐
        //   c |       │░░░░░░░░░░Policy 2░░░░░░░░░░░│
        //     |   ┌───┼─────────────┐░░░░░░░░░░░░░░░│
        //   b |   │   │░░(query)░░░░│░░░░░░░░░░░░░░░│
        //     |   │   └─────────────┼───────────────┘
        //   a |   │    Policy 1     │
        //     |   └─────────────────┘
        //     └──────────────────────────────────────────> Rows
        //             ↑↑↑↑↑↑↑↑↑↑↑↑↑↑↑↑↑↑↑↑↑↑↑↑↑↑↑↑↑↑
        //             R2 rows visible
        //
        // ═══════════════════════════════════════════════════════════════════
        // Case 3: Query member (b) only
        //         b → R1∪R2  ⇒  R1 ∪ R2 rows visible (union)
        //
        //   Members
        //     ^
        //     |       ┌─────────────────────────────┐
        //   c |       │          Policy 2           │
        //     |   ┌───┼─────────────┐               │
        //   b |   │░░░│░░(query)░░░░│░░░░░░░░░░░░░░░│
        //     |   │   └─────────────┼───────────────┘
        //   a |   │    Policy 1     │
        //     |   └─────────────────┘
        //     └──────────────────────────────────────────> Rows
        //         ↑↑↑↑↑↑↑↑↑↑↑↑↑↑↑↑↑↑↑↑↑↑↑↑↑↑↑↑↑↑↑↑↑↑
        //         R1 ∪ R2 rows visible (union)
        //
        // ═══════════════════════════════════════════════════════════════════
        // Case 4: Query members (a, b, c)
        //         a → R1, b → R1∪R2, c → R2  ⇒  R1 ∩ R2 = ∅ → no rows visible
        //
        //   Members
        //     ^
        //     |       ┌─────────────────────────────┐
        //   c |       │          Policy 2           │
        //     |   ┌───┼─────────────┐               │
        //   b |   │   │  (query)    │               │
        //     |   │   └─────────────┼───────────────┘
        //   a |   │    Policy 1     │
        //     |   └─────────────────┘
        //     └──────────────────────────────────────────> Rows
        //
        //         Disjoint row ranges (R1 ∩ R2 = ∅) → empty result
        //

        // A view controls member access only for reads through that view;
        // direct reads of the same member still need their own grant.
        const policyGrantsMember = (policy: any, memberName: string, viaView: boolean): boolean => {
          if (!policy.memberLevel && !policy.memberMasking) {
            return true;
          }
          if (viaView) {
            return true;
          }
          const hasFullAccess = !policy.memberLevel ||
            (policy.memberLevel.includesMembers.includes(memberName) &&
             !policy.memberLevel.excludesMembers.includes(memberName));
          if (hasFullAccess) {
            return true;
          }

          if (policy.memberMasking) {
            return policy.memberMasking.includesMembers.includes(memberName) &&
                   !policy.memberMasking.excludesMembers.includes(memberName);
          }
          return false;
        };

        const policyRowFilter = (policy: any) => {
          const filters = (policy.rowLevel?.filters || []).map(
            (filter: any) => onInstance(this.evaluateNestedFilter(filter, cube, context, cubeEvaluator))
          );
          return filters.length === 1 ? filters[0] : { and: filters };
        };

        const policyHasRowFilter = (policy: any): boolean => !!(
          policy.rowLevel && !policy.rowLevel.allowAll && policy.rowLevel.filters?.length > 0
        );

        // Access is resolved per member as the UNION across all matching policies:
        // a member is accessible if ANY applicable policy grants it (full or
        // masked). This is what makes multi-group access work — a user matching
        // several policies (e.g. via multiple groups) sees every member any of
        // those policies grants, even when no single policy covers all of them.
        //
        // Row-level access is resolved per member and then intersected: for each
        // queried member we take the OR of the row filters of the policies that
        // grant it (a policy without a row filter — allow-all — imposes no
        // restriction), and the cube's row constraint is the AND of those
        // per-member expressions. This keeps differently-filtered policies safe:
        //   - members covered by an allow-all policy impose no restriction;
        //   - querying members that live in disjoint row ranges intersects to no
        //     rows instead of leaking (the two-dimensional overlap case).
        //
        // Masking: a member is masked unless some granting policy provides
        // unconditional full access (memberLevel + allow-all). When the full
        // access is conditional on a row filter, that filter is recorded so the
        // SQL renders CASE WHEN {rowFilter} THEN {value} ELSE {mask} END.
        const memberRowConstraints: any[] = [];
        const seenRowConstraints = new Set<string>();
        let cubeAccessDenied = false;

        for (const { name: queryMemberName, policyName: memberName, viaView } of instanceMembers) {
          const grantingPolicies = userPolicies.filter(
            (policy: any) => policyGrantsMember(policy, memberName, viaView)
          );

          if (grantingPolicies.length === 0) {
            cubeAccessDenied = true;
            break;
          }

          const hasUnconditionalFullAccess = grantingPolicies.some((policy: any) => {
            const inFullAccess = !policy.memberLevel ||
              (policy.memberLevel.includesMembers.includes(memberName) &&
               !policy.memberLevel.excludesMembers.includes(memberName));
            return inFullAccess && (!policy.rowLevel || policy.rowLevel.allowAll);
          });

          if (!hasUnconditionalFullAccess) {
            const hasMaskingPolicy = grantingPolicies.some(
              (policy: any) => policy.memberMasking &&
                policy.memberMasking.includesMembers.includes(memberName) &&
                !policy.memberMasking.excludesMembers.includes(memberName)
            );

            if (hasMaskingPolicy) {
              maskedMembersSet.add(queryMemberName);

              const conditionalFullAccessPolicies = grantingPolicies.filter((policy: any) => {
                const hasFullMemberAccess = !policy.memberLevel ||
                  (policy.memberLevel.includesMembers.includes(memberName) &&
                   !policy.memberLevel.excludesMembers.includes(memberName));
                return hasFullMemberAccess && policyHasRowFilter(policy);
              });

              if (conditionalFullAccessPolicies.length > 0) {
                const policyFilters = conditionalFullAccessPolicies.map(policyRowFilter);
                memberMaskFiltersMap[queryMemberName] = policyFilters.length === 1
                  ? policyFilters[0]
                  : { or: policyFilters };
              }
            }
          }

          // Row-level constraint for this member: OR of the row filters of every
          // granting policy. If any granting policy is allow-all the member is
          // visible on all rows, so it adds no restriction to the intersection.
          const memberHasUnrestrictedRow = grantingPolicies.some(
            (policy: any) => !policyHasRowFilter(policy)
          );
          if (!memberHasUnrestrictedRow) {
            const orClauses = grantingPolicies.map(policyRowFilter);
            const constraint = orClauses.length === 1 ? orClauses[0] : { or: orClauses };
            // Members granted by the same set of policies produce identical row
            // constraints; dedupe so the WHERE clause isn't repeated per member.
            const constraintKey = JSON.stringify(constraint);
            if (!seenRowConstraints.has(constraintKey)) {
              seenRowConstraints.add(constraintKey);
              memberRowConstraints.push(constraint);
            }
          }
        }

        // No member to resolve the policies by: every matching policy that
        // grants some member grants the rows it allows, and without one there are none
        if (instanceMembers.length === 0) {
          const grantsSomeMember = (policy: any): boolean => !policy.memberLevel ||
            [policy.memberLevel, policy.memberMasking].some(level => level?.includesMembers.some(
              (member: string) => !level.excludesMembers.includes(member)
            ));
          const rowPolicies = userPolicies.filter(grantsSomeMember);

          if (rowPolicies.length === 0) {
            cubeAccessDenied = true;
          } else if (rowPolicies.every(policyHasRowFilter)) {
            const orClauses = rowPolicies.map(policyRowFilter);
            memberRowConstraints.push(orClauses.length === 1 ? orClauses[0] : { or: orClauses });
          }
        }

        if (cubeAccessDenied) {
          // A cube reached only through an alias isn't in the join graph
          // itself; the cube the alias is declared on is
          return { deniedCube: instancePath === cubeName ? cube.name : instancePath.split('.')[0] };
        }

        if (memberRowConstraints.length > 0) {
          rlsConstraints.push(
            memberRowConstraints.length === 1
              ? memberRowConstraints[0]
              : { and: memberRowConstraints }
          );
        }
      }
    }

    return { rlsConstraints, maskedMembersSet, memberMaskFiltersMap };
  }

  // The planner filters by members the query doesn't name: the row filters of policies,
  // and the default filters of its views that no filter of the query releases with `unless`.
  // Each counts with the shared dimensions it is built on.
  protected withPlannerAddedFilterMembers(
    queryMemberNames: Set<string>,
    query: NormalizedQuery,
    rlsFilter: any,
    cubeEvaluator: any,
  ): Set<string> {
    const filterMembers = new Set(this.filterMemberNames([...(query.filters || []), rlsFilter].filter(Boolean)));

    for (const timeDimension of query.timeDimensions || []) {
      if (timeDimension.dateRange) {
        filterMembers.add(timeDimension.dimension);
      }
    }

    const added = new Set(filterMembers);
    const cubeNames = new Set([...queryMemberNames].map(memberName => memberName.split('.')[0]));

    for (const cubeName of cubeNames) {
      const view = cubeEvaluator.cubeFromPath(cubeName);

      for (const filter of (view?.isView && view.defaultFilters) || []) {
        const released = (filter.unlessReferences || []).some((member: string) => filterMembers.has(member));
        if (filter.memberReference && !released) {
          added.add(filter.memberReference);
        }
      }
    }

    return new Set([
      ...queryMemberNames,
      ...added,
      ...[...added].flatMap(member => cubeEvaluator.sharedDimensionsReadBy(member)),
    ]);
  }

  /**
   * Moves a filter on members of `cubeName` onto the cube instance at
   * `instancePath`. Policy filters only name members of their own cube.
   */
  protected rebaseFilterMembers(filter: any, cubeName: string, instancePath: string): any {
    if (!filter || typeof filter !== 'object') {
      return filter;
    }
    const rebase = (member: any) => (typeof member === 'string' && member.startsWith(`${cubeName}.`) ?
      `${instancePath}${member.slice(cubeName.length)}` : member);
    const rebaseAll = (filters: any[]) => filters.map((f: any) => this.rebaseFilterMembers(f, cubeName, instancePath));
    return {
      ...filter,
      ...(filter.member ? { member: rebase(filter.member) } : {}),
      ...(filter.dimension ? { dimension: rebase(filter.dimension) } : {}),
      ...(filter.and ? { and: rebaseAll(filter.and) } : {}),
      ...(filter.or ? { or: rebaseAll(filter.or) } : {}),
    };
  }

  protected filterMemberNames(filters: any[], acc: string[] = []): string[] {
    for (const filter of filters) {
      const group = filter?.and || filter?.or;
      const member = this.filterMemberName(filter);
      if (group) {
        this.filterMemberNames(group, acc);
      } else if (member && !acc.includes(member)) {
        acc.push(member);
      }
    }
    return acc;
  }

  /**
   * The sub-query dimensions a single member reaches. Depends on the model only,
   * so it is kept across requests whatever the filter values are.
   */
  protected async subQueryAccessesOfMember(member: string, requestId: string | undefined, cubeEvaluator: any) {
    const path = cubeEvaluator.resolveMemberPath(member)?.targetPath || member;
    const query = {
      timezone: 'UTC',
      measures: cubeEvaluator.isMeasure(path) ? [member] : [],
      dimensions: cubeEvaluator.isDimension(path) ? [member] : [],
      segments: cubeEvaluator.isSegment(path) ? [member] : [],
      filters: [],
    } as unknown as NormalizedQuery;

    return this.getQueryMembers(
      query, requestId, 'subQueryMemberAccesses', sqlGenerator => sqlGenerator.collectSubQueryMemberAccesses()
    );
  }

  protected filterMemberName(filter: any): string | undefined {
    return filter?.member || filter?.dimension;
  }

  /**
   * Collects the leaf conditions that are guaranteed to hold for every row a
   * query returns — i.e. conditions that are AND-ed together at the top level.
   * OR groups weaken the guarantee, so their members are not collected.
   */
  protected collectGuaranteedFilterLeaves(filters: any[], acc: any[] = []): any[] {
    for (const filter of filters || []) {
      if (filter?.and) {
        this.collectGuaranteedFilterLeaves(filter.and, acc);
      } else if (filter && !filter.or && this.filterMemberName(filter) && filter.operator) {
        // OR groups (and falsy entries) don't guarantee a single branch, so skip them.
        acc.push(filter);
      }
    }
    return acc;
  }

  /**
   * Filter values as strings, or null when they can't be compared by their text:
   * `null` renders as IS NULL while the string 'null' is an ordinary value, so
   * stringifying both would make two different conditions look identical.
   */
  protected comparableFilterValues(leaf: any): string[] | null {
    const values = leaf.values ?? [];
    const isScalar = (value: unknown) => typeof value === 'string' || typeof value === 'number' || typeof value === 'boolean';

    return Array.isArray(values) && values.every(isScalar) ? values.map(String) : null;
  }

  /**
   * Splits a numeric bound into its digits, or null for hex, exponents and blanks, which
   * the database reads differently. The digits stay text: a number can be any length.
   */
  protected parseFilterNumber(value: string): FilterNumber | null {
    const match = /^(-?)(\d+)(?:\.(\d+))?$/.exec(value);
    if (!match) {
      return null;
    }
    const int = match[2].replace(/^0+/, '');
    const frac = (match[3] || '').replace(/0+$/, '');

    return { negative: match[1] === '-' && int + frac !== '', int, frac };
  }

  protected compareFilterNumbers(a: FilterNumber, b: FilterNumber): number {
    if (a.negative !== b.negative) {
      return a.negative ? -1 : 1;
    }
    const sign = a.negative ? -1 : 1;
    if (a.int.length !== b.int.length) {
      return a.int.length < b.int.length ? -sign : sign;
    }
    const width = Math.max(a.frac.length, b.frac.length);
    const left = a.int + a.frac.padEnd(width, '0');
    const right = b.int + b.frac.padEnd(width, '0');
    if (left === right) {
      return 0;
    }
    return left < right ? -sign : sign;
  }

  /**
   * Returns true when a query leaf condition is at least as restrictive as a
   * target leaf condition on the same member (i.e. the rows allowed by the query
   * condition are guaranteed to be a subset of the rows allowed by the target).
   * Intentionally conservative: when implication can't be proven soundly, returns
   * false so masking is preserved.
   */
  protected leafFilterImplies(
    queryLeaf: any,
    targetLeaf: any,
    isNumberDimension: (member: string) => boolean,
  ): boolean {
    const member = this.filterMemberName(queryLeaf);
    if (!member || member !== this.filterMemberName(targetLeaf)) {
      return false;
    }
    const qOp = queryLeaf.operator;
    const tOp = targetLeaf.operator;
    const qVals = this.comparableFilterValues(queryLeaf);
    const tVals = this.comparableFilterValues(targetLeaf);
    if (!qVals || !tVals) {
      return false;
    }

    // Identical condition. Only equals/notEquals treat values as a set; for range
    // operators such as inDateRange/notInDateRange each position is a distinct
    // bound, so reversed endpoints describe different rows.
    const sameValues = qOp === 'equals' || qOp === 'notEquals'
      ? qVals.every(v => tVals.includes(v)) && tVals.every(v => qVals.includes(v))
      : qVals.every((v, i) => v === tVals[i]);
    if (qOp === tOp && qVals.length === tVals.length && sameValues) {
      return true;
    }

    // equals/in: the query value set must be a subset of the target value set
    // (querying fewer values is more restrictive).
    if (qOp === 'equals' && tOp === 'equals') {
      return qVals.length > 0 && qVals.every(v => tVals.includes(v));
    }

    // Numeric range bounds in the same direction. The database orders the bounds of
    // any other member type as text, where '1000' sorts below '20'.
    const lowerBounds = (qOp === 'gt' || qOp === 'gte') && (tOp === 'gt' || tOp === 'gte');
    const upperBounds = (qOp === 'lt' || qOp === 'lte') && (tOp === 'lt' || tOp === 'lte');
    const sameDirection = lowerBounds || upperBounds;
    const singleValues = qVals.length === 1 && tVals.length === 1;
    if (!sameDirection || !singleValues || !isNumberDimension(member)) {
      return false;
    }
    const q = this.parseFilterNumber(qVals[0]);
    const t = this.parseFilterNumber(tVals[0]);
    if (q === null || t === null) {
      return false;
    }
    // `x >= q` implies `x > t` only for q > t, and the column type (`real`, fixed-scale
    // decimal) can round two distinct bounds to one value, so such a pair is never proven.
    const needsStrictlyTighter = (qOp === 'gte' && tOp === 'gt') || (qOp === 'lte' && tOp === 'lt');
    if (needsStrictlyTighter) {
      return false;
    }
    // Rounding keeps the order of the bounds, so every other pair holds, equal
    // bounds included.
    const order = this.compareFilterNumbers(q, t);
    return lowerBounds ? order >= 0 : order <= 0;
  }

  protected filterConditionImplied(
    guaranteedLeaves: any[],
    condition: any,
    isNumberDimension: (member: string) => boolean,
  ): boolean {
    if (!condition) {
      return false;
    }
    if (condition.and) {
      // An empty group proves nothing; `every` on it would unmask unconditionally.
      return condition.and.length > 0 &&
        condition.and.every((c: any) => this.filterConditionImplied(guaranteedLeaves, c, isNumberDimension));
    }
    if (condition.or) {
      return condition.or.some((c: any) => this.filterConditionImplied(guaranteedLeaves, c, isNumberDimension));
    }
    if (this.filterMemberName(condition) && condition.operator) {
      return guaranteedLeaves.some(leaf => this.leafFilterImplies(leaf, condition, isNumberDimension));
    }
    return false;
  }

  /**
   * Returns true when the rows allowed by `queryFilters` are guaranteed to be a
   * subset of the rows allowed by `maskFilter` — i.e. the query is already at
   * least as restrictive as the (row-security) mask filter.
   */
  protected queryFiltersImplyFilter(
    queryFilters: any[],
    maskFilter: any,
    isNumberDimension: (member: string) => boolean,
  ): boolean {
    const guaranteedLeaves = this.collectGuaranteedFilterLeaves(queryFilters);
    if (guaranteedLeaves.length === 0) {
      return false;
    }
    return this.filterConditionImplied(guaranteedLeaves, maskFilter, isNumberDimension);
  }

  protected removeEmptyFilters(filter: any): any {
    if (filter?.and) {
      const and = filter.and.map((f: any) => this.removeEmptyFilters(f)).filter((f: any) => f);
      return and.length > 1 ? { and } : and.at(0) || null;
    }
    if (filter?.or) {
      const or = filter.or.map((f: any) => this.removeEmptyFilters(f)).filter((f: any) => f);
      return or.length > 1 ? { or } : or.at(0) || null;
    }
    return filter;
  }

  public async compilerCacheFn(
    requestId: string,
    key: any,
    path: string[]
  ): Promise<(subKey: string[], cacheFn: () => any) => any> {
    const compilers = await this.getCompilers({ requestId });
    if (this.sqlCache) {
      return (subKey, cacheFn) => compilers.compilerCache.getQueryCache(key).cache(path.concat(subKey), cacheFn);
    } else {
      return (subKey, cacheFn) => cacheFn();
    }
  }

  public async preAggregations(filter?: PreAggregationFilters): Promise<PreAggregationInfo[]> {
    const { cubeEvaluator } = await this.getCompilers();
    return cubeEvaluator.preAggregations(filter);
  }

  /**
   * The members each external rollup may serve, one array per rollup (views in their own
   * names): cubesql plans a scan over a pre-aggregation only when its members fit one.
   */
  public async externalPreAggregationMembers(): Promise<string[][]> {
    const compilers = await this.getCompilers();
    // A failure only leaves the rollups unread by pushed down SQL, not the SQL API down
    return compilers.compilerCache.cache(
      ['externalPreAggregationMembers'],
      () => this.createQueryByDataSource(compilers, {})
        .then((query) => this.collectExternalPreAggregationMembers(compilers.cubeEvaluator, query))
        .catch((e: any): string[][] => {
          this.logger('Pre-aggregation Members Error', { error: e.stack || e.message || e.toString() });
          return [];
        }),
    );
  }

  protected collectExternalPreAggregationMembers(cubeEvaluator: any, query: any): string[][] {
    const infos: PreAggregationInfo[] = cubeEvaluator.preAggregations({});
    const byId = new Map(infos.map((info) => [info.id, info]));
    const memberPath = (reference: string) => reference.split('.').slice(-2).join('.');

    const membersOf = (info: PreAggregationInfo, seen: Set<string>): Set<string> => {
      const members = new Set<string>();
      if (seen.has(info.id)) {
        return members;
      }
      seen.add(info.id);
      const { references } = info;
      [...references.dimensions, ...references.measures]
        .forEach((reference) => members.add(memberPath(reference)));
      references.timeDimensions.forEach(({ dimension }) => members.add(memberPath(dimension)));
      references.rollups.forEach((rollup) => {
        const referenced = byId.get(rollup);
        if (referenced) {
          membersOf(referenced, seen).forEach((member) => members.add(member));
        }
      });
      return members;
    };

    const views = Object.entries(cubeEvaluator.evaluatedCubes)
      .filter(([, cube]: [string, any]) => cube.isView && cube.includedMembers);

    // Which cube members reference each member, directly or through other members:
    // a calculated or multi-stage member can be served by a rollup holding what it reads
    const referencedBy = new Map<string, Set<string>>();
    const cubes = Object.entries<any>(cubeEvaluator.evaluatedCubes).filter(([, cube]) => !cube.isView);

    for (const [cubeName, cube] of cubes) {
      const members: [string, any][] = [
        ...Object.keys(cube.measures || {}).map((name): [string, any] => [`${cubeName}.${name}`, query.newMeasure(`${cubeName}.${name}`)]),
        ...Object.keys(cube.dimensions || {}).map((name): [string, any] => [`${cubeName}.${name}`, query.newDimension(`${cubeName}.${name}`)]),
        ...Object.keys(cube.segments || {}).map((name): [string, any] => [`${cubeName}.${name}`, query.newSegment(`${cubeName}.${name}`)]),
      ];

      for (const [name, member] of members) {
        let references: string[] = [];

        try {
          references = query.collectFrom([member], query.collectMemberNamesFor.bind(query), 'collectMemberNamesFor');
        } catch (e: any) {
          this.logger('Pre-aggregation Member References Error', { member: name, error: e.message || e.toString() });
        }

        for (const reference of references.map(memberPath)) {
          if (reference !== name) {
            referencedBy.set(reference, (referencedBy.get(reference) || new Set()).add(name));
          }
        }
      }
    }
    const addReferencingMembers = (members: Set<string>) => {
      for (const member of members) {
        (referencedBy.get(member) || []).forEach((referencing) => members.add(referencing));
      }
    };

    const rollups: string[][] = [];
    const externalInfos = infos.filter((info) => info.preAggregation?.external);

    for (const info of externalInfos) {
      const members = membersOf(info, new Set());
      if (members.size > 0) {
        addReferencingMembers(members);
        rollups.push([...members]);

        for (const [viewName, view] of views) {
          const viewMembers = (view as any).includedMembers
            .filter((member: { memberPath: string }) => members.has(memberPath(member.memberPath)))
            .map((member: { name: string }) => `${viewName}.${member.name}`);
          if (viewMembers.length > 0) {
            rollups.push(viewMembers);
          }
        }
      }
    }

    return rollups;
  }

  public async scheduledPreAggregations(): Promise<PreAggregationInfo[]> {
    const { cubeEvaluator } = await this.getCompilers();
    return cubeEvaluator.scheduledPreAggregations();
  }

  public async createQueryByDataSource(
    compilers: Compilers,
    query: NormalizedQuery | {},
    dataSource?: string,
    dbType?: string
  ): Promise<BaseQuery> {
    if (!dbType) {
      dbType = await this.getDbType(dataSource);
    }

    return this.createQuery(compilers, dbType, this.getDialectClass(dataSource, dbType), query, dataSource ?? 'default');
  }

  /**
   * @param dataSource the data source `dialectClass` was picked for
   */
  public createQuery(
    compilers: Compilers,
    dbType: string | undefined,
    dialectClass: typeof BaseQuery | undefined,
    query: NormalizedQuery | {},
    dataSource?: string,
  ): BaseQuery {
    return createQuery(
      compilers,
      dbType,
      {
        // The gateway evaluates `subqueryJoins[].on` into member expressions before the query
        // reaches this point, but NormalizedQuery still types it as the raw input union.
        ...(query as BaseQueryOptions),
        dialectClass,
        externalDialectClass: this.options.externalDialectClass,
        externalDbType: this.options.externalDbType,
        preAggregationsSchema: this.preAggregationsSchema,
        cubeStorePreAggregationsSchema: this.cubeStorePreAggregationsSchema,
        allowUngroupedWithoutPrimaryKey: this.allowUngroupedWithoutPrimaryKey,
        convertTzForRawTimeDimension: this.convertTzForRawTimeDimension,
        localRefreshKey: this.localRefreshKey,
        queryFactory: this.queryFactories.get(compilers) ?? this.queryFactory,
        dataSource,
      }
    );
  }

  /**
   * if RBAC is enabled, this method is used to patch isVisible property of cube members
   * based on access policies.
  */
  protected async patchVisibilityByAccessPolicy(
    compilers: Compilers,
    context: Context,
    cubes: any[]
  ): Promise<{ cubes: any[]; visibilityMaskHash: string | null }> {
    const { cubeEvaluator } = compilers;

    if (!cubeEvaluator.isRbacEnabled()) {
      return { cubes, visibilityMaskHash: null };
    }

    // Visibility depends only on which policies apply to the user, so the patch is kept per
    // set of applicable policies, whatever else the context holds
    const applicablePolicies = new Map<string, any[]>();
    const signature: string[] = [];

    for (const cube of cubes) {
      const evaluatedCube = cubeEvaluator.cubeFromPath(cube.config.name);
      if (cubeEvaluator.isRbacEnabledForCube(evaluatedCube)) {
        const policies = await this.getApplicablePolicies(evaluatedCube, context, compilers);
        applicablePolicies.set(cube.config.name, policies);
        signature.push(`${cube.config.name}:${policies.map((p: any) => evaluatedCube.accessPolicy.indexOf(p)).join(',')}`);
      }
    }

    // Only the compiled model's own cubes are patched the same way for every caller
    if (cubes !== compilers.metaTransformer?.cubes) {
      return this.computeVisibilityPatch(compilers, cubes, applicablePolicies);
    }
    const cache = compilers.compilerCache.getVisibilityCacheInstance();
    const key = signature.join(';');
    let patch = cache.get(key);
    if (!patch) {
      patch = this.computeVisibilityPatch(compilers, cubes, applicablePolicies);
      cache.set(key, patch);
    }
    return patch;
  }

  protected computeVisibilityPatch(
    compilers: Compilers,
    cubes: any[],
    applicablePoliciesByCube: Map<string, any[]>
  ): { cubes: any[]; visibilityMaskHash: string | null } {
    const isMemberVisibleInContext: Record<string, boolean> = {};
    const { cubeEvaluator } = compilers;

    for (const cube of cubes) {
      const applicablePolicies = applicablePoliciesByCube.get(cube.config.name);
      if (applicablePolicies) {
        const computeMemberVisibility = (item: any): boolean => {
          for (const policy of applicablePolicies) {
            if (policy.memberLevel) {
              if (policy.memberLevel.includesMembers.includes(item.name) &&
               !policy.memberLevel.excludesMembers.includes(item.name)) {
                return true;
              }
            } else if (!policy.memberMasking) {
              // If there's no memberLevel and no memberMasking policy, all members are visible
              return true;
            }
            if (policy.memberMasking) {
              if (policy.memberMasking.includesMembers.includes(item.name) &&
               !policy.memberMasking.excludesMembers.includes(item.name)) {
                return true;
              }
            }
          }
          return false;
        };

        for (const dimension of cube.config.dimensions) {
          isMemberVisibleInContext[dimension.name] = computeMemberVisibility(dimension);
        }

        for (const measure of cube.config.measures) {
          isMemberVisibleInContext[measure.name] = computeMemberVisibility(measure);
        }

        for (const segment of cube.config.segments) {
          isMemberVisibleInContext[segment.name] = computeMemberVisibility(segment);
        }

        for (const hierarchy of cube.config.hierarchies) {
          isMemberVisibleInContext[hierarchy.name] = computeMemberVisibility(hierarchy);
        }
      }
    }

    const visibilityPatcherForCube = (cube: any) => {
      const evaluatedCube = cubeEvaluator.cubeFromPath(cube.config.name);
      if (!cubeEvaluator.isRbacEnabledForCube(evaluatedCube)) {
        return (item: any) => item;
      }
      return (item: any) => {
        const isVisible = item.isVisible && isMemberVisibleInContext[item.name];
        const isPublic = item.public && isMemberVisibleInContext[item.name];
        // A member the policies leave as it is stays the compiled object, so a cached patch
        // copies only the members it hides
        if (isVisible === item.isVisible && isPublic === item.public) {
          return item;
        }
        return { ...item, isVisible, public: isPublic };
      };
    };

    // A drill query is offered only when the user can see every member it names
    const drillQueryNames = (query: any): string[] => {
      const fromFilters = (filters: any[]): string[] => filters.flatMap((f: any) => {
        if (f.and || f.or) {
          return fromFilters(f.and || f.or);
        }
        return [f.member];
      });
      return [...query.members, ...Object.keys(query.order || {}), ...fromFilters(query.filters || [])];
    };
    const drillQueriesPatcher = (item: any) => {
      if (!item.drillQueries) {
        return item;
      }
      // A member reached through a join alias (`orders.customer.city`) is checked as the
      // joined cube's member (`users.city`)
      const isVisible = (name: string) => isMemberVisibleInContext[
        name.split('.').length > 2 ? (cubeEvaluator.resolveMemberPath(name)?.targetPath ?? name) : name
      ] !== false;
      const drillQueries = item.drillQueries.filter(
        (query: any) => drillQueryNames(query).every(isVisible)
      );
      if (drillQueries.length === item.drillQueries.length) {
        return item;
      }
      const { drillQueries: _omitted, ...rest } = item;
      return drillQueries.length ? { ...rest, drillQueries } : rest;
    };

    const visibilityMask = JSON.stringify(isMemberVisibleInContext, Object.keys(isMemberVisibleInContext).sort());
    // This hash will be returned along the modified meta config and can be used
    // to distinguish between different "schema versions" after DAP visibility is applied
    const visibilityMaskHash = crypto.createHash('sha256').update(visibilityMask).digest('hex');

    return {
      cubes: cubes
        .map((cube) => ({
          config: {
            ...cube.config,
            measures: cube.config.measures?.map(visibilityPatcherForCube(cube)).map(drillQueriesPatcher),
            dimensions: cube.config.dimensions?.map(visibilityPatcherForCube(cube)),
            segments: cube.config.segments?.map(visibilityPatcherForCube(cube)),
            hierarchies: cube.config.hierarchies?.map(visibilityPatcherForCube(cube)),
          },
        })),
      visibilityMaskHash
    };
  }

  protected mixInVisibilityMaskHash(compilerId: string, visibilityMaskHash: string): string {
    const uuidBytes = Buffer.from(uuidParse(compilerId));
    const hashBytes = Buffer.from(visibilityMaskHash, 'hex');
    return uuidv4({ random: crypto.createHash('sha256').update(uuidBytes).update(hashBytes).digest()
      .subarray(0, 16) as any });
  }

  public async metaConfig(
    requestContext: Context,
    options: { includeCompilerId?: boolean; includeViewGroups?: boolean; skipVisibilityPatch?: boolean; requestId?: string } = {}
  ): Promise<any> {
    const { includeCompilerId, includeViewGroups, skipVisibilityPatch, ...restOptions } = options;
    const compilers = await this.getCompilers(restOptions);
    const { cubes } = compilers.metaTransformer;

    if (skipVisibilityPatch) {
      if (includeCompilerId || includeViewGroups) {
        const result: any = { cubes, compilerId: compilers.compilerId };
        if (includeViewGroups) {
          result.viewGroups = compilers.metaTransformer.viewGroups;
        }
        return result;
      }
      return cubes;
    }

    const { visibilityMaskHash, cubes: patchedCubes } = await this.patchVisibilityByAccessPolicy(
      compilers,
      requestContext,
      cubes
    );
    if (includeCompilerId || includeViewGroups) {
      const result: any = {
        cubes: patchedCubes,
        compilerId: visibilityMaskHash ? this.mixInVisibilityMaskHash(compilers.compilerId, visibilityMaskHash) : compilers.compilerId,
      };
      if (includeViewGroups) {
        result.viewGroups = compilers.metaTransformer.viewGroups;
      }
      return result;
    }
    return patchedCubes;
  }

  public async metaConfigExtended(
    requestContext: Context,
    options?: { requestId?: string }
  ): Promise<{ metaConfig: any; cubeDefinitions: Record<string, CubeDefinition> }> {
    const compilers = await this.getCompilers(options);
    const { cubes: patchedCubes } = await this.patchVisibilityByAccessPolicy(
      compilers,
      requestContext,
      compilers.metaTransformer?.cubes
    );
    return {
      metaConfig: patchedCubes,
      cubeDefinitions: compilers.metaTransformer?.cubeEvaluator?.cubeDefinitions,
    };
  }

  public async compilerId(options: { requestId?: string } = {}): Promise<string> {
    return (await this.getCompilers(options)).compilerId;
  }

  public async cubeNameToDataSource(query: { requestId?: string }): Promise<Record<string, string>> {
    const { cubeEvaluator } = await this.getCompilers({ requestId: query.requestId });
    return cubeEvaluator
      .cubeNames()
      .map(
        (cube) => ({ [cube]: cubeEvaluator.cubeDataSource(cube) })
      ).reduce((a, b) => ({ ...a, ...b }), {});
  }

  public async memberToDataSource(query: NormalizedQuery): Promise<Record<string, string>> {
    const { cubeEvaluator } = await this.getCompilers({ requestId: query.requestId });

    const entries = cubeEvaluator
      .cubeNames()
      .flatMap(cube => {
        const cubeDef = cubeEvaluator.cubeFromPath(cube);
        if (cubeDef.isView) {
          const viewName = cubeDef.name;
          return cubeDef.includedMembers?.map((included: ViewIncludedMember) => {
            const memberName = `${viewName}.${included.name}`;
            return [memberName, cubeEvaluator.cubeDataSource(included.memberPath)];
          }) || [];
        } else {
          const cubeName = cubeDef.name;
          const dataSource = cubeEvaluator.cubeDataSource(cubeName);
          return [
            ...Object.keys(cubeDef.dimensions),
            ...Object.keys(cubeDef.measures),
            ...Object.keys(cubeDef.segments),
          ].map(mem => [`${cubeName}.${mem}`, dataSource]);
        }
      });
    return Object.fromEntries(entries);
  }

  public async dataSources(
    orchestratorApi: any,
    query?: NormalizedQuery,
    _dataSourceFromEnvs?: string[]
  ): Promise<{ dataSources: DataSourceInfo[] }> {
    const cubeNameToDataSource = await this.cubeNameToDataSource(query || { requestId: `datasources-${uuidv4()}` });

    let dataSources = Object.keys(cubeNameToDataSource).map(c => cubeNameToDataSource[c]);

    dataSources = [...new Set(dataSources)];

    const dataSourcesInfo = await Promise.all(
      dataSources.map(async (dataSource) => {
        try {
          await orchestratorApi.driverFactory(dataSource);
          const dbType = await this.getDbType(dataSource);
          return { dataSource, dbType };
        } catch (err) {
          return null;
        }
      })
    );

    return {
      dataSources: dataSourcesInfo.filter((source): source is DataSourceInfo => !!source),
    };
  }

  /**
   * Whether a rollup with `references` can serve `transformedQuery`. The Rollup Designer
   * sends both as JSON and leaves out the references only `rollupJoin` and `rollupLambda` have.
   */
  public canUsePreAggregationForTransformedQuery(
    transformedQuery: TransformedQuery,
    references: Omit<PreAggregationReferences, 'rollups' | 'rollupsReferences'> & Partial<PreAggregationReferences>,
  ): boolean {
    const canUse = PreAggregations.canUsePreAggregationForTransformedQueryFn(transformedQuery);
    return canUse({ rollups: [], rollupsReferences: [], ...references }).canUse;
  }
}
