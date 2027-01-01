/* eslint-disable no-unused-vars,prefer-template */

/**
 * @fileoverview BaseQuery class definition.
 * @copyright Cube Dev, Inc.
 * @license Apache-2.0
 */

import crypto from 'crypto';
import cronParser from 'cron-parser';
import inflection from 'inflection';
import moment from 'moment-timezone';
import R from 'ramda';

import {
  buildSqlAndParams as nativeBuildSqlAndParams,
} from '@cubejs-backend/native';
import {
  FROM_PARTITION_RANGE,
  MAX_SOURCE_ROW_LIMIT,
  QueryAlias,
  canonicalTimezone,
  escapeIdentifierAnsi,
  getEnv,
  localTimestampToUtc,
  timeSeries as timeSeriesBase,
  timeSeriesFromCustomInterval,
  findMinGranularityDimension,
  watermarkParam,
  watermarkParamGroup,
  WatermarkScope,
  WATERMARK_PARAM_PREFIX,
} from '@cubejs-backend/shared';

import type { LRUCache } from 'lru-cache';
import { ContextReads, ContextRead } from './ContextReads';
import type { CompilerCache } from '../compiler/CompilerCache';
import type {
  CaseLabel,
  CubeEvaluator,
  MemberCaseDefinition,
  MemberOrderBy,
  MemberSymbolDefinition,
} from '../compiler/CubeEvaluator';
import { QueryContextConditionFn, QueryContextData } from '../compiler/QueryContext';
import {
  CubeSymbols,
  type PreAggregationIndexDefinition,
  type PreAggregationOutputColumnType,
  type RefreshKeyDefinition,
  type SqlDefinition,
  type SqlFn,
} from '../compiler/CubeSymbols';
import type { Compilers } from '../compiler/PrepareCompiler';
import type { FinishedJoinTree, JoinEdge, JoinGraph, JoinHint } from '../compiler/JoinGraph';
import { JoinPathNotFoundError, UserError } from '../compiler/UserError';
import { SqlParser } from '../parser/SqlParser';
import { BaseDimension } from './BaseDimension';
import { BaseFilter } from './BaseFilter';
import { BaseGroupFilter } from './BaseGroupFilter';
import { BaseMeasure } from './BaseMeasure';
import { BaseSegment } from './BaseSegment';
import { BaseTimeDimension } from './BaseTimeDimension';
import { Granularity } from './Granularity';
import { ParamAllocator } from './ParamAllocator';
import {
  type EvaluatedPreAggregationDefinition,
  type EvaluateReferencesContext,
  type PreAggregationDefinitionExtended,
  PreAggregationForQuery,
  PreAggregations,
  type PreAggregationUsageInfo,
} from './PreAggregations';
import type { QueryCache } from './QueryCache';
import type { QueryFactory } from './QueryFactory';
import { compileMemberSql } from './MemberSqlTemplateCompiler';
import { isFilterParamsPathStep } from '../compiler/utils';
import type {
  FilterToWhere,
  GroupFilterInput,
  MeasureCollectionContext,
  MeasureHierarchyItem,
  MultiStageQueryContext,
  MultiStageWithQuery,
  FilterParamBinding,
  QueryFilterInput,
  QueryFilterTreeItem,
  QueryMember,
  QueryTimeDimension,
  RefreshKeyQueryOptions,
  RefreshKeyTuple,
  RenderedOrderBy,
} from './QueryTypes';

const DEFAULT_PREAGGREGATIONS_SCHEMA = 'stb_pre_aggregations';

const standardGranularitiesParents: Record<string, string[]> = {
  year: ['year', 'quarter', 'month', 'day', 'hour', 'minute', 'second'],
  quarter: ['quarter', 'month', 'day', 'hour', 'minute', 'second'],
  month: ['month', 'day', 'hour', 'minute', 'second'],
  week: ['week', 'day', 'hour', 'minute', 'second'],
  day: ['day', 'hour', 'minute', 'second'],
  hour: ['hour', 'minute', 'second'],
  minute: ['minute', 'second'],
  second: ['second']
};

const SecondsDurations = {
  week: 60 * 60 * 24 * 7,
  day: 60 * 60 * 24,
  hour: 60 * 60,
  minute: 60,
  second: 1
};

export type MaskedMember = {
  member: string;
  filter?: unknown;
};

export type QueryFrom = {
  sql: string;
  alias: string;
};

// Marks a subquery's options, which come from a query that checked them. A symbol, so no request sets it
const SUB_QUERY_OPTIONS = Symbol('subQueryOptions');

export type SubQueryMemberAccesses = {
  dimension: string;
  accesses: { name: string; viaView: boolean }[];
  // Sub-query dimensions computed inside this one's sub-query: a restriction on any of them affects it too
  nested: string[];
  // The cubes the sub-query reads beyond the cube that declares the dimension
  cubeNames: string[];
};

export type BaseQueryOptions = {
  measures?: any[];
  dimensions?: any[];
  timeDimensions?: any[];
  segments?: any[];
  filters?: any[];
  order?: any[];
  limit?: number | string | null;
  rowLimit?: number | string | null;
  offset?: number | string | null;
  timezone?: string;
  ungrouped?: boolean;
  allowUngroupedWithoutPrimaryKey?: boolean;
  totalQuery?: boolean;
  contextSymbols?: Record<string, any>;
  maskedMembers?: MaskedMember[];
  /** Filters the sub-queries of `sub_query` dimensions always apply, set by access policies */
  subQueryFilters?: { dimension: string; filter: any }[];
  /** The `sub_query` dimensions whose sub-queries enclose this query, outermost first */
  subQueryDimensionPath?: string[];
  memberToAlias?: Record<string, string>;
  joinHints?: (string | string[])[];
  /** Planned for the same options without the dialect, see `plan()` */
  plan?: QueryPlan;
  /**
   * The data source the dialect was picked for, set where a model renders each data source in
   * one dialect: the native planner caches the query's compiled templates under it
   */
  dataSource?: string;
  subqueryJoins?: CustomSubQueryJoin[];
  cubeAliasPrefix?: string;
  paramAllocator?: ParamAllocator | null;
  expressionParams?: unknown[];
  from?: QueryFrom;
  multiStageQuery?: boolean;
  multiStageDimensions?: any[];
  multiStageTimeDimensions?: any[];
  preAggregationQuery?: boolean;
  preAggregationId?: string | null;
  preAggregationsSchema?: string;
  /** Schema of the tables of external pre-aggregations; unset means `preAggregationsSchema` */
  cubeStorePreAggregationsSchema?: string;
  disableExternalPreAggregations?: boolean;
  /** No rollup serves the query: what a rollup falls back to outside its build range */
  disableRollupPreAggregations?: boolean;
  useOriginalSqlPreAggregationsInPreAggregation?: boolean;
  historyQueries?: any[];
  cubeLatticeCache?: any;
  externalQueryClass?: typeof BaseQuery | null;
  queryFactory?: Pick<QueryFactory, 'createQuery'>;
  useNativeSqlPlanner?: boolean;
  localRefreshKey?: boolean;
  [SUB_QUERY_OPTIONS]?: true;
  convertTzForRawTimeDimension?: boolean;
  multiStageLeafMerge?: boolean;
  multiStageScanSharing?: boolean;
  cubestoreSupportMultistage?: boolean;
  cubestoreUnionFullKeyAggregate?: boolean;
  unionFullKeyAggregate?: boolean;
  maxMultiStageDepth?: number;
  maxMultiStageStages?: number;
  maxMemberResolutionDepth?: number;
};

/**
 * The part of a query that doesn't depend on its dialect: the cubes it reads, how they join and
 * so the data source, whose dialect then renders the query.
 */
export type QueryPlan = {
  /** `null` when they don't make a join, which only Tesseract tolerates, see `prebuildJoin()` */
  joinHints: (string | string[])[] | null;
  join: FinishedJoinTree | null;
  joinGraphPaths: Record<string, string[]> | null;
  cubeNames: string[];
  /** `null` for a query without members */
  dataSource: string | null;
};

export type JoinRoot = {
  sql: string;
  alias: string;
};

export type JoinItem = {
  sql: string;
  alias: string;
  on: string;
  joinType?: 'LEFT' | 'INNER';
};

export type JoinChain = [JoinRoot, ...JoinItem[]];

export type CustomSubQueryJoin = {
  sql: string;
  on: { cubeName: string, expression: Function };
  joinType: 'LEFT' | 'INNER';
  alias: string;
};

export type DateJoinConditionFn = (
  dateFrom: string,
  dateTo: string,
  dateField: string,
  dimensionDateFrom: string,
  dimensionDateTo: string,
  isFromStartToEnd?: boolean
) => string;

/**
 * BaseQuery class. BaseQuery object encapsulates the logic of
 * transforming an incoming to a specific cube request to the
 * SQL-query string.
 *
 * This class is a parent class for the set of dialect specific
 * query adapters (for ex. MysqlQuery, OracleQuery, etc.).
 *
 * You should never instantiate this class manually. Instead, you
 * should use {@code CompilerApi#getDialectClass} method, which
 * should return query object based on the datasource, database type
 * and {@code CompilerApi} configuration.
 */
export class BaseQuery {
  public preAggregations!: PreAggregations;

  public measures!: BaseMeasure[];

  public dimensions!: BaseDimension[];

  public multiStageDimensions!: BaseDimension[];

  public multiStageTimeDimensions!: BaseTimeDimension[];

  public segments!: BaseSegment[];

  public filters!: (BaseFilter | BaseGroupFilter)[];

  public measureFilters!: (BaseFilter | BaseGroupFilter)[];

  public timeDimensions!: BaseTimeDimension[];

  public join: FinishedJoinTree | null = null;

  public readonly compilers: Compilers;

  public readonly cubeEvaluator: CubeEvaluator;

  public readonly joinGraph: JoinGraph;

  public readonly options: BaseQueryOptions;

  public readonly paramAllocator: ParamAllocator;

  public contextSymbols!: any;

  public maskedMembers!: Set<any>;

  public memberMaskFilters!: Record<string, any>;

  public compilerCache!: CompilerCache;

  public queryCache!: any;

  public from!: any;

  public multiStageQuery!: any;

  public timezone!: any;

  public rowLimit!: any;

  public offset!: any;

  public allFilters!: (BaseTimeDimension | BaseSegment | BaseFilter | BaseGroupFilter)[];

  /**
   * For now this might come only from SQL API, it might be some queries that uses measures and filters to
   * get the dimensions that are then used as join conditions to get the final results.
   * As consequence - if there are such sub query joins - pre-aggregations can't be used.
   */
  public customSubQueryJoins!: CustomSubQueryJoin[];

  public useNativeSqlPlanner!: any;

  public canUseNativeSqlPlannerPreAggregation!: any;

  public localRefreshKey!: any;

  public queryLevelJoinHints!: any;

  public cubeAliasPrefix!: any;

  public preAggregationsSchemaOption!: any;

  public cubeStorePreAggregationsSchemaOption: string | undefined;

  public externalQueryClass!: any;

  public order!: any;

  public joinGraphPaths: Record<string, string[]> | null = null;

  public collectedCubeNames: string[] | null = null;

  protected expandingViewMeasures = false;

  protected sharedDimensionsCacheKeys = new Map<string, string[]>();

  protected sharedDimensionSqls = new Map<string, Function>();

  public collectedJoinHints: (string | string[])[] | null = null;

  public ungrouped!: any;

  public _subQueryDimensions: string[] | undefined;

  protected maskFilterSubQueryDimensions: string[] | undefined;

  public filtersWithoutSubQueriesValue: (BaseTimeDimension | BaseSegment | BaseFilter | BaseGroupFilter)[] | undefined;

  public evaluateSymbolContext!: any;

  public parametrizedContextSymbolsValue!: any;

  public constructor(compilers: Compilers, options: BaseQueryOptions) {
    this.compilers = compilers;
    this.cubeEvaluator = compilers.cubeEvaluator;
    this.joinGraph = compilers.joinGraph;
    this.options = options || {};

    this.orderHashToString = this.orderHashToString.bind(this);
    this.defaultOrder = this.defaultOrder.bind(this);
    // A subquery's options come from the checked parent
    if (!this.options.paramAllocator && !this.options[SUB_QUERY_OPTIONS]) {
      BaseQuery.assertNoWatermarkParams([this.options.filters, this.options.timeDimensions, this.options.expressionParams, this.options.contextSymbols]);
    }
    this.paramAllocator = this.options.paramAllocator || this.newParamAllocator(this.options.expressionParams);
    this.initFromOptions();
  }

  /**
   * Only `WATERMARKS` renders a watermark param. A caller's value that looks like one would make
   * the orchestrator replace it with a refresh group's watermark, of any group the caller names.
   */
  protected static assertNoWatermarkParams(value: unknown): void {
    if (watermarkParamGroup(value)) {
      throw new UserError(`A query value can't start with '${WATERMARK_PARAM_PREFIX}'`);
    }
    if (Array.isArray(value)) {
      value.forEach(item => BaseQuery.assertNoWatermarkParams(item));
    } else if (value && typeof value === 'object') {
      Object.values(value).forEach(item => BaseQuery.assertNoWatermarkParams(item));
    }
  }

  public extractDimensionsAndMeasures(filters: any[] = []) {
    if (!filters) {
      return [];
    }
    let allFilters: any[] = [];
    filters.forEach(f => {
      if (f.and) {
        allFilters = allFilters.concat(this.extractDimensionsAndMeasures(f.and));
      } else if (f.or) {
        allFilters = allFilters.concat(this.extractDimensionsAndMeasures(f.or));
      } else if (!f.member && !f.dimension) {
        throw new UserError(`member attribute is required for filter ${JSON.stringify(f)}`);
      } else if (this.isMeasurePath(f.member || f.dimension)) {
        allFilters.push({ measure: f.member || f.dimension });
      } else {
        allFilters.push({ dimension: f.member || f.dimension });
      }
    });

    return allFilters;
  }

  public keepFilters(filters: QueryFilterInput[] = [], fn: (member: string) => boolean): QueryFilterInput[] {
    // `any`: the member guard below can't narrow `f.member || f.dimension` to a string
    return filters.map((f: any): QueryFilterInput | null => {
      if (f.and) {
        return { and: this.keepFilters(f.and, fn) };
      } else if (f.or) {
        return { or: this.keepFilters(f.or, fn) };
      } else if (!f.member && !f.dimension) {
        throw new UserError(`member attribute is required for filter ${JSON.stringify(f)}`);
      } else {
        return fn(f.member || f.dimension || f.measure) ? f : null;
      }
    }).filter((f): f is QueryFilterInput => !!f);
  }

  public extractFiltersAsTree(filters: QueryFilterInput[] = []): QueryFilterTreeItem[] {
    if (!filters) {
      return [];
    }

    // `any`: the member guard below can't narrow `f.member || f.dimension` to a string
    return filters.map((f: any): QueryFilterTreeItem => {
      if (f.and || f.or) {
        let operator = 'or';
        if (f.and) {
          operator = 'and';
        }
        const data = this.extractDimensionsAndMeasures(f[operator]);
        const dimension = data.filter(e => !!e.dimension).map(e => e.dimension);
        const measure = data.filter(e => !!e.measure).map(e => e.measure);
        if (dimension.length && !measure.length) {
          return {
            values: this.extractFiltersAsTree(f[operator]),
            operator,
            dimensionGroup: true,
            measure: null,
          };
        }
        if (!dimension.length && measure.length) {
          return {
            values: this.extractFiltersAsTree(f[operator]),
            operator,
            dimension: null,
            measureGroup: true,
          };
        }
        if (!dimension.length && !measure.length) {
          return {
            values: [],
            operator,
          };
        }
        throw new UserError(`You cannot use dimension and measure in same condition: ${JSON.stringify(f)}`);
      }

      if (!f.member && !f.dimension) {
        throw new UserError(`member attribute is required for filter ${JSON.stringify(f)}`);
      }

      if (this.isMeasurePath(f.member || f.dimension)) {
        return Object.assign({}, f, {
          dimension: null,
          measure: f.member || f.dimension
        });
      }

      return Object.assign({}, f, {
        measure: null,
        dimension: f.member || f.dimension
      });
    });
  }

  protected initFromOptions() {
    this.contextSymbols = {
      securityContext: {},
      ...this.options.contextSymbols,
    };
    this.maskedMembers = new Set();
    this.memberMaskFilters = {};

    for (const item of this.options.maskedMembers || []) {
      this.maskedMembers.add(item.member);
      if (item.filter) {
        this.memberMaskFilters[item.member] = item.filter;
      }
    }
    this.compilerCache = this.compilers.compiler.compilerCache;
    this.queryCache = this.compilerCache.getQueryCache({
      measures: this.options.measures,
      dimensions: this.options.dimensions,
      timeDimensions: this.options.timeDimensions,
      filters: this.options.filters,
      segments: this.options.segments,
      order: this.options.order,
      contextSymbols: this.options.contextSymbols,
      timezone: this.options.timezone,
      limit: this.options.limit,
      offset: this.options.offset,
      rowLimit: this.options.rowLimit,
      preAggregationsSchema: this.options.preAggregationsSchema,
      cubeStorePreAggregationsSchema: this.options.cubeStorePreAggregationsSchema,
      className: this.constructor.name,
      externalClassName: this.options.externalQueryClass?.name,
      preAggregationQuery: this.options.preAggregationQuery,
      disableExternalPreAggregations: this.options.disableExternalPreAggregations,
      disableRollupPreAggregations: this.options.disableRollupPreAggregations,
      useOriginalSqlPreAggregationsInPreAggregation: this.options.useOriginalSqlPreAggregationsInPreAggregation,
      cubeLatticeCache: this.options.cubeLatticeCache, // TODO too heavy for key
      historyQueries: this.options.historyQueries, // TODO too heavy for key
      ungrouped: this.options.ungrouped,
      memberToAlias: this.options.memberToAlias,
      expressionParams: this.options.expressionParams,
      convertTzForRawTimeDimension: this.options.convertTzForRawTimeDimension,
      localRefreshKey: this.options.localRefreshKey,
      from: this.options.from,
      multiStageQuery: this.options.multiStageQuery,
      multiStageDimensions: this.options.multiStageDimensions,
      multiStageTimeDimensions: this.options.multiStageTimeDimensions,
      subqueryJoins: this.options.subqueryJoins,
      joinHints: this.options.joinHints,
      maskedMembers: this.options.maskedMembers,
      subQueryFilters: this.options.subQueryFilters,
    });
    this.from = this.options.from;
    this.multiStageQuery = this.options.multiStageQuery;
    this.timezone = this.options.timezone;

    // Backstop for every dialect convertTz() sink: callers that bypass the API gateway
    // (queryRewrite, refresh scheduler, SQL API sessions) reach the dialects through here.
    if (this.timezone) {
      const timezone = canonicalTimezone(this.timezone);
      if (!timezone) {
        throw new UserError(`Incorrect timezone ${this.timezone}`);
      }

      this.timezone = timezone;
    }

    this.rowLimit = this.options.rowLimit;
    this.offset = this.options.offset;
    this.preAggregations = this.newPreAggregations();
    this.measures = (this.options.measures || []).map(this.newMeasure.bind(this));
    this.dimensions = (this.options.dimensions || []).map(this.newDimension.bind(this));
    this.multiStageDimensions = (this.options.multiStageDimensions || []).map(this.newDimension.bind(this));
    this.multiStageTimeDimensions = (this.options.multiStageTimeDimensions || []).map(this.newTimeDimension.bind(this));
    this.segments = (this.options.segments || []).map(this.newSegment.bind(this));

    const filters = this.extractFiltersAsTree(this.options.filters || []);

    // measure_filter (the one extracted from filters parameter on measure and
    // used in drill-downs) should go to WHERE instead of HAVING
    this.filters = filters.filter(f => f.dimensionGroup || f.dimension || f.operator === 'measure_filter' || f.operator === 'measureFilter').map(this.initFilter.bind(this));
    this.measureFilters = filters.filter(f => (f.measureGroup || f.measure) && f.operator !== 'measure_filter' && f.operator !== 'measureFilter').map(this.initFilter.bind(this));
    this.timeDimensions = (this.options.timeDimensions || []).map(dimension => {
      if (!dimension.dimension) {
        const join = this.joinGraph.buildJoin(this.collectJoinHints(true));
        if (!join) {
          return undefined;
        }

        // eslint-disable-next-line prefer-destructuring
        dimension.dimension = this.cubeEvaluator.timeDimensionPathsForCube(join.root)[0];
        if (!dimension.dimension) {
          return undefined;
        }
      }
      return dimension;
    }).filter(R.identity).map(this.newTimeDimension.bind(this));
    // Resolving a time dimension's member above read remaps without the time dimensions
    this.sharedDimensionsCacheKeys.clear();
    this.sharedDimensionSqls.clear();
    this.allFilters = (this.timeDimensions as any[]).concat(this.segments).concat(this.filters);
    this.customSubQueryJoins = this.options.subqueryJoins ?? [];
    this.useNativeSqlPlanner = this.options.useNativeSqlPlanner ?? getEnv('nativeSqlPlanner');
    // Tesseract pre-aggregation planning always follows the SQL planner and can't be
    // toggled independently. The neverUseSqlPlannerPreaggregation() guard still opts
    // specific query types (e.g. CubeStoreQuery) out for correctness.
    this.canUseNativeSqlPlannerPreAggregation = this.useNativeSqlPlanner && !this.neverUseSqlPlannerPreaggregation();
    // Gated at emit time so that with the flag off the refresh key tuples stay
    // byte-identical and nothing downstream re-hashes to a new cache key.
    this.localRefreshKey = this.options.localRefreshKey ?? getEnv('refreshKeyLocalTime');
    this.queryLevelJoinHints = this.options.joinHints ?? [];
    if (this.options.plan) {
      this.collectedJoinHints = this.options.plan.joinHints;
      this.join = this.options.plan.join;
      this.joinGraphPaths = this.options.plan.joinGraphPaths;
      this.collectedCubeNames = this.options.plan.cubeNames;
    } else {
      this.prebuildJoin();
    }

    this.cubeAliasPrefix = this.options.cubeAliasPrefix;
    this.preAggregationsSchemaOption = this.options.preAggregationsSchema ?? DEFAULT_PREAGGREGATIONS_SCHEMA;
    this.cubeStorePreAggregationsSchemaOption = this.options.cubeStorePreAggregationsSchema || undefined;
    this.externalQueryClass = this.options.externalQueryClass;

    // Set the default order only when options.order is not provided at all
    // if options.order is set (empty array [] or with data) - use it as is
    this.order = this.options.order ?? this.defaultOrder();

    this.initUngrouped();
  }

  // Temporary workaround to avoid checking for multistage in CubeStoreQuery, since that could lead to errors when HLL functions are present in the query.
  public neverUseSqlPlannerPreaggregation() {
    return false;
  }

  public prebuildJoin() {
    try {
      // TODO allJoinHints should contain join hints form pre-agg
      this.join = this.joinGraph.buildJoin(this.allJoinHints) as FinishedJoinTree;
      const queryJoinGraph: Record<string, string[]> = {};

      for (const { originalFrom, originalTo } of (this.join?.joins || [])) {
        if (!queryJoinGraph[originalFrom]) {
          queryJoinGraph[originalFrom] = [];
        }
        queryJoinGraph[originalFrom].push(originalTo);
      }
      this.joinGraphPaths = queryJoinGraph || {};
    } catch (e) {
      if (this.useNativeSqlPlanner) {
        // Tesseract doesn't require join to be prebuilt and there's a case where single join can't be built for multi-fact query
        // But we need this join for a fallback when using pre-aggregations. So we’ll try to obtain the join but ignore any errors (which may occur if the query is a multi-fact one).
      } else {
        throw e;
      }
    }
  }

  /**
   * Same as joinTreeForHints(), but returns an empty list instead of throwing when the join graph
   * has no path covering the hints, and a single-element list otherwise. An exception thrown into
   * the native planner stays pending there, so it can't probe hint sets by catching.
   */
  public tryJoinTreeForHints(hints: (string | string[])[]): FinishedJoinTree[] {
    try {
      return [this.joinTreeForHints(hints)];
    } catch (e) {
      if (e instanceof JoinPathNotFoundError) {
        return [];
      }
      throw e;
    }
  }

  /**
   * Like this.collectJoinHints() for hints resolved outside this query (the native planner, a
   * pre-aggregation). They are not rewritten through the query's view join maps: each one
   * already follows the path of its own view, and another view's path says nothing about it.
   */
  public joinTreeForHints(hints: Array<(Array<string> | string)>): FinishedJoinTree {
    let newCollectedHints: any[] = [];

    const constructJH = () => R.uniq([
      ...newCollectedHints,
      ...hints,
    ]);

    let prevJoin: any = null;
    let newJoin: any = null;

    // Safeguard against infinite loop in case of cyclic joins somehow managed to slip through
    let cnt = 0;
    let newJoinHintsCollectedCnt;

    do {
      const allJoinHints = constructJH();
      prevJoin = newJoin;
      newJoin = this.joinGraph.buildJoin(allJoinHints);
      const allJoinHintsFlatten = new Set(allJoinHints.flat());
      const joinMembersJoinHints = this.collectJoinHintsFromMembers(this.joinMembersFromJoin(newJoin));

      const iterationCollectedHints = joinMembersJoinHints.filter(j => !allJoinHintsFlatten.has(j));
      newJoinHintsCollectedCnt = iterationCollectedHints.length;
      cnt++;
      if (newJoin && newJoin.joins.length > 0) {
        // Even if there is no join tree changes, we still
        // push correctly ordered join hints, collected from the resolving of members of join tree
        // upfront the all existing query members. This ensures the correct cube join order
        // with transitive joins even if they are already presented among query members.
        newCollectedHints = this.enrichedJoinHintsFromJoinTree(newJoin, joinMembersJoinHints);
      }
    } while (newJoin?.joins.length > 0 && !this.isJoinTreesEqual(prevJoin, newJoin) && cnt < 10000 && newJoinHintsCollectedCnt > 0);

    if (cnt >= 10000) {
      throw new UserError('Can not construct joins for the query, potential loop detected');
    }

    return this.joinGraph.buildJoin(constructJH()) as FinishedJoinTree;
  }

  public cacheValue<T>(key: unknown[], fn: () => T, { contextPropNames, inputProps, cache }: { contextPropNames?: string[], inputProps?: Record<string, unknown>, cache?: QueryCache } = {}): T {
    const currentContext = this.safeEvaluateSymbolContext();
    if (contextPropNames) {
      const contextKey: Record<string, any> = {};

      for (const element of contextPropNames) {
        contextKey[element] = currentContext[element];
      }
      key = key.concat([JSON.stringify(contextKey)]);
    }
    const { value, resultProps } = (cache || this.compilerCache).cache(
      key,
      () => {
        if (inputProps) {
          return {
            value: this.evaluateSymbolSqlWithContext(fn, inputProps),
            resultProps: inputProps
          };
        }
        return { value: fn() };
      }
    );
    if (resultProps) {
      Object.keys(resultProps).forEach(k => {
        if (Array.isArray(currentContext[k])) {
          // eslint-disable-next-line prefer-spread
          currentContext[k].push.apply(currentContext[k], resultProps[k]);
        } else if (currentContext[k]) {
          Object.keys(currentContext[k]).forEach(innerKey => {
            currentContext[k][innerKey] = resultProps[k][innerKey];
          });
        }
      });
    }
    return value;
  }

  public get allCubeNames() {
    if (!this.collectedCubeNames) {
      this.collectedCubeNames = this.collectCubeNames();
    }
    return this.collectedCubeNames;
  }

  public get allJoinHints(): Array<string | Array<string>> {
    if (!this.collectedJoinHints) {
      this.collectedJoinHints = this.collectJoinHints();
    }
    return this.collectedJoinHints;
  }

  protected queryJoinMap(): Record<string, string[][]> {
    const queryMembers = this.allMembersConcat(false);
    const joinMaps: Record<string, any> = {};

    for (const member of queryMembers) {
      const memberCube = member.cube?.();
      if (memberCube?.isView && !joinMaps[memberCube.name] && memberCube.joinMap) {
        joinMaps[memberCube.name] = memberCube.joinMap;
      }
    }

    return joinMaps;
  }

  protected enrichedJoinHintsFromJoinTree(joinTree: FinishedJoinTree, joinHints: string[]): (string | string[])[] {
    // The tree can hold two edges into one cube. The later edge wins so the next pass follows the
    // later hint (e.g. a view's join path), unless it closes a cycle (hint `c -> b` when `c` is
    // only reachable through `b`): that parent chain would loop forever
    const joinsMap: Record<string, string> = {};

    for (const j of joinTree.joins) {
      joinsMap[j.to] = j.from;
    }

    // A chain without repeats visits each cube with a parent at most once
    const maxPathLength = joinTree.joins.length + 1;

    return this.joinPathsToRoot(joinsMap, joinHints, maxPathLength) ??
      this.joinPathsToRoot(this.acyclicJoinsMap(joinTree), joinHints, maxPathLength)!;
  }

  /**
   * @param joinsMap cube -> the cube it is joined from
   * @param maxPathLength a longer chain must have looped
   * @return null when the chain of some hint loops
   */
  protected joinPathsToRoot(joinsMap: Record<string, string>, joinHints: string[], maxPathLength: number): (string | string[])[] | null {
    const paths: (string | string[])[] = [];

    for (const jh of joinHints) {
      let cubeName = jh;
      const path = [cubeName];
      while (joinsMap[cubeName]) {
        cubeName = joinsMap[cubeName];
        path.push(cubeName);
        if (path.length > maxPathLength) {
          return null;
        }
      }

      paths.push(path.length === 1 ? path[0] : path.reverse());
    }

    return paths;
  }

  protected acyclicJoinsMap(joinTree: FinishedJoinTree): Record<string, string> {
    const joinsMap: Record<string, string> = {};

    for (const j of joinTree.joins) {
      let ancestor = j.from;
      while (ancestor && ancestor !== j.to) {
        ancestor = joinsMap[ancestor];
      }
      if (!ancestor) {
        joinsMap[j.to] = j.from;
      }
    }

    return joinsMap;
  }

  protected enrichHintsWithJoinMap(hints: (string | string[])[], joinMap: Record<string, string[][]>): (string | string[])[] {
    // Potentially, if joins between views would take place, we need to distinguish
    // join maps on per view basis.
    const allPaths = Object.values(joinMap).flat();

    return hints.map(hint => {
      if (Array.isArray(hint)) {
        return hint;
      }

      for (const path of allPaths) {
        const hintIndex = path.indexOf(hint);
        if (hintIndex !== -1) {
          return path.slice(0, hintIndex + 1);
        }
      }

      return hint;
    });
  }

  public plan(): QueryPlan {
    return {
      joinHints: this.collectedJoinHints,
      join: this.join,
      joinGraphPaths: this.joinGraphPaths,
      cubeNames: this.allCubeNames,
      dataSource: this.detectDataSource() ?? null,
    };
  }

  public get dataSource(): string | undefined {
    return this.options.dataSource ?? this.detectDataSource();
  }

  public queryDataSources(): string[] {
    return R.uniq(this.allCubeNames.map(c => this.cubeDataSource(c)));
  }

  protected detectDataSource(): string | undefined {
    const dataSources = this.queryDataSources();
    if (dataSources.length > 1 && !this.externalPreAggregationQuery()) {
      throw new UserError(`To join across data sources use rollupJoin with Cube Store. If rollupJoin is defined, this error indicates it doesn't match the query. Please use Rollup Designer to verify it's definition. Found data sources: ${dataSources.join(', ')}`);
    }
    return dataSources[0];
  }

  public cubeDataSource(cube: string) {
    return this.cubeEvaluator.cubeDataSource(cube);
  }

  public get aliasNameToMember() {
    return R.fromPairs(
      this.measures.map((m): [string, any] => [m.unescapedAliasName(), m.memberPath()]).concat(
        this.dimensions.map((m): [string, any] => [m.unescapedAliasName(), m.memberPath()])
      ).concat(
        this.timeDimensions.filter(m => !!m.granularity)
          .map((m): [string, any] => [m.unescapedAliasName(), `${m.memberPath()}.${m.granularity}`])
      )
    );
  }

  /**
   * Splits a member path into the data-model member and the join hint to it.
   * Through a join alias the model knows the member by its target path, and the
   * path itself names the member's output.
   */
  public memberPathForModel(path: string): { path: string, joinHint: string[], aliasPath?: string } {
    const resolved = this.cubeEvaluator.resolveMemberPath(path);
    if (resolved?.aliased) {
      this.ensureNativePlannerForJoinAliases(path);
    }
    if (resolved?.aliased && !resolved.granularity) {
      return { path: resolved.targetPath, joinHint: [], aliasPath: resolved.fullPath };
    }
    return CubeSymbols.joinHintFromPath(path);
  }

  public isMeasurePath(path: string) {
    const resolved = this.cubeEvaluator.resolveMemberPath(path);
    return this.cubeEvaluator.isMeasure(resolved?.targetPath ?? path);
  }

  public initUngrouped() {
    this.ungrouped = this.options.ungrouped;
    if (this.ungrouped) {
      if (!this.options.allowUngroupedWithoutPrimaryKey && this.join) {
        const cubes = R.uniq([this.join.root].concat(this.join.joins.map(j => j.originalTo)));
        const primaryKeyNames = cubes.flatMap(c => this.primaryKeyNames(c));
        const missingPrimaryKeys = primaryKeyNames.filter(key => !this.dimensions.find(d => d.dimension === key));
        if (missingPrimaryKeys.length) {
          throw new UserError(`Ungrouped query requires primary keys to be present in dimensions: ${missingPrimaryKeys.map(k => `'${k}'`).join(', ')}. Pass allowUngroupedWithoutPrimaryKey option to disable this check.`);
        }
      }
      if (this.measureFilters.length) {
        throw new UserError('Measure filters aren\'t allowed in ungrouped query');
      }
    }
  }

  public get subQueryDimensions() {
    // eslint-disable-next-line no-underscore-dangle
    if (!this._subQueryDimensions) {
      // eslint-disable-next-line no-underscore-dangle
      this._subQueryDimensions = this.subQueryDimensionsFrom(
        (fn, methodName) => R.uniq(this.collectFromMembers(false, fn, methodName).concat(
          this.collectFrom(this.joinMembersFromCustomSubQuery(), fn, [methodName, 'subqueryJoins'])
        ))
      );
    }
    // eslint-disable-next-line no-underscore-dangle
    return this._subQueryDimensions;
  }

  /**
   * The `sub_query` dimensions to join for the members `collect` runs a collector over.
   */
  protected subQueryDimensionsFrom(
    collect: (fn: (t: () => void) => string[], methodName: string) => string[]
  ): string[] {
    if (!this.maskFilterSubQueryDimensions) {
      // A mask filter renders its members unmasked, and no member of the query may read them
      const maskFilterMembers = R.uniq(this.collectFilterMemberPaths(Object.values(this.memberMaskFilters || {})))
        .map((path): BaseDimension | BaseMeasure | undefined => {
          if (this.cubeEvaluator.isDimension(path)) {
            return this.newDimension(path);
          }
          return this.cubeEvaluator.isMeasure(path) ? this.newMeasure(path) : undefined;
        })
        .filter(member => !!member);
      this.maskFilterSubQueryDimensions = this.collectFrom(
        maskFilterMembers,
        this.collectUnmaskedSubQueryDimensionsFor.bind(this),
        'collectUnmaskedSubQueryDimensionsFor'
      );
    }
    // The masked pass reads what a SQL mask references. Its result is kept
    // across queries by member, whoever the member was masked for, so the
    // members' own sub-query dimensions come from the unmasked pass.
    return R.uniq([
      ...collect(this.collectSubQueryDimensionsFor.bind(this), 'collectSubQueryDimensionsFor'),
      ...collect(this.collectUnmaskedSubQueryDimensionsFor.bind(this), 'collectUnmaskedSubQueryDimensionsFor'),
      ...this.maskFilterSubQueryDimensions,
    ]);
  }

  public get asSyntaxTable() {
    return 'AS';
  }

  public get asSyntaxJoin() {
    return 'AS';
  }

  public defaultOrder() {
    if (this.options.preAggregationQuery || this.options.totalQuery) {
      return [];
    }

    const res: any[] = [];

    const granularity = this.timeDimensions.find(d => d.granularity);

    if (granularity) {
      res.push({
        id: granularity.dimension,
        desc: false,
      });
    } else if (this.measures.length > 0 && this.dimensions.length > 0) {
      const firstMeasure = this.measures[0];
      const id = firstMeasure.expressionName ?? firstMeasure.measure;

      res.push({ id, desc: true });
    } else if (this.dimensions.length > 0) {
      const dim = this.dimensions[0];
      res.push({
        id: dim.expressionName ?? dim.dimension,
        desc: false,
      });
    }

    return res;
  }

  public newMeasure(measurePath: QueryMember): BaseMeasure {
    return new BaseMeasure(this, measurePath);
  }

  public newDimension(dimensionPath: QueryMember): BaseDimension {
    if (typeof dimensionPath === 'string') {
      const memberArr = dimensionPath.split('.');
      if (memberArr.length > 3 &&
            memberArr[memberArr.length - 2] === 'granularities' &&
            this.cubeEvaluator.isDimension(memberArr.slice(0, -2))) {
        return this.newTimeDimension(
          {
            dimension: this.cubeEvaluator.pathFromArray(memberArr.slice(0, -2)),
            granularity: memberArr[memberArr.length - 1]
          }
        );
      }
    }
    return new BaseDimension(this, dimensionPath);
  }

  public newSegment(segmentPath: QueryMember): BaseSegment {
    return new BaseSegment(this, segmentPath);
  }

  // `any`: a group's `values` holds tree items until they are replaced in place with initialized filters
  public initFilter(filter: any): BaseGroupFilter | BaseFilter {
    if (filter.operator === 'and' || filter.operator === 'or') {
      filter.values = filter.values.map(this.initFilter.bind(this));
      return this.newGroupFilter(filter);
    }

    return this.newFilter(filter);
  }

  public newFilter(filter: QueryFilterTreeItem): BaseFilter {
    return new BaseFilter(this, filter);
  }

  public newGroupFilter(filter: GroupFilterInput): BaseGroupFilter {
    return new BaseGroupFilter(filter);
  }

  public newTimeDimension(timeDimension: QueryTimeDimension): BaseTimeDimension {
    return new BaseTimeDimension(this, timeDimension);
  }

  public newParamAllocator(expressionParams?: unknown[]): ParamAllocator {
    return new ParamAllocator(expressionParams);
  }

  public newPreAggregations(): PreAggregations {
    return new PreAggregations(this, this.options.historyQueries || [], this.options.cubeLatticeCache);
  }

  /**
   * Wrap specified column/table name with the double quote.
   */
  public escapeColumnName(name: string): string {
    return escapeIdentifierAnsi(name);
  }

  /**
   * Returns SQL query string.
   */
  public buildParamAnnotatedSql(): string {
    let sql;
    let preAggForQuery;
    // TODO Most probably should be called later than here but avoids errors during pre-aggregation match for now
    if (this.from) {
      return this.simpleQuery();
    }
    const hasMemberExpressions = this.allMembersConcat(false).some(m => m.isMemberExpression);

    if (!this.options.preAggregationQuery && !this.customSubQueryJoins.length && !hasMemberExpressions) {
      preAggForQuery =
        this.preAggregations.findPreAggregationForQuery();
      if (this.options.disableExternalPreAggregations && preAggForQuery?.preAggregation.external) {
        preAggForQuery = undefined;
      }
    }
    if (preAggForQuery) {
      const {
        multipliedMeasures,
        regularMeasures,
        cumulativeMeasures,
      } = this.fullKeyQueryAggregateMeasures();

      if (cumulativeMeasures.length === 0) {
        sql = this.preAggregations.rollupPreAggregation(
          preAggForQuery,
          this.measures,
          true,
        );
      } else {
        sql = this.regularAndTimeSeriesRollupQuery(
          regularMeasures,
          multipliedMeasures,
          cumulativeMeasures,
          preAggForQuery,
        );
      }
    } else {
      sql = this.fullKeyQueryAggregate();
    }
    return this.options.totalQuery
      ? this.countAllQuery(sql)
      : sql;
  }

  /**
   * Generate SQL query to calculate total number of rows of the
   * specified SQL query.
   */
  public countAllQuery(sql: string): string {
    return `select count(*) ${this.escapeColumnName(QueryAlias.TOTAL_COUNT)
    } from (\n${sql
    }\n) ${this.escapeColumnName(QueryAlias.ORIGINAL_QUERY)
    }`;
  }

  public regularAndTimeSeriesRollupQuery(
    regularMeasures: BaseMeasure[],
    multipliedMeasures: BaseMeasure[],
    cumulativeMeasures: Array<[boolean, BaseMeasure]>,
    preAggregationForQuery: PreAggregationForQuery,
  ) {
    const regularAndMultiplied = regularMeasures.concat(multipliedMeasures);
    const toJoin =
      (regularAndMultiplied.length ? [
        this.withCubeAliasPrefix('main', () => this.preAggregations.rollupPreAggregation(preAggregationForQuery, regularAndMultiplied, false)),
      ] : []).concat(
        R.map(
          // eslint-disable-next-line @typescript-eslint/no-unused-vars
          ([multiplied, measure]) => this.withCubeAliasPrefix(
            `${this.aliasName(measure.measure.replace('.', '_'))}_cumulative`,
            () => this.overTimeSeriesQuery(
              (measures: BaseMeasure[], filters: FilterToWhere[]) => this.preAggregations.rollupPreAggregation(
                preAggregationForQuery, measures, false, filters,
              ),
              measure,
              true,
            ),
          ),
        )(cumulativeMeasures),
      );
    return this.joinFullKeyQueryAggregate(multipliedMeasures, regularMeasures, cumulativeMeasures, toJoin);
  }

  public externalPreAggregationQuery() {
    if (!this.options.preAggregationQuery && !this.options.disableExternalPreAggregations && this.externalQueryClass) {
      // The legacy planner reads no pre-aggregation for member expressions, see `buildParamAnnotatedSql`
      if (!this.canUseNativeSqlPlannerPreAggregation && this.allMembersConcat(false).some(m => m.isMemberExpression)) {
        return false;
      }
      const preAggregationForQuery = this.preAggregations.findPreAggregationForQuery();
      if (preAggregationForQuery?.preAggregation.external) {
        return true;
      }
      const preAggregationsDescription = this.preAggregations.preAggregationsDescription();

      return preAggregationsDescription.length > 0 && R.all((p) => p.external, preAggregationsDescription);
    }

    return false;
  }

  public newQueryWithoutNative() {
    // A Tesseract plan may have no join (prebuildJoin() swallows the error for it),
    // and the legacy planner needs one, so it builds its own
    return this.compilers.createQuery(this.constructor as typeof BaseQuery, { ...this.options, useNativeSqlPlanner: false, plan: undefined });
  }

  /**
   * Returns a pair of SQL query string and parameter values for the query.
   * @param exportAnnotatedSql - returns annotated sql with not rendered params if true
   */
  public buildSqlAndParams(exportAnnotatedSql?: boolean): [string, Array<unknown>] {
    if (this.useNativeSqlPlanner) {
      let isRelatedToPreAggregation = false;

      if (!this.canUseNativeSqlPlannerPreAggregation) {
        if (this.options.preAggregationQuery) {
          isRelatedToPreAggregation = true;
        } else if (!this.options.disableExternalPreAggregations && this.externalQueryClass && this.externalPreAggregationQuery()) {
          isRelatedToPreAggregation = true;
        } else {
          let preAggForQuery =
            this.preAggregations.findPreAggregationForQuery();
          if (this.options.disableExternalPreAggregations && preAggForQuery && preAggForQuery.preAggregation.external) {
            preAggForQuery = undefined;
          }
          if (preAggForQuery) {
            isRelatedToPreAggregation = true;
          }
        }

        if (isRelatedToPreAggregation) {
          return this.newQueryWithoutNative().buildSqlAndParams(exportAnnotatedSql);
        }
      }

      return this.buildSqlAndParamsRust(exportAnnotatedSql);
    }

    if (!this.options.preAggregationQuery && !this.options.disableExternalPreAggregations && this.externalQueryClass) {
      if (this.externalPreAggregationQuery()) { // TODO performance
        return this.externalQuery().buildSqlAndParams(exportAnnotatedSql);
      }
    }

    return this.compilers.compiler.withQuery(
      this,
      () => this.cacheValue(
        ['buildSqlAndParams', exportAnnotatedSql],
        () => this.paramAllocator.buildSqlAndParams(
          this.buildParamAnnotatedSql(),
          exportAnnotatedSql,
          this.shouldReuseParams
        ),
        { cache: this.queryCache }
      )
    );
  }

  public driverTools(external: boolean) {
    if (external && !this.options.disableExternalPreAggregations && this.externalQueryClass) {
      return this.externalQuery();
    }
    return this;
  }

  public buildSqlAndParamsRust(exportAnnotatedSql?: boolean): [string, Array<unknown>] {
    const order = this.options.order && R.pipe(
      R.map((hash: any) => ((!hash || !hash.id) ? null : hash)),
      R.reject(R.isNil),
    )(this.options.order);
    const queryParams = {
      measures: this.options.measures,
      dimensions: this.options.dimensions,
      segments: this.options.segments,
      timeDimensions: this.options.timeDimensions,
      timezone: this.timezone,
      joinGraph: this.joinGraph,
      cubeEvaluator: this.cubeEvaluator,
      securityContext: this.contextSymbols.securityContext,
      order,
      filters: this.options.filters,
      limit: this.options.limit != null ? this.options.limit.toString() : null,
      // `rowLimit: 0` is a valid limit (BI tools use `LIMIT 0` as a schema probe),
      // so it must not be collapsed into `null` (no limit) here
      rowLimit: this.options.rowLimit != null ? this.options.rowLimit.toString() : null,
      offset: this.options.offset ? this.options.offset.toString() : null,
      baseTools: this,
      ungrouped: this.options.ungrouped,
      exportAnnotatedSql: exportAnnotatedSql === true,
      preAggregationQuery: this.options.preAggregationQuery,
      useOriginalSqlPreAggregationsInPreAggregation: this.options.useOriginalSqlPreAggregationsInPreAggregation,
      preAggregationId: this.options.preAggregationId || null,
      totalQuery: this.options.totalQuery,
      joinHints: this.options.joinHints,
      cubestoreSupportMultistage: this.options.cubestoreSupportMultistage ?? getEnv('cubeStoreRollingWindowJoin'),
      multiStageLeafMerge: this.options.multiStageLeafMerge ?? getEnv('tesseractMultiStageLeafMerge'),
      multiStageScanSharing: this.options.multiStageScanSharing ?? getEnv('tesseractMultiStageScanSharing'),
      cubestoreUnionFullKeyAggregate: this.options.cubestoreUnionFullKeyAggregate ?? getEnv('tesseractCubeStoreUnionFullKeyAggregate'),
      unionFullKeyAggregate: this.options.unionFullKeyAggregate ?? this.unionFullKeyAggregateEnabled(),
      maxMultiStageDepth: this.options.maxMultiStageDepth ?? getEnv('maxMultiStageDepth'),
      maxMultiStageStages: this.options.maxMultiStageStages ?? getEnv('maxMultiStageStages'),
      maxMemberResolutionDepth: this.options.maxMemberResolutionDepth ?? getEnv('maxMemberResolutionDepth'),
      disableExternalPreAggregations: !!this.options.disableExternalPreAggregations,
      disableRollupPreAggregations: !!this.options.disableRollupPreAggregations,
      convertTzForRawTimeDimension: !!this.options.convertTzForRawTimeDimension,
      maskedMembers: this.options.maskedMembers,
      subQueryFilters: this.options.subQueryFilters,
      memberToAlias: this.options.memberToAlias,
      subqueryJoins: this.options.subqueryJoins,
      dataSource: this.options.dataSource ?? null,
    };

    try {
      // Establish the current query context, JS extensions like Funnels/RefreshKeys can resolve compiler.contextQuery()
      // during the member-SQL callbacks the native planner makes back into JS.
      const buildResult = this.compilers.compiler.withQuery(
        this,
        () => nativeBuildSqlAndParams(queryParams, this.compilers.compiler.modelContext)
      );

      const [query, params, preAggResult] = buildResult;
      const paramsArray = [...params];
      this.applyNativePreAggResult(preAggResult);
      return [query, paramsArray];
    } catch (e: any) {
      if (e.name === 'TesseractUserError') {
        throw new UserError(e.message);
      }
      throw e;
    }
  }

  // FIXME Temporary solution
  public findPreAggregationForQueryRust(): PreAggregationForQuery | undefined {
    let optionsOrder = this.options.order;
    if (optionsOrder && !Array.isArray(optionsOrder)) {
      optionsOrder = [optionsOrder];
    }
    const order = optionsOrder ? R.pipe(
      R.map((hash: any) => ((!hash || !hash.id) ? null : hash)),
      R.reject(R.isNil),
    )(optionsOrder) : undefined;

    const queryParams = {
      measures: this.options.measures,
      dimensions: this.options.dimensions,
      segments: this.options.segments,
      timeDimensions: this.options.timeDimensions,
      timezone: this.timezone,
      joinGraph: this.joinGraph,
      cubeEvaluator: this.cubeEvaluator,
      order,
      filters: this.options.filters,
      limit: this.options.limit != null ? this.options.limit.toString() : null,
      // `rowLimit: 0` is a valid limit (BI tools use `LIMIT 0` as a schema probe),
      // so it must not be collapsed into `null` (no limit) here
      rowLimit: this.options.rowLimit != null ? this.options.rowLimit.toString() : null,
      offset: this.options.offset ? this.options.offset.toString() : null,
      baseTools: this,
      ungrouped: this.options.ungrouped,
      exportAnnotatedSql: false,
      preAggregationQuery: this.options.preAggregationQuery,
      // We only consume the pre-aggregation match result here (sql/params are discarded
      // below), so tell the native planner to skip building the outer query SQL. Otherwise
      // a rolling-window measure without a date range would throw while rendering its time
      // series, even though matching itself doesn't need it.
      preAggregationsMatchOnly: true,
      preAggregationId: this.options.preAggregationId || null,
      securityContext: this.contextSymbols.securityContext,
      joinHints: this.options.joinHints,
      cubestoreSupportMultistage: this.options.cubestoreSupportMultistage ?? getEnv('cubeStoreRollingWindowJoin'),
      maxMultiStageDepth: this.options.maxMultiStageDepth ?? getEnv('maxMultiStageDepth'),
      maxMultiStageStages: this.options.maxMultiStageStages ?? getEnv('maxMultiStageStages'),
      maxMemberResolutionDepth: this.options.maxMemberResolutionDepth ?? getEnv('maxMemberResolutionDepth'),
      disableExternalPreAggregations: !!this.options.disableExternalPreAggregations,
      disableRollupPreAggregations: !!this.options.disableRollupPreAggregations,
      // A mask the pre-aggregation can't render rules it out, so the match
      // must see the same masked members as the SQL build.
      maskedMembers: this.options.maskedMembers,
      // A rollup can't serve a sub-query dimension that has to apply these
      subQueryFilters: this.options.subQueryFilters,
      subqueryJoins: this.options.subqueryJoins,
      dataSource: this.options.dataSource ?? null,
    };

    const buildResult = nativeBuildSqlAndParams(queryParams, this.compilers.compiler.modelContext);

    const [, , preAggResult] = buildResult;
    return this.applyNativePreAggResult(preAggResult);
  }

  public applyNativePreAggResult(preAggResult: PreAggregationUsageInfo[] | null | undefined): PreAggregationForQuery | undefined {
    if (!preAggResult?.length) {
      this.preAggregations.setNativePreAggregationResult(undefined, undefined);
      return undefined;
    }
    const first = preAggResult[0];
    const preAggregationForQuery = this.getPreAggregationByName(first.cubeName, first.preAggregationName) as PreAggregationForQuery;
    this.preAggregations.setNativePreAggregationResult(preAggResult, preAggregationForQuery);
    return preAggregationForQuery;
  }

  public allCubeMembers(path: string) {
    const fromPath = this.cubeEvaluator.cubeFromPath(path);

    return Object.keys(fromPath.measures).concat(Object.keys(fromPath.dimensions));
  }

  public getAllocatedParams() {
    return this.paramAllocator.getParams();
  }

  // FIXME helper for native generator, maybe should be moved entirely to rust
  public generateTimeSeries(granularity: string, dateRange: [string, string]) {
    return timeSeriesBase(granularity, dateRange, { timestampPrecision: this.timestampPrecision() });
  }

  // FIXME helper for native generator, maybe should be moved entirely to rust
  public generateCustomTimeSeries(granularityInterval: string, dateRange: [string, string], origin: string) {
    return timeSeriesFromCustomInterval(granularityInterval, dateRange, moment(origin), { timestampPrecision: this.timestampPrecision() });
  }

  public getPreAggregationByName(cube: string, preAggregationName: string) {
    return this.preAggregations.getRollupPreAggregationByName(cube, preAggregationName);
  }

  public get shouldReuseParams() {
    return false;
  }

  /**
   * Returns a dictionary mapping each preagregation to its corresponding query fragment.
   */
  public buildLambdaQuery(): Record<string, Array<string>> {
    const preAggForQuery = this.preAggregations.findPreAggregationForQuery();
    const result: Record<string, any> = {};
    if (preAggForQuery && preAggForQuery.preAggregation.unionWithSourceData) {
      const lambdaPreAgg = preAggForQuery.referencedPreAggregations![preAggForQuery.referencedPreAggregations!.length - 1];
      // TODO(cristipp) Use source query instead of preaggregation references.
      const references = this.cubeEvaluator.evaluatePreAggregationReferences(lambdaPreAgg.cube, lambdaPreAgg.preAggregation);
      const [timeDimension] = references.timeDimensions;
      // @see https://github.com/cube-js/cube/issues/11682
      const sourceDateRange = timeDimension &&
        this.preAggregations.lambdaSourceDateRange(lambdaPreAgg, preAggForQuery);
      const lambdaQuery = this.newSubQuery(
        {
          measures: references.measures,
          dimensions: references.dimensions,
          timeDimensions: references.timeDimensions,
          filters: [
            ...this.options.filters ?? [],
            ...(timeDimension ? [{
              member: timeDimension.dimension,
              operator: 'afterDate',
              values: [FROM_PARTITION_RANGE]
            }] : []),
            // Kept separate from the afterDate filter on purpose: inDateRange's lower bound is
            // inclusive and would double count rows sitting exactly at the partition end.
            ...(sourceDateRange ? [{
              member: timeDimension.dimension,
              operator: 'inDateRange',
              values: sourceDateRange
            }] : []),
          ],
          segments: this.options.segments,
          order: [],
          limit: undefined,
          offset: undefined,
          rowLimit: MAX_SOURCE_ROW_LIMIT,
          preAggregationQuery: true,
        }
      );
      const sqlAndParams = lambdaQuery.buildSqlAndParams();
      // The live tail reads the newest source data, so it has no refresh group state to read as of
      if (sqlAndParams[1].some(param => watermarkParamGroup(param))) {
        throw new UserError(
          `Rollup lambda '${this.preAggregations.preAggregationId(preAggForQuery)}' unions source data ` +
          'of a cube that uses WATERMARKS, which the live source query can\'t read: remove union_with_source_data'
        );
      }
      const cacheKeyQueries = this.evaluateSymbolSqlWithContext(
        () => this.cacheKeyQueries(),
        { preAggregationQuery: true }
      );
      result[this.preAggregations.preAggregationId(lambdaPreAgg)] = {
        sqlAndParams,
        cacheKeyQueries,
        sourceDateRange,
      };
    }
    return result;
  }

  public externalQuery() {
    return this.compilers.createQuery(this.externalQueryClass, {
      ...this.options,
      externalQueryClass: null,
      // Renders the same data source in another dialect
      dataSource: undefined,
    });
  }

  public rollingWindowToDateJoinCondition(granularity: string): [BaseTimeDimension, DateJoinConditionFn][] {
    return Object.values(
      this.timeDimensions.reduce((acc, td) => {
        const key = td.dimension;

        if (!acc[key]) {
          acc[key] = td;
        }

        if (!acc[key].granularity && td.granularity) {
          acc[key] = td;
        }

        return acc;
      }, {} as Record<string, BaseTimeDimension>)
    ).map(
      (d): [BaseTimeDimension, DateJoinConditionFn] => [
        d,
        (
          dateFrom: string,
          dateTo: string,
          dateField: string,
          _dimensionDateFrom: string,
          _dimensionDateTo: string,
          _isFromStartToEnd?: boolean,
        ) => `${dateField} >= ${this.timeGroupedColumn(granularity, dateFrom)} AND ${dateField} <= ${dateTo}`
      ]
    );
  }

  public rollingWindowDateJoinCondition(
    trailingInterval: string | undefined,
    leadingInterval: string | undefined,
    offset: string | undefined,
  ): [BaseTimeDimension, DateJoinConditionFn][] {
    offset = offset || 'end';
    return Object.values(
      this.timeDimensions.reduce((acc, td) => {
        const key = td.dimension;

        if (!acc[key]) {
          acc[key] = td;
        }

        if (!acc[key].granularity && td.granularity) {
          acc[key] = td;
        }

        return acc;
      }, {} as Record<string, BaseTimeDimension>)
    )
      .map(
        (d): [BaseTimeDimension, DateJoinConditionFn] => [d, (
          dateFrom: string,
          dateTo: string,
          dateField: string,
          _dimensionDateFrom: string,
          _dimensionDateTo: string,
          isFromStartToEnd?: boolean,
        ) => {
          // dateFrom based window
          const conditions: any[] = [];
          if (trailingInterval !== 'unbounded') {
            const startDate = isFromStartToEnd || offset === 'start' ? dateFrom : dateTo;
            const trailingStart = trailingInterval ? this.subtractInterval(startDate, trailingInterval) : startDate;
            const sign = offset === 'start' ? '>=' : '>';
            conditions.push(`${dateField} ${sign} ${trailingStart}`);
          }
          if (leadingInterval !== 'unbounded') {
            const endDate = isFromStartToEnd || offset === 'end' ? dateTo : dateFrom;
            const leadingEnd = leadingInterval ? this.addInterval(endDate, leadingInterval) : endDate;
            const sign = offset === 'end' ? '<=' : '<';
            conditions.push(`${dateField} ${sign} ${leadingEnd}`);
          }
          return conditions.length ? conditions.join(' AND ') : '1 = 1';
        }]
      );
  }

  public subtractInterval(date: string, interval: string): string {
    const intervalStr = this.intervalString(interval);
    return `${date} - interval ${intervalStr}`;
  }

  public addInterval(date: string, interval: string): string {
    const intervalStr = this.intervalString(interval);
    return `${date} + interval ${intervalStr}`;
  }

  // For use in Tesseract
  public supportGeneratedSeriesForCustomTd() {
    return false;
  }

  public intervalString(interval: string): string {
    return `'${interval}'`;
  }

  public addTimestampInterval(timestamp: string, interval: string): string {
    return this.addInterval(timestamp, interval);
  }

  public subtractTimestampInterval(timestamp: string, interval: string): string {
    return this.subtractInterval(timestamp, interval);
  }

  public cumulativeMeasures() {
    return this.measures.filter(m => m.isCumulative());
  }

  public isRolling() {
    return !!this.measures.find(m => (m as any).isRolling()); // TODO
  }

  public simpleQuery() {
    // eslint-disable-next-line prefer-template
    const inlineWhereConditions: any[] = [];
    const commonQuery = this.rewriteInlineWhere(() => this.commonQuery(), inlineWhereConditions);
    if (this.multiStageQuery) {
      return `${commonQuery} ${this.baseWhere(this.allFilters.concat(inlineWhereConditions))}`;
    }
    const query = `${commonQuery} ${this.baseWhere(this.allFilters.concat(inlineWhereConditions))}` +
      this.groupByClause();
    return this.baseHaving(query, this.measureFilters) +
      this.orderBy() +
      this.groupByDimensionLimit();
  }

  /**
   * Returns SQL query string.
   */
  public fullKeyQueryAggregate(): string {
    if (this.from) {
      return this.simpleQuery();
    }
    const {
      multipliedMeasures,
      regularMeasures,
      cumulativeMeasures,
      withQueries,
      multiStageMembers,
    } = this.fullKeyQueryAggregateMeasures();

    if (!multipliedMeasures.length && !cumulativeMeasures.length && !multiStageMembers.length) {
      return this.simpleQuery();
    }

    const renderedWithQueries = withQueries.map(q => this.renderWithQuery(q));

    let toJoin;
    if (this.options.preAggregationQuery) {
      const allRegular = regularMeasures.concat(
        cumulativeMeasures
          .map(
            ([multiplied, measure]) => (multiplied ? null : measure)
          )
          .filter(m => !!m)
      );
      const allMultiplied = multipliedMeasures.concat(
        cumulativeMeasures
          .map(
            ([multiplied, measure]) => (multiplied ? measure : null)
          )
          .filter(m => !!m)
      );
      toJoin = (allRegular.length ? [
        this.withCubeAliasPrefix(
          'main',
          () => this.regularMeasuresSubQuery(allRegular),
        )
      ] : [])
        .concat(
          R.pipe(
            R.groupBy((m: any) => m.cube().name),
            R.toPairs,
            R.map(
              ([keyCubeName, measures]: any) => this.withCubeAliasPrefix(
                `${keyCubeName}_key`,
                () => this.aggregateSubQuery(keyCubeName, measures),
              )
            )
          )(allMultiplied)
        );
    } else {
      toJoin =
        (regularMeasures.length ? [
          this.withCubeAliasPrefix(
            'main',
            () => this.regularMeasuresSubQuery(regularMeasures),
          ),
        ] : [])
          .concat(
            R.pipe(
              R.groupBy((m: any) => m.cube().name),
              R.toPairs,
              R.map(
                ([keyCubeName, measures]: any) => this
                  .withCubeAliasPrefix(
                    `${this.aliasName(keyCubeName)}_key`,
                    () => this.aggregateSubQuery(
                      keyCubeName,
                      measures,
                    )
                  )
              )
            )(multipliedMeasures)
          ).concat(
            R.map(
              ([multiplied, measure]) => this.withCubeAliasPrefix(
                `${this.aliasName(measure.measure.replace('.', '_'))
                }_cumulative`,
                () => this.overTimeSeriesQuery(
                  multiplied
                    ? (measures, filters) => this.aggregateSubQuery(
                      measures[0].cube().name,
                      measures,
                      filters,
                    )
                    : this.regularMeasuresSubQuery.bind(this),
                  measure,
                  false,
                ),
              )
            )(cumulativeMeasures)
            // TODO SELECT *
          ).concat(multiStageMembers.map(m => `SELECT * FROM ${m.alias}`));
    }

    // Move regular measures to multiplied ones if there are same
    // cubes to calculate. Most of the time it'll be much faster to
    // calculate as there will be only single scan per cube.
    if (
      regularMeasures.length &&
      multipliedMeasures.length &&
      !cumulativeMeasures.length
    ) {
      const cubeNames = R.pipe(
        R.map((m: any) => m.cube().name),
        R.uniq,
        R.sortBy(R.identity),
      );
      const regularMeasuresCubes = cubeNames(regularMeasures);
      const multipliedMeasuresCubes = cubeNames(multipliedMeasures);
      if (R.equals(regularMeasuresCubes, multipliedMeasuresCubes)) {
        const measuresList = regularMeasures.concat(multipliedMeasures);
        // We need to use original measures sorting to avoid problems
        // with the query order.
        measuresList.sort((m1, m2) => {
          let i1!: number;
          let i2!: number;
          this.measures.forEach((m, i) => {
            if (m.measure === m1.measure) { i1 = i; }
            if (m.measure === m2.measure) { i2 = i; }
          });
          return i1 - i2;
        });
        toJoin = R.pipe(
          R.groupBy((m: any) => m.cube().name),
          R.toPairs,
          R.map(
            ([keyCubeName, measures]: any) => this.withCubeAliasPrefix(
              `${keyCubeName}_key`,
              () => this.aggregateSubQuery(keyCubeName, measures),
            )
          )
        )(measuresList);
      }
    }

    const multiStageMeasures = R.flatten(multiStageMembers.map(m => m.measures)).map(m => this.newMeasure(m));

    return this.withQueries(this.joinFullKeyQueryAggregate(
      // TODO separate param?
      multipliedMeasures.concat(multiStageMeasures),
      regularMeasures,
      cumulativeMeasures,
      toJoin,
    ), renderedWithQueries);
  }

  public joinFullKeyQueryAggregate(
    multipliedMeasures: BaseMeasure[],
    regularMeasures: BaseMeasure[],
    cumulativeMeasures: Array<[boolean, BaseMeasure]>,
    toJoin: string[],
  ) {
    return this.outerMeasuresJoinFullKeyQueryAggregate(
      multipliedMeasures.concat(regularMeasures).concat(cumulativeMeasures.map(([multiplied, measure]) => measure)),
      this.measures,
      toJoin
    );
  }

  // `any`: members are BaseMeasure / BaseDimension / BaseTimeDimension read uniformly via `.measure` / `.dimension`
  public outerMeasuresJoinFullKeyQueryAggregate(innerMembers: any[], outerMembers: any[], toJoin: string[]) {
    const renderedReferenceContext = {
      renderedReference: (R.pipe as any)(
        R.map((m: any) => {
          const member = m.measure ? m.measure : m.dimension;
          const memberPath = typeof member === 'string'
            ? member
            : this.cubeEvaluator.pathFromArray([m.measure?.originalCubeName ?? m.expressionCubeName, m.expressionName]);
          return [memberPath, m.aliasName()];
        }),
        R.fromPairs,
      )(innerMembers),
    };

    const join = R.drop(1, toJoin)
      .map(
        (q, i) => (this.dimensionAliasNames().length ?
          `INNER JOIN ${this.wrapInParenthesis((q))} ${this.asSyntaxJoin} q_${i + 1} ON ${this.dimensionsJoinCondition(`q_${i}`, `q_${i + 1}`)}` :
          `, ${this.wrapInParenthesis(q)} ${this.asSyntaxJoin} q_${i + 1}`),
      ).join('\n');

    const columnsToSelect = this.evaluateSymbolSqlWithContext(
      () => this.dimensionColumns('q_0').concat(outerMembers.map(m => m.selectColumns())).join(', '),
      renderedReferenceContext,
    );

    const queryHasNoRemapping = this.evaluateSymbolSqlWithContext(
      () => this.dimensionsForSelect().concat(outerMembers).every(r => r.hasNoRemapping()),
      renderedReferenceContext,
    );

    const havingFilters = this.evaluateSymbolSqlWithContext(
      () => this.baseWhere(this.measureFilters),
      renderedReferenceContext,
    );

    // TODO all having filters should be pushed down
    // subQuery dimensions can introduce projection remapping
    if (
      toJoin.length === 1 &&
      this.measureFilters.length === 0 &&
      outerMembers.filter(m => m.expression).length === 0 &&
      queryHasNoRemapping
    ) {
      return `${toJoin[0].replace(/^SELECT/, `SELECT ${this.topLimit()}`)} ${this.orderBy()}${this.groupByDimensionLimit()}`;
    }

    return `SELECT ${this.topLimit()}${columnsToSelect} FROM ${this.wrapInParenthesis(toJoin[0])} ${this.asSyntaxJoin} q_0 ${join}${havingFilters}${this.orderBy()}${this.groupByDimensionLimit()}`;
  }

  public wrapInParenthesis(select: string): string {
    return select.trim().match(/^[a-zA-Z0-9_\-`".*]+$/i) ? select : `(${select})`;
  }

  public withQueries(select: string, withQueries: { alias: string, query: string }[]): string {
    if (!withQueries || !withQueries.length) {
      return select;
    }
    // TODO escape alias
    return `WITH\n${withQueries.map(q => `${q.alias} AS (${q.query})`).join(',\n')}\n${select}`;
  }

  public fullKeyQueryAggregateMeasures(context?: MeasureCollectionContext) {
    const measureToHierarchy = this.collectRootMeasureToHierarchy(context);
    const allMemberChildren = this.collectAllMemberChildren(context);
    const memberToIsMultiStage = this.collectAllMultiStageMembers(allMemberChildren);

    const hasMultiStageMembersCache: Record<string, boolean> = {};
    const hasMultiStageMembers = (m: string): boolean => {
      if (memberToIsMultiStage[m]) {
        return true;
      }
      if (!(m in hasMultiStageMembersCache)) {
        hasMultiStageMembersCache[m] = allMemberChildren[m]?.some(c => hasMultiStageMembers(c)) || false;
      }
      return hasMultiStageMembersCache[m];
    };

    const measuresToRender = (multiplied: boolean, cumulative: boolean) => (R.pipe as any)(
      R.values,
      R.flatten,
      R.filter(
        (m: any) => m.multiplied === multiplied && this.newMeasure(m.measure).isCumulative() === cumulative && !hasMultiStageMembers(m.measure)
      ),
      R.map((m: any) => m.measure),
      R.uniq,
      R.map((m: any) => this.newMeasure(m))
    );

    const multipliedMeasures: BaseMeasure[] = measuresToRender(true, false)(measureToHierarchy);
    const regularMeasures: BaseMeasure[] = measuresToRender(false, false)(measureToHierarchy);
    const cumulativeMeasures: R.KeyValuePair<any, BaseMeasure>[] =
      (R.pipe as any)(
        R.map((multiplied: any) => R.xprod([multiplied], measuresToRender(multiplied, true)(measureToHierarchy))),
        R.unnest
      )([false, true]);
    const withQueries: any[] = [];
    const withQueriesMemo = new Map();
    const multiStageMembers = R.uniq(
      this.allMembersConcat(false)
        // TODO boolean logic filter support
        .reduce((acc, m) => {
          if (m.isMemberExpression) {
            let refMemberPath!: string;
            this.evaluateSql(m.cube().name, m.definition().sql, {
              sqlResolveFn: (_symbol: unknown, cube: string, prop: string) => {
                const path = this.cubeEvaluator.pathFromArray([cube, prop]);
                refMemberPath = path;
                // We don't need real SQL here, so just returning something.
                return path;
              }
            });

            if (hasMultiStageMembers(refMemberPath)) {
              acc.push(refMemberPath);
            }
          } else if (m.expressionPath && hasMultiStageMembers(m.expressionPath())) {
            acc.push(m.expressionPath());
          }

          return acc;
        }, [] as any[])
    ).map(m => this.multiStageWithQueries(
      m,
      {
        dimensions: this.dimensions.map(d => d.dimension),
        multiStageDimensions: this.dimensions.map(d => d.dimension),
        // TODO accessing timeDimensions directly from options might miss some processing logic
        timeDimensions: this.options.timeDimensions || [],
        multiStageTimeDimensions: (this.options.timeDimensions || []).filter(td => !!td.granularity),
        // TODO accessing filters directly from options might miss some processing logic
        filters: this.options.filters || [],
        segments: this.options.segments || [],
      },
      allMemberChildren,
      withQueries,
      withQueriesMemo
    ));
    const usedWithQueries: Record<string, any> = {};
    multiStageMembers.forEach(m => this.collectUsedWithQueries(usedWithQueries, m));

    return {
      multipliedMeasures,
      regularMeasures,
      cumulativeMeasures,
      multiStageMembers,
      withQueries: withQueries.filter(q => usedWithQueries[q.alias])
    };
  }

  public collectAllMemberChildren(context: MeasureCollectionContext | undefined): Record<string, string[]> {
    return this.collectFromMembers(
      false,
      (fn) => {
        const memberChildren: Record<string, any> = {};
        this.evaluateSymbolSqlWithContext(
          fn,
          { ...context, memberChildren },
        );
        return memberChildren;
      },
      context ? ['collectAllMemberChildren', JSON.stringify(context)] : 'collectAllMemberChildren',
    ).reduce((a: Record<string, string[]>, b: Record<string, string[]>) => ({ ...a, ...b }), {});
  }

  public collectAllMultiStageMembers(allMemberChildren: Record<string, string[]>): Record<string, boolean> {
    const allMembers = R.uniq(R.flatten(Object.keys(allMemberChildren).map(k => [k].concat(allMemberChildren[k]))));
    return R.fromPairs(allMembers.map((m): [string, boolean] => {
      // When `m` is coming from `collectAllMemberChildren`, it can contain `granularities.customGranularityName` in path
      // And it would mess up with join hints detection
      const trimmedPath = this
        .cubeEvaluator
        .parsePathAnyType(m)
        .slice(0, 2)
        .join('.');
      return [m, this.memberInstanceByPath(trimmedPath).isMultiStage()];
    }));
  }

  public memberInstanceByPath(m: string) {
    let member;
    if (!member && this.cubeEvaluator.isMeasure(m)) {
      member = this.newMeasure(m);
    }
    if (!member && this.cubeEvaluator.isDimension(m)) {
      member = this.newDimension(m);
    }
    if (!member && this.cubeEvaluator.isSegment(m)) {
      member = this.newSegment(m);
    }
    if (!member) {
      throw new Error(`Can't resolve '${m}'`);
    }
    return member;
  }

  /**
   * `memo` maps a member to the `[queryContext, subQuery]` pairs already walked
   * for it. Each level visits its children twice, so without it a chain of N
   * multi-stage members costs 2^N calls.
   */
  public multiStageWithQueries(
    member: string,
    queryContext: MultiStageQueryContext,
    memberChildren: Record<string, string[]>,
    withQueries: MultiStageWithQuery[],
    memo: Map<string, [MultiStageQueryContext, MultiStageWithQuery][]> = new Map(),
  ): MultiStageWithQuery {
    const memberMemo = memo.get(member) || [];
    memo.set(member, memberMemo);
    const memoized = memberMemo.find(([context]) => R.equals(context, queryContext));
    if (memoized) {
      return memoized[1];
    }
    const subQuery = this.multiStageWithQueriesUncached(member, queryContext, memberChildren, withQueries, memo);
    memberMemo.push([queryContext, subQuery]);
    return subQuery;
  }

  public multiStageWithQueriesUncached(
    member: string,
    queryContext: MultiStageQueryContext,
    memberChildren: Record<string, string[]>,
    withQueries: MultiStageWithQuery[],
    memo: Map<string, [MultiStageQueryContext, MultiStageWithQuery][]>,
  ): MultiStageWithQuery {
    // TODO calculate based on remove_filter in future
    const wouldNodeApplyFilters = !memberChildren[member];
    let memberFrom = memberChildren[member]
      ?.map((child: string) => this.multiStageWithQueries(child, this.childrenMultiStageContext(member, queryContext), memberChildren, withQueries, memo));
    const unionFromDimensions = memberFrom ? R.uniq(R.flatten(memberFrom.map(f => f.dimensions))) : queryContext.dimensions;
    const unionDimensionsContext = { ...queryContext, dimensions: unionFromDimensions.filter(d => !this.newDimension(d).isMultiStage()) };
    memberFrom = memberChildren[member] &&
      R.uniqBy(
        (f: MultiStageWithQuery) => f.alias,
        memberChildren[member].map((child: string) => this.multiStageWithQueries(child, this.childrenMultiStageContext(member, unionDimensionsContext), memberChildren, withQueries, memo))
      );
    const selfContext = this.selfMultiStageContext(member, queryContext, wouldNodeApplyFilters);
    const subQuery: MultiStageWithQuery = {
      ...selfContext,
      ...(this.cubeEvaluator.isMeasure(member) ? { measures: [member] } : { measures: [], dimensions: R.uniq(selfContext.dimensions.concat(member)) }),
      memberFrom,
    };

    const foundWith = withQueries.find(({ alias, ...q }) => R.equals(subQuery, q));

    if (foundWith) {
      return foundWith;
    }

    subQuery.alias = `cte_${withQueries.length}`;

    withQueries.push(subQuery);

    return subQuery;
  }

  // `any`: `alias` is assigned after the CTE is built, so MultiStageWithQuery keeps it optional
  public collectUsedWithQueries(usedQueries: Record<string, boolean>, member: any) {
    usedQueries[member.alias] = true;
    member.memberFrom?.forEach((m: MultiStageWithQuery) => this.collectUsedWithQueries(usedQueries, m));
  }

  public childrenMultiStageContext(memberPath: string, queryContext: MultiStageQueryContext): MultiStageQueryContext {
    let member;
    if (this.cubeEvaluator.isMeasure(memberPath)) {
      member = this.newMeasure(memberPath);
    } else if (this.cubeEvaluator.isDimension(memberPath)) {
      member = this.newDimension(memberPath);
    }
    const memberDef = member!.definition();
    // TODO can addGroupBy replaced by something else?
    if (memberDef.addGroupByReferences) {
      const dims = memberDef.addGroupByReferences.reduce((acc: string[], cur: string) => {
        const pathArr = cur.split('.');
        // addGroupBy may include time dimension with granularity
        // But we don't need it as time dimension
        if (pathArr.length > 2) {
          pathArr.splice(2, 0, 'granularities');
          acc.push(pathArr.join('.'));
        } else {
          acc.push(cur);
        }
        return acc;
      }, []);
      queryContext = {
        ...queryContext,
        dimensions: R.uniq(queryContext.dimensions.concat(dims)),
      };
    }
    if (memberDef.timeShiftReferences?.length) {
      let { commonTimeShift } = queryContext;
      const timeShifts = queryContext.timeShifts || {};
      const memberOfCube = !this.cubeEvaluator.cubeFromPath(memberPath).isView;

      if (memberDef.timeShiftReferences.length === 1 && !memberDef.timeShiftReferences[0].timeDimension) {
        const timeShift = memberDef.timeShiftReferences[0];
        // We avoid view's timeshift evaluation as there will be another round of underlying cube's member evaluation
        if (memberOfCube) {
          commonTimeShift = timeShift.type === 'next' ? this.negateInterval(timeShift.interval) : timeShift.interval;
        }
      } else if (memberOfCube) {
        // We avoid view's timeshift evaluation as there will be another round of underlying cube's member evaluation
        // `any`: TimeShiftDefinitionReference has optional timeDimension / interval, read unguarded here
        memberDef.timeShiftReferences.forEach((r: any) => {
          timeShifts[r.timeDimension] = r.type === 'next' ? this.negateInterval(r.interval) : r.interval;
        });
      }

      queryContext = {
        ...queryContext,
        commonTimeShift,
        timeShifts,
      };
    }
    queryContext = {
      ...queryContext,
      // TODO can't remove filters from OR expression
      filters: this.keepFilters(queryContext.filters, filterMember => filterMember !== memberPath),
    };
    return queryContext;
  }

  public selfMultiStageContext(memberPath: string, queryContext: MultiStageQueryContext, wouldNodeApplyFilters: boolean): MultiStageQueryContext {
    let member;
    if (this.cubeEvaluator.isMeasure(memberPath)) {
      member = this.newMeasure(memberPath);
    } else if (this.cubeEvaluator.isDimension(memberPath)) {
      member = this.newDimension(memberPath);
      // TODO is it right place to replace context?
      // if (member.definition().type === 'rank') {
      //   queryContext = unionDimensionsContext;
      // }
    }
    const memberDef = member!.definition();
    if (memberDef.reduceByReferences) {
      queryContext = {
        ...queryContext,
        multiStageDimensions: R.difference(queryContext.multiStageDimensions, memberDef.reduceByReferences),
        multiStageTimeDimensions: queryContext.multiStageTimeDimensions.filter(td => memberDef.reduceByReferences.indexOf(td.dimension) === -1),
        // dimensions: R.uniq(queryContext.dimensions.concat(memberDef.reduceByReferences))
      };
    }
    if (memberDef.groupByReferences) {
      queryContext = {
        ...queryContext,
        multiStageDimensions: R.intersection(queryContext.multiStageDimensions, memberDef.groupByReferences),
        multiStageTimeDimensions: queryContext.multiStageTimeDimensions.filter(td => memberDef.groupByReferences.indexOf(td.dimension) !== -1),
      };
    }
    if (!wouldNodeApplyFilters) {
      queryContext = {
        ...queryContext,
        // TODO make it same way as keepFilters
        timeDimensions: queryContext.timeDimensions.map(td => ({ ...td, dateRange: undefined })),
        // TODO keep segments related to this multistage (if applicable)
        segments: [],
        filters: this.keepFilters(queryContext.filters, filterMember => filterMember === memberPath),
      };
    } else {
      queryContext = {
        ...queryContext,
        // TODO remove not related segments
        // segments: queryContext.segments,
        filters: this.keepFilters(queryContext.filters, filterMember => !this.memberInstanceByPath(filterMember).isMultiStage()),
      };
    }
    return queryContext;
  }

  // `any`: memberFrom is optional and the body relies on `fromSubQuery &&` implying it is set,
  // which TS can't correlate; the item lambdas below are typed
  public renderWithQuery(withQuery: any) {
    const fromMeasures = withQuery.memberFrom && R.uniq(R.flatten(withQuery.memberFrom.map((f: MultiStageWithQuery) => f.measures)));
    // TODO get rid of this multiStage filter
    const fromDimensions = withQuery.memberFrom && R.uniq(R.flatten(withQuery.memberFrom.map((f: MultiStageWithQuery) => f.dimensions)));
    const fromTimeDimensions = withQuery.memberFrom && R.uniq(R.flatten(
      withQuery.memberFrom.map((f: MultiStageWithQuery) => (f.timeDimensions || []).map(td => ({ ...td, dateRange: undefined })))
    ));
    const renderedReferenceContext = {
      renderedReference: withQuery.memberFrom && R.fromPairs(
        R.unnest(withQuery.memberFrom.map((from: MultiStageWithQuery) => from.measures.map((m): (string | null)[] => {
          const measure = this.newMeasure(m);
          return [m, measure.aliasName()];
        }).concat(from.dimensions.map(m => {
          const member = this.newDimension(m);
          // In case of request coming from the SQL API, member could be expression-based
          const mPath = typeof m === 'string' ? m : this.cubeEvaluator.pathFromArray([m.cubeName, m.name]);
          return [mPath, member.aliasName()];
        })).concat(from.timeDimensions.map(m => {
          const member = this.newTimeDimension(m);
          return member.granularity ? [`${member.dimension}.${member.granularity}`, member.aliasName()] : [];
        }))))
      ),
      commonTimeShift: withQuery.commonTimeShift,
      timeShifts: withQuery.timeShifts,
    };

    const fromSubQuery = fromMeasures && this.newSubQuery({
      measures: fromMeasures,
      // TODO get rid of this multiStage filter
      dimensions: fromDimensions, // .filter(d => !this.newDimension(d).isMultiStage()),
      timeDimensions: fromTimeDimensions,
      multiStageDimensions: withQuery.multiStageDimensions,
      multiStageTimeDimensions: withQuery.multiStageTimeDimensions,
      filters: withQuery.filters,
      // Propagate SQL API member aliases so dimension columns produced by this stage
      // match how the outer aggregate (and renderedReference) reference them. Without it
      // the stage names columns with full internal aliases while the consumer references
      // them by memberToAlias, producing `invalid identifier` errors.
      memberToAlias: this.options.memberToAlias,
      // TODO do we need it?
      multiStageQuery: true, // !!fromDimensions.find(d => this.newDimension(d).isMultiStage())
      disableExternalPreAggregations: true,
      subQueryFilters: this.options.subQueryFilters,
      subQueryDimensionPath: this.options.subQueryDimensionPath,
    });

    const measures = fromSubQuery && fromMeasures.map((m: string) => fromSubQuery.newMeasure(m));
    // TODO get rid of this multiStage filter
    const multiStageDimensions = fromSubQuery && fromDimensions.map((m: QueryMember) => fromSubQuery.newDimension(m))
      .filter((d: BaseDimension) => d.isMultiStage());
    const multiStageTimeDimensions = fromSubQuery && fromTimeDimensions.map((m: QueryTimeDimension) => fromSubQuery.newTimeDimension(m))
      .filter((d: BaseTimeDimension) => d.isMultiStage());
    // TODO not working yet
    const membersToSelect = measures?.concat(multiStageDimensions).concat(multiStageTimeDimensions);
    const select = fromSubQuery && fromSubQuery.outerMeasuresJoinFullKeyQueryAggregate(
      membersToSelect,
      membersToSelect,
      withQuery.memberFrom.map((f: MultiStageWithQuery) => f.alias),
    );
    const fromSql = select && this.wrapInParenthesis(select);

    const subQueryOptions = {
      measures: withQuery.measures,
      dimensions: withQuery.dimensions,
      timeDimensions: withQuery.timeDimensions,
      multiStageDimensions: withQuery.multiStageDimensions,
      multiStageTimeDimensions: withQuery.multiStageTimeDimensions,
      filters: withQuery.filters,
      segments: withQuery.segments,
      // See note above: keep member aliases consistent across multi-stage CTEs.
      memberToAlias: this.options.memberToAlias,
      from: fromSql && {
        sql: fromSql,
        alias: `${withQuery.alias}_join`,
      },
      // TODO condition should something else instead of rank
      multiStageQuery: !!withQuery.measures.find((d: string) => {
        const { type } = this.newMeasure(d).definition();
        return type === 'rank' || CubeSymbols.isCalculatedMeasureType(type);
      }),
      disableExternalPreAggregations: true,
      subQueryFilters: this.options.subQueryFilters,
      subQueryDimensionPath: this.options.subQueryDimensionPath,
    };
    const subQuery = this.newSubQuery(subQueryOptions);

    if (!subQuery.from) {
      const allSubQueryMembers = R.flatten(subQuery.collectFromMembers(false, subQuery.collectMemberNamesFor.bind(subQuery), 'collectMemberNamesFor'));
      const multiStageMember = allSubQueryMembers.find(m => this.memberInstanceByPath(m).isMultiStage());
      if (multiStageMember) {
        throw new Error(`Multi stage member '${multiStageMember}' lacks FROM clause in sub query: ${JSON.stringify(subQueryOptions)}`);
      }
    }

    return {
      query: subQuery.evaluateSymbolSqlWithContext(
        () => subQuery.buildParamAnnotatedSql(),
        renderedReferenceContext,
      ),
      alias: withQuery.alias
    };
  }

  public dimensionsJoinCondition(leftAlias: string, rightAlias: string) {
    const dimensionAliases = this.dimensionAliasNames();
    if (!dimensionAliases.length) {
      return '1 = 1';
    }
    return dimensionAliases
      .map(alias => `(${leftAlias}.${alias} = ${rightAlias}.${alias} OR (${leftAlias}.${alias} IS NULL AND ${rightAlias}.${alias} IS NULL))`)
      .join(' AND ');
  }

  public baseWhere(filters: FilterToWhere[]) {
    const filterClause = filters.map(t => t.filterToWhere()).filter(R.identity).map(f => `(${f})`);
    return filterClause.length ? ` WHERE ${filterClause.join(' AND ')}` : '';
  }

  public baseHaving(query: string, filters: FilterToWhere[]) {
    const filterClause = filters.map(t => t.filterToWhere()).filter(R.identity).map(f => `(${f})`);
    return filterClause.length ? query + ` HAVING ${filterClause.join(' AND ')}` : query;
  }

  public timeStampInClientTz(dateParam: string) {
    return this.convertTz(dateParam);
  }

  public granularityHierarchies() {
    return this.cacheValue(
      // If time dimension custom granularity in data model is defined without
      // timezone information they are treated in query timezone.
      // Because of that it's not possible to correctly precalculate
      // granularities hierarchies on startup as they are specific for each timezone.
      ['granularityHierarchies', this.timezone],
      () => {
        // Mutating a single accumulator object instead of repeatedly spreading
        // it keeps this O(n) in the number of dimensions/granularities. The
        // previous `{ ...acc, ... }` approach copied the whole accumulator on
        // every iteration, making it O(n^2) and extremely slow on large models.
        const hierarchies: Record<string, any> = {};
        const standardGranularityNames = R.keys(standardGranularitiesParents);

        for (const cube of R.keys(this.cubeEvaluator.evaluatedCubes)) {
          const timeDimensions = this.cubeEvaluator.timeDimensionsForCube(cube);

          for (const tdName of Object.keys(timeDimensions)) {
            const td = timeDimensions[tdName];
            const dimensionKey = `${cube}.${tdName}`;

            // constructing standard granularities for time dimension
            for (const gr of standardGranularityNames) {
              hierarchies[`${dimensionKey}.${gr}`] = standardGranularitiesParents[gr];
            }

            // If we have custom granularities in time dimension
            if (td.granularities) {
              for (const granularityName of Object.keys(td.granularities)) {
                const granularity = this.cubeEvaluator.resolveGranularity([cube, tdName, 'granularities', granularityName]);

                // A granularity that only overrides the SQL of its time dimension has no
                // interval to derive a hierarchy from. Such a granularity can only be
                // matched by a rollup declaring it by name, which is what a missing
                // hierarchy entry already means.
                // An unresolvable granularity is a different matter and keeps
                // reporting itself from the constructor below.
                if (!granularity || granularity.interval) {
                  const grObj = new Granularity(this, { dimension: dimensionKey, granularity: granularityName });
                  hierarchies[`${dimensionKey}.${granularityName}`] = [
                    granularityName,
                    ...standardGranularitiesParents[grObj.minGranularity()],
                  ];
                }
              }
            }
          }
        }

        return hierarchies;
      },
    );
  }

  public granularityParentHierarchy(granularity: string): string[] {
    return standardGranularitiesParents[granularity];
  }

  public minGranularity(granularityA: string, granularityB: string | null | undefined): string;

  public minGranularity(granularityA: string | null | undefined, granularityB: string): string;

  public minGranularity(granularityA: string | null | undefined, granularityB: string | null | undefined): string | null | undefined;

  public minGranularity(granularityA: string | null | undefined, granularityB: string | null | undefined): string | null | undefined {
    if (!granularityA) {
      return granularityB;
    }
    if (!granularityB) {
      return granularityA;
    }
    if (granularityA === granularityB) {
      return granularityA;
    }
    const aHierarchy = R.reverse(this.granularityParentHierarchy(granularityA));
    const bHierarchy = R.reverse(this.granularityParentHierarchy(granularityB));
    let lastIndex = Math.max(
      aHierarchy.findIndex((g, i) => g !== bHierarchy[i]),
      bHierarchy.findIndex((g, i) => g !== aHierarchy[i])
    );
    if (lastIndex === -1 && aHierarchy.length === bHierarchy.length) {
      lastIndex = aHierarchy.length - 1;
    }
    if (lastIndex <= 0) {
      throw new Error(`Can't find common parent for '${granularityA}' and '${granularityB}'`);
    }
    return aHierarchy[lastIndex - 1];
  }

  public overTimeSeriesQuery(
    baseQueryFn: (measures: BaseMeasure[], filters: FilterToWhere[], ...rest: unknown[]) => string,
    cumulativeMeasure: BaseMeasure,
    fromRollup: boolean
  ) {
    const dateJoinCondition = cumulativeMeasure.dateJoinCondition() as [BaseTimeDimension, DateJoinConditionFn][];
    const uniqDateJoinCondition = R.uniqBy((djc: any) => djc[0].dimension, dateJoinCondition);
    const cumulativeMeasures = [cumulativeMeasure];
    if (!this.timeDimensions.find(d => d.granularity)) {
      const filters = (this.segments as any[])
        .concat(this.filters)
        .concat(this.dateFromStartToEndConditionSql(
          // If the same time dimension is passed more than once, no need to build the same
          // filter condition again and again. Different granularities don't play role here,
          // as rollingWindow.granularity is used for filtering.
          uniqDateJoinCondition,
          fromRollup,
          false
        ));
      return baseQueryFn(cumulativeMeasures, filters, false);
    }

    if (this.timeDimensions.filter(d => !d.dateRange && d.granularity).length > 0) {
      throw new UserError('Time series queries without dateRange aren\'t supported');
    }

    // We can't do meaningful query if few time dimensions with different ranges passed,
    // it won't be possible to join them together without losing some rows.
    const rangedTimeDimensions = this.timeDimensions.filter(d => d.dateRange && d.granularity);
    const uniqTimeDimensionWithRanges = R.uniqBy(d => d.dateRange, rangedTimeDimensions);
    if (uniqTimeDimensionWithRanges.length > 1) {
      throw new Error('Can\'t build query for time dimensions with different date ranges');
    }

    // We need to generate time series table for the lowest granularity among all time dimensions
    const [dateSeriesDimension, dateSeriesGranularity] = this.timeDimensions.filter(d => d.granularity)
      .reduce<any[]>(([prevDim, prevGran], d) => {
        const mg = this.minGranularity(prevGran, d.resolvedGranularity());
        if (mg === d.resolvedGranularity()) {
          return [d, mg];
        }
        return [prevDim, mg];
      }, [null, null]);

    const dateSeriesSql = this.dateSeriesSql(dateSeriesDimension);

    // If the same time dimension is passed more than once, no need to build the same
    // filter condition again and again. Different granularities don't play role here,
    // as rollingWindow.granularity is used for filtering.
    const filters = (this.segments as any[])
      .concat(this.filters)
      .concat(this.dateFromStartToEndConditionSql(
        uniqDateJoinCondition,
        fromRollup,
        true
      ));
    const baseQuery = this.groupedUngroupedSelect(
      () => baseQueryFn(cumulativeMeasures, filters),
      cumulativeMeasure.shouldUngroupForCumulative(),
      !cumulativeMeasure.shouldUngroupForCumulative() && this.minGranularity(
        cumulativeMeasure.windowGranularity(),
        dateSeriesGranularity
      ) || undefined
    );
    const baseQueryAlias = this.cubeAlias('base');
    const dateJoinConditionSql =
      dateJoinCondition.map(
        ([d, f]: [BaseTimeDimension, DateJoinConditionFn]) => f(
          // Time-series table is generated differently in different dialects,
          // but some dialects (like BigQuery) require strict date types and can not automatically convert
          // between date and timestamp for comparisons, at the same time, time dimensions are expected to be
          // timestamps, so we need to align types for join conditions/comparisons.
          // But we can't do it here, as it would break interval maths used in some types of
          // rolling window join conditions in some dialects (like Redshift), so we need to
          // do casts granularly in rolling window join conditions functions.
          `${d.dateSeriesAliasName()}.${this.escapeColumnName('date_from')}`,
          `${d.dateSeriesAliasName()}.${this.escapeColumnName('date_to')}`,
          `${baseQueryAlias}.${d.aliasName()}`,
          `'${d.dateFromFormatted()}'`,
          `'${d.dateToFormatted()}'`
        )
      ).join(' AND ');

    return this.overTimeSeriesSelect(
      cumulativeMeasures,
      dateSeriesSql,
      baseQuery,
      dateJoinConditionSql,
      baseQueryAlias,
      dateSeriesDimension.granularity,
    );
  }

  public overTimeSeriesSelect(
    cumulativeMeasures: BaseMeasure[],
    dateSeriesSql: string,
    baseQuery: string,
    dateJoinConditionSql: string,
    baseQueryAlias: string,
    dateSeriesGranularity?: string
  ) {
    const forSelect = this.overTimeSeriesForSelect(cumulativeMeasures, dateSeriesGranularity);
    return `SELECT ${forSelect} FROM ${dateSeriesSql}` +
      ` LEFT JOIN (${baseQuery}) ${this.asSyntaxJoin} ${baseQueryAlias} ON ${dateJoinConditionSql}` +
      this.groupByClause();
  }

  public overTimeSeriesForSelect(cumulativeMeasures: BaseMeasure[], dateSeriesGranularity?: string) {
    return this.dimensions
      .map<any>(s => s.cumulativeSelectColumns())
      .concat(this.timeDimensions.map(d => d.dateSeriesSelectColumn(null, dateSeriesGranularity)))
      .concat(cumulativeMeasures.map(s => s.cumulativeSelectColumns()))
      .filter(c => !!c)
      .join(', ');
  }

  /**
   * BigQuery has strict date type and can not automatically convert between date
   * and timestamp, so we override dateFromStartToEndConditionSql() in BigQuery Dialect
   */
  protected dateFromStartToEndConditionSql(
    dateJoinCondition: [BaseTimeDimension, DateJoinConditionFn][],
    fromRollup: boolean,
    isFromStartToEnd: boolean
  ): FilterToWhere[] {
    return dateJoinCondition.map(
      // TODO Consider adding strict definitions of local and UTC time type
      ([d, f]) => ({
        filterToWhere: () => {
          const timeSeries = d.timeSeries();
          return f(
            isFromStartToEnd ?
              this.dateTimeCast(this.paramAllocator.allocateParam(timeSeries[0][0])) :
              `${this.timeStampInClientTz(d.dateFromParam())}`,
            isFromStartToEnd ?
              this.dateTimeCast(this.paramAllocator.allocateParam(timeSeries[timeSeries.length - 1][1])) :
              `${this.timeStampInClientTz(d.dateToParam())}`,
            `${fromRollup ? this.dimensionSql(d) : d.convertedToTz()}`,
            `${this.timeStampInClientTz(d.dateFromParam())}`,
            `${this.timeStampInClientTz(d.dateToParam())}`,
            isFromStartToEnd
          );
        }
      })
    );
  }

  public dateSeriesSql(timeDimension: BaseTimeDimension): string {
    const seriesSql = timeDimension.isEmptyTimeSeries() ?
      `SELECT * FROM (${this.seriesSql(timeDimension)}) ${this.asSyntaxTable} empty_series WHERE 1 = 0` :
      this.seriesSql(timeDimension);
    return `(${seriesSql}) ${this.asSyntaxTable} ${timeDimension.dateSeriesAliasName()}`;
  }

  /**
   * BigQuery has strict date type and can not automatically convert between date
   * and timestamp, so we override seriesSql() in BigQuery Dialect
   */
  public seriesSql(timeDimension: BaseTimeDimension): string {
    const values = timeDimension.timeSeries().map(
      ([from, to]) => `('${from}', '${to}')`
    );
    return `SELECT ${this.dateTimeCast('date_from')} as ${this.escapeColumnName('date_from')}, ${this.dateTimeCast('date_to')} as ${this.escapeColumnName('date_to')} FROM (VALUES ${values}) ${this.asSyntaxTable} dates (date_from, date_to)`;
  }

  public timeStampParam(timeDimension: BaseDimension | BaseTimeDimension): string {
    return timeDimension.dateFieldType() === 'string' ? '?' : this.timeStampCast('?');
  }

  public timeRangeFilter(dimensionSql: string, fromTimeStampParam: string, toTimeStampParam: string) {
    return `${dimensionSql} >= ${fromTimeStampParam} AND ${dimensionSql} <= ${toTimeStampParam}`;
  }

  public timeNotInRangeFilter(dimensionSql: string, fromTimeStampParam: string, toTimeStampParam: string) {
    return `${dimensionSql} < ${fromTimeStampParam} OR ${dimensionSql} > ${toTimeStampParam}`;
  }

  public beforeDateFilter(dimensionSql: string, timeStampParam: string) {
    return `${dimensionSql} < ${timeStampParam}`;
  }

  public beforeOrOnDateFilter(dimensionSql: string, timeStampParam: string) {
    return `${dimensionSql} <= ${timeStampParam}`;
  }

  public afterDateFilter(dimensionSql: string, timeStampParam: string) {
    return `${dimensionSql} > ${timeStampParam}`;
  }

  public afterOrOnDateFilter(dimensionSql: string, timeStampParam: string) {
    return `${dimensionSql} >= ${timeStampParam}`;
  }

  public timeStampCast(value: string) {
    return `${value}::timestamptz`;
  }

  public dateTimeCast(value: string) {
    return `${value}::timestamp`;
  }

  /**
   * Converts the input interval (e.g. "2 years", "3 months", "5 days")
   * into a format compatible with the target SQL dialect.
   * Also returns the minimal time unit required (e.g. for use in DATEDIFF).
   *
   * Returns a tuple: (formatted interval, minimal time unit)
   */
  public intervalAndMinimalTimeUnit(interval: string) {
    const minGranularity = this.diffTimeUnitForInterval(interval);
    return [interval, minGranularity];
  }

  public commonQuery() {
    return `SELECT${this.topLimit()}
      ${this.baseSelect()}
    FROM
      ${this.query()}`;
  }

  public dimensionOnlyMeasureToHierarchy(context: MeasureCollectionContext | undefined, m: BaseMeasure) {
    const measureName = typeof m.measure === 'string' ? m.measure : `${m.measure.cubeName}.${m.measure.name}`;
    const memberNamesForMeasure = this.collectFrom(
      [m],
      this.collectMemberNamesFor.bind(this),
      context ? ['collectMemberNamesFor', JSON.stringify(context)] : 'collectMemberNamesFor',
      this.queryCache
    );
    const cubeNamesForMeasure = R.pipe(
      R.map((member: any) => this.memberInstanceByPath(member)),
      // collectMemberNamesFor can return both view.dim and cube.dim
      R.filter((member: any) => member.definition().ownedByCube),
      R.map((member: any) => member.cube().name),
      // Single member expression can reference multiple dimensions from same cube
      R.uniq,
    )(
      memberNamesForMeasure
    );

    let cubeNameToAttach;
    switch (cubeNamesForMeasure.length) {
      case 0:
        // For zero reference measure there's nothing to derive info about measure from
        // So it assume that it's a regular measure, and it will be evaluated on top of join tree
        return [measureName, [{
          multiplied: false,
          measure: m.measure,
        }]];
      case 1:
        [cubeNameToAttach] = cubeNamesForMeasure;
        break;
      default: {
        if (cubeNamesForMeasure.some(cubeName => this.multipliedJoinRowResult(cubeName))) {
          throw new Error(`Dimension-only measure ${measureName} references cubes (${cubeNamesForMeasure}) that lead to row multiplication. Please rewrite it using sub query.`);
        }
        // Dimensions from several cubes, but none of them is on the multiplied
        // side of a join - safe to evaluate the expression on top of join tree
        return [measureName, [{
          multiplied: false,
          measure: m.measure,
        }]];
      }
    }

    const multiplied = this.multipliedJoinRowResult(cubeNameToAttach) || false;

    const attachedMeasure = {
      ...m.measure,
      originalCubeName: m.measure.cubeName,
      cubeName: cubeNameToAttach
    };

    return [measureName, [{
      multiplied,
      measure: attachedMeasure,
    }]];
  }

  public collectRootMeasureToHierarchy(context: MeasureCollectionContext | undefined): Record<string, MeasureHierarchyItem[]> {
    const notAddedMeasureFilters = R.flatten(this.measureFilters.map(f => f.getMembers()))
      .filter(f => R.none(m => m.measure === f.measure, this.measures));

    return R.fromPairs((this.measures as any[]).concat(notAddedMeasureFilters).map((m): any => {
      const collectedMeasures = this.collectFrom(
        [m],
        this.collectMultipliedMeasures(context),
        context ? ['collectMultipliedMeasures', JSON.stringify(context)] : 'collectMultipliedMeasures',
        this.queryCache
      );
      if (m.expressionName && !collectedMeasures.length && !m.isMemberExpression) {
        throw new UserError(`Subquery measure ${m.expressionName} should reference at least one member`);
      }

      if (collectedMeasures.length === 0 && m.isMemberExpression) {
        // `m` is member expression measure, but does not reference any other measure
        // Consider this dimensions-only measure. This can happen at least in 2 cases:
        // 1. Ad-hoc aggregation over dimension: SELECT MAX(dim) FROM cube
        // 2. Ungrouped query with SQL pushdown will render every column as measure: SELECT dim1 FROM cube WHERE LOWER(dim2) = 'foo';
        // Measures like this needs a special treatment to attach them to cube and decide if they are multiplied or not
        // This would return measure object in `measure`, not path
        // TODO return measure object for every measure
        return this.dimensionOnlyMeasureToHierarchy(context, m);
      }

      let measureKey;
      if (typeof m.measure === 'string') {
        measureKey = m.measure;
      } else if (m.isMemberExpression) {
        // TODO expressionName vs definition?
        measureKey = m.expressionName;
      } else {
        measureKey = `${m.measure.cubeName}.${m.measure.name}`;
      }
      return [measureKey, collectedMeasures];
    }));
  }

  public query() {
    return this.from && this.joinSql([this.from]) || this.joinQuery(this.join!, this.subQueryDimensions);
  }

  public rewriteInlineCubeSql(cube: string, isLeftJoinCondition?: boolean): [string, string, string?] {
    const sql = this.cubeSql(cube);
    const cubeAlias = this.cubeAlias(cube);
    if (
      this.cubeEvaluator.cubeFromPath(cube).rewriteQueries
    ) {
      // TODO params independent sql caching
      const parser = this.queryCache.cache(['SqlParser', sql], () => new SqlParser(sql));
      if (parser.isSimpleAsteriskQuery()) {
        const conditions = parser.extractWhereConditions(cubeAlias);
        if (!isLeftJoinCondition && this.safeEvaluateSymbolContext().inlineWhereConditions) {
          this.safeEvaluateSymbolContext().inlineWhereConditions.push({ filterToWhere: () => conditions });
        }
        return [parser.extractTableFrom(), cubeAlias, conditions];
      } else {
        return [sql, cubeAlias];
      }
    } else {
      return [sql, cubeAlias];
    }
  }

  public joinQuery(join: FinishedJoinTree, subQueryDimensions: Array<string>): string {
    const subQueryDimensionsByCube = R.groupBy(d => this.cubeEvaluator.cubeNameFromPath(d), subQueryDimensions);
    const joins = join.joins.flatMap(
      j => {
        const [cubeSql, cubeAlias, conditions] = this.rewriteInlineCubeSql(j.originalTo, true);
        return [{
          sql: cubeSql,
          alias: cubeAlias,
          on: `${this.evaluateSql(j.originalFrom, j.join.sql)}${conditions ? ` AND (${conditions})` : ''}`
          // TODO handle the case when sub query referenced by a foreign cube on other side of a join
        }].concat((subQueryDimensionsByCube[j.originalTo] || []).map(d => this.subQueryJoin(d)));
      }
    );

    const [cubeSql, cubeAlias] = this.rewriteInlineCubeSql(join.root);

    return this.joinSql([
      { sql: cubeSql, alias: cubeAlias },
      ...(subQueryDimensionsByCube[join.root] || []).map(d => this.subQueryJoin(d)),
      ...joins,
      ...this.customSubQueryJoins.map((customJoin) => this.customSubQueryJoin(customJoin)),
    ]);
  }

  public joinSql(toJoin: JoinChain): string {
    const [root, ...rest] = toJoin;
    const joins = rest.map(
      j => {
        const joinType = j.joinType ?? 'LEFT';
        return `${joinType} JOIN ${j.sql} ${this.asSyntaxJoin} ${j.alias} ON ${j.on}`;
      }
    );

    return [`${root.sql} ${this.asSyntaxJoin} ${root.alias}`, ...joins].join('\n');
  }

  public customSubQueryJoin(customJoin: CustomSubQueryJoin): JoinItem {
    const on = this.evaluateSql(customJoin.on.cubeName, customJoin.on.expression);

    return {
      sql: `(${customJoin.sql})`,
      alias: customJoin.alias,
      on,
      joinType: customJoin.joinType,
    };
  }

  public subQueryJoin(dimension: string): JoinItem {
    // A filter set by access policies may read the dimension it restricts
    if (this.options.subQueryDimensionPath?.includes(dimension)) {
      throw new UserError(
        `Sub-query dimension ${dimension} can't be computed: its own sub-query needs a join that reads it`
      );
    }
    const { prefix, subQuery, cubeName } = this.subQueryDescription(dimension);
    const primaryKeys = this.cubeEvaluator.primaryKeys[cubeName];
    const subQueryAlias = this.escapeColumnName(this.aliasName(prefix));

    const { collectOriginalSqlPreAggregations } = this.safeEvaluateSymbolContext();
    const sql = subQuery.evaluateSymbolSqlWithContext(() => subQuery.buildParamAnnotatedSql(), {
      collectOriginalSqlPreAggregations
    });
    const onCondition = primaryKeys.map((pk) => `${subQueryAlias}.${this.newDimension(this.primaryKeyName(cubeName, pk)).aliasName()} = ${this.primaryKeySql(pk, cubeName)}`);

    return {
      sql: `(${sql})`,
      alias: subQueryAlias,
      on: onCondition.join(' AND ')
    };
  }

  public get filtersWithoutSubQueries() {
    if (!this.filtersWithoutSubQueriesValue) {
      this.filtersWithoutSubQueriesValue = this.allFilters.filter(
        f => this.collectFrom([f], this.collectUnmaskedSubQueryDimensionsFor.bind(this), 'collectUnmaskedSubQueryDimensionsFor').length === 0
      );
    }
    return this.filtersWithoutSubQueriesValue;
  }

  public subQueryDescription(dimension: string): { prefix: string, subQuery: BaseQuery, cubeName: string } {
    const symbol = this.cubeEvaluator.dimensionByPath(dimension);
    const [cubeName, name] = this.cubeEvaluator.parsePath('dimensions', dimension);
    const prefix = this.subQueryName(cubeName, name);
    let filters;
    let segments;
    let timeDimensions;
    if (symbol.propagateFiltersToSubQuery) {
      filters = this.filtersWithoutSubQueries.filter(
        f => f instanceof BaseFilter && !(f instanceof BaseTimeDimension)
      ).map((f: any) => ({
        dimension: f.dimension,
        operator: f.operator,
        values: f.values
      }));

      timeDimensions = this.filtersWithoutSubQueries.filter(
        f => f instanceof BaseTimeDimension
      ).map(f => ({
        dimension: f.dimension,
        dateRange: f.dateRange
      }));

      segments = this.filtersWithoutSubQueries.filter(
        f => f instanceof BaseSegment
      ).map(f => f.segment);
    }
    // Set by access policies of the cubes the sub-query reads, so they apply
    // whether or not the dimension propagates the query filters
    const requiredFilters = (this.options.subQueryFilters || [])
      .filter(f => f.dimension === dimension)
      .map(f => f.filter);
    const subQuery = this.newSubQuery({
      cubeAliasPrefix: prefix,
      rowLimit: null,
      measures: [{
        expression: symbol.sql,
        cubeName,
        name
      }],
      dimensions: this.primaryKeyNames(cubeName),
      filters: requiredFilters.length ? (filters || []).concat(requiredFilters) : filters,
      segments,
      timeDimensions,
      order: [],
      subQueryFilters: this.options.subQueryFilters,
      subQueryDimensionPath: (this.options.subQueryDimensionPath || []).concat(dimension),
    });
    return { prefix, subQuery, cubeName };
  }

  public subQueryName(cubeName: string, name: string): string {
    return `${this.cubeEvaluator.cubeFromPath(cubeName).sqlAlias || cubeName}_${name}_subquery`;
  }

  public regularMeasuresSubQuery(measures: BaseMeasure[], filters?: FilterToWhere[]) {
    filters = filters || this.allFilters;

    const inlineWhereConditions: FilterToWhere[] = [];

    const query = this.rewriteInlineWhere(() => this.joinQuery(
      this.join!,
      this.subQueryDimensionsFrom((fn, methodName) => this.collectFrom(
        (this.dimensionsForSelect() as any[]).concat(measures).concat(this.allFilters),
        fn,
        methodName
      ))
    ), inlineWhereConditions);

    return `SELECT ${this.selectAllDimensionsAndMeasures(measures)} FROM ${query
    } ${this.baseWhere(filters.concat(inlineWhereConditions))}` +
      (!this.safeEvaluateSymbolContext().ungrouped && this.groupByClause() || '');
  }

  /**
   * Returns SQL query for the "aggregating on top of sub-queries" uses cases.
   */
  public aggregateSubQuery(keyCubeName: string, measures: Array<BaseMeasure>, filters?: FilterToWhere[]): string {
    filters = filters || this.allFilters;
    const primaryKeyDimensions = this.primaryKeyNames(keyCubeName).map((k) => this.newDimension(k));
    const shouldBuildJoinForMeasureSelect = this.checkShouldBuildJoinForMeasureSelect(measures, keyCubeName);

    let keyCubeSql;
    let keyCubeAlias;
    let keyCubeInlineLeftJoinConditions;
    const measureSubQueryDimensions = this.subQueryDimensionsFrom(
      (fn, methodName) => this.collectFrom(measures, fn, methodName)
    );

    if (shouldBuildJoinForMeasureSelect) {
      const joinHints = this.collectJoinHintsFromMembers(measures);
      const measuresJoin = this.joinGraph.buildJoin(joinHints)!;
      if (measuresJoin.multiplicationFactor[keyCubeName]) {
        throw new UserError(
          `'${measures.map(m => m.measure).join(', ')}' reference cubes that lead to row multiplication.`
        );
      }
      keyCubeSql = `(${this.aggregateSubQueryMeasureJoin(keyCubeName, measures, measuresJoin, primaryKeyDimensions, measureSubQueryDimensions)})`;
      keyCubeAlias = this.cubeAlias(keyCubeName);
    } else {
      [keyCubeSql, keyCubeAlias, keyCubeInlineLeftJoinConditions] = this.rewriteInlineCubeSql(keyCubeName);
    }

    const measureSelectFn = () => measures.map(m => m.selectColumns());
    const selectedMeasures = shouldBuildJoinForMeasureSelect ? this.evaluateSymbolSqlWithContext(
      measureSelectFn,
      {
        ungroupedAliases: R.fromPairs(measures.map(m => [m.measure, m.aliasName()]))
      }
    ) : measureSelectFn();
    const columnsForSelect = this
      .dimensionColumns(this.escapeColumnName(QueryAlias.AGG_SUB_QUERY_KEYS))
      .concat(selectedMeasures as any)
      .filter(s => !!s)
      .join(', ');

    const primaryKeyJoinConditions = primaryKeyDimensions.map((pkd) => (
      `${this.escapeColumnName(QueryAlias.AGG_SUB_QUERY_KEYS)
      }.${pkd.aliasName()
      } = ${shouldBuildJoinForMeasureSelect
        ? `${this.cubeAlias(keyCubeName)}.${pkd.aliasName()}`
        : this.dimensionSql(pkd)
      }`
    )).join(' AND ');

    const subQueryJoins =
      shouldBuildJoinForMeasureSelect ? [] : measureSubQueryDimensions.map(d => this.subQueryJoin(d));
    const joinSql = this.joinSql([
      {
        sql: `(${this.keysQuery(primaryKeyDimensions, filters)})`,
        alias: this.escapeColumnName(QueryAlias.AGG_SUB_QUERY_KEYS),
      },
      {
        sql: keyCubeSql,
        alias: keyCubeAlias,
        on: `${primaryKeyJoinConditions}
             ${keyCubeInlineLeftJoinConditions ? ` AND (${keyCubeInlineLeftJoinConditions})` : ''}`,
      },
      ...subQueryJoins
    ]);
    return `SELECT ${columnsForSelect} FROM ${joinSql}` +
      (!this.safeEvaluateSymbolContext().ungrouped && this.aggregateSubQueryGroupByClause() || '');
  }

  public checkShouldBuildJoinForMeasureSelect(measures: Array<BaseMeasure>, keyCubeName: string): boolean {
    // When member expression references view, it would have to collect join hints from view
    // Consider join A->B, as many-to-one, so B is multiplied and A is not, and member expression like SUM(AB_view.dimB)
    // Both `collectCubeNamesFor` and `collectJoinHintsFor` would return too many cubes here
    // They both walk join hints, and gather every cube present there
    // For view we would get both A and B, because join hints would go from join tree root
    // Even though expression references only B, and should be OK to use it with B as keyCube
    // So this check would build new join tree from both A and B, B will be multiplied, and that would break check

    return measures.map(measure => {
      const memberNamesForMeasure = this.collectFrom(
        [measure],
        this.collectMemberNamesFor.bind(this),
        'collectMemberNamesFor',
      );

      const nonViewMembers = memberNamesForMeasure
        .map(member => this.memberInstanceByPath(member))
        .filter(member => member.definition().ownedByCube);

      const cubes = this.collectFrom(nonViewMembers, this.collectCubeNamesFor.bind(this), 'collectCubeNamesFor');
      // Not using `collectJoinHintsFromMembers([measure])` because it would collect too many join hints from view
      const joinHints = [
        measure.joinHint,
        ...this.collectJoinHintsFromMembers(nonViewMembers),
      ];
      if (R.any(cubeName => keyCubeName !== cubeName, cubes)) {
        const measuresJoin = this.joinGraph.buildJoin(joinHints)!;
        if (measuresJoin.multiplicationFactor[keyCubeName]) {
          const measureName = measure.isMemberExpression ? measure.expressionName : measure.measure;
          throw new UserError(
            `'${measureName}' references cubes that lead to row multiplication. Please rewrite it using sub query.`
          );
        }
        return true;
      }
      return false;
    }).reduce((a, b) => a || b);
  }

  public aggregateSubQueryMeasureJoin(
    keyCubeName: string,
    measures: BaseMeasure[],
    measuresJoin: FinishedJoinTree,
    primaryKeyDimensions: BaseDimension[],
    measureSubQueryDimensions: string[]
  ): string {
    return this.ungroupedMeasureSelect(() => this.withCubeAliasPrefix(`${keyCubeName}_measure_join`,
      () => {
        const columns = primaryKeyDimensions.map(p => p.selectColumns()).concat(measures.map(m => m.selectColumns()))
          .filter(s => !!s).join(', ');
        return `SELECT ${columns} FROM ${this.joinQuery(measuresJoin, measureSubQueryDimensions)}`;
      }));
  }

  public groupedUngroupedSelect<T>(select: () => T, ungrouped: boolean, granularityOverride: string | undefined): T {
    return this.evaluateSymbolSqlWithContext(
      select,
      { ungrouped, granularityOverride, overTimeSeriesAggregate: true }
    );
  }

  public ungroupedMeasureSelect<T>(select: () => T): T {
    return this.evaluateSymbolSqlWithContext(
      select,
      { ungrouped: true }
    );
  }

  public keysQuery(primaryKeyDimensions: BaseDimension[], filters: FilterToWhere[]) {
    const inlineWhereConditions: FilterToWhere[] = [];
    const query = this.rewriteInlineWhere(() => this.joinQuery(
      this.join!,
      this.subQueryDimensionsFrom((fn, methodName) => this.collectFrom(
        this.keyDimensions(primaryKeyDimensions),
        fn,
        methodName
      ))
    ), inlineWhereConditions);
    return `SELECT DISTINCT ${this.keysSelect(primaryKeyDimensions)} FROM ${query
    } ${this.baseWhere(filters.concat(inlineWhereConditions))}`;
  }

  public keysSelect(primaryKeyDimensions: BaseDimension[]) {
    return R.flatten(
      this.keyDimensions(primaryKeyDimensions)
        .map(s => s.selectColumns())
    ).filter(s => !!s).join(', ');
  }

  public keyDimensions(primaryKeyDimensions: BaseDimension[]) {
    // The same dimension with different granularities maybe requested, so it's not enough to filter only by dimension
    return R.uniqBy(
      (d: any) => {
        if (d.isMemberExpression) {
          return d.dimension.definition;
        }

        return `${d.dimension}${d.granularity ?? ''}`;
      },
      this.dimensionsForSelect()
        .concat(primaryKeyDimensions)
    );
  }

  public cubeSql(cube: string) {
    const foundPreAggregation = this.preAggregations.findPreAggregationToUseForCube(cube);
    if (foundPreAggregation &&
      (!this.options.preAggregationQuery || this.options.useOriginalSqlPreAggregationsInPreAggregation) &&
      !this.safeEvaluateSymbolContext().preAggregationQuery
    ) {
      if (this.safeEvaluateSymbolContext().collectOriginalSqlPreAggregations) {
        this.safeEvaluateSymbolContext().collectOriginalSqlPreAggregations.push(foundPreAggregation);
      }
      return this.preAggregations.originalSqlPreAggregationTable(foundPreAggregation);
    }

    const fromPath = this.cubeEvaluator.cubeFromPath(cube);
    if (fromPath.sqlTable) {
      return this.evaluateSql(cube, fromPath.sqlTable);
    }

    const evaluatedSql = this.evaluateSql(cube, fromPath.sql);
    const selectAsterisk = evaluatedSql.match(/^\s*select\s+\*\s+from\s+([a-zA-Z0-9_\-`".*]+)\s*$/i);
    if (selectAsterisk) {
      return selectAsterisk[1];
    }

    return `(${evaluatedSql})`;
  }

  // `any`: members include join pseudo-members, and BaseMeasure's `patchedMeasure` read here is protected
  public traverseSymbol(s: any) {
    // TODO why not just evaluateSymbolSql for every branch?
    if (s.path()) {
      return [s.cube().name].concat(this.evaluateSymbolSql(s.path()[0], s.path()[1], s.definition()));
    } else if (s.patchedMeasure?.patchedFrom) {
      return [s.patchedMeasure.patchedFrom.cubeName].concat(this.evaluateSymbolSql(s.patchedMeasure.patchedFrom.cubeName, s.patchedMeasure.patchedFrom.name, s.definition()));
    } else {
      const res = this.evaluateSql(s.cube().name, s.definition().sql);
      if (s.isJoinCondition) {
        // In a join between Cube A and Cube B, sql() may reference members from other cubes.
        // These referenced cubes must be added as join hints before Cube B to ensure correct SQL generation.
        const targetCube = s.targetCubeName();
        let { joinHints } = this.safeEvaluateSymbolContext();
        joinHints = joinHints.filter((e: JoinHint) => e !== targetCube);
        joinHints.push(targetCube);
        this.safeEvaluateSymbolContext().joinHints = joinHints;
      }
      return res;
    }
  }

  /**
   * The SQL of a shared view dimension: the dimensions the query's remaps stand it for,
   * so that walks over the query's members reach the cubes the planner reads.
   */
  protected sharedDimensionSql(viewName: string, name: string): Function {
    const path = `${viewName}.${name}`;
    const cached = this.sharedDimensionSqls.get(path);
    if (cached) {
      return cached;
    }
    const targets = this.sharedDimensionTargets(viewName, name);
    const roots = R.uniq(targets.map(target => target.split('.')[0]));
    // eslint-disable-next-line no-new-func
    const sql = new Function(...roots, `return \`${targets.map(target => `\${${target}}`).join(', ')}\`;`);
    // While a view measure is expanded, the targets don't account for it yet
    if (!this.expandingViewMeasures) {
      this.sharedDimensionSqls.set(path, sql);
    }
    return sql;
  }

  // Like the planner: the remaps of the query's view measures, a view's own measure over
  // view measures standing for them, else of its view dimensions. A query whose members
  // remap nothing fails in the planner; until then it reads every remap.
  protected sharedDimensionTargets(viewName: string, name: string): string[] {
    const view = this.cubeEvaluator.cubeFromPath(viewName);
    const remapOf = (member: any) => member?.dimensionRemap?.[name];
    const queryMembers = R.uniq(R.flatten(this.allMembersConcat(!this.timeDimensions).map(m => m.getMembers()))
      .map(m => m.path?.())
      .filter((path): path is string[] => !!path && path.length === 2 && path[0] === viewName)
      .map(([, member]) => member));
    const measures = queryMembers.filter(m => view.measures?.[m]);
    const targets = measures.length ?
      measures.flatMap(m => this.remappedViewMeasures(viewName, m)).map(m => remapOf(view.measures[m])) :
      queryMembers.map(m => remapOf(view.dimensions?.[m]));
    if (targets.some(Boolean)) {
      return R.uniq(targets.filter(Boolean));
    }
    return R.uniq([...Object.values(view.measures || {}), ...Object.values(view.dimensions || {})]
      .map(remapOf)
      .filter(Boolean));
  }

  // A view member's walk can pass through the view's shared dimensions, whose SQL depends
  // on the query's remaps: they key what the walk collects.
  protected sharedDimensionsCacheKey(cubeName: string): string[] {
    if (!this.cubeEvaluator.hasSharedDimensions()) {
      return [];
    }
    if (!this.sharedDimensionsCacheKeys.has(cubeName)) {
      const cube = this.cubeEvaluator.cubeFromPath(cubeName);
      const shared = Object.keys(cube.dimensions || {}).filter(name => cube.dimensions[name].shared);
      this.sharedDimensionsCacheKeys.set(cubeName, shared.length ?
        [JSON.stringify(shared.map(name => [name, this.sharedDimensionTargets(cubeName, name)]))] :
        []);
    }
    return this.sharedDimensionsCacheKeys.get(cubeName)!;
  }

  // A measure with a remap is itself; one without stands for the remapped view measures it is built on.
  protected remappedViewMeasures(viewName: string, name: string): string[] {
    const { measures } = this.cubeEvaluator.cubeFromPath(viewName);
    if (measures[name].dimensionRemap || this.expandingViewMeasures) {
      return [name];
    }
    this.expandingViewMeasures = true;
    try {
      const memberNames: string[] = this.collectFrom(
        [this.newMeasure(`${viewName}.${name}`)],
        this.collectMemberNamesFor.bind(this),
        'collectMemberNamesFor',
        this.queryCache
      );
      return R.uniq(memberNames
        .map(path => path.split('.'))
        .filter(([cube, member, ...rest]) => cube === viewName && !rest.length && measures[member]?.dimensionRemap)
        .map(([, member]) => member));
    } finally {
      this.expandingViewMeasures = false;
    }
  }

  public collectCubeNames(): Array<string> {
    return this.collectFromMembers(
      false,
      this.collectCubeNamesFor.bind(this),
      'collectCubeNamesFor'
    );
  }

  /**
   * Just a helper to avoid copy/paste
   */
  protected isJoinTreesEqual(a: FinishedJoinTree, b: FinishedJoinTree): boolean {
    if (!a || !b || a.root !== b.root || a.joins.length !== b.joins.length) {
      return false;
    }

    // We don't care about the order of joins on the same level, so
    // we can compare them as sets.
    const aJoinsSet = new Set(a.joins.map(j => `${j.originalFrom}->${j.originalTo}`));
    const bJoinsSet = new Set(b.joins.map(j => `${j.originalFrom}->${j.originalTo}`));

    if (aJoinsSet.size !== bJoinsSet.size) {
      return false;
    }

    for (const val of aJoinsSet) {
      if (!bJoinsSet.has(val)) {
        return false;
      }
    }

    return true;
  }

  protected collectJoinHints(excludeTimeDimensions: boolean = false): Array<(Array<string> | string)> {
    const allMembersJoinHints = this.collectJoinHintsFromMembers(this.allMembersConcat(excludeTimeDimensions));
    const queryJoinMaps = this.queryJoinMap();
    const customSubQueryJoinHints = this.collectJoinHintsFromMembers(this.joinMembersFromCustomSubQuery());
    let newCollectedHints: any[] = [];

    // One cube may join the other cube via transitive joined cubes,
    // members from which are referenced in the join `on` clauses.
    // We need to collect such join hints and push them upfront of the joining one
    // but only if they don't exist yet. Cause in other case we might affect what
    // join path will be constructed in join graph.
    // It is important to use queryLevelJoinHints during the calculation if it is set.

    const constructJH = () => R.uniq(this.enrichHintsWithJoinMap([
      ...this.queryLevelJoinHints,
      ...newCollectedHints,
      ...allMembersJoinHints,
      ...customSubQueryJoinHints,
    ],
    queryJoinMaps));

    let prevJoin: any = null;
    let newJoin: any = null;

    // Safeguard against infinite loop in case of cyclic joins somehow managed to slip through
    let cnt = 0;
    let newJoinHintsCollectedCnt;

    do {
      const allJoinHints = constructJH();
      prevJoin = newJoin;
      newJoin = this.joinGraph.buildJoin(allJoinHints);
      const allJoinHintsFlatten = new Set(allJoinHints.flat());
      const joinMembersJoinHints = this.collectJoinHintsFromMembers(this.joinMembersFromJoin(newJoin));

      const iterationCollectedHints = joinMembersJoinHints.filter(j => !allJoinHintsFlatten.has(j));
      newJoinHintsCollectedCnt = iterationCollectedHints.length;
      cnt++;
      if (newJoin && newJoin.joins.length > 0) {
        // Even if there is no join tree changes, we still
        // push correctly ordered join hints, collected from the resolving of members of join tree
        // upfront the all existing query members. This ensures the correct cube join order
        // with transitive joins even if they are already presented among query members.
        newCollectedHints = this.enrichedJoinHintsFromJoinTree(newJoin, joinMembersJoinHints);
      }
    } while (newJoin?.joins.length > 0 && !this.isJoinTreesEqual(prevJoin, newJoin) && cnt < 10000 && newJoinHintsCollectedCnt > 0);

    if (cnt >= 10000) {
      throw new UserError('Can not construct joins for the query, potential loop detected');
    }

    return constructJH();
  }

  public joinMembersFromCustomSubQuery() {
    return this.customSubQueryJoins.map(j => {
      const res = {
        path: () => null,
        cube: () => this.cubeEvaluator.cubeFromPath(j.on.cubeName),
        definition: () => ({
          sql: j.on.expression,
          // TODO use actual type even though it isn't used right now
          type: 'number'
        }),
      };
      return {
        getMembers: () => [res],
      };
    });
  }

  public joinMembersFromJoin(join: FinishedJoinTree | null) {
    return join ? join.joins.map(j => ({
      getMembers: () => [{
        path: () => null,
        cube: () => this.cubeEvaluator.cubeFromPath(j.originalFrom),
        definition: () => j.join,
        isJoinCondition: true,
        targetCubeName: () => j.originalTo,
      }]
    })) : [];
  }

  // `any`: members include join pseudo-members; `h?.length > 0` doesn't compile for an optional `joinHint`
  public collectJoinHintsFromMembers(members: any[]) {
    // Extract cube names from members to make cache key member-cubes-specific
    const memberCubes = members
      .map(m => m.cube?.()?.name)
      .filter(Boolean)
      .sort();

    return [
      ...members.map(m => m.joinHint).filter(h => h?.length > 0),
      ...this.collectFrom(members, this.collectJoinHintsFor.bind(this), ['collectJoinHintsFromMembers', ...memberCubes]),
    ];
  }

  public collectFromMembers<T>(
    excludeTimeDimensions: boolean,
    fn: (t: () => void) => T,
    methodName: string | Array<string>,
    memberFilter?: (member: any) => boolean,
    includeJoins = true
  ): T {
    const members = this.allMembersConcat(excludeTimeDimensions) as any[];
    const membersToCollectFrom = (memberFilter ?
      [{ getMembers: () => R.flatten(members.map(m => m.getMembers())).filter(memberFilter) }] :
      members)
      .concat(includeJoins && this.join ? this.join.joins.map(j => this.joinConditionMember(j)) : []);
    return this.collectFrom(membersToCollectFrom, fn, methodName);
  }

  protected joinConditionMember(j: JoinEdge) {
    return {
      getMembers: () => [{
        path: (): null => null,
        cube: () => this.cubeEvaluator.cubeFromPath(j.originalFrom),
        definition: () => j.join,
      }]
    };
  }

  public allMembersConcat(excludeTimeDimensions: boolean): Array<BaseMeasure | BaseDimension | BaseSegment> {
    return (this.measures as any[])
      .concat(this.dimensions)
      .concat(this.segments)
      .concat(this.filters)
      .concat(this.measureFilters)
      .concat(excludeTimeDimensions ? [] : this.timeDimensions);
  }

  public collectFrom<T>(membersToCollectFrom: Array<unknown>, fn: (t: () => void) => T, methodName: string | Array<string>, cache?: unknown): T {
    const methodCacheKey = Array.isArray(methodName) ? methodName : [methodName];
    return (R.pipe as any)(
      R.map((f: any) => f.getMembers()),
      R.flatten,
      R.map((s: any) => {
        const memberPath = s.path() ? s.path().join('.') : null;
        const hasSqlMask = memberPath &&
          this.maskedMembers && this.maskedMembers.size > 0 &&
          this.maskedMembers.has(memberPath) &&
          s.definition()?.mask && typeof s.definition().mask === 'object' && s.definition().mask.sql;
        return (cache || (hasSqlMask ? this.queryCache : this.compilerCache)).cache(
          ['collectFrom'].concat(methodCacheKey).concat(
            memberPath ? [memberPath] : [s.cube().name, s.expression?.toString() || s.expressionName || s.definition().sql]
          ).concat(cache ? [] : this.sharedDimensionsCacheKey(memberPath ? memberPath.split('.')[0] : s.cube().name)),
          () => fn(() => this.traverseSymbol(s))
        );
      }),
      R.unnest,
      R.uniq,
      R.filter(R.identity as (v: any) => boolean)
    )(
      membersToCollectFrom
    );
  }

  public collectSubQueryDimensionsFor(fn: () => void): Array<string> {
    const context = { subQueryDimensions: [] };
    this.evaluateSymbolSqlWithContext(
      fn,
      context
    );
    return R.uniq(context.subQueryDimensions);
  }

  public collectUnmaskedSubQueryDimensionsFor(fn: () => void): Array<string> {
    const context = { subQueryDimensions: [], skipMasking: true };
    this.evaluateSymbolSqlWithContext(fn, context);
    return R.uniq(context.subQueryDimensions);
  }

  public rewriteInlineWhere<T>(fn: () => T, inlineWhereConditions: FilterToWhere[]): T {
    const context = { inlineWhereConditions };
    return this.evaluateSymbolSqlWithContext(
      fn,
      context
    );
  }

  /**
   * Returns `GROUP BY` clause for the "aggregating on top of sub-queries" uses
   * cases. By the default returns the result of the `groupByClause` method.
   */
  public aggregateSubQueryGroupByClause(): string {
    return this.groupByClause();
  }

  /**
   * Returns `GROUP BY` clause for the basic uses cases.
   */
  public groupByClause(): string {
    if (this.ungrouped) {
      return '';
    }
    const dimensionColumns = this.dimensionColumns();
    if (!dimensionColumns.length) {
      return '';
    }
    const dimensionNames = dimensionColumns.map((c, i) => `${i + 1}`);
    return this.rollupGroupByClause(dimensionNames);
  }

  /**
   * XXX: String as return value is added because of HiveQuery.getFieldIndex() and DatabricksQuery.getFieldIndex()
   * @param id member name in form of "cube.member[.granularity]"
   */
  protected getFieldIndex(id: string): number | string | null {
    const equalIgnoreCase = (a: unknown, b: unknown) => (
      typeof a === 'string' && typeof b === 'string' && a.toUpperCase() === b.toUpperCase()
    );

    let index = -1;
    const path = id.split('.');

    // Granularity is specified
    if (path.length === 3) {
      const memberName = path.slice(0, 2).join('.');
      const granularity = path[2];

      index = this.timeDimensions
        // Not all time dimensions are used in select list, some are just filters,
        // but they exist in this.timeDimensions, so need to filter them out
        .filter(d => d.selectColumns())
        .findIndex(
          d => (
            (equalIgnoreCase(d.dimension, memberName) && (d.granularityObj?.granularity === granularity)) ||
            equalIgnoreCase(d.expressionName, memberName)
          )
        );

      if (index > -1) {
        return index + 1;
      }

      // TODO IT would be nice to log a warning that requested member wasn't found, but we don't have a logger here
      return null;
    }

    const dimensionsForSelect = this.dimensionsForSelect()
      // Not all time dimensions are used in select list, some are just filters,
      // but they exist in this.timeDimensions, so need to filter them out
      .filter(d => d.selectColumns());

    const found = findMinGranularityDimension(id, dimensionsForSelect);
    if (found && found.index > -1) {
      return found.index + 1;
    }

    index = this.measures.findIndex(
      d => equalIgnoreCase(d.measure, id) || equalIgnoreCase(d.expressionName, id)
    );

    if (index > -1) {
      const dimensionsCount = this.dimensionColumns().length;
      return index + dimensionsCount + 1;
    }

    return null;
  }

  /**
   * @param id member name in form of "cube.member[.granularity]"
   */
  protected getFieldAlias(id: string): null | string {
    const equalIgnoreCase = (a: unknown, b: unknown) => (
      typeof a === 'string' && typeof b === 'string' && a.toUpperCase() === b.toUpperCase()
    );

    let field;

    const path = id.split('.');

    // Granularity is specified
    if (path.length === 3) {
      const memberName = path.slice(0, 2).join('.');
      const granularity = path[2];

      field = this.timeDimensions
        // Not all time dimensions are used in select list, some are just filters,
        // but they exist in this.timeDimensions, so need to filter them out
        .filter(d => d.selectColumns())
        .find(
          d => (
            (equalIgnoreCase(d.dimension, memberName) && (d.granularityObj?.granularity === granularity)) ||
            equalIgnoreCase(d.expressionName, memberName)
          )
        );

      if (field) {
        return field.aliasName();
      }

      return null;
    }

    const dimensionsForSelect = this.dimensionsForSelect()
      // Not all time dimensions are used in select list, some are just filters,
      // but they exist in this.timeDimensions, so need to filter them out
      .filter(d => d.selectColumns());

    const found = findMinGranularityDimension(id, dimensionsForSelect);

    if (found?.dimension) {
      return (found.dimension as any).aliasName();
    }

    field = this.measures.find(
      (d) => equalIgnoreCase(d.measure, id) || equalIgnoreCase(d.expressionName, id),
    );

    if (field) {
      return field.aliasName();
    }

    return null;
  }

  public orderHashToString(hash: { id: string, desc: boolean }): string | null {
    if (!hash || !hash.id) {
      return null;
    }

    const fieldIndex = this.getFieldIndex(hash.id);

    if (fieldIndex === null) {
      return null;
    }

    const direction = hash.desc ? 'DESC' : 'ASC';
    return `${fieldIndex} ${direction}`;
  }

  public orderBy() {
    if (R.isEmpty(this.order)) {
      return '';
    }

    const orderByString = R.pipe(
      R.map(this.orderHashToString),
      R.reject(R.isNil),
      R.join(', ')
    )(this.order);

    if (!orderByString) {
      return '';
    }

    return ` ORDER BY ${orderByString}`;
  }

  /**
   * Returns a complete list of the aliased dimensions, including time
   * dimensions.
   */
  public dimensionAliasNames(): Array<string> {
    return R.flatten(this.dimensionsForSelect().map(d => d.aliasName()).filter(d => !!d)) as string[];
  }

  /**
   * Returns an array of column names correlated to the specified cube dimensions.
   */
  public dimensionColumns(cubeAlias?: string): Array<string> {
    return this.dimensionAliasNames().map(alias => `${cubeAlias && `${cubeAlias}.` || ''}${alias}`);
  }

  public groupByDimensionLimit() {
    let limit: any = null;
    if (this.rowLimit !== null) {
      if (this.rowLimit === MAX_SOURCE_ROW_LIMIT) {
        limit = this.paramAllocator.allocateParam(MAX_SOURCE_ROW_LIMIT);
      } else if (typeof this.rowLimit === 'number') {
        limit = this.rowLimit;
      }
    }
    const offset = this.offset ? parseInt(this.offset, 10) : null;
    return this.limitOffsetClause(limit, offset);
  }

  protected rollupGroupByClause(dimensionNames: Array<string>): string {
    if (this.ungrouped) {
      return '';
    }
    const dimensionColumns = this.dimensionColumns();
    if (!dimensionColumns.length) {
      return '';
    }

    const groupingSets = R.flatten(this.dimensionsForSelect().map(d => d.dimension).filter(d => !!d)).map(d => d.groupingSet);

    let result = ' GROUP BY ';

    dimensionColumns.forEach((c, i) => {
      const groupingSet = groupingSets[i];
      const comma = i > 0 ? ', ' : '';
      const prevId = i > 0 ? (groupingSets[i - 1] || { id: null }).id : null;
      const currId = (groupingSet || { id: null }).id;

      if (prevId !== null && currId !== prevId) {
        result += ')';
      }

      if ((prevId === null || currId !== prevId) && groupingSet != null) {
        if (groupingSet.groupType === 'Rollup') {
          result += `${comma}ROLLUP(`;
        } else if (groupingSet.groupType === 'Cube') {
          result += `${comma}CUBE(`;
        }
      } else {
        result += `${comma}`;
      }

      result += dimensionNames[i];
    });
    if (groupingSets[groupingSets.length - 1] != null) {
      result += ')';
    }

    return result;
  }

  protected limitOffsetClause(
    limit: number | string | null | undefined,
    offset: number | string | null | undefined
  ): string {
    const limitClause = limit != null ? ` LIMIT ${limit}` : '';
    const offsetClause = offset != null ? ` OFFSET ${offset}` : '';
    return `${limitClause}${offsetClause}`;
  }

  public topLimit() {
    return '';
  }

  /**
   * Row limit as a number, or `null` when it is not set at all. Unlike a truthy check
   * this keeps `0` (a valid limit that returns no rows) distinct from "no limit", and
   * unlike a bare `parseInt` it keeps a non-numeric `rowLimit` out of the rendered SQL.
   */
  protected parsedRowLimit(): number | null {
    if (this.rowLimit == null) {
      return null;
    }
    const parsed = parseInt(this.rowLimit, 10);
    return Number.isNaN(parsed) ? null : parsed;
  }

  /**
   * Leading row-limit clause for statements that do not render `topLimit()` -- the legacy
   * rollup query in `PreAggregations` is the one such statement. Only dialects that cannot
   * express a zero row limit as a trailing clause (T-SQL, where FETCH NEXT must be >= 1)
   * return anything here; every other dialect renders `LIMIT 0` and gets `''`.
   */
  public zeroRowLimitTopClause(): string {
    return '';
  }

  public baseSelect() {
    return R.flatten(this.forSelect().map(s => s.selectColumns())).filter(s => !!s).join(', ');
  }

  public selectAllDimensionsAndMeasures(measures: BaseMeasure[]) {
    return R.flatten(
      (this.dimensionsForSelect() as Array<BaseDimension | BaseMeasure>).concat(measures).map(s => s.selectColumns())
    ).filter(s => !!s).join(', ');
  }

  public forSelect(): Array<BaseDimension | BaseMeasure> {
    return (this.dimensionsForSelect() as any[]).concat(this.measures);
  }

  /**
   * Returns a complete list of the dimensions, including time dimensions.
   */
  public dimensionsForSelect(): (BaseDimension | BaseTimeDimension)[] {
    return this.dimensions.concat(this.timeDimensions);
  }

  public dimensionSql(dimension: BaseDimension) {
    return this.evaluateSymbolSql(dimension.path()![0], dimension.path()![1], dimension.dimensionDefinition());
  }

  public segmentSql(segment: BaseSegment) {
    return this.evaluateSymbolSql(segment.path()![0], segment.path()![1], segment.segmentDefinition());
  }

  public measureSql(measure: BaseMeasure | BaseFilter) {
    return this.evaluateSymbolSql(measure.path()![0], measure.path()![1], measure.measureDefinition());
  }

  public autoPrefixWithCubeName(cubeName: string, sql: string, isMemberExpr = false) {
    if (!isMemberExpr && sql.match(/^[_a-zA-Z][_a-zA-Z0-9]*$/)) {
      return `${this.cubeAlias(cubeName)}.${sql}`;
    }
    return sql;
  }

  public wrapSegmentForDimensionSelect(sql: string) {
    return sql;
  }

  public wrapBooleanDimension(sql: string) {
    return sql;
  }

  public pushCubeNameForCollectionIfNecessary(cubeName: string) {
    if ((this.evaluateSymbolContext || {}).cubeNames && cubeName) {
      this.evaluateSymbolContext.cubeNames.push(cubeName);
    }
  }

  public pushJoinHints(joinHints: string | string[]) {
    if (this.safeEvaluateSymbolContext().joinHints && joinHints) {
      if (Array.isArray(joinHints) && joinHints.length === 1) {
        [joinHints] = joinHints;
      }
      this.safeEvaluateSymbolContext().joinHints.push(joinHints);
    }
  }

  /**
   * The joins a member read through a view makes, as `from.to`: its join path, starting
   * at the cube of the member that references it unless a view does. They end at the
   * first join alias: a join below one reaches a cube instance, whose keys are not checked.
   */
  protected viewMemberJoins(cubeName: string, referencedBy?: string): string[] {
    const joinHints = this.cubeEvaluator.joinHints();
    const path = Array.isArray(joinHints) && joinHints.length ? joinHints : [cubeName];
    const from = referencedBy?.split('.')[0];
    const cubes = from && from !== path[0] && !this.cubeEvaluator.cubeFromPath(from).isView ? [from, ...path] : path;
    const joins: string[] = [];

    for (let i = 1; i < cubes.length && this.cubeEvaluator.joinsWithoutAlias(cubes[i - 1], cubes[i]); i++) {
      joins.push(`${cubes[i - 1]}.${cubes[i]}`);
    }
    return joins;
  }

  public pushMemberNameForCollectionIfNecessary(cubeName: string, name: string) {
    const context = this.safeEvaluateSymbolContext();
    if (context.memberAccesses && name) {
      context.memberAccesses.push({
        name: context.memberInstance ?
          this.instanceMemberName(context.memberInstance, cubeName, name) :
          this.cubeEvaluator.pathFromArray([cubeName, name]),
        viaView: !!context.memberAccessViaView,
        viewJoins: context.memberAccessViaView ? this.viewMemberJoins(cubeName, context.currentMember) : [],
      });
    }
    // A member of a cube instance: the planner joins the instance itself, so
    // only the cube it instantiates is collected, and the member under its path
    const instance = context.memberInstance;
    if (instance) {
      this.pushCubeNameForCollectionIfNecessary(cubeName);
      if (context.memberNames && name) {
        context.memberNames.push(context.instanceMemberNames ?
          this.instanceMemberName(instance, cubeName, name) :
          this.cubeEvaluator.pathFromArray([cubeName, name]));
      }
      return;
    }
    const pathFromArray = this.cubeEvaluator.pathFromArray([cubeName, name]);
    if (!this.cubeEvaluator.getCubeDefinition(cubeName).isView) {
      const joinHints = this.cubeEvaluator.joinHints();
      if (joinHints && joinHints.length) {
        (joinHints as string[]).forEach(cube => this.pushCubeNameForCollectionIfNecessary(cube));
        this.pushJoinHints(joinHints);
      } else {
        this.pushCubeNameForCollectionIfNecessary(cubeName);
        this.pushJoinHints(cubeName);
      }
    }
    if (context.memberNames && name) {
      context.memberNames.push(pathFromArray);
    }
  }

  public safeEvaluateSymbolContext() {
    return this.evaluateSymbolContext || {};
  }

  public evaluateSymbolSql(
    cubeName: string,
    name: string,
    // `any`: geo, case and filter branches read optional fields unguarded, and resolvers pass CubeSymbolDefinition
    symbol: any,
    memberExpressionType?: string | false,
    subPropertyName?: string
  ): string {
    const aliasPath = this.cubeEvaluator.joinAliasPath();
    if (aliasPath && this.safeEvaluateSymbolContext().memberInstanceAliasPath !== aliasPath) {
      this.ensureNativePlannerForJoinAliases([...aliasPath, name].join('.'));
      return this.evaluateSymbolSqlWithContext(
        () => this.evaluateSymbolSql(cubeName, name, symbol, memberExpressionType, subPropertyName),
        { memberInstance: this.aliasedMemberInstance(aliasPath, cubeName), memberInstanceAliasPath: aliasPath }
      );
    }
    const joinedInstance = this.joinedMemberInstance(cubeName);
    if (joinedInstance) {
      return this.evaluateSymbolSqlWithContext(
        () => this.evaluateSymbolSql(cubeName, name, symbol, memberExpressionType, subPropertyName),
        { memberInstance: joinedInstance }
      );
    }
    const isMemberExpr = !!memberExpressionType;
    if (!memberExpressionType) {
      this.pushMemberNameForCollectionIfNecessary(cubeName, name);
    }
    if (symbol.patchedFrom) {
      this.pushMemberNameForCollectionIfNecessary(symbol.patchedFrom.cubeName, symbol.patchedFrom.name);
    }
    const memberPathArray = [cubeName, name];
    // Member path needs to be expanded to granularity if subPropertyName is provided.
    // Without this: infinite recursion with maximum call stack size exceeded.
    // During resolving within dimensionSql() the same symbol is pushed into the stack.
    // This would not be needed when the subProperty evaluation will be here and no
    // call to dimensionSql().
    if (subPropertyName && symbol.type === 'time') {
      memberPathArray.push('granularities', subPropertyName);
    }
    const memberPath = this.cubeEvaluator.pathFromArray(memberPathArray);
    let type = memberExpressionType;
    if (!type) {
      if (this.cubeEvaluator.isMeasure(memberPathArray)) {
        type = 'measure';
      } else if (this.cubeEvaluator.isDimension(memberPathArray)) {
        type = 'dimension';
      } else if (this.cubeEvaluator.isSegment(memberPathArray)) {
        type = 'segment';
      }
    }

    const parentMember = this.safeEvaluateSymbolContext().currentMember;
    if (this.safeEvaluateSymbolContext().memberChildren && parentMember) {
      this.safeEvaluateSymbolContext().memberChildren[parentMember] = this.safeEvaluateSymbolContext().memberChildren[parentMember] || [];
      if (this.safeEvaluateSymbolContext().memberChildren[parentMember].indexOf(memberPath) === -1) {
        this.safeEvaluateSymbolContext().memberChildren[parentMember].push(memberPath);
      }
    }

    this.safeEvaluateSymbolContext().currentMember = memberPath;
    const parentAccessViaView = this.safeEvaluateSymbolContext().memberAccessViaView;
    if (this.safeEvaluateSymbolContext().memberAccesses) {
      // A member expression is the query's own SQL, whatever cube it is attributed to:
      // what it references is read directly unless it goes through a member of a view
      if (memberExpressionType) {
        this.safeEvaluateSymbolContext().memberAccessViaView = false;
      } else if (this.cubeEvaluator.getCubeDefinition(cubeName).isView) {
        this.safeEvaluateSymbolContext().memberAccessViaView = true;
      }
    }

    try {
      if (this.maskedMembers && this.maskedMembers.has(memberPath) && !memberExpressionType &&
          !this.safeEvaluateSymbolContext().skipMasking) {
        // In ungrouped queries, only apply static masks to measures.
        // SQL masks (mask.sql) reference columns that don't apply per-row.
        const isMeasure = type === 'measure';
        const isUngrouped = this.options.ungrouped;
        const hasSqlMask = symbol.mask && typeof symbol.mask === 'object' && symbol.mask.sql;
        if (!isMeasure || !isUngrouped || !hasSqlMask) {
          const maskFilter = this.memberMaskFilters && this.memberMaskFilters[memberPath];
          if (maskFilter) {
            // Conditional masking renders:
            //   CASE WHEN {rowFilter} THEN {value} ELSE {maskedValue} END
            // For aggregate measures this produces invalid SQL on strict GROUP BY
            // engines whenever the row filter references members that are not part
            // of the GROUP BY: the predicate is evaluated at row grain while the
            // measure is aggregated. The same row-level filter is already enforced
            // in the query WHERE clause, so for such measures we render the masked
            // value directly instead of a per-row CASE WHEN. In ungrouped queries
            // the measure is rendered at row grain, so the CASE WHEN is valid and
            // is kept.
            if (isMeasure && !isUngrouped && !this.maskFilterReferencesOnlyGroupByMembers(maskFilter)) {
              return this.memberMaskSql(cubeName, name, symbol);
            }
            return this.conditionalMemberMaskSql(cubeName, name, symbol, maskFilter);
          }
          return this.memberMaskSql(cubeName, name, symbol);
        }
      }

      if (type === 'dimension' && !this.useNativeSqlPlanner && symbol.shared) {
        throw new UserError(`Dimension '${cubeName}.${name}' is shared, which requires the Tesseract SQL planner`);
      }

      if (type === 'measure') {
        if (!this.useNativeSqlPlanner && symbol.case?.when?.some((item: { context?: unknown }) => item.context)) {
          throw new UserError(`Measure '${cubeName}.${name}' uses QUERY_CONTEXT conditions, which require the Tesseract SQL planner`);
        }
        let parentMeasure;
        if (this.safeEvaluateSymbolContext().compositeCubeMeasures ||
          this.safeEvaluateSymbolContext().leafMeasures) {
          parentMeasure = this.safeEvaluateSymbolContext().currentMeasure;
          if (this.safeEvaluateSymbolContext().compositeCubeMeasures) {
            if (parentMeasure && !memberExpressionType &&
              (
                this.cubeEvaluator.cubeNameFromPath(parentMeasure) !== cubeName ||
                this.newMeasure(memberPath).isCumulative()
              )
            ) {
              this.safeEvaluateSymbolContext().compositeCubeMeasures[parentMeasure] = true;
            }
          }
          this.safeEvaluateSymbolContext().currentMeasure = memberPath;
          if (this.safeEvaluateSymbolContext().leafMeasures) {
            if (parentMeasure) {
              this.safeEvaluateSymbolContext().leafMeasures[parentMeasure] = false;
            }
            this.safeEvaluateSymbolContext().leafMeasures[this.safeEvaluateSymbolContext().currentMeasure] = true;
          }
        }
        const primaryKeys = this.cubeEvaluator.primaryKeys[cubeName];
        // order_by templates reference members of the measure's owning cube. When
        // the measure is exposed through a view, those members may be absent or
        // exposed only under an alias, so resolve them against the owning cube
        // (from aliasMember, the underlying reference) instead of the view.
        const orderByCubeName = symbol.aliasMember ? symbol.aliasMember.split('.')[0] : cubeName;
        const orderBySql = (symbol.orderBy || []).map(
          (o: MemberOrderBy) => ({ sql: this.evaluateSql(orderByCubeName, o.sql), dir: o.dir })
        );
        let sql;
        let patchedSymbol = symbol;
        if (symbol.type !== 'rank') {
          const evaluateSql = () => symbol.sql && this.evaluateSql(cubeName, symbol.sql) ||
            primaryKeys.length && (
              primaryKeys.length > 1 ?
                this.concatStringsSql(primaryKeys.map((pk) => this.castToString(this.primaryKeySql(pk, cubeName))))
                : this.primaryKeySql(primaryKeys[0], cubeName)
            ) || '*';
          // For patched view measures (aggType is set), the view's sql resolves to
          // already-aggregated SQL (e.g. SUM(col)). Filters must be applied inside
          // that aggregation, not outside. We pre-evaluate the filter SQL at the
          // view level, push it down via context, and skip filters at this level.
          const isPatchedViewMeasure = symbol.aggType && symbol.patchedFrom && symbol.filters?.length;
          if (isPatchedViewMeasure) {
            const pushDownFilterSql = this.evaluateFiltersArray(symbol.filters, cubeName);
            sql = this.evaluateSymbolSqlWithContext(evaluateSql, {
              patchMeasurePushDownFilterSql: pushDownFilterSql,
            });
            patchedSymbol = { ...symbol, filters: [] };
          } else {
            sql = evaluateSql();
          }
        }
        const result = this.renderSqlMeasure(
          name,
          sql && this.applyMeasureFilters(
            this.autoPrefixWithCubeName(
              cubeName,
              sql,
              isMemberExpr,
            ),
            patchedSymbol,
            cubeName
          ),
          symbol,
          cubeName,
          parentMeasure,
          orderBySql,
        );
        if (
          this.safeEvaluateSymbolContext().compositeCubeMeasures ||
          this.safeEvaluateSymbolContext().leafMeasures
        ) {
          this.safeEvaluateSymbolContext().currentMeasure = parentMeasure;
        }

        return result;
      } else if (type === 'dimension') {
        if ((this.safeEvaluateSymbolContext().renderedReference || {})[memberPath]) {
          return this.evaluateSymbolContext.renderedReference[memberPath];
        }
        // if (symbol.multiStage) {
        //   const orderBySql = (symbol.orderBy || []).map(o => ({ sql: this.evaluateSql(cubeName, o.sql), dir: o.dir }));
        //   const partitionBy = this.multiStageDimensions.length ? `PARTITION BY ${this.multiStageDimensions.map(d => d.dimensionSql()).join(', ')} ` : '';
        //   if (symbol.type === 'rank') {
        //     return `${symbol.type}() OVER (${partitionBy}ORDER BY ${orderBySql.map(o => `${o.sql} ${o.dir}`).join(', ')})`;
        //   }
        // }
        if (symbol.subQuery) {
          if (this.safeEvaluateSymbolContext().subQueryDimensions) {
            this.safeEvaluateSymbolContext().subQueryDimensions.push(memberPath);
          }
          return this.escapeColumnName(this.aliasName(memberPath));
        }
        if (symbol.case) {
          return this.renderDimensionCase(symbol, cubeName);
        } else if (symbol.type === 'switch') {
          // Dimension of type switch is not supported in BaseQuery, return an empty string to make dependency resolution work.
          return '';
        } else if (symbol.type === 'geo') {
          return this.concatStringsSql([
            this.autoPrefixAndEvaluateSql(cubeName, symbol.latitude.sql, isMemberExpr),
            '\',\'',
            this.autoPrefixAndEvaluateSql(cubeName, symbol.longitude.sql, isMemberExpr)
          ]);
        } else if (symbol.type === 'time' && subPropertyName) {
          // TODO: Beware! memberExpression && shiftInterval are not supported with the current implementation.
          // Ideally this should be implemented (at least partially) here + inside cube symbol evaluation logic.
          // As now `dimensionSql()` is recursively calling `evaluateSymbolSql()` which is not good.
          const td = this.newTimeDimension({
            dimension: this.cubeEvaluator.pathFromArray([cubeName, name]),
            granularity: subPropertyName
          });
          // for time dimension with granularity convertedToTz() is called internally in dimensionSql() flow,
          // so we need to ignore convertTz later even if context convertTzForRawTimeDimension is set to true
          return this.evaluateSymbolSqlWithContext(
            () => td.dimensionSql(),
            { ignoreConvertTzForTimeDimension: true },
          );
        } else {
          const sql = symbol.shared ? this.sharedDimensionSql(cubeName, name) : symbol.sql;
          let res = this.autoPrefixAndEvaluateSql(cubeName, sql, isMemberExpr);
          const memPath = this.cubeEvaluator.pathFromArray([cubeName, name]);

          // Skip view's member evaluation as there will be underlying cube's same member evaluation
          if (symbol.type === 'time' && !this.cubeEvaluator.cubeFromPath(memPath).isView) {
            if (this.safeEvaluateSymbolContext().timeShifts?.[memPath]) {
              if (symbol.shiftInterval) {
                throw new UserError(`Hierarchical time shift is not supported but was provided for '${memPath}'. Parent time shift is '${symbol.shiftInterval}' and current is '${this.safeEvaluateSymbolContext().timeShifts?.[memPath]}'`);
              }
              res = `(${this.addTimestampInterval(res, this.safeEvaluateSymbolContext().timeShifts?.[memPath])})`;
            } else if (this.safeEvaluateSymbolContext().commonTimeShift) {
              if (symbol.shiftInterval) {
                throw new UserError(`Hierarchical time shift is not supported but was provided for '${memPath}'. Parent time shift is '${symbol.shiftInterval}' and current is '${this.safeEvaluateSymbolContext().commonTimeShift}'`);
              }
              res = `(${this.addTimestampInterval(res, this.safeEvaluateSymbolContext().commonTimeShift)})`;
            }
          }

          if (this.safeEvaluateSymbolContext().convertTzForRawTimeDimension &&
            !this.safeEvaluateSymbolContext().ignoreConvertTzForTimeDimension &&
            !memberExpressionType &&
            symbol.type === 'time' &&
            this.cubeEvaluator.byPathAnyType(memberPathArray).ownedByCube
          ) {
            res = this.convertTz(res);
          }
          return res;
        }
      } else if (type === 'segment') {
        if ((this.safeEvaluateSymbolContext().renderedReference || {})[memberPath]) {
          return this.evaluateSymbolContext.renderedReference[memberPath];
        }
        return this.autoPrefixWithCubeName(cubeName, this.evaluateSql(cubeName, symbol.sql), isMemberExpr);
      }
      return this.evaluateSql(cubeName, symbol.sql);
    } finally {
      this.safeEvaluateSymbolContext().currentMember = parentMember;
      this.safeEvaluateSymbolContext().memberAccessViaView = parentAccessViaView;
    }
  }

  public memberMaskSql(cubeName: string, name: string, symbol: MemberSymbolDefinition): string {
    const { mask } = symbol;
    if (mask !== undefined && mask !== null) {
      if (typeof mask === 'object' && mask.sql) {
        const sqlCubeName = symbol.aliasMember ? symbol.aliasMember.split('.')[0] : cubeName;
        return this.autoPrefixAndEvaluateSql(sqlCubeName, mask.sql);
      }
      if (typeof mask === 'number') {
        return `${mask}`;
      }
      if (typeof mask === 'boolean') {
        return this.booleanLiteral(mask);
      }
      if (typeof mask === 'string') {
        return this.paramAllocator.allocateParam(mask);
      }
    }
    return this.defaultMaskSql(symbol.type);
  }

  public conditionalMemberMaskSql(cubeName: string, name: string, symbol: MemberSymbolDefinition, maskFilter: QueryFilterInput) {
    const maskedSql = this.memberMaskSql(cubeName, name, symbol);
    const result = this.evaluateSymbolSqlWithContext(
      () => {
        const filterSql = this.maskFilterToSql(maskFilter);
        if (!filterSql) {
          return maskedSql;
        }
        const originalSql = this.autoPrefixAndEvaluateSql(cubeName, symbol.sql);
        return this.caseWhenStatement([{ sql: filterSql, label: originalSql }], maskedSql);
      },
      { skipMasking: true, currentMember: null }
    );
    return result;
  }

  // Collects all member paths (member/dimension/measure) referenced anywhere in a
  // (possibly nested and/or) filter tree.
  public collectFilterMemberPaths(filter: QueryFilterInput | QueryFilterInput[] | null | undefined, acc: string[] = []) {
    if (!filter) {
      return acc;
    }
    if (Array.isArray(filter)) {
      filter.forEach(f => this.collectFilterMemberPaths(f, acc));
      return acc;
    }
    if (filter.and) {
      this.collectFilterMemberPaths(filter.and, acc);
    }
    if (filter.or) {
      this.collectFilterMemberPaths(filter.or, acc);
    }
    const member = filter.member || filter.dimension || filter.measure;
    if (member) {
      acc.push(member);
    }
    return acc;
  }

  // Returns true when every member referenced by the mask filter is part of the
  // query GROUP BY (regular dimensions or time dimensions with a granularity).
  // Conditional masking via CASE WHEN can only be applied to an aggregate measure
  // when the filter predicate is evaluated against grouped columns; otherwise the
  // generated SQL references ungrouped columns and fails on strict GROUP BY engines.
  public maskFilterReferencesOnlyGroupByMembers(maskFilter: QueryFilterInput) {
    const filterMembers = [...new Set(this.collectFilterMemberPaths(maskFilter))];
    if (!filterMembers.length) {
      return false;
    }
    const groupByMembers = new Set([
      ...this.dimensions
        .filter(d => !d.isMemberExpression && d.dimension)
        .map(d => d.dimension),
      ...this.timeDimensions
        .filter(td => td.granularity && td.dimension)
        .map(td => td.dimension),
    ]);
    return filterMembers.every(m => groupByMembers.has(m));
  }

  public maskFilterToSql(filter: QueryFilterInput | null | undefined) {
    if (!filter) {
      return null;
    }
    const filterItems = this.extractFiltersAsTree([filter]);
    if (!filterItems.length) {
      return null;
    }
    const initialized = filterItems.map(this.initFilter.bind(this));
    if (initialized.length === 1) {
      return initialized[0].filterToWhere();
    }
    const groupFilter = this.newGroupFilter({
      operator: 'and',
      values: initialized,
    });
    return groupFilter.filterToWhere();
  }

  public booleanLiteral(value: boolean): string {
    const { expressions } = this.sqlTemplates();
    return value ? expressions.true : expressions.false;
  }

  public defaultMaskSql(memberType: string) {
    const envMasks: Record<string, string | undefined> = {
      string: getEnv('accessPolicyMaskString'),
      time: getEnv('accessPolicyMaskTime'),
      boolean: getEnv('accessPolicyMaskBoolean'),
      number: getEnv('accessPolicyMaskNumber'),
    };
    const envMask = envMasks[memberType];
    if (envMask !== undefined && envMask !== null) {
      if (memberType === 'number') {
        return `${envMask}`;
      }
      if (memberType === 'boolean') {
        return this.booleanLiteral(envMask.toLowerCase() === 'true');
      }
      return this.paramAllocator.allocateParam(envMask);
    }
    return 'NULL';
  }

  public escapeStringLiteral(str: string) {
    return `'${str.replace(/'/g, '\'\'')}'`;
  }

  public autoPrefixAndEvaluateSql(cubeName: string, sql: SqlFn, isMemberExpr = false): string {
    return this.autoPrefixWithCubeName(cubeName, this.evaluateSql(cubeName, sql), isMemberExpr);
  }

  public concatStringsSql(strings: string[]) {
    return strings.join(' || ');
  }

  public primaryKeyNames(cubeName: string): Array<string> {
    const primaryKeys = this.cubeEvaluator.primaryKeys[cubeName];
    if (!primaryKeys || !primaryKeys.length) {
      throw new UserError(`One or more Primary key is required for '${cubeName}' cube`);
    }
    return primaryKeys.map((pk) => this.primaryKeyName(cubeName, pk));
  }

  public primaryKeyName(cubeName: string, primaryKey: string) {
    return `${cubeName}.${primaryKey}`;
  }

  public evaluateSql(
    cubeName: string,
    // `any`: callers pass the optional cube `sql` / `sqlTable` they know is set, and CustomSubQueryJoin's `Function`
    sql: any,
    options?: { sqlResolveFn?: (symbol: unknown, cube: string, propName: string, subPropName?: string) => unknown },
  ): string {
    options = options || {};
    const self = this;
    const { cubeEvaluator } = this;
    return cubeEvaluator.resolveSymbolsCall(sql, (name) => {
      const nextCubeName = cubeEvaluator.symbols[name] && name || cubeName;
      const resolvedSymbol =
        cubeEvaluator.resolveSymbol(
          cubeName,
          name
        );
      // eslint-disable-next-line no-underscore-dangle
      if (resolvedSymbol._objectWithResolvedProperties) {
        return resolvedSymbol;
      }
      return self.evaluateSymbolSql(nextCubeName, name, resolvedSymbol);
    }, {
      sqlResolveFn: options.sqlResolveFn || (
        (symbol: unknown, cube: string, propName: string, subPropName?: string) => self.evaluateSymbolSql(
          cube, propName, symbol, false, subPropName
        )
      ),
      cubeAliasFn: self.cubeAlias.bind(self),
      contextSymbols: this.parametrizedContextSymbols(),
      query: this,
      collectJoinHints: true,
    });
  }

  public withCubeAliasPrefix<T>(cubeAliasPrefix: string, fn: () => T): T {
    return this.evaluateSymbolSqlWithContext(fn, { cubeAliasPrefix });
  }

  /**
   * Evaluate escaped SQL-alias for cube or cube's property
   * (measure, dimension).
   */
  public cubeAlias(cubeName: string): string {
    const prefix = this.safeEvaluateSymbolContext().cubeAliasPrefix || this.cubeAliasPrefix;
    return this.escapeColumnName(
      this.aliasName(
        `${prefix
          ? prefix + '__' + this.aliasName(cubeName)
          : cubeName}`
      )
    );
  }

  public collectCubeNamesFor(fn: () => void): Array<string> {
    const context = { cubeNames: [] };
    this.evaluateSymbolSqlWithContext(
      fn,
      context
    );

    return R.uniq(context.cubeNames);
  }

  public collectJoinHintsFor(fn: () => void) {
    const context = { joinHints: [] };
    this.evaluateSymbolSqlWithContext(
      fn,
      context
    );
    return context.joinHints;
  }

  public collectMemberNamesFor(fn: () => void): Array<string> {
    const context = { memberNames: [] };
    this.evaluateSymbolSqlWithContext(
      fn,
      context
    );

    return R.uniq(context.memberNames);
  }

  /**
   * Only the Tesseract planner joins cube instances reached through a join alias.
   */
  public ensureNativePlannerForJoinAliases(path: string) {
    if (!(this.options.useNativeSqlPlanner ?? getEnv('nativeSqlPlanner'))) {
      throw new UserError(`'${path}' goes through a join alias, and join aliases require the Tesseract SQL planner`);
    }
  }

  /**
   * Names of the members the query reads. A member of a cube instance is named
   * by its path through the join alias, so policies can tell instances apart.
   */
  public collectAllMemberNames() {
    return this.evaluateSymbolSqlWithContext(() => this.collectAllMemberNamesInContext(), { instanceMemberNames: true });
  }

  public collectAllMemberNamesInContext() {
    return this.collectAllMemberValues(this.collectMemberNamesFor.bind(this), 'collectAllMemberNames');
  }

  /**
   * The cubes and views whose rows the query reads, whether or not it names a
   * member of them: a member expression like `COUNT(*)` names none, and a join
   * hint brings in a cube no member belongs to.
   */
  public collectReadCubeNames(): string[] {
    // A member behind a join alias reads an instance of its cube, not the cube
    const leaves: any[] = R.flatten(this.allMembersConcat(false).map(m => m.getMembers()))
      .filter((member: any) => member.cube?.() && !member.aliasPath);
    const namesNoMember = (member: any) => !!member.expression && R.flatten(
      this.collectFrom([{ getMembers: () => [member] }], this.collectMemberNamesFor.bind(this), 'collectMemberNamesFor')
    ).length === 0;
    // A view asked only for expressions that name no member is read from the
    // cubes its join paths start at. Any other member of it names the cubes it reads.
    const views = R.uniq(leaves.map(member => member.cube()).filter(cube => cube.isView));
    const viewRoots = views
      .filter(view => leaves.every(member => member.cube() !== view || namesNoMember(member)))
      .flatMap(view => this.viewRootCubeNames(view));

    return R.uniq(
      leaves.map(member => member.cube().name)
        .concat(viewRoots, R.flatten(this.queryLevelJoinHints) as string[], this.joinedCubeNames())
        .filter(R.identity)
    );
  }

  /**
   * The cubes the query joins. Without a single join for the whole query, the
   * native planner joins each measure to the rest of the query on its own.
   */
  protected joinedCubeNames(): string[] {
    const cubeNames = (join: FinishedJoinTree) => [join.root]
      .concat(join.joins.flatMap(j => [j.originalFrom, j.originalTo]));
    if (this.join) {
      return cubeNames(this.join);
    }
    const measures: any[] = this.measures;
    const rest = this.allMembersConcat(false).filter(member => !measures.includes(member));
    const joinMaps = this.queryJoinMap();

    return measures.flatMap((measure) => {
      const hints = R.uniq(this.enrichHintsWithJoinMap([
        ...this.queryLevelJoinHints,
        ...this.collectJoinHintsFromMembers([measure, ...rest]),
      ], joinMaps));
      // No hints give no join
      return this.tryJoinTreeForHints(hints).filter(R.identity).flatMap(cubeNames);
    });
  }

  /**
   * The cubes the join paths of a view start at. The join map keeps only the
   * paths longer than one cube, so a cube included on its own is taken from
   * the members it brings.
   */
  protected viewRootCubeNames(view: any): string[] {
    const joinMap: string[][] = view.joinMap || [];
    const reached = new Set(joinMap.flatMap(path => path.slice(1)));
    const included = (view.includedMembers || [])
      // A member behind a join alias belongs to an instance, not to a root
      .filter((member: any) => !member.path)
      .map((member: any) => member.memberPath.split('.')[0]);

    return R.uniq(joinMap.map(path => path[0]).concat(included)).filter(name => !reached.has(name));
  }

  /**
   * Keep direct and view-mediated reads separate, even when they reach the same
   * member. Only the latter may bypass the underlying cube's member restrictions.
   */
  public collectAllMemberAccesses(): { name: string; viaView: boolean }[] {
    type Access = { name: string; viaView: boolean; viewJoins: string[] };
    const collect = (fn: () => void) => {
      const context = { memberAccesses: [] as Access[], memberAccessViaView: false };
      this.evaluateSymbolSqlWithContext(fn, context);
      return context.memberAccesses;
    };
    const accesses = this.collectAllMemberValues(collect, 'collectAllMemberAccesses', false);
    const instanceOf = (name: string) => this.cubeEvaluator.resolveMemberPath(name)?.instancePath || name.split('.')[0];
    const viewOnlyInstances = new Map<string, boolean>();
    // The joins the view members of the query make: each read through a view carries the
    // join path it adds to the join tree, so both come from the same reference
    const viewJoins = new Set<string>();
    const viewReadInstances = new Set<string>();

    for (const access of accesses) {
      const instance = instanceOf(access.name);
      viewOnlyInstances.set(instance, (viewOnlyInstances.get(instance) ?? true) && access.viaView);
      access.viewJoins.forEach(join => viewJoins.add(join));
      if (access.viaView) {
        viewReadInstances.add(instance);
      }
    }

    // A join key gets view access only in a join a view makes: one a view member adds, or one
    // between cubes that both have reads through views. Its instance must have no direct reads.
    // Derive this after cache lookup so view-only queries cannot change later mixed queries' grants.
    const joinAccesses = (this.join ? this.join.joins : []).flatMap((j) => {
      const viewJoin = viewJoins.has(`${j.originalFrom}.${j.originalTo}`) ||
        (viewReadInstances.has(j.originalFrom) && viewReadInstances.has(j.originalTo));

      return this.collectFrom([this.joinConditionMember(j)], collect, 'collectAllMemberAccesses').map(access => ({
        ...access,
        viaView: access.viaView || (viewJoin && viewOnlyInstances.get(instanceOf(access.name)) !== false),
      }));
    });
    return R.uniq(accesses.concat(joinAccesses).map(({ name, viaView }) => ({ name, viaView })));
  }

  /**
   * The members read by the sub-query of each `sub_query` dimension the query
   * reaches, nested ones included. The sub-query reads them apart from the
   * query, so access policies are applied to each sub-query on its own.
   */
  public collectSubQueryMemberAccesses(
    accesses: { name: string; viaView: boolean }[] = this.collectAllMemberAccesses()
  ): SubQueryMemberAccesses[] {
    return this.subQueryMemberAccesses(accesses, false, []);
  }

  protected subQueryMemberAccesses(
    accesses: { name: string; viaView: boolean }[],
    parentViaView: boolean,
    path: string[],
  ): SubQueryMemberAccesses[] {
    const result: SubQueryMemberAccesses[] = [];

    for (const dimension of this.subQueryDimensions) {
      if (!path.includes(dimension)) {
        // A view grants the members its own members are built from
        const reads = accesses.filter(access => access.name === dimension);
        const viaView = parentViaView || (reads.length > 0 && reads.every(access => access.viaView));
        const { subQuery, cubeName } = this.subQueryDescription(dimension);
        // The sub-query groups by the primary key only to be joined back by it
        const joinKeys = new Set(this.primaryKeyNames(cubeName));
        const subQueryAccesses = subQuery.collectAllMemberAccesses();
        const nested = subQuery.subQueryMemberAccesses(subQueryAccesses, viaView, path.concat(dimension));
        result.push({
          dimension,
          accesses: subQueryAccesses
            .filter(access => !joinKeys.has(access.name))
            .map(access => ({ name: access.name, viaView: access.viaView || viaView })),
          nested: R.uniq(nested.map(n => n.dimension)),
          // The query reads the declaring cube itself and joins the sub-query back to it
          cubeNames: subQuery.collectReadCubeNames().filter(name => name !== cubeName),
        });
        result.push(...nested);
      }
    }
    return result;
  }

  /**
   * A rollup stores a sub-query dimension computed over all rows, so it can't
   * serve one whose sub-query, or a sub-query nested in it, has to apply a
   * filter of its own.
   */
  public readsFilteredSubQueryDimension(path: string[] = []): boolean {
    const filtered = new Set((this.options.subQueryFilters || []).map(f => f.dimension));
    if (filtered.size === 0) {
      return false;
    }
    return this.subQueryDimensions.some(d => filtered.has(d) || (
      !path.includes(d) &&
      this.subQueryDescription(d).subQuery.readsFilteredSubQueryDimension(path.concat(d))
    ));
  }

  protected collectAllMemberValues<T>(collect: (fn: () => void) => T[], cacheKey: string, includeJoins = true): T[] {
    const leaves: any[] = R.flatten(this.allMembersConcat(false).map(m => m.getMembers()));
    const aliased = leaves.filter(m => m.aliasPath);
    const names = aliased.length ?
      R.flatten(this.collectFromMembers(false, collect, cacheKey, m => !m.aliasPath, includeJoins)) :
      R.flatten(this.collectFromMembers(false, collect, cacheKey, undefined, includeJoins));
    // `subqueryJoins[].on` reads members too: the SQL API pushes `JOIN (...) ON ...` down as one query
    const subQueryJoinValues = this.collectFrom(this.joinMembersFromCustomSubQuery(), collect, [cacheKey, 'subqueryJoins']);
    return R.uniq(names.concat(subQueryJoinValues, aliased.flatMap(member => {
      const resolved = this.cubeEvaluator.resolveMemberPath(member.aliasPath);
      return this.evaluateSymbolSqlWithContext(
        () => R.flatten(this.collectFrom(
          [member],
          collect,
          [cacheKey, member.aliasPath]
        )),
        { memberInstance: { path: resolved!.instancePath, cube: resolved!.targetCube } }
      );
    })));
  }

  /**
   * The cube instance a member of `cubeName` read inside the instance being
   * evaluated belongs to, when the reference reaches `cubeName` through joins
   * without an alias: every join below an alias reaches an instance of its own.
   */
  public joinedMemberInstance(cubeName: string) {
    const instance = this.safeEvaluateSymbolContext().memberInstance;
    if (!instance || instance.cube === cubeName) {
      return undefined;
    }
    const hints = this.cubeEvaluator.joinHints() || [];
    const steps = hints[hints.length - 1] === cubeName ? hints : [cubeName];
    let current = instance;

    for (const step of steps) {
      if (step !== current.cube) {
        if (!this.cubeEvaluator.joinsWithoutAlias(current.cube, step)) {
          return undefined;
        }
        current = { path: `${current.path}.${step}`, cube: step };
      }
    }
    return current;
  }

  /**
   * The name of a member read inside the cube instance `instance`: the
   * instance's own cube and the cubes that cube joins directly belong to it.
   */
  public instanceMemberName(instance: { path: string, cube: string }, cubeName: string, name: string) {
    if (cubeName === instance.cube) {
      return `${instance.path}.${name}`;
    }
    const joins = this.cubeEvaluator.cubeFromPath(instance.cube).joins || [];
    if (joins.some(j => (j.alias ?? j.name) === cubeName)) {
      return `${instance.path}.${cubeName}.${name}`;
    }
    return this.cubeEvaluator.pathFromArray([cubeName, name]);
  }

  /**
   * The cube instance a reference through a join alias reaches, from inside
   * the instance being evaluated, if any.
   */
  public aliasedMemberInstance(aliasPath: string[], cubeName: string) {
    const outer = this.safeEvaluateSymbolContext().memberInstance;
    if (!outer) {
      return { path: aliasPath.join('.'), cube: cubeName };
    }
    if (aliasPath[0] === outer.cube) {
      return { path: [outer.path, ...aliasPath.slice(1)].join('.'), cube: cubeName };
    }
    const joins = this.cubeEvaluator.cubeFromPath(outer.cube).joins || [];
    const joinedDirectly = joins.some(j => (j.alias ?? j.name) === aliasPath[0]);
    return {
      path: (joinedDirectly ? [outer.path, ...aliasPath] : aliasPath).join('.'),
      cube: cubeName,
    };
  }

  public collectMultipliedMeasures(context: MeasureCollectionContext | undefined) {
    return (fn: () => void) => {
      const foundCompositeCubeMeasures: Record<string, any> = {};
      this.evaluateSymbolSqlWithContext(
        fn,
        { ...context, compositeCubeMeasures: foundCompositeCubeMeasures }
      );

      const renderContext: MeasureCollectionContext & {
        measuresToRender: MeasureHierarchyItem[];
        foundCompositeCubeMeasures: Record<string, boolean>;
        compositeCubeMeasures: Record<string, boolean>;
        rootMeasure: { value?: MeasureHierarchyItem };
      } = {
        ...context, measuresToRender: [], foundCompositeCubeMeasures, compositeCubeMeasures: {}, rootMeasure: {}
      };
      this.evaluateSymbolSqlWithContext(
        fn,
        renderContext
      );
      return renderContext.measuresToRender.length ?
        R.uniq(renderContext.measuresToRender) :
        [renderContext.rootMeasure.value];
    };
  }

  public collectLeafMeasures(fn: () => void): string[] {
    const context: { leafMeasures: Record<string, boolean> } = { leafMeasures: {} };
    this.evaluateSymbolSqlWithContext(
      fn,
      context
    );
    return Object.entries(context.leafMeasures)
      .filter(([, isLeaf]) => isLeaf)
      .map(([measure]) => measure);
  }

  public evaluateSymbolSqlWithContext<T>(fn: () => T, context: unknown): T {
    const oldContext = this.evaluateSymbolContext;
    this.evaluateSymbolContext = oldContext ? Object.assign({}, oldContext, context) : context;

    try {
      const result = fn();
      this.evaluateSymbolContext = oldContext;
      return result;
    } finally {
      this.evaluateSymbolContext = oldContext;
    }
  }

  public renderSqlMeasure(
    name: string,
    evaluateSql: string,
    symbol: MemberSymbolDefinition,
    cubeName: string,
    parentMeasure: string | undefined,
    orderBySql: RenderedOrderBy[]
  ) {
    const multiplied = this.multipliedJoinRowResult(cubeName) || false;
    const measurePath = `${cubeName}.${name}`;
    let resultMultiplied = multiplied;
    if (multiplied && (
      symbol.type === 'countDistinct' ||
      !this.safeEvaluateSymbolContext().hasMultipliedForPreAggregation && (
        symbol.type === 'number' && evaluateSql === 'count(*)' ||
        symbol.type === 'count' && !symbol.sql
      )
    )) {
      resultMultiplied = false;
    }
    if (parentMeasure &&
      (this.safeEvaluateSymbolContext().foundCompositeCubeMeasures || {})[parentMeasure] &&
      !(this.safeEvaluateSymbolContext().foundCompositeCubeMeasures || {})[measurePath]
    ) {
      this.safeEvaluateSymbolContext().measuresToRender.push({ multiplied: resultMultiplied, measure: measurePath, multiStage: symbol.multiStage });
    }
    if (this.safeEvaluateSymbolContext().foundCompositeCubeMeasures && !parentMeasure) {
      this.safeEvaluateSymbolContext().rootMeasure.value = { multiplied: resultMultiplied, measure: measurePath, multiStage: symbol.multiStage };
    }
    if (((this.evaluateSymbolContext || {}).renderedReference || {})[measurePath]) {
      return this.evaluateSymbolContext.renderedReference[measurePath];
    }
    if (
      this.safeEvaluateSymbolContext().ungrouped ||
      this.safeEvaluateSymbolContext().ungroupedForWrappingGroupBy
    ) {
      return evaluateSql === '*' ? '1' : evaluateSql;
    }
    if (this.ungrouped) {
      if (this.safeEvaluateSymbolContext().ungroupedAliases?.[measurePath]) {
        evaluateSql = this.safeEvaluateSymbolContext().ungroupedAliases[measurePath];
      }
      if ((this.safeEvaluateSymbolContext().ungroupedAliasesForCumulative || {})[measurePath]) {
        evaluateSql = this.safeEvaluateSymbolContext().ungroupedAliasesForCumulative[measurePath];
      }

      if (symbol.type === 'count' || symbol.type === 'countDistinct' || symbol.type === 'countDistinctApprox') {
        const sql = this.caseWhenStatement([{ sql: `(${evaluateSql}) IS NOT NULL`, label: '1' }]);
        return evaluateSql === '*' ? '1' : sql;
      } else {
        return evaluateSql;
      }
    }
    if ((this.safeEvaluateSymbolContext().ungroupedAliases || {})[measurePath]) {
      evaluateSql = (this.safeEvaluateSymbolContext().ungroupedAliases || {})[measurePath];
    }
    if ((this.safeEvaluateSymbolContext().ungroupedAliasesForCumulative || {})[measurePath]) {
      evaluateSql = (this.safeEvaluateSymbolContext().ungroupedAliasesForCumulative || {})[measurePath];
      const { topLevelMerge } = this.safeEvaluateSymbolContext();
      const onGroupedColumn = this.aggregateOnGroupedColumn(
        symbol, evaluateSql, topLevelMerge != null ? topLevelMerge : true, measurePath
      );
      if (onGroupedColumn) {
        return onGroupedColumn;
      }
    }
    if (symbol.multiStage) {
      const partitionBy = (this.multiStageDimensions.length || this.multiStageTimeDimensions.length) ?
        `PARTITION BY ${this.multiStageDimensions.concat(this.multiStageTimeDimensions).map(d => d.dimensionSql()).join(', ')} ` : '';
      if (symbol.type === 'rank') {
        return `${symbol.type}() OVER (${partitionBy}ORDER BY ${orderBySql.map(o => `${o.sql} ${o.dir}`).join(', ')})`;
      }
      if (!(
        R.equals(this.multiStageDimensions.map(d => d.expressionPath()), this.dimensions.map(d => d.expressionPath())) &&
        R.equals(this.multiStageTimeDimensions.map(d => d.expressionPath()), this.timeDimensions.map(d => d.expressionPath()))
      )) {
        let funDef;
        if (symbol.type === 'countDistinctApprox') {
          funDef = this.countDistinctApprox(evaluateSql);
        } else if (symbol.type === 'countDistinct' || symbol.type === 'count' && !symbol.sql && multiplied) {
          funDef = `count(distinct ${evaluateSql})`;
        } else if (CubeSymbols.isCalculatedMeasureType(symbol.type)) {
          // TODO calculated measure type will be ungrouped
          // if (this.multiStageDimensions.length !== this.dimensions.length) {
          //   throw new UserError(`Calculated measure '${measurePath}' uses group_by or reduce_by context modifiers while it isn't allowed`);
          // }
          return evaluateSql;
        } else {
          funDef = `${symbol.type}(${symbol.type}(${evaluateSql}))`;
        }
        return `${funDef} OVER(${partitionBy})`;
      }
    }
    if (symbol.type === 'countDistinctApprox') {
      return this.safeEvaluateSymbolContext().overTimeSeriesAggregate || this.options.preAggregationQuery ?
        this.hllInit(evaluateSql) :
        this.countDistinctApprox(evaluateSql);
    } else if (symbol.type === 'countDistinct' || symbol.type === 'count' && !symbol.sql && multiplied) {
      return `count(distinct ${evaluateSql})`;
    }
    if (multiplied) {
      if (symbol.type === 'number' && evaluateSql === 'count(*)') {
        return this.primaryKeyCount(cubeName, true);
      }
    }
    if (CubeSymbols.isCalculatedMeasureType(symbol.type)) {
      return evaluateSql;
    }
    return `${symbol.type}(${evaluateSql})`;
  }

  public aggregateOnGroupedColumn(symbol: MemberSymbolDefinition, evaluateSql: string, topLevelMerge: boolean, measurePath: string) {
    const cumulativeMeasureFilters = (this.safeEvaluateSymbolContext().cumulativeMeasureFilters || {})[measurePath];
    if (cumulativeMeasureFilters) {
      const sql = cumulativeMeasureFilters.filterToWhere();
      if (sql) {
        evaluateSql = this.caseWhenStatement([{ sql, label: evaluateSql }]);
      }
    }
    if (symbol.type === 'count' || symbol.type === 'sum') {
      return `sum(${evaluateSql})`;
    } else if (symbol.type === 'countDistinctApprox') {
      return topLevelMerge ? this.hllCardinalityMerge(evaluateSql) : this.hllMergeOnly(evaluateSql);
    } else if (symbol.type === 'min' || symbol.type === 'max') {
      return `${symbol.type}(${evaluateSql})`;
    }
    return undefined;
  }

  public topAggregateWrap(symbol: MemberSymbolDefinition, evaluateSql: string): string {
    if (symbol.type === 'countDistinctApprox') {
      return this.hllCardinality(evaluateSql);
    }
    return evaluateSql;
  }

  public hllInit(_sql: string): string {
    throw new UserError('Distributed approximate distinct count is not supported by this DB');
  }

  public hllMerge(_sql: string): string {
    throw new UserError('Distributed approximate distinct count is not supported by this DB');
  }

  public hllCardinality(_sql: string): string {
    throw new UserError('Distributed approximate distinct count is not supported by this DB');
  }

  public hllMergeOnly(sql: string): string {
    return this.hllMerge(sql);
  }

  public hllCardinalityMerge(sql: string): string {
    return this.hllMerge(sql);
  }

  public castToString(sql: string): string {
    return `CAST(${sql} as TEXT)`;
  }

  // eslint-disable-next-line @typescript-eslint/no-unused-vars
  public countDistinctApprox(sql: string): string {
    throw new UserError('Approximate distinct count is not supported by this DB');
  }

  public primaryKeyCount(cubeName: string, distinct: boolean): string {
    const primaryKeys = this.cubeEvaluator.primaryKeys[cubeName];
    const primaryKeySql = primaryKeys.length > 1 ?
      this.concatStringsSql(primaryKeys.map((pk) => this.castToString(this.primaryKeySql(pk, cubeName)))) :
      this.primaryKeySql(primaryKeys[0], cubeName);
    return `count(${distinct ? 'distinct ' : ''}${primaryKeySql})`;
  }

  public renderDimensionCase(symbol: { case: MemberCaseDefinition }, cubeName: string): string {
    const when = symbol.case.when.map((w: MemberCaseDefinition['when'][number]) => ({
      sql: this.evaluateSql(cubeName, w.sql),
      label: this.renderDimensionCaseLabel(w.label, cubeName)
    }));
    // `CASE ELSE x END` is invalid SQL, so a branchless case is just its else value.
    if (!when.length) {
      return symbol.case.else ? this.renderDimensionCaseLabel(symbol.case.else.label, cubeName) : 'NULL';
    }
    return this.caseWhenStatement(
      when,
      symbol.case.else && this.renderDimensionCaseLabel(symbol.case.else.label, cubeName)
    );
  }

  public renderDimensionCaseLabel(label: CaseLabel | undefined, cubeName: string): string {
    if (typeof label === 'object' && label.sql) {
      return this.evaluateSql(cubeName, label.sql);
    }
    return `'${label}'`;
  }

  public caseWhenStatement(when: { sql: unknown; label: unknown }[], elseLabel?: unknown): string {
    return `CASE
    ${when.map(w => `WHEN ${w.sql} THEN ${w.label}`).join('\n')}${elseLabel ? ` ELSE ${elseLabel}` : ''} END`;
  }

  // `any`: `symbol.filters` is optional and checked only through `hasOwnFilters`, which doesn't narrow it
  public applyMeasureFilters(evaluateSql: '*' | string, symbol: any, cubeName: string) {
    const pushDownFilterSql = this.safeEvaluateSymbolContext().patchMeasurePushDownFilterSql;
    const hasOwnFilters = symbol.filters && symbol.filters.length;

    if (!hasOwnFilters && !pushDownFilterSql) {
      return evaluateSql;
    }

    const parts: any[] = [];
    if (hasOwnFilters) {
      parts.push(this.evaluateMeasureFilters(symbol, cubeName));
    }
    if (pushDownFilterSql) {
      parts.push(pushDownFilterSql);
    }
    const where = parts.join(' AND ');

    return `CASE WHEN ${where} THEN ${evaluateSql === '*' ? '1' : evaluateSql} END`;
  }

  public evaluateMeasureFilters(symbol: { filters: SqlDefinition[] }, cubeName: string): string {
    return this.evaluateFiltersArray(symbol.filters, cubeName);
  }

  public evaluateFiltersArray(filtersArray: SqlDefinition[], cubeName: string): string {
    return filtersArray.map((f: SqlDefinition) => this.evaluateSql(cubeName, f.sql))
      .map((s: unknown) => `(${s})`).join(' AND ');
  }

  public primaryKeySql(primaryKeyName: string, cubeName: string): string {
    const primaryKeyDimension = this.cubeEvaluator.dimensionByPath([cubeName, primaryKeyName]);
    return this.evaluateSymbolSql(
      cubeName,
      primaryKeyName,
      primaryKeyDimension
    );
  }

  public multipliedJoinRowResult(cubeName: string): boolean | undefined {
    // this.join not initialized on collectCubeNamesForSql
    return this.join?.multiplicationFactor[cubeName];
  }

  public inDbTimeZone(date: string) {
    return localTimestampToUtc(this.timezone || 'UTC', this.timestampFormat(), date);
  }

  public timestampFormat(): string {
    return 'YYYY-MM-DD[T]HH:mm:ss.SSS[Z]';
  }

  public timestampPrecision(): number {
    return 3;
  }

  // eslint-disable-next-line @typescript-eslint/no-unused-vars
  public convertTz(field: string): string {
    throw new Error('Not implemented');
  }

  /**
   * URL-encode a SQL expression. Override in dialect-specific query classes
   * for native URL encoding support. Default implementation uses REPLACE
   * chains for the most common characters.
   */
  public urlEncode(sql: string): string {
    return `REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(CAST(${sql} as TEXT), '%', '%25'), '&', '%26'), '=', '%3D'), '+', '%2B'), ' ', '%20')`;
  }

  // eslint-disable-next-line @typescript-eslint/no-unused-vars
  public timeGroupedColumn(granularity: string, dimension: string): string {
    throw new Error('Not implemented');
  }

  /**
   * Returns sql for source expression floored to timestamps aligned with
   * intervals relative to origin timestamp point
   * @param interval (a value expression of type interval)
   * @param source (a value expression of type timestamp/date)
   * @param origin (a value expression of type timestamp/date without timezone)
   */
  // eslint-disable-next-line @typescript-eslint/no-unused-vars
  public dateBin(interval: string, source: string, origin: string): string {
    throw new Error('Date bin function, required for custom time dimension granularities, is not implemented for this data source');
    // Different syntax possible in different DBs
  }

  /**
   * Returns the lowest time unit for the interval
   */
  protected diffTimeUnitForInterval(interval: string): string {
    if (/second/i.test(interval)) {
      return 'second';
    } else if (/minute/i.test(interval)) {
      return 'minute';
    } else if (/hour/i.test(interval)) {
      return 'hour';
    } else if (/day/i.test(interval)) {
      return 'day';
    } else if (/week/i.test(interval)) {
      return 'day';
    } else if (/month/i.test(interval)) {
      return 'month';
    } else if (/quarter/i.test(interval)) {
      return 'month';
    } else /* if (/year/i.test(interval)) */ {
      return 'year';
    }
  }

  public dimensionTimeGroupedColumn(dimension: string, granularity: Granularity): string {
    let dtDate;

    // Interval is aligned with natural calendar, so we can use DATE_TRUNC
    if (granularity.isNaturalAligned()) {
      if (granularity.granularityOffset) {
        // Example: DATE_TRUNC(interval, dimension - INTERVAL 'offset') + INTERVAL 'offset'
        dtDate = this.subtractInterval(dimension, granularity.granularityOffset);
        dtDate = this.timeGroupedColumn(granularity.granularityFromInterval(), dtDate);
        dtDate = this.addInterval(dtDate, granularity.granularityOffset);

        return dtDate;
      }

      return this.timeGroupedColumn(granularity.granularityFromInterval(), dimension);
    }

    return this.dateBin(granularity.granularityInterval, dimension, granularity.originLocalFormatted());
  }

  /**
   * Evaluate alias for specific cube's property.
   */
  public aliasName(name: string, isPreAggregationName: boolean | null = false): string {
    if (this.options.memberToAlias && this.options.memberToAlias[name]) {
      return this.options.memberToAlias[name];
    }
    return this.canonicalAliasName(name, isPreAggregationName);
  }

  /**
   * Alias of a member when the query asks for none (`memberToAlias`). A pre-aggregation
   * table is built by a query asking for none, so its columns go by these names however
   * the query reading it aliases its own output.
   */
  public canonicalAliasName(name: string, isPreAggregationName: boolean | null = false): string {
    const path = name.split('.');
    if (path[0] && this.cubeEvaluator.cubeExists(path[0]) && this.cubeEvaluator.cubeFromPath(path[0]).sqlAlias) {
      const cubeName = path[0];
      path.splice(0, 1);
      path.unshift(this.cubeEvaluator.cubeFromPath(cubeName).sqlAlias as string);
      name = this.cubeEvaluator.pathFromArray(path);
    }
    // TODO: https://github.com/cube-js/cube.js/issues/4019
    // use single underscore for pre-aggregations to avoid fail of pre-aggregation name replace
    const lowercaseName = name.toLowerCase();
    if (lowercaseName === '__user' || lowercaseName === '__cubejoinfield') {
      return name;
    }
    return inflection.underscore(name).replace(/\./g, isPreAggregationName ? '_' : '__');
  }

  public newSubQuery(options: BaseQueryOptions): this {
    return this.compilers.createQuery(this.constructor as typeof BaseQuery, this.subQueryOptions(options)) as this;
  }

  public newSubQueryForCube(cube: string, options: BaseQueryOptions) {
    options = { ...options };
    if (this.options.queryFactory) {
      // When dealing with rollup joins, it's crucial to use the correct parameter allocator for the specific cube in use.
      // By default, we'll use BaseQuery, but it's important to note that different databases (Oracle, PostgreSQL, MySQL, Druid, etc.)
      // have unique parameter allocator symbols. Using the wrong allocator can break the query, especially when rollup joins involve
      // different cubes that require different allocators.
      const query = this.options.queryFactory.createQuery(cube, this.compilers, { ...this.subQueryOptions(options), paramAllocator: null });
      // Its dialect is `cube`'s, but its members can reach a cube of another data source
      query.detectDataSource();
      return query;
    }

    return this.newSubQuery(options);
  }

  public subQueryOptions(options: BaseQueryOptions): BaseQueryOptions {
    return {
      paramAllocator: this.paramAllocator,
      timezone: this.timezone,
      preAggregationQuery: this.options.preAggregationQuery,
      useOriginalSqlPreAggregationsInPreAggregation: this.options.useOriginalSqlPreAggregationsInPreAggregation,
      disableRollupPreAggregations: this.options.disableRollupPreAggregations,
      // The caller's object, not a copy: a recording one keeps its cache key apart
      contextSymbols: this.options.contextSymbols || this.contextSymbols,
      preAggregationsSchema: this.preAggregationsSchemaOption,
      cubeStorePreAggregationsSchema: this.cubeStorePreAggregationsSchemaOption,
      cubeLatticeCache: this.options.cubeLatticeCache,
      historyQueries: this.options.historyQueries,
      externalQueryClass: this.options.externalQueryClass,
      queryFactory: this.options.queryFactory,
      useNativeSqlPlanner: this.options.useNativeSqlPlanner,
      localRefreshKey: this.options.localRefreshKey,
      [SUB_QUERY_OPTIONS]: true,
      ...options,
    };
  }

  public cacheKeyQueries(transformFn?: (cube: string, refreshKeyTuple: RefreshKeyTuple) => RefreshKeyTuple) { // TODO collect sub queries
    if (!this.safeEvaluateSymbolContext().preAggregationQuery) {
      const preAggregationForQuery = this.preAggregations.findPreAggregationForQuery();
      if (preAggregationForQuery) {
        return [];
      }
    }

    return this.refreshKeysByCubes(this.allCubeNames, transformFn);
  }

  public refreshKeysByCubes(cubes: string[], transformFn?: (cube: string, refreshKeyTuple: RefreshKeyTuple) => RefreshKeyTuple) {
    const refreshKeyQueryByCube = (cube: string): RefreshKeyTuple => {
      const cubeFromPath: any = this.cubeEvaluator.cubeFromPath(cube);
      if (cubeFromPath.refreshKey) {
        if (cubeFromPath.refreshKey.sql) {
          return [
            this.withoutWatermark(
              `the refresh_key of cube '${cube}'`,
              () => this.evaluateSql(cube, cubeFromPath.refreshKey.sql),
            ),
            {
              external: false,
              renewalThreshold: cubeFromPath.refreshKey.every
                ? this.refreshKeyRenewalThresholdForInterval(cubeFromPath.refreshKey, false)
                : this.defaultRefreshKeyRenewalThreshold()
            },
            this
          ];
        }

        if (cubeFromPath.refreshKey.every) {
          const [sql, external, query] = this.everyRefreshKeySql(cubeFromPath.refreshKey);
          return [
            this.refreshKeySelect(sql),
            {
              external,
              renewalThreshold: this.refreshKeyRenewalThresholdForInterval(cubeFromPath.refreshKey),
              ...this.localRefreshKeyOptions(cubeFromPath.refreshKey, query)
            },
            query
          ];
        }
      }

      const defaultEveryRefreshKey = this.defaultEveryRefreshKey();
      const [sql, external, query] = this.everyRefreshKeySql(defaultEveryRefreshKey);
      return [
        this.refreshKeySelect(sql),
        {
          external,
          renewalThreshold: this.defaultRefreshKeyRenewalThreshold(),
          ...this.localRefreshKeyOptions(defaultEveryRefreshKey, query)
        },
        query
      ];
    };

    return cubes.map(cube => [cube, refreshKeyQueryByCube(cube)] as [string, RefreshKeyTuple])
      .map(([cube, refreshKeyTuple]) => (transformFn ? transformFn(cube, refreshKeyTuple) : refreshKeyTuple))
      // The query is viewed through an untupled buildSqlAndParams() so the options can be appended to its result
      .map(([sql, options, query]: [string, RefreshKeyQueryOptions, { paramAllocator: { buildSqlAndParams(sql: string): unknown[] } }]) => (
        query.paramAllocator.buildSqlAndParams(sql).concat(options)
      ));
  }

  public aggSelectForDimension(cube: string, dimension: BaseTimeDimension, aggFunction: string) {
    const cubeNamesForTimeDimension = this.collectFrom(
      [dimension],
      this.collectCubeNamesFor.bind(this),
      'collectCubeNamesFor'
    );
    if (cubeNamesForTimeDimension.length === 1 && cubeNamesForTimeDimension[0] === cube) {
      const dimensionSql = this.dimensionSql(dimension);
      return `select ${aggFunction}(${this.convertTz(dimensionSql)}) from ${this.cubeSql(cube)} ${this.asSyntaxTable} ${this.cubeAlias(cube)}`;
    }

    // Handle case that requires joins
    const subQuery = this.newSubQuery({
      dimensions: [dimension.dimension],
      rowLimit: null,
    });

    const dimensionSql = subQuery.dimensionSql(dimension);
    const fromClause = subQuery.query();

    return `select ${aggFunction}(${subQuery.convertTz(dimensionSql)}) from ${fromClause}`;
  }

  public cubeCardinalityQueries() { // TODO collect sub queries
    return R.fromPairs(this.allCubeNames
      .map(cube => [
        cube,
        this.paramAllocator.buildSqlAndParams(`select count(*) as ${this.escapeColumnName('total_count')} from ${this.cubeSql(cube)} ${this.asSyntaxTable} ${this.cubeAlias(cube)}`)
      ]));
  }

  public renewalThreshold(refreshKeyAllSetManually: boolean): number {
    return refreshKeyAllSetManually ? 24 * 60 * 60 : 6 * 60 * 60;
  }

  public nowTimestampSql() {
    return 'NOW()';
  }

  public unixTimestampSql() {
    return `EXTRACT(EPOCH FROM ${this.nowTimestampSql()})`;
  }

  public preAggregationTableName(cube: string, preAggregationName: string, skipSchema?: boolean) {
    const tblName = this.aliasName(`${cube}.${preAggregationName}`, true);
    if (skipSchema) {
      return tblName;
    }
    const schema = this.preAggregationSchemaFor(cube, preAggregationName);
    return `${schema ? `${schema}.` : ''}${tblName}`;
  }

  /**
   * The name a pre-aggregation's tables have in the data source. It differs from
   * `preAggregationTableName` only for an external one with `cubeStorePreAggregationsSchema`
   * set: its temp tables are built in the pre-aggregations schema, not the Cube Store one.
   */
  protected sourcePreAggregationTableName(cube: string, preAggregationName: string, skipSchema?: boolean): string {
    const tblName = this.aliasName(`${cube}.${preAggregationName}`, true);
    if (skipSchema) {
      return tblName;
    }
    const schema = this.preAggregationSchema();
    return `${schema ? `${schema}.` : ''}${tblName}`;
  }

  /**
   * Schema of the tables built in the data source. External pre-aggregations land in
   * `preAggregationSchemaFor()`, which differs when `cubeStorePreAggregationsSchema` is set.
   */
  public preAggregationSchema() {
    return this.preAggregationsSchemaOption;
  }

  public cubeStorePreAggregationSchema(): string | undefined {
    return this.cubeStorePreAggregationsSchemaOption;
  }

  /**
   * Schema the table of `cube`'s pre-aggregation lives in. `preAggregationName` is its
   * name or its `sqlAlias`, as table names are built from either.
   */
  public preAggregationSchemaFor(cube: string, preAggregationName: string): string {
    const cubeStoreSchema = this.cubeStorePreAggregationSchema();
    if (cubeStoreSchema && this.isExternalPreAggregation(cube, preAggregationName)) {
      return cubeStoreSchema;
    }
    return this.preAggregationSchema();
  }

  protected isExternalPreAggregation(cube: string, preAggregationName: string): boolean {
    if (!this.cubeEvaluator.cubeExists(cube)) {
      return false;
    }
    const preAggregations = this.cubeEvaluator.preAggregationsForCube(cube);
    const preAggregation = preAggregations[preAggregationName] ||
      Object.values(preAggregations).find(p => p.sqlAlias === preAggregationName);
    return !!preAggregation?.external;
  }

  public preAggregationLoadSql(cube: string, preAggregation: EvaluatedPreAggregationDefinition, tableName: string) {
    const sqlAndParams = this.preAggregationSql(cube, preAggregation);
    return [`CREATE TABLE ${tableName} AS ${sqlAndParams[0]}`, sqlAndParams[1]];
  }

  public preAggregationPreviewSql(tableName: string) {
    return this.paramAllocator.buildSqlAndParams(`SELECT * FROM ${tableName} LIMIT 1000`);
  }

  public indexSql(
    cube: string,
    preAggregation: EvaluatedPreAggregationDefinition,
    index: PreAggregationIndexDefinition & (Required<Pick<PreAggregationIndexDefinition, 'columns'>> | { columns?: undefined }),
    indexName: string,
    tableName: string,
  ): [string, unknown[]] {
    if (preAggregation.external && this.externalQueryClass) {
      return this.externalQuery().indexSql(cube, preAggregation, index, indexName, tableName);
    }

    if (index.columns) {
      const escapedColumns = this.evaluateIndexColumns(cube, index);
      return this.paramAllocator.buildSqlAndParams(this.createIndexSql(indexName, tableName, escapedColumns));
    } else {
      throw new Error('Index SQL support is not implemented');
    }
  }

  public evaluateIndexColumns(cube: string, index: Required<Pick<PreAggregationIndexDefinition, 'columns'>>): string[] {
    const columns = this.cubeEvaluator.evaluateReferences(cube, index.columns, { originalSorting: true });
    return (columns as string[]).map(column => {
      const path = column.split('.');
      if (path[0] &&
        this.cubeEvaluator.cubeExists(path[0]) &&
        (
          this.cubeEvaluator.isMeasure(path) ||
          this.cubeEvaluator.isDimension(path) ||
          this.cubeEvaluator.isSegment(path)
        )
      ) {
        if (path.length === 3 && this.cubeEvaluator.isDimension(path.slice(0, 2))) {
          const dimensionDef = this.cubeEvaluator.dimensionByPath(path.slice(0, 2));
          if (dimensionDef.type === 'time' &&
            this.cubeEvaluator.resolveGranularity([path[0], path[1], 'granularities', path[2]])) {
            const td = this.newTimeDimension({
              dimension: `${path[0]}.${path[1]}`,
              granularity: path[2],
            });
            return td.unescapedAliasName();
          }
        }
        return this.aliasName(column);
      } else {
        return column;
      }
    }).map(c => this.escapeColumnName(c));
  }

  public createIndexSql(indexName: string, tableName: string, escapedColumns: string[]) {
    return `CREATE INDEX ${indexName} ON ${tableName} (${escapedColumns.join(', ')})`;
  }

  /**
   * Rollup methods render `this`, so a call on the user query would silently return its SQL.
   * Only the `preAggregationQuery` flag is checked: it rules out the user query, not a query
   * built for another pre-aggregation.
   */
  protected assertPreAggregationSqlEvaluationQuery(method: string, cube: string) {
    if (!this.options.preAggregationQuery) {
      throw new Error(`${method}() for '${cube}' must be called on its SQL evaluation query, see preAggregationQueryForSqlEvaluation()`);
    }
  }

  public preAggregationSql(cube: string, preAggregation: EvaluatedPreAggregationDefinition) {
    if (preAggregation.type === 'autoRollup' || preAggregation.type === 'rollup') {
      this.assertPreAggregationSqlEvaluationQuery('preAggregationSql', cube);
    }

    return this.cacheValue(
      ['preAggregationSql', cube, JSON.stringify(preAggregation)],
      () => {
        const { collectOriginalSqlPreAggregations } = this.safeEvaluateSymbolContext();
        if (preAggregation.type === 'autoRollup' || preAggregation.type === 'rollup') {
          return this.evaluateSymbolSqlWithContext(() => this.buildSqlAndParams(), {
            collectOriginalSqlPreAggregations
          });
        } else if (preAggregation.type === 'originalSql') {
          const originalSqlPreAggregationQuery = this.preAggregations.originalSqlPreAggregationQuery(
            cube,
            preAggregation
          );
          const cubeFromPath = this.cubeEvaluator.cubeFromPath(cube);
          return originalSqlPreAggregationQuery.paramAllocator.buildSqlAndParams(originalSqlPreAggregationQuery.evaluateSymbolSqlWithContext(
            () => {
              if (cubeFromPath.sqlTable) {
                return `SELECT * FROM ${originalSqlPreAggregationQuery.cubeSql(cube)}`;
              }
              return originalSqlPreAggregationQuery.evaluateSql(cube, cubeFromPath.sql);
            },
            { preAggregationQuery: true, collectOriginalSqlPreAggregations }
          ));
        }
        throw new UserError(`Unknown pre-aggregation type '${preAggregation.type}' in '${cube}'`);
      },
      { inputProps: { collectOriginalSqlPreAggregations: [] }, cache: this.queryCache }
    );
  }

  public preAggregationOutputColumnTypes(cube: string, preAggregation: EvaluatedPreAggregationDefinition) {
    if (preAggregation.type === 'rollup') {
      this.assertPreAggregationSqlEvaluationQuery('preAggregationOutputColumnTypes', cube);
    }

    return this.cacheValue(
      ['preAggregationOutputColumnTypes', cube, JSON.stringify(preAggregation)],
      () => {
        if (!preAggregation.outputColumnTypes) {
          return null;
        }

        if (preAggregation.type === 'rollup') {
          const evaluatedMapOutputColumnTypes = preAggregation.outputColumnTypes.reduce((acc: Map<string, PreAggregationOutputColumnType>, outputColumnType: PreAggregationOutputColumnType) => {
            acc.set(outputColumnType.name, outputColumnType);
            return acc;
          }, new Map());

          const findSchemaType = (member: string) => {
            const outputSchemaType = evaluatedMapOutputColumnTypes.get(member);
            if (!outputSchemaType) {
              throw new UserError(`Output schema type for ${member} not found in pre-aggregation ${preAggregation}`);
            }

            return {
              name: this.aliasName(member),
              type: outputSchemaType.type,
            };
          };

          // The order of the output columns is important, it should match the order in the select statement
          const outputColumnTypes = [
            ...(this.dimensions || []).map(d => findSchemaType(d.dimension)),
            ...(this.timeDimensions || []).map(t => ({
              name: `${this.aliasName(t.dimension)}_${t.granularity}`,
              type: 'TIMESTAMP'
            })),
            ...(this.measures || []).map(m => findSchemaType(m.measure)),
          ];

          return outputColumnTypes;
        }
        throw new UserError('Output schema is only supported for rollup pre-aggregations');
      },
      { inputProps: {}, cache: this.queryCache }
    );
  }

  public preAggregationUniqueKeyColumns(cube: string, preAggregation: PreAggregationDefinitionExtended) {
    if (preAggregation.uniqueKeyColumns) {
      return preAggregation.uniqueKeyColumns.map((key: string) => this.aliasName(`${cube}.${key}`));
    }

    return this.dimensionColumns();
  }

  public preAggregationReadOnly(_cube: string, _preAggregation: EvaluatedPreAggregationDefinition): boolean {
    return false;
  }

  public preAggregationAllowUngroupingWithPrimaryKey(_cube: string, _preAggregation: PreAggregationDefinitionExtended): boolean {
    return false;
  }

  // Takes effect only for a dialect whose templates define `tesseract.full_key_aggregate_union_null`.
  protected unionFullKeyAggregateEnabled(): boolean {
    return true;
  }

  public sqlTemplates(): any {
    return {
      functions: {
        SUM: 'SUM({{ args_concat }})',
        MIN: 'MIN({{ args_concat }})',
        MAX: 'MAX({{ args_concat }})',
        COUNT: 'COUNT({{ args_concat }})',
        COUNT_DISTINCT: 'COUNT(DISTINCT {{ args_concat }})',
        AVG: 'AVG({{ args_concat }})',
        STDDEV_POP: 'STDDEV_POP({{ args_concat }})',
        STDDEV_SAMP: 'STDDEV_SAMP({{ args_concat }})',
        VAR_POP: 'VAR_POP({{ args_concat }})',
        VAR_SAMP: 'VAR_SAMP({{ args_concat }})',
        COVAR_POP: 'COVAR_POP({{ args_concat }})',
        COVAR_SAMP: 'COVAR_SAMP({{ args_concat }})',
        GROUP_ANY: 'max({{ expr }})',
        STRING_AGG: 'STRING_AGG({% if distinct %}DISTINCT {% endif %}{{ args_concat }})',
        COALESCE: 'COALESCE({{ args_concat }})',
        CONCAT: 'CONCAT({{ args_concat }})',
        FLOOR: 'FLOOR({{ args_concat }})',
        CEIL: 'CEIL({{ args_concat }})',
        TRUNC: 'TRUNC({{ args_concat }})',
        // Window functions. The SQL API resolves a window function to `functions/<NAME>`
        // just like any other function, so a built-in without an entry here is never
        // pushed down: the window, and everything computed on top of it, is left to
        // post processing over a row-capped result. These are the SQL:2003 window
        // functions, supported by every dialect that supports windowing at all, so they
        // live in the base and a dialect missing one deletes it.
        LAG: 'LAG({{ args_concat }})',
        LEAD: 'LEAD({{ args_concat }})',
        ROW_NUMBER: 'ROW_NUMBER({{ args_concat }})',
        RANK: 'RANK({{ args_concat }})',
        DENSE_RANK: 'DENSE_RANK({{ args_concat }})',
        PERCENT_RANK: 'PERCENT_RANK({{ args_concat }})',
        CUME_DIST: 'CUME_DIST({{ args_concat }})',
        // Unreachable from the SQL API until CORE-831: DataFusion types NTILE's argument
        // `Exact([UInt64])` and will not coerce an integer literal to it, so the query
        // fails to plan. Kept because the template itself is right - once the fork's
        // signature is relaxed, NTILE pushes down with no change here.
        NTILE: 'NTILE({{ args_concat }})',
        FIRST_VALUE: 'FIRST_VALUE({{ args_concat }})',
        LAST_VALUE: 'LAST_VALUE({{ args_concat }})',
        NTH_VALUE: 'NTH_VALUE({{ args_concat }})',

        // There is a difference in behaviour of these function processing in different DBs and DWHs.
        // The SQL standard requires greatest and least to return null in case one argument is null.
        // However, many DBMS ignore NULL values (mostly because greatest and least were often supported
        // decades before they were added to the SQL standard in 2023).
        // Cube follows the Postgres implementation (as we mimic the Postgres protocol) and ignores NULL values.
        // So these functions are enabled on a driver-specific basis for databases that ignores NULLs.
        // LEAST: 'LEAST({{ args_concat }})',
        // GREATEST: 'GREATEST({{ args_concat }})',

        LOWER: 'LOWER({{ args_concat }})',
        UPPER: 'UPPER({{ args_concat }})',
        LEFT: 'LEFT({{ args_concat }})',
        RIGHT: 'RIGHT({{ args_concat }})',
        SQRT: 'SQRT({{ args_concat }})',
        ABS: 'ABS({{ args_concat }})',
        ACOS: 'ACOS({{ args_concat }})',
        ASIN: 'ASIN({{ args_concat }})',
        ATAN: 'ATAN({{ args_concat }})',
        COS: 'COS({{ args_concat }})',
        EXP: 'EXP({{ args_concat }})',
        LN: 'LN({{ args_concat }})',
        LOG: 'LOG({{ args_concat }})',
        DLOG10: 'LOG10({{ args_concat }})',
        PI: 'PI()',
        POWER: 'POWER({{ args_concat }})',
        SIN: 'SIN({{ args_concat }})',
        TAN: 'TAN({{ args_concat }})',
        REPEAT: 'REPEAT({{ args_concat }})',
        NULLIF: 'NULLIF({{ args_concat }})',
        ROUND: 'ROUND({{ args_concat }})',

        TRIM: 'TRIM({{ args_concat }})',
        SUBSTR: 'SUBSTRING({{ args_concat }})',
        CHARACTERLENGTH: 'CHAR_LENGTH({{ args[0] }})',

        // Non-ANSI functions
        BTRIM: 'BTRIM({{ args_concat }})',
        LTRIM: 'LTRIM({{ args_concat }})',
        RTRIM: 'RTRIM({{ args_concat }})',
        ATAN2: 'ATAN2({{ args_concat }})',
        COT: 'COT({{ args_concat }})',
        DEGREES: 'DEGREES({{ args_concat }})',
        RADIANS: 'RADIANS({{ args_concat }})',
        SIGN: 'SIGN({{ args_concat }})',
        ASCII: 'ASCII({{ args_concat }})',
        STRPOS: 'POSITION({{ args[1] }} IN {{ args[0] }})',
        REPLACE: 'REPLACE({{ args_concat }})',
        DATEDIFF: 'DATEDIFF({{ date_part }}, {{ args[1] }}, {{ args[2] }})',
        TO_CHAR: 'TO_CHAR({{ args_concat }})',
        // DATEADD is being rewritten to DATE_ADD
        // DATEADD: 'DATEADD({{ date_part }}, {{ interval }}, {{ args[2] }})',
        DATE: 'DATE({{ args_concat }})',

        PERCENTILECONT: 'PERCENTILE_CONT({{ args_concat }})',
        WIDTH_BUCKET: 'WIDTH_BUCKET({{ args_concat }})',
      },
      statements: {
        select: '{% if ctes %} WITH {% if recursive %}RECURSIVE {% endif %}\n' +
          '{{ ctes | join(\',\n\') }}\n' +
          '{% endif %}' +
          'SELECT {% if distinct %}DISTINCT {% endif %}' +
          '{{ select_concat | map(attribute=\'aliased\') | join(\', \') }} {% if from %}\n' +
          'FROM (\n' +
          '{{ from | indent(2, true) }}\n' +
          ') AS {{ from_alias }}{% elif from_prepared %}\n' +
          'FROM {{ from_prepared }}' +
          '{% endif %}' +
          '{% for join in joins %}\n{{ join }}{% endfor %}' +
          '{% if filter %}\nWHERE {{ filter }}{% endif %}' +
          '{% if group_by %}\nGROUP BY {{ group_by }}{% endif %}' +
          '{% if having %}\nHAVING {{ having }}{% endif %}' +
          '{% if order_by %}\nORDER BY {{ order_by | map(attribute=\'expr\') | join(\', \') }}{% endif %}' +
          '{% if limit is not none %}\nLIMIT {{ limit }}{% endif %}' +
          '{% if offset is not none %}\nOFFSET {{ offset }}{% endif %}',
        group_by_exprs: '{{ group_by | map(attribute=\'index\') | join(\', \') }}',
        join: '{{ join_type }} JOIN {{ source }} ON {{ condition }}',
        union: '{% for query in queries %}(\n' +
          '{{ query | indent(2, true) }}\n' +
          ')' +
          '{% if not loop.last %}\nUNION {% if not distinct %}ALL {% endif %}{% endif %}' +
          '{% endfor %}' +
          '{% if limit is not none %}\nLIMIT {{ limit }}{% endif %}',
        cte: '{{ alias }} AS ({{ query | indent(2, true) }})',
        time_series_select: 'SELECT date_from::timestamp AS "date_from",\n' +
          'date_to::timestamp AS "date_to" \n' +
          'FROM(\n' +
          '    VALUES ' +
          '{% for time_item in seria  %}' +
          '(\'{{ time_item | join(\'\\\', \\\'\') }}\')' +
          '{% if not loop.last %}, {% endif %}' +
          '{% endfor %}' +
          ') AS dates (date_from, date_to)',
        time_series_get_range: 'SELECT {{ max_expr }} as {{ quoted_max_name }},\n' +
          '{{ min_expr }} as {{ quoted_min_name }}\n' +
          'FROM {{ from_prepared }}\n' +
          '{% if filter %}WHERE {{ filter }}{% endif %}',
        calc_groups_join: '{% if original_sql %}{{ original_sql }}\n{% endif %}' +
        '{% for group in groups  %}' +
        '{% if original_sql or not loop.first %}CROSS JOIN\n{% endif %}' +
        '(\n' +
        '{% for value in group.values  %}' +
        'SELECT {{ value }} as {{ group.name }}' +
        '{% if not loop.last %} UNION ALL\n{% endif %}' +
        '{% endfor %}' +
        ') AS {{ group.alias }}\n' +
        '{% endfor %}'
      },
      expressions: {
        column_reference: '{% if table_name %}{{ table_name }}.{% endif %}{{ name }}',
        column_aliased: '{{expr}} {{quoted_alias}}',
        query_aliased: '{{ query }} AS {{ quoted_alias }}',
        case: 'CASE{% if expr %} {{ expr }}{% endif %}{% for when, then in when_then %} WHEN {{ when }} THEN {{ then }}{% endfor %}{% if else_expr %} ELSE {{ else_expr }}{% endif %} END',
        is_null: '({{ expr }} IS {% if negate %}NOT {% endif %}NULL)',
        binary: '({{ left }} {{ op }} {{ right }})',
        // Integer division with PostgreSQL semantics: truncation toward zero.
        // Plain `/` is correct for dialects where int / int is integer division;
        // dialects with decimal or float `/` must override this template
        int_division: '({{ left }} / {{ right }})',
        sort: '{{ expr }} {% if asc %}ASC{% else %}DESC{% endif %} NULLS {% if nulls_first %}FIRST{% else %}LAST{% endif %}',
        order_by: '{% if index %} {{ index }} {% else %} {{ expr }} {% endif %} {% if asc %}ASC{% else %}DESC{% endif %}{% if nulls_first %} NULLS FIRST{% endif %}',
        cast: 'CAST({{ expr }} AS {{ data_type }})',
        window_function: '{{ fun_call }} OVER ({% if partition_by_concat %}PARTITION BY {{ partition_by_concat }}{% if order_by_concat or window_frame %} {% endif %}{% endif %}{% if order_by_concat %}ORDER BY {{ order_by_concat }}{% if window_frame %} {% endif %}{% endif %}{% if window_frame %}{{ window_frame }}{% endif %})',
        window_frame_bounds: '{{ frame_type }} BETWEEN {{ frame_start }} AND {{ frame_end }}',
        in_list: '{{ expr }} {% if negated %}NOT {% endif %}IN ({{ in_exprs_concat }})',
        subquery: '({{ expr }})',
        in_subquery: '{{ expr }} {% if negated %}NOT {% endif %}IN {{ subquery_expr }}',
        rollup: 'ROLLUP({{ exprs_concat }})',
        cube: 'CUBE({{ exprs_concat }})',
        negative: '-({{ expr }})',
        not: 'NOT ({{ expr }})',
        add_interval: '{{ date }} + interval \'{{ interval }}\'',
        sub_interval: '{{ date }} - interval \'{{ interval }}\'',
        true: 'TRUE',
        false: 'FALSE',
        like: '{{ expr }} {% if negated %}NOT {% endif %}LIKE {{ pattern }}',
        ilike: '{{ expr }} {% if negated %}NOT {% endif %}ILIKE {{ pattern }}',
        like_escape: '{{ like_expr }} ESCAPE {{ escape_char }}',
        within_group: '{{ fun_sql }} WITHIN GROUP (ORDER BY {{ within_group_concat }})',
        concat_strings: '{{ strings | join(\' || \' ) }}',
        wrap_segment_select: '{{ expr }}',
        wrap_segment_filter: '{{ expr }}',
        wrap_boolean_dimension: '{{ expr }}',
        rolling_window_expr_timestamp_cast: '{{ value }}',
        // Timestamp constants arrive as ISO-8601 UTC strings ('2021-01-01T00:00:00.000Z').
        // ANSI CAST of the quoted value is the most portable default; dialects override
        // with their exact parsing construct. A bare unquoted value is never valid SQL
        timestamp_literal: 'CAST(\'{{ value }}\' AS TIMESTAMP)',
        between: '{{ expr }} {% if negated %}NOT {% endif %}BETWEEN {{ low }} AND {{ high }}',
      },
      tesseract: {
        ilike: '{{ expr }} {% if negated %}NOT {% endif %}ILIKE {{ pattern }}', // May require different overloads in Tesseract than the ilike from expressions used in SQLAPI.
        series_bounds_cast: '{{ expr }}',
        bool_param_cast: '{{ expr }}',
        number_param_cast: '{{ expr }}',
        time_in_list_column_cast: '{{ expr }}',
        time_in_list_param_cast: '{{ expr }}',
        // Tesseract uses its own join type templates, decoupled from `join_types`
        // which are used by the SQL API push down. FULL is opt-in per dialect.
        join_types_inner: 'INNER',
        join_types_left: 'LEFT',
      },
      filters: {
        equals: '{{ column }} = {{ value }}{{ is_null_check }}',
        not_equals: '{{ column }} <> {{ value }}{{ is_null_check }}',
        or_is_null_check: ' OR {{ column }} IS NULL',
        set_where: '{{ column }} IS NOT NULL',
        not_set_where: '{{ column }} IS NULL',
        in: '{{ column }} IN ({{ values_concat }}){{ is_null_check }}',
        not_in: '{{ column }} NOT IN ({{ values_concat }}){{ is_null_check }}',
        time_range_filter: '{{ column }} >= {{ from_timestamp }} AND {{ column }} <= {{ to_timestamp }}',
        time_not_in_range_filter: '{{ column }} < {{ from_timestamp }} OR {{ column }} > {{ to_timestamp }}',
        gt: '{{ column }} > {{ param }}',
        gte: '{{ column }} >= {{ param }}',
        lt: '{{ column }} < {{ param }}',
        lte: '{{ column }} <= {{ param }}',
        like_pattern: '{% if start_wild %}\'%\' || {% endif %}{{ value }}{% if end_wild %}|| \'%\'{% endif %}',
        // Stays bare - Cube Store rejects ESCAPE. Dialects with no default escape char add the
        // clause in `like_pattern`/`tesseract.ilike`, some in driver packages (Pinot, Dremio,
        // Druid, DuckDB) - a sweep of this directory misses them. Wrong for ksqlDB (no ESCAPE).
        like_escape_char: '\\',
        always_true: '1 = 1'

      },
      operators: {},
      quotes: {
        identifiers: '"',
        escape: '""'
      },
      params: {
        param: '?'
      },
      join_types: {
        inner: 'INNER',
        left: 'LEFT',
        right: 'RIGHT',
        full: 'FULL',
      },
      window_frame_types: {
        rows: 'ROWS',
        range: 'RANGE',
      },
      window_frame_bounds: {
        preceding: '{% if n is not none %}{{ n }}{% else %}UNBOUNDED{% endif %} PRECEDING',
        current_row: 'CURRENT ROW',
        following: '{% if n is not none %}{{ n }}{% else %}UNBOUNDED{% endif %} FOLLOWING',
      },
      types: {
        string: 'STRING',
        boolean: 'BOOLEAN',
        tinyint: 'TINYINT',
        smallint: 'SMALLINT',
        integer: 'INTEGER',
        bigint: 'BIGINT',
        float: 'FLOAT',
        double: 'DOUBLE',
        decimal: 'DECIMAL({{ precision }},{{ scale }})',
        timestamp: 'TIMESTAMP',
        date: 'DATE',
        time: 'TIME',
        interval: 'INTERVAL',
        binary: 'BINARY',
      },
    };
  }

  public preAggregationQueryForSqlEvaluation(
    cube: string,
    preAggregation: EvaluatedPreAggregationDefinition,
    context: EvaluateReferencesContext = {},
  ): BaseQuery {
    if (preAggregation.type === 'autoRollup') {
      return this.preAggregations.autoRollupPreAggregationQuery(cube, preAggregation);
    } else if (preAggregation.type === 'rollup') {
      return this.preAggregations.rollupPreAggregationQuery(cube, preAggregation, context);
    } else if (preAggregation.type === 'originalSql') {
      return this;
    }
    throw new Error(`Pre-aggregation type '${preAggregation.type}' has no SQL evaluation query`);
  }

  public parseCronSyntax(every: string) {
    // Use the Unix epoch as the reference point for calculating dayOffset.
    // The refresh key SQL formula is: FLOOR((unix_timestamp - dayOffset) / interval)
    // Since Unix timestamps are measured from Thu, 01 Jan 1970 00:00:00 UTC,
    // week boundaries naturally fall on Thursdays when dividing by 604800 (1 week).
    // By calculating dayOffset from the epoch to the first cron fire time,
    // we correctly shift the boundaries to align with the desired day of week.
    const opt = {
      utc: true,
      currentDate: new Date(0) // Unix epoch
    };

    try {
      const interval = cronParser.parseExpression(every, opt);
      let dayOffset = interval.next().getTime();
      const dayOffsetPrev = interval.prev().getTime();

      // If the cron fires exactly at the epoch, use 0 as dayOffset
      if (dayOffsetPrev === 0) {
        dayOffset = 0;
      }

      return {
        start: interval.next(),
        end: interval.next(),
        dayOffset: dayOffset / 1000, // Convert from ms to seconds
      };
    } catch (err) {
      throw new UserError(`Invalid cron string '${every}' in refreshKey (${err})`);
    }
  }

  public calcIntervalForCronString(refreshKey: { every?: string, timezone?: string }) {
    const every = refreshKey.every || '1 hour';

    const { start, end, dayOffset } = this.parseCronSyntax(every);

    const interval = (end.getTime() - start.getTime()) / 1000;

    if (
      !/^(\*|\d+)? ?(\*|\d+) (\*|\d+) \* \* (\*|\d+)$/g.test(every.replace(/ +/g, ' ').replace(/^ | $/g, ''))
    ) {
      throw new UserError(`Your cron string ('${every}') is correct, but we support only equal time intervals.`);
    }

    let utcOffset = 0;

    if (refreshKey.timezone || this.timezone) {
      // TODO: falls back to UTC instead of `this.timezone` when only the query timezone is set
      utcOffset = moment.tz(refreshKey.timezone as string).utcOffset() * 60;
    }

    return {
      utcOffset,
      interval,
      dayOffset,
    };
  }

  /**
   * Both the rendered SQL and the descriptor handed to the orchestrator for local
   * evaluation derive from this, so they cannot disagree on the formula.
   */
  public everyRefreshKeyParts(refreshKey: { every?: string, timezone?: string }): { utcOffset: number, interval: number, dayOffset: number, cron: boolean } {
    const every = refreshKey.every || '1 hour';

    if (/^(\d+) (second|minute|hour|day|week)s?$/.test(every)) {
      return {
        utcOffset: this.timezone ? moment.tz(this.timezone).utcOffset() * 60 : 0,
        interval: this.parseSecondDuration(every),
        dayOffset: 0,
        cron: false,
      };
    }

    return { ...this.calcIntervalForCronString(refreshKey), cron: true };
  }

  /**
   * @param query the instance that rendered the SQL, when it differs from `this`
   */
  protected localRefreshKeyOptions(refreshKey: { every?: string, timezone?: string }, query?: BaseQuery) {
    return this.localRefreshKey
      ? { localRefreshKey: (query || this).everyRefreshKeyParts(refreshKey) }
      : {};
  }

  public everyRefreshKeySql(refreshKey: { every?: string, timezone?: string }, external = false): [string, boolean, BaseQuery] {
    if (this.externalQueryClass) {
      return this.externalQuery().everyRefreshKeySql(refreshKey, true);
    }

    const { utcOffset, interval, dayOffset, cron } = this.everyRefreshKeyParts(refreshKey);

    if (!cron) {
      const utcOffsetPrefix = utcOffset ? `${utcOffset} + ` : '';
      return [this.floorSql(`(${utcOffsetPrefix}${this.unixTimestampSql()}) / ${interval}`), external, this];
    }

    /**
     * Small explanation how it works for every `0 8 * * *`
     * 28800 is a $dayOffset
     *
     * SELECT ((3600 * 8 - 28800) / 86400); -- 0
     * SELECT ((3600 * 16 - 28800) / 86400); -- 0
     * SELECT ((3600 * 24 - 28800) / 86400); -- 0
     * SELECT ((3600 * (24 + 8) - 28800) / 86400); -- 1
     * SELECT ((3600 * (48 + 8) - 28800) / 86400); -- 2
     */
    return [this.floorSql(`(${utcOffset} + ${this.unixTimestampSql()} - ${dayOffset}) / ${interval}`), external, this];
  }

  public granularityFor(momentDate: moment.Moment): string {
    const obj = momentDate.toObject();
    const weekDay = momentDate.isoWeekday();
    if (
      obj.months === 0 &&
      obj.date === 1 &&
      obj.hours === 0 &&
      obj.minutes === 0 &&
      obj.seconds === 0 &&
      obj.milliseconds === 0
    ) {
      return 'year';
    } else if (
      obj.date === 1 &&
      obj.hours === 0 &&
      obj.minutes === 0 &&
      obj.seconds === 0 &&
      obj.milliseconds === 0
    ) {
      return 'month';
    } else if (
      weekDay === 1 &&
      obj.hours === 0 &&
      obj.minutes === 0 &&
      obj.seconds === 0 &&
      obj.milliseconds === 0
    ) {
      return 'week';
    } else if (
      obj.hours === 0 &&
      obj.minutes === 0 &&
      obj.seconds === 0 &&
      obj.milliseconds === 0
    ) {
      return 'day';
    } else if (
      obj.minutes === 0 &&
      obj.seconds === 0 &&
      obj.milliseconds === 0
    ) {
      return 'hour';
    } else if (
      obj.seconds === 0 &&
      obj.milliseconds === 0
    ) {
      return 'minute';
    } else if (
      obj.milliseconds === 0
    ) {
      return 'second';
    }
    return 'second'; // TODO return 'millisecond';
  }

  protected parseInterval(interval: string): [number, string] {
    const intervalMatch = interval.match(/^(-?\d+) (second|minute|hour|day|week|month|quarter|year)s?$/);
    if (!intervalMatch) {
      throw new UserError(`Invalid interval: ${interval}`);
    }

    const duration = parseInt(intervalMatch[1], 10);

    return [duration, intervalMatch[2]];
  }

  public negateInterval(interval: string): string {
    const [duration, grunularity] = this.parseInterval(interval);

    return `${duration * -1} ${grunularity}`;
  }

  public parseSecondDuration(interval: string): number {
    const [duration, type] = this.parseInterval(interval);

    const secondsInInterval = SecondsDurations[type as keyof typeof SecondsDurations];
    return secondsInInterval * duration;
  }

  public floorSql(numeric: string): string {
    return `FLOOR(${numeric})`;
  }

  public incrementalRefreshKey(query: BaseQuery, originalRefreshKey: string, options: { window?: string; refreshKeyQuery?: BaseQuery } = {}) {
    const refreshKeyQuery = options.refreshKeyQuery || query;
    const updateWindow = options.window;
    const timeDimension = query.timeDimensions[0];

    // TODO use timeDimension from refreshKeyQuery directly
    const dateTo = refreshKeyQuery.timeStampCast(refreshKeyQuery.paramAllocator.allocateParam(timeDimension.dateTo()));
    return refreshKeyQuery.caseWhenStatement([{
      sql: `${refreshKeyQuery.nowTimestampSql()} < ${updateWindow ?
        refreshKeyQuery.addTimestampInterval(dateTo, updateWindow) :
        dateTo
      }`,
      label: originalRefreshKey
    }]);
  }

  public defaultRefreshKeyRenewalThreshold() {
    return 10;
  }

  public defaultEveryRefreshKey() {
    return {
      every: '10 seconds'
    };
  }

  /**
   * Some databases can return dynamically column name, for example Cube Store
   *
   * SELECT FLOOR((UNIX_TIMESTAMP()) / 60);
   * +-------------------------------------------+
   * | floor(Int64(1625395697) Divide Int64(60)) |
   * +-------------------------------------------+
   * | 27089928                                  |
   * +-------------------------------------------+
   * 1 row in set (0.00 sec)
   */
  protected refreshKeySelect(sql: string): string {
    return `SELECT ${sql} as refresh_key`;
  }

  public partitionInvalidateKeyQueries(_cube: string, _preAggregation: EvaluatedPreAggregationDefinition) {
    // this is not used across all dialects, atm only in KsqlQuery.
  }

  public preAggregationInvalidateKeyQueries(
    cube: string,
    preAggregation: EvaluatedPreAggregationDefinition & { refreshKey?: RefreshKeyDefinition },
    preAggregationName: string,
    queryForSqlEvaluation: BaseQuery,
  ): unknown[][] {
    return this.cacheValue(
      // The name stands for `refreshKey.sql`: it's a function, which JSON.stringify() drops
      ['preAggregationInvalidateKeyQueries', cube, preAggregationName, JSON.stringify(preAggregation)],
      () => {
        if (preAggregation.refreshKey) {
          if (preAggregation.refreshKey.sql) {
            return [this.sqlRefreshKeyQuery(
              queryForSqlEvaluation,
              queryForSqlEvaluation.evaluateSql(cube, preAggregation.refreshKey.sql),
              preAggregation.refreshKey,
            )];
          }

          // eslint-disable-next-line prefer-const
          let [refreshKey, refreshKeyExternal, refreshKeyQuery] = this.everyRefreshKeySql(preAggregation.refreshKey);
          const renewalThreshold = this.refreshKeyRenewalThresholdForInterval(preAggregation.refreshKey);
          if (preAggregation.refreshKey.incremental) {
            if (!preAggregation.partitionGranularity) {
              throw new UserError(`Incremental refresh key can only be used for partitioned pre-aggregations but set for non-partitioned '${cube}.${preAggregationName}'`);
            }
            // TODO Case when partitioned originalSql is resolved for query without time dimension.
            // Consider fallback to not using such originalSql for consistency?
            if (
              queryForSqlEvaluation.timeDimensions.length &&
              queryForSqlEvaluation.timeDimensions[0].dateRange
            ) {
              refreshKey = this.incrementalRefreshKey(
                queryForSqlEvaluation,
                refreshKey,
                { window: preAggregation.refreshKey.updateWindow, refreshKeyQuery }
              );
            }
          }

          if (preAggregation.refreshKey.every || preAggregation.refreshKey.incremental) {
            // An incremental key is wrapped into `CASE WHEN NOW() < <dateTo + updateWindow>`
            // against an allocated partition range param, so it is not reproducible from
            // a time interval alone.
            const localRefreshKeyOptions = preAggregation.refreshKey.incremental
              ? {}
              : this.localRefreshKeyOptions(preAggregation.refreshKey, refreshKeyQuery);

            return [this.everyRefreshKeyQuery(refreshKeyQuery, refreshKey, refreshKeyExternal, renewalThreshold, {
              incremental: preAggregation.refreshKey.incremental,
              updateWindowSeconds: preAggregation.refreshKey.updateWindow &&
                this.parseSecondDuration(preAggregation.refreshKey.updateWindow),
              renewalThresholdOutsideUpdateWindow: preAggregation.refreshKey.incremental &&
                24 * 60 * 60,
              ...localRefreshKeyOptions
            })];
          }
        }

        if (preAggregation.type === 'originalSql') {
          return this.evaluateSymbolSqlWithContext(
            () => this.refreshKeysByCubes([cube]),
            { preAggregationQuery: true }
          );
        }

        if (
          !queryForSqlEvaluation.allCubeNames.find(c => {
            const fromPath = this.cubeEvaluator.cubeFromPath(c);
            return fromPath.refreshKey && (fromPath.refreshKey as any).sql;
          })
        ) {
          const cubeFromPath = this.cubeEvaluator.cubeFromPath(cube);
          return queryForSqlEvaluation.evaluateSymbolSqlWithContext(
            () => queryForSqlEvaluation.cacheKeyQueries(
              (refreshKeyCube, [refreshKeySQL, refreshKeyQueryOptions, refreshKeyQuery]) => {
                if (!cubeFromPath.refreshKey) {
                  const hourlyRefreshKey = { every: '1 hour' };
                  const [sql, external, query] = this.everyRefreshKeySql(hourlyRefreshKey);

                  return [
                    this.refreshKeySelect(sql),
                    {
                      external,
                      renewalThreshold: this.defaultRefreshKeyRenewalThreshold(),
                      ...this.localRefreshKeyOptions(hourlyRefreshKey, query)
                    },
                    query
                  ];
                }

                return [refreshKeySQL, refreshKeyQueryOptions, refreshKeyQuery];
              }
            ),
            { preAggregationQuery: true }
          );
        }

        return queryForSqlEvaluation.evaluateSymbolSqlWithContext(
          () => queryForSqlEvaluation.cacheKeyQueries(),
          { preAggregationQuery: true }
        );
      },
      { inputProps: { collectOriginalSqlPreAggregations: [] }, cache: this.queryCache }
    );
  }

  /**
   * The watermark query of a refresh group, rendered in the dialect of the cube that defines it.
   * It is the group's refresh key, and one of a pre-aggregation's own when its SQL reads it.
   */
  public refreshGroupInvalidateKeyQueries(groupPath: string): unknown[][] {
    return this.cacheValue(
      ['refreshGroupInvalidateKeyQueries', groupPath],
      () => this.compiledRefreshGroupValue(
        this.compilerCache.getRefreshGroupQueriesCacheInstance(),
        groupPath,
        (contextSymbols) => this.renderRefreshGroupInvalidateKeyQueries(groupPath, contextSymbols),
      ),
      { cache: this.queryCache }
    );
  }

  /**
   * The version a refresh group's snapshot is kept by: a hash of its watermark query and of what
   * each of its pre-aggregations is built as. A security context the SQL renders differently in
   * has a version of its own.
   */
  public refreshGroupVersion(groupPath: string): string {
    return this.cacheValue(
      ['refreshGroupVersion', groupPath],
      () => this.compiledRefreshGroupValue(
        this.compilerCache.getRefreshGroupVersionsCacheInstance(),
        groupPath,
        (contextSymbols) => this.renderRefreshGroupVersion(groupPath, contextSymbols),
      ),
      { cache: this.queryCache }
    );
  }

  /**
   * Rendering takes queries of the group's cubes, so a value is kept for the compiled model, keyed
   * by every option the group's SQL renders differently with. Of the context, only the values the
   * rendering read are part of the key, so contexts that differ elsewhere share the value.
   */
  protected compiledRefreshGroupValue<T extends {}>(
    cache: LRUCache<string, T>,
    groupPath: string,
    render: (contextSymbols: Record<string, unknown>) => T,
  ): T {
    const { contextSymbols } = this.options;
    const baseKey = JSON.stringify([
      groupPath,
      this.options.queryFactory ? null : this.constructor.name,
      this.timezone,
      ContextReads.topLevelKeys(contextSymbols),
      this.preAggregationsSchemaOption,
      this.cubeStorePreAggregationsSchemaOption,
      this.options.useOriginalSqlPreAggregationsInPreAggregation,
      this.options.localRefreshKey,
    ]);
    const readsCache = this.compilerCache.getRefreshGroupContextReadsCacheInstance();
    const readSets = readsCache.get(baseKey) || [];
    const keyFor = (paths: ContextRead[]) => {
      const valuesKey = ContextReads.valuesKey(contextSymbols, paths);
      return valuesKey === undefined ? undefined : JSON.stringify([baseKey, paths, valuesKey]);
    };

    for (const paths of readSets) {
      const key = keyFor(paths);
      const cached = key === undefined ? undefined : cache.get(key);
      if (cached !== undefined) {
        return cached;
      }
    }
    const reads = new ContextReads(contextSymbols || {});
    const value = render(reads.recordingContextSymbols());
    const paths = reads.readPaths();
    if (!readSets.some(known => JSON.stringify(known) === JSON.stringify(paths))) {
      // A few sets at most: what a group's SQL reads changes only with the values it branches on
      readsCache.set(baseKey, [...readSets, paths].slice(-16));
    }
    const key = keyFor(paths);
    if (key !== undefined) {
      cache.set(key, value);
    }
    return value;
  }

  protected renderRefreshGroupVersion(groupPath: string, contextSymbols: Record<string, unknown>): string {
    const group = this.cubeEvaluator.refreshGroupByPath(groupPath);
    if (!group) {
      throw new UserError(`Refresh group '${groupPath}' is not defined`);
    }
    const query = this.newSubQueryForCube(group.cube, { rowLimit: null, offset: null, preAggregationQuery: true, contextSymbols });
    const members = this.cubeEvaluator.refreshGroupMembers(groupPath)
      .map(({ cube, preAggregationName }) => query.preAggregations.refreshGroupMemberStructure(cube, preAggregationName));
    return crypto.createHash('md5')
      .update(JSON.stringify([query.refreshGroupInvalidateKeyQueries(groupPath), members]))
      .digest('hex');
  }

  protected renderRefreshGroupInvalidateKeyQueries(groupPath: string, contextSymbols: Record<string, unknown>): unknown[][] {
    const group = this.cubeEvaluator.refreshGroupByPath(groupPath);
    if (!group) {
      throw new UserError(`Refresh group '${groupPath}' is not defined`);
    }
    const query = this.newSubQueryForCube(group.cube, { rowLimit: null, offset: null, preAggregationQuery: true, contextSymbols });
    const { watermark } = group;
    const watermarkQuery = query.sqlRefreshKeyQuery(
      query,
      query.evaluateSymbolSqlWithContext(() => query.evaluateSql(group.cube, watermark.sql), { preAggregationQuery: true }),
      watermark,
    );
    if ((watermarkQuery[1] as unknown[]).some(param => watermarkParamGroup(param))) {
      throw new UserError(`The watermark of refresh group '${groupPath}' can't use WATERMARKS`);
    }
    return [watermarkQuery];
  }

  /**
   * Where `WATERMARKS` is being evaluated and can't be used: the queries of a cube's refresh key
   * run on their own, with no refresh group state to read the watermark from.
   */
  protected watermarkRefusedIn: string | undefined;

  protected withoutWatermark<T>(where: string, fn: () => T): T {
    const previous = this.watermarkRefusedIn;
    this.watermarkRefusedIn = where;

    try {
      return fn();
    } finally {
      this.watermarkRefusedIn = previous;
    }
  }

  /**
   * The param `WATERMARKS.<group>` renders as in the SQL of `cubeName`: the orchestrator
   * replaces it with the watermark of that refresh group of the cube.
   */
  public watermarkParam(cubeName: string, group: string): string {
    if (this.watermarkRefusedIn) {
      throw new UserError(`WATERMARKS.${group} can't be used in ${this.watermarkRefusedIn}`);
    }
    return this.paramAllocator.allocateParam(watermarkParam(BaseQuery.cubeRefreshGroupId(this.cubeEvaluator, cubeName, group)));
  }

  /**
   * The group `WATERMARKS.<group>` names: one of the cube's groups, by name alone or by
   * `cube.group` path.
   */
  protected static cubeRefreshGroupId(cubeEvaluator: CubeEvaluator, cubeName: string, group: string): string {
    const groupIds = cubeEvaluator.cubeRefreshGroupIds(cubeName);
    const matches = groupIds.filter(id => id === group || id.substring(id.lastIndexOf('.') + 1) === group);
    if (matches.length > 1) {
      throw new UserError(
        `WATERMARKS.${group} in cube '${cubeName}' could be any of refresh groups ${matches.join(', ')}: ` +
        'name one as WATERMARKS.<cube>.<group>'
      );
    }
    if (!matches.length) {
      throw new UserError(`WATERMARKS.${group} is used in cube '${cubeName}', which isn't in refresh group '${group}'`);
    }
    return matches[0];
  }

  /**
   * The watermark query and version of each refresh group a `WATERMARKS` param of `paramLists`
   * stands for: the version names the snapshot the watermark is read from.
   */
  public watermarkQueries(...paramLists: (unknown[] | undefined)[]): Record<string, { query: unknown[], version: string }> | undefined {
    const groupIds = new Set(paramLists.flatMap(params => (params || []).map(watermarkParamGroup).filter(Boolean) as string[]));
    if (!groupIds.size) {
      return undefined;
    }
    return Object.fromEntries([...groupIds].map(groupId => [
      groupId,
      { query: this.refreshGroupInvalidateKeyQueries(groupId)[0], version: this.refreshGroupVersion(groupId) },
    ]));
  }

  /**
   * What, along with the group, names the record a query that reads none of its group's
   * pre-aggregations reads WATERMARKS from: the one its pre-aggregations would be served from.
   */
  public watermarkScope(): WatermarkScope {
    return {
      timezone: this.options.timezone,
      preAggregationsSchema: this.preAggregationSchema(),
    };
  }

  /**
   * A refresh key's `sql`, evaluated in `query`, with its options. Shared by pre-aggregations and
   * refresh groups, so the same key renews the same way in both.
   */
  // `any`: callers pass a pre-aggregation's or a refresh group's refresh key
  protected sqlRefreshKeyQuery(query: BaseQuery, sql: string, refreshKey: any): unknown[] {
    return (query.paramAllocator.buildSqlAndParams(sql) as any[]).concat({
      external: false,
      renewalThreshold: refreshKey.every
        ? this.refreshKeyRenewalThresholdForInterval(refreshKey, false)
        : this.defaultRefreshKeyRenewalThreshold(),
    });
  }

  /** The query of an `every` refresh key, from `everyRefreshKeySql`, with its options. */
  protected everyRefreshKeyQuery(
    refreshKeyQuery: BaseQuery,
    refreshKeySql: string,
    external: boolean,
    renewalThreshold: number,
    options: Record<string, unknown>,
  ): unknown[] {
    return (refreshKeyQuery.paramAllocator.buildSqlAndParams(this.refreshKeySelect(refreshKeySql)) as any[]).concat({
      external,
      renewalThreshold,
      ...options,
    });
  }

  // `any`: preAggregationInvalidateKeyQueries() passes a refresh key whose `every` is optional, tested as a string here
  public refreshKeyRenewalThresholdForInterval(refreshKey: any, everyWithoutSql = true): number {
    const { every } = refreshKey;

    if (/^(\d+) (second|minute|hour|day|week)s?$/.test(every)) {
      const threshold = Math.max(Math.round(this.parseSecondDuration(every) / (everyWithoutSql ? 10 : 1)), 1);

      if (everyWithoutSql) {
        return Math.min(threshold, 300);
      }

      return threshold;
    }

    const { interval } = this.calcIntervalForCronString(refreshKey);
    const threshold = Math.max(Math.round(interval / (everyWithoutSql ? 10 : 1)), 1);

    if (everyWithoutSql) {
      return Math.min(threshold, 300);
    }

    return threshold;
  }

  public preAggregationStartEndQueries(cube: string, preAggregation: EvaluatedPreAggregationDefinition) {
    const references = this.cubeEvaluator.evaluatePreAggregationReferences(cube, preAggregation);
    const timeDimension = this.newTimeDimension(references.timeDimensions[0]);

    return this.evaluateSymbolSqlWithContext(() => [
      this.paramAllocator.buildSqlAndParams(
        preAggregation.refreshRangeStart && this.evaluateSql(cube, preAggregation.refreshRangeStart.sql) ||
        this.aggSelectForDimension(timeDimension.path()[0], timeDimension, 'min')
      ),
      this.paramAllocator.buildSqlAndParams(
        preAggregation.refreshRangeEnd && this.evaluateSql(cube, preAggregation.refreshRangeEnd.sql) ||
        this.aggSelectForDimension(timeDimension.path()[0], timeDimension, 'max')
      )
    ], { preAggregationQuery: true });
  }

  public parametrizedContextSymbols() {
    if (!this.parametrizedContextSymbolsValue) {
      this.parametrizedContextSymbolsValue = Object.assign({
        filterParams: this.filtersProxy(),
        filterGroup: this.filterGroupFunction(),
        sqlUtils: {
          convertTz: this.convertTz.bind(this),
          urlEncode: this.urlEncode.bind(this)
        },
        queryContext: CubeSymbols.queryContextUnavailable(),
        watermark: (cubeName: string, group: string) => this.watermarkParam(cubeName, group),
      }, R.map(
        (symbols) => this.contextSymbolsProxy(symbols),
        this.contextSymbols
      ));
    }
    return this.parametrizedContextSymbolsValue;
  }

  public static emptyParametrizedContextSymbols(cubeEvaluator: CubeEvaluator, allocateParam: (param: unknown) => unknown) {
    return {
      filterParams: BaseQuery.filterProxyFromAllFilters(
        null, cubeEvaluator, allocateParam, (filter) => new BaseGroupFilter(filter), getEnv('nativeSqlPlanner')
      ),
      filterGroup: () => '1 = 1',
      sqlUtils: {
        convertTz: (field: string) => field,
        urlEncode: (sql: string) => sql,
      },
      securityContext: CubeSymbols.contextSymbolsProxyFrom({}, allocateParam),
      queryContext: CubeSymbols.queryContextUnavailable(),
      watermark: (cubeName: string, group: string) => allocateParam(watermarkParam(BaseQuery.cubeRefreshGroupId(cubeEvaluator, cubeName, group))),
    };
  }

  public securityContextForRust() {
    return this.contextSymbolsProxy(this.contextSymbols.securityContext);
  }

  public sqlUtilsForRust() {
    return {
      convertTz: this.convertTz.bind(this),
      urlEncode: this.urlEncode.bind(this)
    };
  }

  // Invoked from the native planner to compile a member's `sql` function: runs
  // it under recording proxies and returns the produced template plus the
  // dependencies it touched. The recording logic is a standalone, stateless
  // module so it can be unit-tested in isolation.
  public compileMemberSql(sqlFn: Parameters<typeof compileMemberSql>[0], securityContext: unknown, argNames: string[], cubeName?: string) {
    return compileMemberSql(
      sqlFn,
      argNames,
      securityContext,
      this.sqlUtilsForRust(),
      (group: string) => {
        if (!cubeName) {
          throw new UserError('WATERMARKS needs a newer version of the native SQL planner');
        }
        return watermarkParam(BaseQuery.cubeRefreshGroupId(this.cubeEvaluator, cubeName, group));
      },
    );
  }

  public evaluateQueryContextCondition(conditionFn: QueryContextConditionFn, cubeName: string, queryContext: QueryContextData): boolean {
    return this.cubeEvaluator.evaluateQueryContextCondition(cubeName, conditionFn, this.cubeEvaluator.queryContextFor(queryContext));
  }

  public contextSymbolsProxy(symbols: object) {
    return CubeSymbols.contextSymbolsProxyFrom(symbols, this.paramAllocator.allocateParam.bind(this.paramAllocator));
  }

  // `any`: walks initialized filters and segments, and BaseGroupFilter's `values` / `operator` are protected
  public static extractFilterMembers(filter: any): Record<string, boolean> | null {
    if (filter.operator === 'and' || filter.operator === 'or') {
      return filter.values.map((f: unknown) => BaseQuery.extractFilterMembers(f)).reduce((a: Record<string, boolean> | null, b: Record<string, boolean> | null) => ((a && b) ? { ...a, ...b } : null), {});
    } else if (filter.measure) {
      return {
        [filter.measure]: true
      };
    } else if (filter.dimension) {
      return {
        [filter.dimension]: true
      };
    } else {
      return null;
    }
  }

  public static findAndSubTreeForFilterGroup(
    // `any`: as in extractFilterMembers()
    filter: any,
    groupMembers: string[],
    newGroupFilter: (filter: GroupFilterInput) => BaseGroupFilter,
    aliases: string[]
  ): unknown {
    if ((filter.operator === 'and' || filter.operator === 'or') && !filter.values?.length) {
      return null;
    }
    const filterMembers = BaseQuery.extractFilterMembers(filter);
    if (filterMembers && Object.keys(filterMembers).every(m => (groupMembers.indexOf(m) !== -1 || aliases.indexOf(m) !== -1))) {
      return filter;
    }
    if (filter.operator === 'and') {
      const result = filter.values
        .map((f: unknown) => BaseQuery.findAndSubTreeForFilterGroup(f, groupMembers, newGroupFilter, aliases))
        .filter((f: unknown) => !!f);
      if (!result.length) {
        return null;
      }
      if (result.length === 1) {
        return result[0];
      }
      return newGroupFilter({
        operator: 'and',
        values: result
      });
    }
    return null;
  }

  public filtersProxy() {
    const { allFilters } = this;
    return BaseQuery.filterProxyFromAllFilters(
      allFilters,
      this.cubeEvaluator,
      this.paramAllocator.allocateParam.bind(this.paramAllocator),
      this.newGroupFilter.bind(this),
      this.useNativeSqlPlanner,
    );
  }

  public filtersProxyForRust(usedFilters: QueryFilterInput[] | null | undefined) {
    const filters = this.extractFiltersAsTree(usedFilters || []);
    const allFilters = filters.map(this.initFilter.bind(this));
    return BaseQuery.filterProxyFromAllFilters(
      allFilters,
      this.cubeEvaluator,
      this.paramAllocator.allocateParam.bind(this.paramAllocator),
      this.newGroupFilter.bind(this),
      true,
    );
  }

  public filterGroupFunctionForRust(usedFilters: QueryFilterInput[] | null | undefined) {
    const filters = this.extractFiltersAsTree(usedFilters || []);
    const allFilters = filters.map(this.initFilter.bind(this));
    return this.filterGroupFunctionImpl(allFilters);
  }

  public static renderFilterParams(
    // `any`: as in extractFilterMembers()
    filter: any,
    // `any`: `__column()` is typeof-checked and then called again, which doesn't narrow its `unknown` result
    filterParamArgs: any[],
    allocateParam: (param: unknown) => unknown,
    newGroupFilter: (filter: GroupFilterInput) => BaseGroupFilter,
    aliases: Record<string, string>
  ): string {
    if (!filter) {
      return BaseFilter.ALWAYS_TRUE;
    }

    if (filter.operator === 'and' || filter.operator === 'or') {
      const values = filter.values
        .map((f: unknown) => BaseQuery.renderFilterParams(f, filterParamArgs, allocateParam, newGroupFilter, aliases))
        .map((v: string) => ({ filterToWhere: () => v }));

      return newGroupFilter({ operator: filter.operator, values }).filterToWhere();
    }

    const filterParams = filter.filterParams();
    const matching = filterParamArgs.filter(p => {
      const member = p.__member();
      return member === filter.measure ||
        member === filter.dimension ||
        (aliases[member] && (
          aliases[member] === filter.measure ||
          aliases[member] === filter.dimension
        ));
    });

    if (!matching.length) {
      throw new Error(`FILTER_PARAMS arg not found for ${filter.measure || filter.dimension}`);
    }

    // Several args can name the same member, one per time shift it addresses.
    // Only the one addressing no shift describes the rows this query reads.
    const filterParamArg = matching.find(p => !(p.__timeShift && p.__timeShift()));

    if (!filterParamArg) {
      return BaseFilter.ALWAYS_TRUE;
    }

    if (typeof filterParamArg.__column() !== 'function') {
      return filter.conditionSql(filterParamArg.__column());
    }

    if (!filterParams || !filterParams.length) {
      return BaseFilter.ALWAYS_TRUE;
    }

    // eslint-disable-next-line prefer-spread
    return filterParamArg.__column().apply(
      null,
      filterParams.map(allocateParam),
    );
  }

  public filterGroupFunction() {
    const { allFilters } = this;
    return this.filterGroupFunctionImpl(allFilters);
  }

  public filterGroupFunctionImpl(allFilters: BaseQuery['allFilters']) {
    const allocateParam = this.paramAllocator.allocateParam.bind(this.paramAllocator);
    const newGroupFilter = this.newGroupFilter.bind(this);
    return (...filterParamArgs: FilterParamBinding[]) => {
      const groupMembers = filterParamArgs.map(f => {
        if (!f.__member) {
          throw new UserError(`FILTER_GROUP expects FILTER_PARAMS args to be passed. For example FILTER_GROUP(FILTER_PARAMS.foo.bar.filter('bar'), FILTER_PARAMS.foo.jar.filter('jar')). But found: ${f}`);
        }
        return f.__member();
      });

      const aliases: Record<string, string> = allFilters ?
        allFilters
          // `any`: `query` is protected on BaseDimension and BaseSegment
          .map((v: any) => (v.query ? v.query.allBackAliasMembersExceptSegments() : {}))
          .reduce((a: Record<string, string>, b: Record<string, string>) => ({ ...a, ...b }), {})
        : {};
      // Filtering aliases that somehow relate to this group members
      const aliasesForGroupMembers = Object.entries(aliases)
        .filter(([key, value]) => groupMembers.includes(key))
        .map(([_key, value]) => value);
      const filter = BaseQuery.findAndSubTreeForFilterGroup(
        newGroupFilter({ operator: 'and', values: allFilters }),
        groupMembers,
        newGroupFilter,
        aliasesForGroupMembers
      );

      return `(${BaseQuery.renderFilterParams(filter, filterParamArgs, allocateParam, newGroupFilter, aliases)})`;
    };
  }

  public static filterProxyFromAllFilters(
    allFilters: BaseQuery['allFilters'] | null | undefined,
    cubeEvaluator: CubeEvaluator,
    allocateParam: (param: unknown) => unknown,
    // `any`: called with the possibly null `allFilters` as group values
    newGroupFilter: (filter: any) => any,
    // Paths through joins are a Tesseract feature; without it a path step reads as undefined.
    followPathSteps: boolean,
  ) {
    return new Proxy({}, {
      get: (_target, name) => {
        if (name === '_objectWithResolvedProperties') {
          return true;
        }
        // allFilters is null whenever it's used to test if the member is owned by cube so it should always render to `1 = 1`
        // and do not check cube validity as it's part of compilation step.
        const cubeName = (allFilters && cubeEvaluator.cubeNameFromPath(name as string)) as string | null;
        // `propertyName` is the member, or a path to it through join aliases.
        const memberProxy = (propertyName: string): object => new Proxy({}, {
          get: (memberTarget, prop) => {
            if (prop === 'filter') {
              return (column: unknown) => BaseQuery.filterProxyBinding(
                cubeName, propertyName, false, column, allFilters, cubeEvaluator, allocateParam, newGroupFilter
              );
            }
            // A time shift is addressed only by the native planner. Here the
            // binding still has to exist, so that a model written for it
            // compiles and FILTER_GROUP can recover its member, but it
            // restates nothing.
            if (prop === 'time_shifts' || prop === 'timeShifts') {
              return new Proxy({}, {
                get: (_shiftTarget, timeShiftName) => {
                  // Under `time_shifts` every string reads as the name of a
                  // shift, so string coercion and `filter` — the plain form
                  // with `time_shifts.` inserted by mistake — are reserved.
                  if (typeof timeShiftName !== 'string' || BaseQuery.NOT_SHIFT_NAMES.has(timeShiftName)) {
                    return () => {
                      throw new UserError(
                        `FILTER_PARAMS.${cubeName}.${propertyName}.time_shifts needs the name of a time shift: ` +
                        'FILTER_PARAMS.<cube>.<member>.time_shifts.<name>.filter(...)'
                      );
                    };
                  }
                  return {
                    filter: (column: unknown) => BaseQuery.filterProxyBinding(
                      cubeName, propertyName, true, column, allFilters, cubeEvaluator, allocateParam, newGroupFilter
                    )
                  };
                }
              });
            }
            if (followPathSteps && isFilterParamsPathStep(prop)) {
              return memberProxy(`${propertyName}.${prop}`);
            }
            return Reflect.get(memberTarget, prop);
          }
        });
        return new Proxy({}, {
          get: (_cubeTarget, propertyName) => memberProxy(propertyName as string)
        });
      }
    });
  }

  public static get NOT_SHIFT_NAMES() {
    return new Set(['toString', 'valueOf', 'filter']);
  }

  public static filterProxyBinding(
    cubeName: string | null,
    propertyName: string,
    isTimeShift: boolean,
    column: unknown,
    allFilters: BaseQuery['allFilters'] | null | undefined,
    cubeEvaluator: CubeEvaluator,
    allocateParam: (param: unknown) => unknown,
    // `any`: called with the possibly null `allFilters` as group values
    newGroupFilter: (filter: any) => any
  ) {
    return {
      __column() {
        return column;
      },
      __member() {
        return cubeEvaluator.pathFromArray([cubeName, propertyName]);
      },
      __timeShift() {
        return isTimeShift;
      },
      toString() {
        if (isTimeShift) {
          return `(${BaseFilter.ALWAYS_TRUE})`;
        }
        // Segments should be excluded because they are evaluated separately in cubeReferenceProxy
        // In other case this falls into the recursive loop/stack exceeded caused by:
        // collectFrom() -> traverseSymbol() -> evaluateSymbolSql() ->
        // evaluateSql() -> resolveSymbolsCall() -> cubeReferenceProxy->toString() ->
        // evaluateSymbolSql() -> evaluateSql()... -> and got here again
        //
        // When FILTER_PARAMS is used in dimension/measure SQL - we also hit recursive loop:
        // allBackAliasMembersExceptSegments() -> collectFrom() -> traverseSymbol() -> evaluateSymbolSql() ->
        // autoPrefixAndEvaluateSql() -> evaluateSql() -> filterProxyFromAllFilters->Proxy->toString()
        // and so on...
        // For this case aliasGathering flag is added to the context in first iteration and
        // is checked below to prevent looping.
        const aliases: Record<string, string> = allFilters ?
          allFilters
            // `any`: `query` is protected on BaseDimension and BaseSegment
            .map((v: any) => (
              v.query && !v.query.safeEvaluateSymbolContext().aliasGathering ? v.query.allBackAliasMembersExceptSegments() : {}
            ))
            .reduce((a: Record<string, string>, b: Record<string, string>) => ({ ...a, ...b }), {})
          : {};
        // Filtering aliases that somehow relate to this group member
        const groupMember = cubeEvaluator.pathFromArray([cubeName, propertyName]);
        const aliasesForGroupMembers = Object.entries(aliases)
          .filter(([key, _value]) => key === groupMember)
          .map(([_key, value]) => value);
        const filter = BaseQuery.findAndSubTreeForFilterGroup(
          newGroupFilter({ operator: 'and', values: allFilters }),
          [groupMember],
          newGroupFilter,
          aliasesForGroupMembers
        );

        return `(${BaseQuery.renderFilterParams(filter, [this], allocateParam, newGroupFilter, aliases)})`;
      }
    };
  }

  public flattenAllMembers(excludeSegments: boolean = false): Array<BaseMeasure | BaseDimension | BaseSegment> {
    return R.flatten(
      (this.measures as any[])
        .concat(this.dimensions)
        .concat(excludeSegments ? [] : this.segments)
        .concat(this.filters)
        .concat(this.measureFilters)
        .concat(this.timeDimensions)
        .map(m => m.getMembers()),
    );
  }

  public allBackAliasTimeDimensions(): Record<string, string> {
    const members = R.flatten(this.timeDimensions.map(m => m.getMembers()));
    return this.backAliasMembers(members);
  }

  public allBackAliasMembersExceptSegments(): Record<string, string> {
    return this.backAliasMembers(this.flattenAllMembers(true));
  }

  public allBackAliasMembers(): Record<string, string> {
    return this.backAliasMembers(this.flattenAllMembers());
  }

  public backAliasMembers(members: Array<BaseMeasure | BaseDimension | BaseSegment>): Record<string, string> {
    const query = this;

    const aliases = Object.fromEntries(members.flatMap(
      member => {
        const collectedMembers = query.evaluateSymbolSqlWithContext(
          () => query.collectFrom([member], query.collectMemberNamesFor.bind(query), 'collectMemberNamesFor'),
          {
            aliasGathering: true,
            // Alias gathering may be triggered in the middle of some collection
            // (e.g. join hints collection for a member whose sql uses FILTER_PARAMS).
            // Inherited collectors must be shadowed here, otherwise members of the
            // current query traversed during alias gathering leak into the outer
            // collection result. Some of those results are cached in the long-lived
            // compilerCache and would poison unrelated queries (e.g. with extra joins).
            cubeNames: undefined,
            joinHints: undefined,
            memberNames: undefined,
            memberAccesses: undefined,
            memberAccessViaView: undefined,
            subQueryDimensions: undefined,
            leafMeasures: undefined,
            compositeCubeMeasures: undefined,
            foundCompositeCubeMeasures: undefined,
            memberChildren: undefined,
            inlineWhereConditions: undefined,
            collectOriginalSqlPreAggregations: undefined,
            instanceMemberNames: undefined,
            memberInstance: undefined,
            memberInstanceAliasPath: undefined,
          }
        );
        const memberPath = member.expressionPath();
        let nonAliasSeen = false;
        return collectedMembers
          .filter(d => {
            if (!query.cubeEvaluator.byPathAnyType(d).aliasMember) {
              nonAliasSeen = true;
            }
            return !nonAliasSeen;
          })
          .map(d => [query.cubeEvaluator.byPathAnyType(d).aliasMember, memberPath]);
      }
    ));

    // No join/graph  might be in place when collecting members from the query with some injected filters,
    // like FILTER_PARAMS or securityContext...
    // So we simply return aliases as is
    if (!this.join || !this.joinGraphPaths) {
      return aliases;
    }

    const buildJoinPath = this.buildJoinPathFn();

    const res: Record<string, string> = {};

    for (const [original, alias] of Object.entries(aliases as Record<string, string>)) {
      const [cube, field] = original.split('.');
      const path = buildJoinPath(cube);

      const [aliasCube, aliasField] = alias.split('.');
      const aliasPath = aliasCube !== cube ? buildJoinPath(aliasCube) : path;

      if (path) {
        res[`${path}.${field}`] = aliasPath ? `${aliasPath}.${aliasField}` : alias;
      }

      // Aliases might come from proxied members, in such cases
      // we need to map them to originals too
      if (aliasPath) {
        res[original] = `${aliasPath}.${aliasField}`;
      }
    }

    return res;
  }

  public buildJoinPathFn() {
    const query = this;
    const { root } = this.join || {};

    return (target: string) => {
      const visited = new Set();
      const path: any[] = [];

      function dfs(node: string): boolean {
        if (node === target) {
          path.push(node);
          return true;
        }

        if (visited.has(node)) {
          return false;
        }
        visited.add(node);

        const neighbors = query.joinGraphPaths?.[node] || [];

        for (const neighbor of neighbors) {
          if (dfs(neighbor)) {
            path.unshift(node);
            return true;
          }
        }

        return false;
      }

      return (root && dfs(root)) ? path.join('.') : null;
    };
  }

  /**
   * Returns a function that constructs the full member path
   * based on the query's join structure.
   */
  public resolveFullMemberPathFn(): (member: string) => string {
    const { root: queryJoinRoot } = this.join || {};

    const buildJoinPath = this.buildJoinPathFn();

    return (member) => {
      const [cube, field] = member.split('.');
      if (!cube || !field) {
        return member;
      }

      if (cube === (queryJoinRoot as any)?.root) {
        return member;
      }

      const path = buildJoinPath(cube);
      return path ? `${path}.${field}` : member;
    };
  }
}
