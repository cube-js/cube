import R from 'ramda';

import {
  CubeSymbols,
  PreAggregationDefinition,
  type PreAggregationDefinitionOriginalSql,
  type PreAggregationOutputColumnType,
  type SqlDefinition,
} from '../compiler/CubeSymbols';
import { FinishedJoinTree, JoinEdge } from '../compiler/JoinGraph';
import { UserError } from '../compiler/UserError';
import { BaseQuery } from './BaseQuery';
import type { JoinChain } from './BaseQuery';
import type { FilterToWhere } from './QueryTypes';
import {
  type DimensionDefinition,
  type MeasureDefinition,
  type MemberSymbolDefinition,
  PreAggregationReferences,
  PreAggregationTimeDimensionReference
} from '../compiler/CubeEvaluator';
import { BaseTimeDimension } from './BaseTimeDimension';
import { BaseMeasure } from './BaseMeasure';
import { BaseFilter } from './BaseFilter';
import { BaseGroupFilter } from './BaseGroupFilter';
import { BaseDimension } from './BaseDimension';
import { BaseSegment } from './BaseSegment';

export type PartitionTimeDimension = {
  dimension: string;
  dateRange: [string, string];
  boundaryDateRange: [string, string];
};

export type PreAggregationDefinitionExtended = PreAggregationDefinition & PreAggregationReferences & {
  unionWithSourceData: boolean;
  rollupLambdaId: string;
  lastRollupLambda: boolean;
  rollupLambdaTimeDimensionsReference: PreAggregationTimeDimensionReference[];
  readOnly: boolean;
  partitionGranularity: string;
  streamOffset: 'earliest' | 'latest';
  uniqueKeyColumns?: string[];
  sqlAlias?: string;
  partitionTimeDimensions?: PartitionTimeDimension[];
  outputColumnTypes?: PreAggregationOutputColumnType[];
  refreshRangeStart?: SqlDefinition;
  refreshRangeEnd?: SqlDefinition;
};

/**
 * Any pre-aggregation cubeEvaluator.preAggregationsForCube() returns:
 * PreAggregationDefinitionExtended types rollups only, while originalSql ones
 * come from there too. Those have no member references.
 */
export type EvaluatedPreAggregationDefinition =
  | PreAggregationDefinitionExtended
  | (PreAggregationDefinitionOriginalSql & Partial<Pick<
    PreAggregationDefinitionExtended,
    | 'external'
    | 'scheduledRefresh'
    | 'readOnly'
    | 'streamOffset'
    | 'uniqueKeyColumns'
    | 'sqlAlias'
    | 'partitionTimeDimensions'
    | 'outputColumnTypes'
    | 'refreshRangeStart'
    | 'refreshRangeEnd'
  >>);

export type PreAggregationForQuery = {
  preAggregationName: string;
  cube: string;
  canUsePreAggregation: boolean;
  leafMeasureMatch?: boolean;
  preAggregationId: string;
  preAggregation: PreAggregationDefinitionExtended;
  references: PreAggregationReferences;
  preAggregationsToJoin?: PreAggregationForQuery[];
  referencedPreAggregations?: PreAggregationForQuery[];
  // Resolved on demand: only rendering the pre-aggregation's own SQL needs the
  // join, and the native planner resolves its own.
  // eslint-disable-next-line no-use-before-define
  resolveRollupJoin?: () => RollupJoin;
  sqlAlias?: string;
};

/**
 * What a description is built for: a matched rollup (PreAggregationForQuery),
 * or the originalSql pre-aggregation of a cube the query reads.
 */
export type PreAggregationForDescription = {
  preAggregationName: string;
  cube: string;
  preAggregation: EvaluatedPreAggregationDefinition;
  references: PreAggregationReferences;
  sqlAlias?: string;
};

export type PreAggregationForQueryWithTableName = PreAggregationForQuery & {
  tableName: string;
};

export type PreAggregationForCube = {
  preAggregationName: string;
  cube: string;
  preAggregation: PreAggregationDefinitionExtended;
  references: PreAggregationReferences;
};

export type EvaluateReferencesContext = {
  inPreAggEvaluation?: boolean;
};

export type BaseMember = BaseDimension | BaseMeasure | BaseFilter | BaseGroupFilter | BaseSegment;

export type JoinEdgeWithMembers = JoinEdge & {
  fromMembers: string[];
  toMembers: string[];
};

export type RollupJoinItem = JoinEdgeWithMembers & {
  fromPreAggObj: PreAggregationForQuery;
  toPreAggObj: PreAggregationForQuery;
};

export type RollupJoin = RollupJoinItem[];

export type CanUsePreAggregationResult = { canUse: boolean; leafMeasureMatch: boolean };
export type CanUsePreAggregationFn = (references: PreAggregationReferences) => CanUsePreAggregationResult;

/**
 * TODO: Write a real type.
 * @see return value of PreAggregations.preAggregationDescriptionFor()
 */
export type FullPreAggregationDescription = any;

/**
 * TODO: Write a real type.
 * @see return value of static PreAggregations.transformQueryToCanUseForm()
 */
export type TransformedQuery = any;

export type UsageDateRangeInfo = {
  dateRange?: [string, string];
  // No partition can be ruled out for the usage, e.g. an unbounded rolling window.
  unbounded?: boolean;
};

export type PreAggregationUsageInfo = {
  cubeName: string;
  preAggregationName: string;
  external: boolean;
  usages: Record<string, UsageDateRangeInfo>;
};

export class PreAggregations {
  protected readonly query: BaseQuery;

  protected readonly historyQueries: any;

  protected readonly cubeLatticeCache: any;

  protected readonly cubeLattices: {};

  protected hasCumulativeMeasuresValue: boolean = false;

  protected allBackAliasMembersValue: Record<string, string> | undefined = undefined;

  // undefined: not matched yet, null: matched and nothing fits
  protected preAggregationMatch: PreAggregationForQuery | null | undefined = undefined;

  protected preAggregationUsageInfos: PreAggregationUsageInfo[] | undefined = undefined;

  public constructor(query: BaseQuery, historyQueries: unknown[], cubeLatticeCache: unknown) {
    this.query = query;
    this.historyQueries = historyQueries;
    this.cubeLatticeCache = cubeLatticeCache;
    this.cubeLattices = {};
  }

  /**
   * It returns full pre-aggregation object (with keyQueries, previewSql, loadSql, and so on.
   */
  public preAggregationsDescription(): FullPreAggregationDescription[] {
    const disableExternalPreAggregations = this.query.options?.disableExternalPreAggregations;
    const preAggregations = [this.preAggregationsDescriptionLocal()].concat(
      this.query.subQueryDimensions.map(d => this.query.subQueryDescription(d).subQuery)
        .map(q => q.preAggregations.preAggregationsDescription())
    );

    return R.pipe(
      R.unnest as (list: any[][]) => any[],
      // TODO: Move this to somewhere BEFORE pre-agg matching, possibly to rollupMatchResults()
      // to avoid constly matching and then throwing it away.
      R.filter((agg: FullPreAggregationDescription) => !(disableExternalPreAggregations && agg.external)),
      R.uniqBy(desc => desc.tableName)
    )(preAggregations);
  }

  private preAggregationsDescriptionLocal(): FullPreAggregationDescription[] {
    const isInPreAggregationQuery = this.query.options.preAggregationQuery;
    if (!isInPreAggregationQuery) {
      const preAggregationForQuery = this.findPreAggregationForQuery();
      // Check usageInfos after findPreAggregationForQuery (which may populate them)
      if (this.preAggregationUsageInfos && this.preAggregationUsageInfos.length > 0) {
        return this.preAggregationDescriptionsForUsageInfos(this.preAggregationUsageInfos);
      }
      if (preAggregationForQuery) {
        return this.preAggregationDescriptionsFor(preAggregationForQuery);
      }
    }
    if (
      !isInPreAggregationQuery ||
      isInPreAggregationQuery && this.query.options.useOriginalSqlPreAggregationsInPreAggregation) {
      return R.pipe(
        R.map((cube: string) => {
          const { preAggregations } = this.collectOriginalSqlPreAggregations(() => this.query.cubeSql(cube));
          return R.unnest(preAggregations.map(p => this.preAggregationDescriptionsFor(p)));
        }),
        R.filter((x): boolean => Boolean(x)),
        R.unnest
      )(this.preAggregationCubes());
    }
    return [];
  }

  private preAggregationCubes(): string[] {
    const { join } = this.query;
    if (!join) {
      // This can happen with Tesseract, or when there's no cubes to join
      return [];
    }
    return join.joins.map(j => j.originalTo).concat([join.root]);
  }

  private preAggregationDescriptionsForUsageInfos(usageInfos: PreAggregationUsageInfo[]): FullPreAggregationDescription[] {
    const usageDescriptions = usageInfos.flatMap(usageInfo => {
      const preAggObj = this.getRollupPreAggregationByName(usageInfo.cubeName, usageInfo.preAggregationName);
      if (!preAggObj || !('preAggregationName' in preAggObj)) {
        return [];
      }
      const foundPreAgg = preAggObj as PreAggregationForQuery;

      // One description per physical pre-aggregation, with usageMapping attached
      const descriptions = this.preAggregationDescriptionsFor(foundPreAgg);

      // Compute the union of all usage date ranges so that partitions cover
      // every usage (e.g. time_shift may require earlier partitions).
      const mergedDateRange = PreAggregations.mergeUsageDateRanges(usageInfo.usages);
      // A usage without a range has no filter on the partition dimension, so it
      // may read any partition, as lambdaSourceDateRange() also assumes.
      const unbounded = Object.values(usageInfo.usages).some(usage => usage.unbounded || !usage.dateRange);

      return descriptions.map(desc => {
        if (unbounded && desc.matchedTimeDimensionDateRange) {
          return {
            ...desc,
            usageMapping: usageInfo.usages,
            matchedTimeDimensionDateRange: undefined,
            // A usage reads dates before or after the query's date range
            dateRangeUnresolved: desc.fallbackToSourceOutsideBuildRange || undefined,
          };
        }
        return {
          ...desc,
          usageMapping: usageInfo.usages,
          ...(mergedDateRange && desc.matchedTimeDimensionDateRange ? { matchedTimeDimensionDateRange: mergedDateRange } : {}),
        };
      });
    });

    return PreAggregations.mergeDescriptionsByTable(usageDescriptions);
  }

  // A rollup read both on its own and as a rollupJoin leg gets a description from each usage;
  // they are later deduplicated by table, so one has to carry the usages of all of them.
  protected static mergeDescriptionsByTable(descriptions: FullPreAggregationDescription[]): FullPreAggregationDescription[] {
    const byTable = new Map<string, FullPreAggregationDescription>();

    for (const desc of descriptions) {
      const known = byTable.get(desc.tableName);
      if (!known) {
        byTable.set(desc.tableName, desc);
      } else {
        const knownRange = known.matchedTimeDimensionDateRange;
        const range = desc.matchedTimeDimensionDateRange;
        // The query falls back only if every usage may: a rollup join or lambda leg may not
        const fallback = Boolean(known.fallbackToSourceOutsideBuildRange && desc.fallbackToSourceOutsideBuildRange);
        byTable.set(desc.tableName, {
          ...known,
          usageMapping: { ...known.usageMapping, ...desc.usageMapping },
          matchedTimeDimensionDateRange: knownRange && range
            ? PreAggregations.mergeUsageDateRanges({ known: { dateRange: knownRange }, desc: { dateRange: range } })
            : undefined,
          fallbackToSourceOutsideBuildRange: fallback || undefined,
          dateRangeUnresolved: fallback && (
            known.dateRangeUnresolved || desc.dateRangeUnresolved || Boolean(knownRange) !== Boolean(range)
          ) || undefined,
        });
      }
    }

    return [...byTable.values()];
  }

  private static mergeUsageDateRanges(usages: Record<string, UsageDateRangeInfo>): [string, string] | null {
    let minDate: string | null = null;
    let maxDate: string | null = null;

    for (const usage of Object.values(usages)) {
      if (usage.dateRange) {
        const [from, to] = usage.dateRange;
        if (!minDate || from < minDate) {
          minDate = from;
        }
        if (!maxDate || to > maxDate) {
          maxDate = to;
        }
      }
    }

    return minDate && maxDate ? [minDate, maxDate] : null;
  }

  private preAggregationDescriptionsFor(foundPreAggregation: PreAggregationForQuery): FullPreAggregationDescription[] {
    const { type } = foundPreAggregation.preAggregation;
    if (type !== 'rollupJoin' && type !== 'rollupLambda') {
      return this.descriptionsOfRollups([foundPreAggregation]);
    }

    const descriptions = this.descriptionsOfRollups(
      (type === 'rollupJoin' ? foundPreAggregation.preAggregationsToJoin : foundPreAggregation.referencedPreAggregations) || []
    );
    // Only a rollup that serves the query on its own falls back to the data source: a rollup join
    // may read other data sources, and a rollup lambda reads the data source past its last rollup.
    return descriptions.map(desc => (
      desc.fallbackToSourceOutsideBuildRange
        ? { ...desc, fallbackToSourceOutsideBuildRange: undefined, dateRangeUnresolved: undefined }
        : desc
    ));
  }

  protected descriptionsOfRollups(preAggregations: PreAggregationForQuery[]): FullPreAggregationDescription[] {
    return preAggregations.map(preAggregation => {
      if (this.canPartitionsBeUsed(preAggregation)) {
        const { dimension, partitionDimension } = this.partitionDimension(preAggregation);
        return this.preAggregationDescriptionsForRecursive(
          preAggregation.cube, this.addPartitionRangeTo(
            preAggregation,
            dimension,
            partitionDimension.wildcardRange(),
            partitionDimension.boundaryDateRange || partitionDimension.dateRange
          )
        );
      }
      return this.preAggregationDescriptionsForRecursive(preAggregation.cube, preAggregation);
    }).reduce((a, b) => a.concat(b), []);
  }

  private canPartitionsBeUsed(foundPreAggregation: PreAggregationForQuery): boolean {
    return !!foundPreAggregation.preAggregation.partitionGranularity &&
      !!foundPreAggregation.references.timeDimensions?.length;
  }

  private addPartitionRangeTo(
    foundPreAggregation: PreAggregationForQuery,
    dimension: string,
    range: [string, string],
    boundaryDateRange: [string, string]
  ) {
    return {
      ...foundPreAggregation,
      preAggregation: {
        ...foundPreAggregation.preAggregation,
        partitionTimeDimensions: [{
          dimension,
          dateRange: range,
          boundaryDateRange
        }],
      }
    };
  }

  private partitionDimension(foundPreAggregation: PreAggregationForQuery): { dimension: string, partitionDimension: BaseTimeDimension } {
    const { dimension } = foundPreAggregation.references.timeDimensions[0];
    const partitionDimension = this.query.newTimeDimension({
      dimension,
      granularity: this.castGranularity(foundPreAggregation.preAggregation.partitionGranularity),
      dateRange: this.query.timeDimensions[0]?.dateRange,
      boundaryDateRange: this.query.timeDimensions[0]?.boundaryDateRange
    });
    return { dimension, partitionDimension };
  }

  protected preAggregationDescriptionsForRecursive(cube: string, foundPreAggregation: PreAggregationForDescription): FullPreAggregationDescription[] {
    const query = this.queryForSqlEvaluation(cube, foundPreAggregation);
    const descriptions = query !== this.query ? query.preAggregations.preAggregationsDescription() : [];
    return descriptions.concat(this.withWatermarksBuiltFrom(this.preAggregationDescriptionFor(cube, foundPreAggregation, query), descriptions));
  }

  /**
   * A table built from the tables of `dependencies` holds their data, so it's rebuilt for a new
   * watermark one of them is built with: its own SQL reads their tables, not WATERMARKS.
   */
  protected withWatermarksBuiltFrom(
    description: FullPreAggregationDescription,
    dependencies: FullPreAggregationDescription[],
  ): FullPreAggregationDescription {
    const builtWithWatermarks = this.query.watermarkQueries(
      ...dependencies.flatMap(d => [d.loadSql, d.sql].map(sqlAndParams => (sqlAndParams as unknown[] | undefined)?.[1] as unknown[] | undefined))
    );
    this.assertGatedByGroupsOf(description.preAggregationId, description.refreshGroups, builtWithWatermarks);
    const missing = Object.values(builtWithWatermarks || {})
      .map(({ query }) => query)
      .filter(watermarkQuery => !description.invalidateKeyQueries.some((q: unknown) => R.equals(q, watermarkQuery)));
    return missing.length ? { ...description, invalidateKeyQueries: description.invalidateKeyQueries.concat(missing) } : description;
  }

  /**
   * Each group's snapshot gates only its members: a member built with another group's watermark
   * would be served mixed across that one's values.
   */
  protected assertGatedByGroupsOf(
    preAggregationId: string,
    refreshGroups: { id: string }[] | undefined,
    builtWithWatermarks: Record<string, unknown> | null | undefined,
  ) {
    const ids = (refreshGroups || []).map(({ id }) => id);
    const otherGroup = ids.length && Object.keys(builtWithWatermarks || {}).find(id => !ids.includes(id));
    if (otherGroup) {
      throw new UserError(
        `Pre-aggregation '${preAggregationId}' is built with the watermark of refresh group '${otherGroup}': add it to its refresh_group`
      );
    }
  }

  protected queryForSqlEvaluation(cube: string, foundPreAggregation: PreAggregationForDescription): BaseQuery {
    const { preAggregation, references } = foundPreAggregation;
    if (preAggregation.type === 'rollup') {
      // Matching has already evaluated the references, evaluating them again builds a query for the join tree
      return this.rollupPreAggregationQuery(cube, preAggregation, {}, references);
    }
    const query = this.query.preAggregationQueryForSqlEvaluation(cube, preAggregation);
    if (query === this.query && this.query.queryDataSources().length > 1) {
      // originalSql: the user query renders in the dialect of its first data source, and its data source
      // getter reads this very description. Evaluate on a query of the cube's dialect, as the refresh scheduler does.
      return this.originalSqlPreAggregationQuery(cube, preAggregation);
    }
    return query;
  }

  private hasCumulativeMeasures(): boolean {
    if (!this.hasCumulativeMeasuresValue) {
      this.hasCumulativeMeasuresValue = PreAggregations.hasCumulativeMeasures(this.query);
    }
    return this.hasCumulativeMeasuresValue;
  }

  private allBackAliasMembers(): Record<string, string> {
    if (!this.allBackAliasMembersValue) {
      this.allBackAliasMembersValue = this.query.allBackAliasMembers();
    }
    return this.allBackAliasMembersValue;
  }

  // Return array of `aggregations` columns descriptions in form `<func>(<column>)`
  // Aggregations used in CubeStore create table for describe measures in CubeStore side
  protected aggregationsColumns(preAggregation: EvaluatedPreAggregationDefinition, queryForSqlEvaluation: BaseQuery): string[] {
    if (preAggregation.type === 'rollup') {
      return queryForSqlEvaluation.measures
        .filter(m => m.isAdditive())
        .map(m => {
          const fname = {
            sum: 'sum',
            count: 'sum',
            countDistinctApprox: 'merge',
            min: 'min',
            max: 'max'
          }[m.measureDefinition().type];
          return `${fname}(${m.preAggregationColumnName()})`;
        });
    }
    return [];
  }

  public matchedTimeDimensionDateRangeFor(foundPreAggregation: PreAggregationForDescription): [string, string] | undefined {
    if (!foundPreAggregation.preAggregation.partitionGranularity) {
      return undefined;
    }

    const matchedTimeDimension = this.hasCumulativeMeasures()
      ? undefined
      : this.query.timeDimensions.find(
        td => td.dateRange && this.isTimeDimensionReference(foundPreAggregation, td.dimension)
      );

    const dateRange = matchedTimeDimension?.boundaryDateRangeFormatted() ||
      this.dateRangeFiltersFor(foundPreAggregation)[0]?.formattedDateRange() || // TODO intersect all date ranges
      undefined;

    // The planner reports the dates each usage of a rollup reads, but not those read from an originalSql table
    if (dateRange && foundPreAggregation.preAggregation.type === 'originalSql' && this.readsOtherDates(foundPreAggregation)) {
      return undefined;
    }

    return dateRange;
  }

  /**
   * The members that `members` are built from, themselves included. `collectMemberNamesFor()` alone doesn't
   * follow a `case`, a sub-query dimension or a masked member. Some rows can still show that one unmasked, so
   * both its own SQL and the SQL of its mask count.
   */
  protected membersBehind(members: { getMembers(): unknown[] }[]): string[] {
    const { query } = this;
    const { cubeEvaluator } = query;
    const found = new Set<string>();
    // A filter group returns the members of its filters as nested arrays
    const pending: (() => void)[] = R.flatten(members.map(member => member.getMembers()))
      .map(member => () => query.traverseSymbol(member));

    while (pending.length) {
      const names = query.evaluateSymbolSqlWithContext(
        () => query.collectMemberNamesFor(pending.pop()!), { skipMasking: true }
      ).map(name => cubeEvaluator.resolveMemberPath(name)?.targetPath);

      for (const name of names) {
        if (name && !found.has(name)) {
          found.add(name);

          const member = cubeEvaluator.byPathAnyType(name) as Partial<MeasureDefinition & DimensionDefinition & MemberSymbolDefinition>;
          const unseenSql = [
            member.case?.switch,
            ...(member.case?.when || []).flatMap(({ sql, label }) => [sql, typeof label === 'object' && label.sql]),
            member.case?.else?.sql,
            typeof member.case?.else?.label === 'object' && member.case.else.label.sql,
            member.subQuery && member.sql,
          ].filter(sql => typeof sql === 'function');
          pending.push(...unseenSql.map(sql => () => { query.evaluateSql(name.split('.')[0], sql); }));

          const { mask } = member;
          if (query.maskedMembers.has(name) && mask && typeof mask === 'object' && mask.sql) {
            const maskSql = mask.sql;
            // A view copies the mask, but its SQL refers to the members of the cube
            pending.push(() => { query.evaluateSql((member.aliasMember || name).split('.')[0], maskSql); });
          }
        }
      }
    }

    return [...found];
  }

  /**
   * Whether the query can read rows outside its dates on the partition dimension: a member it uses
   * shifts them, reads a rolling window, or drops the filter on them.
   */
  protected readsOtherDates(foundPreAggregation: PreAggregationForDescription): boolean {
    const { cubeEvaluator } = this.query;
    const targetPath = (reference: string) => cubeEvaluator.resolveMemberPath(reference)?.targetPath || reference;
    const behindDimension = (reference: string) => this.membersBehind([this.query.newDimension(targetPath(reference))]);

    const behindPartition = behindDimension(foundPreAggregation.references.timeDimensions[0].dimension);
    const isPartitionDimension = (reference: string) => behindDimension(reference)
      .some(path => behindPartition.includes(path));

    return this.membersBehind(this.query.allMembersConcat(false)).some(path => {
      const { included, rollingWindow, multiStage, timeShiftReferences, filter } =
        cubeEvaluator.byPathAnyType(path) as Partial<MeasureDefinition>;

      // A view copies the shift of a measure it includes but can rename or leave out the shift's dimension.
      // The cube's measure is in this list too
      if (included) {
        return false;
      }

      return !!rollingWindow || !!multiStage && (
        !!timeShiftReferences?.some(({ timeDimension }) => !timeDimension || isPartitionDimension(timeDimension)) ||
        !!filter?.excludeReferences?.some(isPartitionDimension) ||
        !!filter?.keepOnlyReferences && !filter.keepOnlyReferences.some(
          reference => this.isTimeDimensionReference(foundPreAggregation, targetPath(reference))
        )
      );
    });
  }

  /**
   * Whether the query limits the rollup's time dimension by dates that `matchedTimeDimensionDateRangeFor()`
   * gives no range for: with a cumulative measure, or a filter other than a top-level `inDateRange`.
   * Such a query can read dates outside the build range of the rollup.
   */
  protected limitsTimeDimension(foundPreAggregation: PreAggregationForDescription): boolean {
    // A group filter's members are its leaf filters, at any depth
    const leafFilters: unknown[] = R.flatten((this.query.filters || []).map(
      filter => (filter instanceof BaseGroupFilter ? filter.getMembers() : filter)
    ));
    return this.query.timeDimensions.some(
      td => td.dateRange && this.isTimeDimensionReference(foundPreAggregation, td.dimension)
    ) || leafFilters.some(filter => filter instanceof BaseFilter && filter.isDateOperator() &&
      this.isTimeDimensionReference(foundPreAggregation, filter.dimension));
  }

  // TODO support all date operators
  public dateRangeFiltersFor(foundPreAggregation: PreAggregationForDescription): BaseFilter[] {
    return (this.query.filters || []).filter((filter): filter is BaseFilter => filter.isDateOperator() &&
      'camelizeOperator' in filter &&
      filter.camelizeOperator === 'inDateRange' &&
      this.isTimeDimensionReference(foundPreAggregation, filter.dimension));
  }

  private isTimeDimensionReference(foundPreAggregation: PreAggregationForDescription, dimension: string): boolean {
    const { preAggregation, references } = foundPreAggregation;
    const timeDimensionsReference =
      (preAggregation.type !== 'originalSql' && preAggregation.rollupLambdaTimeDimensionsReference) ||
      references.timeDimensions;

    // timeDimensionsReference[*].dimension can contain full join path, so we should trim it
    const referenceDimension = CubeSymbols.joinHintFromPath(timeDimensionsReference[0].dimension).path;

    // Handling for views
    return dimension === referenceDimension || dimension === this.allBackAliasMembers()[referenceDimension];
  }

  /**
   * Mirrors the merge done in preAggregationDescriptionsForUsageInfos(), otherwise a forward
   * shifted usage would be bounded tighter than the partitions it unions with and lose
   * source rows.
   */
  public lambdaSourceDateRange(
    lambdaPreAggregation: PreAggregationForQuery,
    rollupLambda: PreAggregationForQuery
  ): [string, string] | undefined {
    const matchedDateRange = this.matchedTimeDimensionDateRangeFor(lambdaPreAggregation);

    if (!matchedDateRange) {
      return undefined;
    }

    const usageInfos = (this.preAggregationUsageInfos || []).filter(
      usageInfo => usageInfo.cubeName === rollupLambda.cube &&
        usageInfo.preAggregationName === rollupLambda.preAggregationName
    );

    if (usageInfos.length === 0) {
      return matchedDateRange;
    }

    let merged: [string, string] | undefined;

    for (const usageInfo of usageInfos) {
      // mergeUsageDateRanges() skips undated usages, but an unknown usage range may need
      // anything, so bound nothing.
      if (Object.values(usageInfo.usages).some(usage => !usage.dateRange)) {
        return undefined;
      }
      const usageDateRange = PreAggregations.mergeUsageDateRanges(usageInfo.usages);
      if (!usageDateRange) {
        return undefined;
      }
      merged = merged
        ? [
          usageDateRange[0] < merged[0] ? usageDateRange[0] : merged[0],
          usageDateRange[1] > merged[1] ? usageDateRange[1] : merged[1],
        ]
        : usageDateRange;
    }

    return merged;
  }

  protected preAggregationDescriptionFor(
    cube: string,
    foundPreAggregation: PreAggregationForDescription,
    queryForSqlEvaluation: BaseQuery
  ): FullPreAggregationDescription {
    const { preAggregationName, preAggregation, references } = foundPreAggregation;

    const tableName = this.preAggregationTableName(cube, preAggregationName, preAggregation);
    // originalSql refresh keys are cube-level, render them in the dialect its SQL is evaluated in
    const invalidateKeyQuery = preAggregation.type === 'originalSql' ? queryForSqlEvaluation : this.query;
    // Resolved into `cube.group` paths by CubeEvaluator
    const refreshGroupIds = ([] as string[]).concat(preAggregation.refreshGroup || []);
    const invalidateKeyQueries = invalidateKeyQuery.preAggregationInvalidateKeyQueries(cube, preAggregation, preAggregationName, queryForSqlEvaluation);
    // Atm this is only defined in KsqlQuery but without it partitions are recreated on every refresh
    const partitionInvalidateKeyQueries = queryForSqlEvaluation.partitionInvalidateKeyQueries?.(cube, preAggregation) as unknown[][] | undefined;
    if (partitionInvalidateKeyQueries && refreshGroupIds.length) {
      // Its partitions are real time, so they are never refreshed together with the group's
      throw new UserError(
        `Streaming pre-aggregation '${cube}.${preAggregationName}' can't be in refresh group '${refreshGroupIds[0]}'`
      );
    }

    let uniqueKeyColumns: string[] | null = null;
    if (preAggregation.type === 'rollup') {
      uniqueKeyColumns = queryForSqlEvaluation.preAggregationUniqueKeyColumns(cube, preAggregation);
    } else if (preAggregation.type === 'originalSql') {
      uniqueKeyColumns = preAggregation.uniqueKeyColumns || null;
    }
    const rollup = preAggregation.type === 'originalSql' ? undefined : preAggregation;
    const matchedTimeDimensionDateRange = this.matchedTimeDimensionDateRangeFor(foundPreAggregation);

    const aggregationsColumns = this.aggregationsColumns(preAggregation, queryForSqlEvaluation);

    const description: FullPreAggregationDescription = {
      preAggregationId: `${cube}.${preAggregationName}`,
      timezone: this.query.options?.timezone,
      timestampFormat: queryForSqlEvaluation.timestampFormat(),
      timestampPrecision: queryForSqlEvaluation.timestampPrecision(),
      tableName,
      invalidateKeyQueries,
      partitionInvalidateKeyQueries,
      type: preAggregation.type,
      external: preAggregation.external,
      previewSql: queryForSqlEvaluation.preAggregationPreviewSql(tableName),
      preAggregationsSchema: queryForSqlEvaluation.preAggregationSchemaFor(cube, preAggregation.sqlAlias || preAggregationName),
      sourcePreAggregationsSchema: queryForSqlEvaluation.preAggregationSchema(),
      cubeStorePreAggregationsSchema: queryForSqlEvaluation.cubeStorePreAggregationSchema(),
      loadSql: queryForSqlEvaluation.preAggregationLoadSql(cube, preAggregation, tableName),
      sql: queryForSqlEvaluation.preAggregationSql(cube, preAggregation),
      outputColumnTypes: queryForSqlEvaluation.preAggregationOutputColumnTypes(cube, preAggregation),
      uniqueKeyColumns,
      aggregationsColumns,
      dataSource: queryForSqlEvaluation.dataSource,
      // in fact, we can reference preAggregation.granularity however accessing timeDimensions is more strict and consistent
      granularity: references.timeDimensions[0]?.granularity,
      partitionGranularity: preAggregation.partitionGranularity,
      updateWindowSeconds: preAggregation.refreshKey &&
        'updateWindow' in preAggregation.refreshKey &&
        preAggregation.refreshKey?.updateWindow &&
        queryForSqlEvaluation.parseSecondDuration(preAggregation.refreshKey.updateWindow),
      preAggregationStartEndQueries:
        (preAggregation.partitionGranularity || references.timeDimensions[0]?.granularity) &&
        this.refreshRangeQuery(cube).preAggregationStartEndQueries(cube, preAggregation),
      matchedTimeDimensionDateRange,
      dateRangeUnresolved: rollup?.fallbackToSourceOutsideBuildRange && !matchedTimeDimensionDateRange &&
        this.limitsTimeDimension(foundPreAggregation) || undefined,
      indexesSql: Object.keys(preAggregation.indexes || {})
        .map(
          index => {
            // @todo Dont use sqlAlias directly, we needed to move it in preAggregationTableName
            const indexName = this.preAggregationTableName(cube, `${foundPreAggregation.sqlAlias || preAggregationName}_${index}`, preAggregation, true);
            return {
              indexName,
              sql: queryForSqlEvaluation.indexSql(
                cube,
                preAggregation,
                preAggregation.indexes?.[index],
                indexName,
                tableName
              )
            };
          }
        ),
      createTableIndexes: Object.keys(preAggregation.indexes || {})
        .map(
          index => {
            // @todo Dont use sqlAlias directly, we needed to move it in preAggregationTableName
            const indexName = this.preAggregationTableName(cube, `${foundPreAggregation.sqlAlias || preAggregationName}_${index}`, preAggregation, true);
            return {
              indexName,
              type: preAggregation.indexes?.[index].type,
              columns: queryForSqlEvaluation.evaluateIndexColumns(cube, preAggregation.indexes?.[index])
            };
          }
        ),
      readOnly: preAggregation.readOnly || queryForSqlEvaluation.preAggregationReadOnly(cube, preAggregation),
      streamOffset: preAggregation.streamOffset,
      unionWithSourceData: rollup?.unionWithSourceData,
      fallbackToSourceOutsideBuildRange: rollup?.fallbackToSourceOutsideBuildRange,
      rollupLambdaId: rollup?.rollupLambdaId,
      lastRollupLambda: rollup?.lastRollupLambda,
      refreshGroups: refreshGroupIds.length ? refreshGroupIds.map(id => ({
        id,
        invalidateKeyQueries: this.query.refreshGroupInvalidateKeyQueries(id),
        version: this.query.refreshGroupVersion(id),
      })) : undefined,
    };
    // The queries of the groups whose WATERMARKS the pre-aggregation reads, run before it is
    const watermarks = this.query.watermarkQueries(
      ...[description.loadSql, description.sql, ...description.invalidateKeyQueries, ...(description.preAggregationStartEndQueries || [])]
        .map(sqlAndParams => (sqlAndParams as unknown[] | undefined)?.[1] as unknown[] | undefined)
    );
    if (!watermarks) {
      return description;
    }
    // A watermark is a param: one the table's data is built with versions the table, so a new one
    // rebuilds it. One only a refresh key reads rebuilds it when that key's value changes.
    const builtWithWatermarks = this.query.watermarkQueries(
      (description.loadSql as unknown[])?.[1] as unknown[] | undefined,
      (description.sql as unknown[])?.[1] as unknown[] | undefined,
    );
    this.assertGatedByGroupsOf(`${cube}.${preAggregationName}`, description.refreshGroups, builtWithWatermarks);
    return {
      ...description,
      invalidateKeyQueries: invalidateKeyQueries.concat(Object.values(builtWithWatermarks || {}).map(({ query }) => query)),
      watermarks,
    };
  }

  /**
   * What a pre-aggregation of a refresh group is built as: its table name, SQL, column types and
   * indexes. A change to any of them changes the group's version.
   */
  public refreshGroupMemberStructure(cube: string, preAggregationName: string): unknown[] {
    const preAggregation = this.query.cubeEvaluator.preAggregationsForCube(cube)[preAggregationName];
    const found = {
      preAggregationName,
      preAggregation,
      cube,
      references: this.evaluateAllReferences(cube, preAggregation, preAggregationName),
    };
    const query = this.queryForSqlEvaluation(cube, found);
    const tableName = this.preAggregationTableName(cube, preAggregationName, preAggregation);
    return [
      tableName,
      query.preAggregationLoadSql(cube, preAggregation, tableName),
      query.preAggregationOutputColumnTypes(cube, preAggregation),
      Object.entries(preAggregation.indexes || {}).map(([name, index]) => [name, index.type, query.evaluateIndexColumns(cube, index)]),
      preAggregation.uniqueKeyColumns,
      preAggregation.streamOffset,
    ];
  }

  private preAggregationTableName(cube: string, preAggregationName: string, preAggregation: { sqlAlias?: string }, skipSchema: boolean = false): string {
    const name = preAggregation.sqlAlias || preAggregationName;
    return this.query.preAggregationTableName(
      cube,
      name,
      skipSchema
    );
  }

  public findPreAggregationToUseForCube(cube: string): PreAggregationForCube | null {
    const originalSqlPreAggregation = this.originalSqlPreAggregationForCube(cube);
    if (!originalSqlPreAggregation) {
      return null;
    }
    const [preAggregationName, preAggregation] = originalSqlPreAggregation;
    // A Cube Store table can only be read when every cube of the query is in Cube Store
    if (preAggregation.external && !this.preAggregationCubes().every(c => this.originalSqlPreAggregationForCube(c)?.[1].external)) {
      return null;
    }
    return {
      preAggregationName,
      preAggregation,
      cube,
      references: this.evaluateAllReferences(cube, preAggregation, preAggregationName)
    };
  }

  protected originalSqlPreAggregationForCube(cube: string): [string, PreAggregationDefinitionExtended] | undefined {
    return Object.entries(this.query.cubeEvaluator.preAggregationsForCube(cube))
      .find(([, a]: [string, EvaluatedPreAggregationDefinition]) => a.type === 'originalSql');
  }

  public static transformQueryToCanUseForm(query: BaseQuery): TransformedQuery {
    const allBackAliasMembers = query.allBackAliasMembers();
    const resolveFullMemberPath = query.resolveFullMemberPathFn();
    const flattenDimensionMembers = this.flattenDimensionMembers(query);
    const sortedDimensions = this.squashDimensions(flattenDimensionMembers).map(resolveFullMemberPath);
    const measures: (BaseMeasure | BaseFilter | BaseGroupFilter)[] = [...query.measures, ...query.measureFilters];
    const measurePaths = (R.uniq(
      this.flattenMembers(measures)
        .filter((m): m is BaseMeasure => m instanceof BaseMeasure)
        .map(m => m.expressionPath())
    )).map(resolveFullMemberPath);
    const collectLeafMeasures = query.collectLeafMeasures.bind(query);
    const dimensionsList = query.dimensions.map(dim => dim.expressionPath());
    const segmentsList = query.segments.map(s => s.expressionPath());
    const ownedDimensions = PreAggregations.ownedMembers(query, flattenDimensionMembers).map(resolveFullMemberPath);
    const ownedTimeDimensions = query.timeDimensions.map(td => {
      const owned = PreAggregations.ownedMembers(query, [td]);
      let { dimension } = td;
      // TODO If there's more than one owned time dimension for the given input time dimension then it's some
      // TODO kind of calculation which isn't supported yet
      if (owned.length === 1) {
        [dimension] = owned;
      }
      return query.newTimeDimension({
        dimension,
        dateRange: td.dateRange,
        granularity: td.granularity,
      });
    });

    let sortedAllCubeNames;
    let sortedUsedCubePrimaryKeys;

    if (query.ungrouped) {
      const { allCubeNames } = query;
      sortedAllCubeNames = allCubeNames.concat([]);
      sortedAllCubeNames.sort();
      sortedUsedCubePrimaryKeys = query.allCubeNames.flatMap(c => query.primaryKeyNames(c));
      sortedUsedCubePrimaryKeys.sort();
    }

    const measureToLeafMeasures: Record<string, { measure: string; additive: boolean; type: string }[]> = {};

    const leafMeasurePaths =
      R.pipe(
        R.map((m: { measure: string }) => {
          const leafMeasures = query.collectFrom([m], collectLeafMeasures, 'collectLeafMeasures');
          measureToLeafMeasures[m.measure] = leafMeasures.map((measure) => {
            const baseMeasure = query.newMeasure(measure);

            return {
              measure,
              additive: baseMeasure.isAdditive(),
              type: baseMeasure.definition().type
            };
          });

          return leafMeasures;
        }),
        R.unnest,
        R.uniq,
      )(measures);

    function allValuesEq1(map: Map<string, number> | null) {
      if (!map) {
        return false;
      }

      // eslint-disable-next-line no-restricted-syntax
      for (const v of map?.values()) {
        if (v !== 1) {
          return false;
        }
      }
      return true;
    }

    const sortedTimeDimensions = PreAggregations.sortTimeDimensionsWithRollupGranularity(query.timeDimensions);
    const timeDimensions = PreAggregations.timeDimensionsAsIs(query.timeDimensions);
    const ownedTimeDimensionsWithRollupGranularity = PreAggregations.sortTimeDimensionsWithRollupGranularity(ownedTimeDimensions)
      .map(([d, g]) => [resolveFullMemberPath(d), g]);
    const ownedTimeDimensionsAsIs = PreAggregations.timeDimensionsAsIs(ownedTimeDimensions)
      .map(([d, g]) => [resolveFullMemberPath(d), g]);

    const hasNoTimeDimensionsWithoutGranularity = !query.timeDimensions.filter(d => !d.granularity).length;

    const allFiltersWithinSelectedDimensions =
      R.all((d: string) => dimensionsList.indexOf(d) !== -1)(
        R.flatten(
          query.filters.map(f => f.getMembers())
        ).map(f => query.cubeEvaluator.pathFromArray(f.path()))
      );

    const isAdditive = R.all(m => m.isAdditive(), query.measures);
    const hasMultiStage = R.any(m => m.isMultiStage(), query.measures);
    const leafMeasures = leafMeasurePaths.map(path => query.newMeasure(path));
    const leafMeasureAdditive = R.all(m => m.isAdditive(), leafMeasures);
    const cumulativeMeasures = leafMeasures
      .filter(m => m.isCumulative());
    const hasCumulativeMeasures = cumulativeMeasures.length > 0;
    const windowGranularity = cumulativeMeasures
      .map(m => m.windowGranularity())
      .reduce((a, b) => query.minGranularity(a, b), null);
    const granularityHierarchies = query.granularityHierarchies();
    const hasMultipliedMeasures = query.fullKeyQueryAggregateMeasures({ hasMultipliedForPreAggregation: true }).multipliedMeasures.length > 0;

    const singleValueEqualCounts: Map<string, number> | null = this.collectFilterDimensionsWithSingleValueEqual(
      query.filters,
      dimensionsList.concat(segmentsList).reduce((map, d) => map.set(d, 1), new Map()),
    );

    // An array, not a Set: the API returns the transformed query as JSON, and the Rollup Designer sends it back
    const filterDimensionsSingleValueEqual: string[] | null =
      singleValueEqualCounts && allValuesEq1(singleValueEqualCounts) ? [...singleValueEqualCounts.keys()] : null;

    return {
      sortedDimensions,
      sortedTimeDimensions,
      timeDimensions,
      measures: measurePaths,
      leafMeasureAdditive,
      leafMeasures: leafMeasurePaths,
      leafMeasuresFullPaths: leafMeasurePaths.map(resolveFullMemberPath),
      measureToLeafMeasures,
      hasNoTimeDimensionsWithoutGranularity,
      allFiltersWithinSelectedDimensions,
      isAdditive,
      granularityHierarchies,
      hasMultipliedMeasures,
      hasCumulativeMeasures,
      windowGranularity,
      filterDimensionsSingleValueEqual,
      ownedDimensions,
      ownedTimeDimensionsWithRollupGranularity,
      ownedTimeDimensionsAsIs,
      allBackAliasMembers,
      ungrouped: query.ungrouped,
      sortedUsedCubePrimaryKeys,
      sortedAllCubeNames,
      hasMultiStage
    };
  }

  public static ownedMembers(query: BaseQuery, members: BaseMember[]): string[] {
    return R.pipe(R.uniq, R.sortBy(R.identity))(
      query
        .collectFrom(members, query.collectMemberNamesFor.bind(query), 'collectMemberNamesFor')
        .filter(d => query.cubeEvaluator.byPathAnyType(d).ownedByCube)
    );
  }

  public static sortTimeDimensionsWithRollupGranularity(timeDimensions: BaseTimeDimension[] | undefined): [expressionPath: string, rollupGranularity: string | null][] {
    return timeDimensions && R.sortBy(
      ([exprPath]) => exprPath,
      timeDimensions.map(d => [d.expressionPath(), d.rollupGranularity()] as [string, string | null])
    ) || [];
  }

  public static timeDimensionsAsIs(timeDimensions: BaseTimeDimension[] | undefined): [expressionPath: string, resolvedGranularity: string | null][] {
    return timeDimensions && R.sortBy(
      ([exprPath]) => exprPath,
      timeDimensions.map(d => [d.expressionPath(), d.resolvedGranularityAsIs()] as [string, string | null]),
    ) || [];
  }

  public static collectFilterDimensionsWithSingleValueEqual(
    filters: any[],
    map: Map<string, number>
  ): Map<string, number> | null {
    // eslint-disable-next-line no-restricted-syntax
    for (const f of filters) {
      if (f.operator === 'equals') {
        map.set(f.expressionPath(), Math.min(map.get(f.expressionPath()) || 2, f.values.length));
      } else if (f.operator === 'and') {
        const res = this.collectFilterDimensionsWithSingleValueEqual(f.values, map);
        if (res == null) {
          return null;
        }
      } else {
        return null;
      }
    }

    return map;
  }

  // FIXME: It seems to be not used at all
  public static transformedQueryToReferences(query: TransformedQuery) {
    return {
      measures: query.measures,
      dimensions: query.sortedDimensions,
      timeDimensions: query.sortedTimeDimensions.map(([dimension, granularity]: [string, string | null]) => ({ dimension, granularity }))
    };
  }

  private canUsePreAggregationFn(query: BaseQuery, refs: PreAggregationReferences | null = null) {
    return PreAggregations.canUsePreAggregationForTransformedQueryFn(
      PreAggregations.transformQueryToCanUseForm(query),
      refs,
    );
  }

  /**
   * Returns function to determine whether pre-aggregation can be used or not
   * for specified query, or its value for `refs` if specified.
   */
  public static canUsePreAggregationForTransformedQueryFn(transformedQuery: TransformedQuery, refs: PreAggregationReferences | null = null): CanUsePreAggregationFn {
    /**
     * Returns an array of 2-elements arrays with the dimension and granularity
     * sorted by the concatenated dimension + granularity key.
     */
    const sortTimeDimensions = (timeDimensions: ({ dimension: string; granularity?: string }[] | undefined)): [string, string][] => (
      timeDimensions &&
      R.sortBy(
        d => d.join('.'),
        timeDimensions.map(
          d => [
            d.dimension,
            d.granularity || 'day', // TODO granularity shouldn't be null?
          ]
        ),
      ) || []
    );

    const singleValueEqual = transformedQuery.filterDimensionsSingleValueEqual;
    const filterDimensionsSingleValueEqual: Set<string> | null = Array.isArray(singleValueEqual) || singleValueEqual instanceof Set
      ? new Set(singleValueEqual)
      : null;

    const backAlias = (references: ([string, string | undefined] | string)[]) => references.map(r => (
      Array.isArray(r) ?
        [transformedQuery.allBackAliasMembers[r[0]] || r[0], r[1]] :
        transformedQuery.allBackAliasMembers[r] || r
    ));

    /**
     * Determine whether pre-aggregation can be used or not.
     */
    const canUsePreAggregationNotAdditive: CanUsePreAggregationFn = (references: PreAggregationReferences): CanUsePreAggregationResult => {
      const qryTimeDimensions = references.allowNonStrictDateRangeMatch
        ? transformedQuery.timeDimensions
        : transformedQuery.sortedTimeDimensions;

      const refTimeDimensions = backAlias(sortTimeDimensions(references.timeDimensions));
      const backAliasMeasures = backAlias(references.measures);
      const backAliasDimensions = backAlias(references.dimensions);
      const canUse = ((
        transformedQuery.hasNoTimeDimensionsWithoutGranularity
      ) && (
        !transformedQuery.hasCumulativeMeasures
      ) && (
        R.equals(qryTimeDimensions, refTimeDimensions)
      ) && (
        transformedQuery.isAdditive ||
        R.equals(transformedQuery.timeDimensions, refTimeDimensions)
      ) && (
        filterDimensionsSingleValueEqual &&
        references.dimensions.length === filterDimensionsSingleValueEqual.size &&
        R.all(d => filterDimensionsSingleValueEqual.has(d), backAliasDimensions) ||
        transformedQuery.allFiltersWithinSelectedDimensions &&
        R.equals(backAliasDimensions, transformedQuery.sortedDimensions)
      ) && (
        R.all(m => backAliasMeasures.includes(m), transformedQuery.measures) ||
        // TODO do we need backAlias here?
        R.all(m => backAliasMeasures.includes(m), transformedQuery.leafMeasures)
      ));
      return { canUse: !!canUse, leafMeasureMatch: false };
    };

    /**
     * Expand granularity into array of granularity hierarchy.
     */
    const expandGranularity = (dimension: string, granularity: string): Array<string> => (
      transformedQuery.granularityHierarchies[`${dimension}.${granularity}`] ||
      [granularity]
    );

    /**
     * Determine whether time dimensions match to the window granularity or not.
     */
    const windowGranularityMatches = (references: PreAggregationReferences): boolean => {
      if (!transformedQuery.windowGranularity) {
        return true;
      }
      // Beware that sortedTimeDimensions contain full join paths
      const sortedTimeDimensions = sortTimeDimensions(references.timeDimensions);

      return sortedTimeDimensions
        .map(td => expandGranularity(td[0], transformedQuery.windowGranularity))
        .some(
          expandedGranularities => expandedGranularities.some(
            windowGranularity => sortedTimeDimensions.every(
              td => td[1] === windowGranularity
            )
          )
        );
    };

    /**
     * Returns an array of 2-element arrays with dimension and granularity.
     */
    const expandTimeDimension = (timeDimension: string[]): [string, string][] => {
      const [dimension, resolvedGranularity] = timeDimension;
      if (!resolvedGranularity) {
        return [[dimension, '*']]; // Any granularity should fit
      }
      const trimmedDim = dimension.split('.').slice(-2).join('.');
      return expandGranularity(trimmedDim, resolvedGranularity)
        .map((newGranularity): [string, string] => [dimension, newGranularity]);
    };

    const canUsePreAggregationLeafMeasureAdditive: CanUsePreAggregationFn = (references): CanUsePreAggregationResult => {
      /**
       * Array of 2-element arrays with dimension and granularity.
       * @type {Array<Array<string>>}
       */
      const queryTimeDimensionsList = references.allowNonStrictDateRangeMatch
        ? transformedQuery.timeDimensions.map(expandTimeDimension)
        : transformedQuery.sortedTimeDimensions.map(expandTimeDimension);

      const ownedQueryTimeDimensionsList = references.allowNonStrictDateRangeMatch
        ? transformedQuery.ownedTimeDimensionsAsIs.map(expandTimeDimension)
        : transformedQuery.ownedTimeDimensionsWithRollupGranularity.map(expandTimeDimension);

      // Even if there are no multiplied measures in the query (because no multiplier dimensions are requested)
      // but the same measures are multiplied in the pre-aggregation, we can't use pre-aggregation
      // for such queries.
      if (references.multipliedMeasures) {
        const backAliasMultipliedMeasures = backAlias(references.multipliedMeasures);

        if (transformedQuery.leafMeasures.some((m: string) => references.multipliedMeasures?.includes(m)) ||
          transformedQuery.measures.some((m: string) => backAliasMultipliedMeasures.includes(m))
        ) {
          return { canUse: false, leafMeasureMatch: true };
        }
      }

      const dimensionsMatch = (dimensions: string[], doBackAlias: boolean) => {
        const target = doBackAlias ? backAlias(references.dimensions) : references.dimensions;
        return dimensions.every(d => target.includes(d));
      };

      const timeDimensionsMatch = (timeDimensionsList: [string, string][][], doBackAlias: boolean) => R.allPass(
        timeDimensionsList.map(
          tds => R.anyPass(tds.map((td: [string, string]) => {
            if (td[1] === '*') {
              return R.any((tdtc: [string, string]) => tdtc[0] === td[0]); // need to match the dimension at least
            } else {
              return R.includes(td);
            }
          }))
        )
      )(
        doBackAlias ?
          backAlias(sortTimeDimensions(references.timeDimensions)) :
          (sortTimeDimensions(references.timeDimensions))
      );

      if (transformedQuery.ungrouped) {
        const allReferenceCubes = R.pipe(R.map((name: string) => name?.split('.')[0]), R.uniq, R.sortBy(R.identity))([
          ...references.measures.map(m => CubeSymbols.joinHintFromPath(m).path),
          ...references.dimensions.map(d => CubeSymbols.joinHintFromPath(d).path),
          ...references.timeDimensions.map(td => CubeSymbols.joinHintFromPath(td.dimension).path),
        ]);
        if (
          !R.equals(transformedQuery.sortedAllCubeNames, allReferenceCubes) ||
          !(
            dimensionsMatch(transformedQuery.sortedUsedCubePrimaryKeys, true) || dimensionsMatch(transformedQuery.sortedUsedCubePrimaryKeys, false)
          )
        ) {
          return { canUse: false, leafMeasureMatch: true };
        }
      }

      const backAliasMeasures = backAlias(references.measures);
      const canUse = ((
        windowGranularityMatches(references)
      ) && (
        (references.rollups.length > 0 &&
        R.all(
          (m: string) => references.measures.indexOf(m) !== -1,
          transformedQuery.leafMeasures,
        )
        )
        || R.all(
          (m: string) => references.measures.indexOf(m) !== -1,
          transformedQuery.leafMeasuresFullPaths,
        ) || (transformedQuery.isAdditive && R.all(
          m => backAliasMeasures.indexOf(m) !== -1,
          transformedQuery.measures,
        ))
      ) && (
        dimensionsMatch(transformedQuery.sortedDimensions, true) && timeDimensionsMatch(queryTimeDimensionsList, true) ||
        dimensionsMatch(transformedQuery.ownedDimensions, false) && timeDimensionsMatch(ownedQueryTimeDimensionsList, false)
      ));
      return { canUse: !!canUse, leafMeasureMatch: true };
    };

    const canUseFn: CanUsePreAggregationFn =
      (
        transformedQuery.leafMeasureAdditive && !transformedQuery.hasMultipliedMeasures && !transformedQuery.hasMultiStage || transformedQuery.ungrouped
      ) ? ((r: PreAggregationReferences): CanUsePreAggregationResult => {
          const leaf = canUsePreAggregationLeafMeasureAdditive(r);
          if (leaf.canUse) {
            return leaf;
          }
          return canUsePreAggregationNotAdditive(r);
        })
        : canUsePreAggregationNotAdditive;

    if (refs) {
      // @ts-ignore TS think it is boolean here
      return canUseFn(refs);
    } else {
      return canUseFn;
    }
  }

  private static squashDimensions(flattenDimensionMembers: BaseMember[]): string[] {
    return R.pipe(R.uniq, R.sortBy(R.identity))(
      flattenDimensionMembers
        .filter((member: BaseMember): member is BaseMeasure => typeof (member as any).expressionPath === 'function')
        .map(d => d.expressionPath())
    );
  }

  private static flattenMembers(members: BaseMember[]): BaseMember[] {
    return R.flatten(
      members.map(m => m.getMembers()),
    );
  }

  private static flattenDimensionMembers(query: BaseQuery): BaseMember[] {
    return this.flattenMembers([
      ...query.dimensions,
      ...query.filters,
      ...query.segments,
    ]);
  }

  public getCubeLattice(_cube: string, _preAggregationName: string, _preAggregation: PreAggregationDefinition): unknown {
    throw new UserError('Auto rollups supported only in Enterprise version');
  }

  /**
   * Returns pre-agg which determined as applicable for the query (the first one
   * from the list of potentially applicable pre-aggs). The order of the
   * potentially applicable pre-aggs is the same as the order in which these
   * pre-aggs appear in the schema file.
   */
  public findPreAggregationForQuery(): PreAggregationForQuery | undefined {
    if (this.preAggregationMatch === undefined) {
      if (this.query.options.disableRollupPreAggregations) {
        this.preAggregationMatch = null;
      } else if (this.query.useNativeSqlPlanner && this.query.canUseNativeSqlPlannerPreAggregation) {
        this.preAggregationMatch = this.query.findPreAggregationForQueryRust() ?? null;
      } else if (this.query.readsFilteredSubQueryDimension()) {
        this.preAggregationMatch = null;
      } else {
        this.preAggregationMatch =
          this
            .rollupMatchResults()
            // Refresh worker can access specific pre-aggregations even in case those hidden by others
            .find(p => p.canUsePreAggregation && (!this.query.options.preAggregationId || p.preAggregationId === this.query.options.preAggregationId)) ?? null;
      }
    }
    return this.preAggregationMatch ?? undefined;
  }

  /**
   * Records the pre-aggregations the native planner matched while planning this query, so
   * `findPreAggregationForQuery` doesn't run the planner a second time just to match.
   */
  public setNativePreAggregationResult(
    usageInfos: PreAggregationUsageInfo[] | undefined,
    preAggregationForQuery: PreAggregationForQuery | undefined,
  ): void {
    this.preAggregationUsageInfos = usageInfos;
    this.preAggregationMatch = preAggregationForQuery ?? null;
  }

  private findAutoRollupPreAggregationsForCube(cube: string, preAggregations: Record<string, PreAggregationDefinitionExtended>): PreAggregationForQuery[] {
    if (
      this.query.measures.some((m) => {
        const path = m.path();
        return path !== null && path[0] === cube;
      }) ||
      !this.query.measures.length && !this.query.timeDimensions.length &&
      this.query.dimensions.every((d) => {
        const path = d.path();
        return path !== null && path[0] === cube;
      })
    ) {
      return Object.entries(preAggregations)
        .filter(([_k, a]) => a.type === 'autoRollup')
        .map(([preAggregationName, preAggregation]) => {
          const cubeLattice: any = this.getCubeLattice(cube, preAggregationName, preAggregation);
          const optimalPreAggregation = cubeLattice.findOptimalPreAggregationFromLattice(this.query);
          return optimalPreAggregation && {
            preAggregationName: preAggregationName + this.autoRollupNameSuffix(optimalPreAggregation),
            preAggregation: Object.assign(
              optimalPreAggregation,
              preAggregation
            ),
            cube,
            canUsePreAggregation: true,
            references: optimalPreAggregation
          };
        });
    }
    return [];
  }

  /**
   * Returns an array of potentially applicable for the query pre-aggs in the
   * same order they appear in the schema file.
   */
  private rollupMatchResults(): PreAggregationForQuery[] {
    const { query } = this;

    const canUsePreAggregation = this.canUsePreAggregationFn(query);

    return R.pipe(
      R.map((cube: string) => {
        const preAggregations =
          this.query.cubeEvaluator.preAggregationsForCube(cube);

        let rollupPreAggregations =
          this.findRollupPreAggregationsForCube(
            cube,
            canUsePreAggregation,
            preAggregations,
          );

        rollupPreAggregations = rollupPreAggregations.concat(
          this.findAutoRollupPreAggregationsForCube(
            cube,
            preAggregations,
          ),
        );

        return rollupPreAggregations;
      }),
      R.unnest
    )(query.collectCubeNames());
  }

  protected static isRollupType(preAggregation: PreAggregationDefinitionExtended): boolean {
    return preAggregation.type === 'rollup' || preAggregation.type === 'rollupJoin' || preAggregation.type === 'rollupLambda';
  }

  private findRollupPreAggregationsForCube(cube: string, canUsePreAggregation: CanUsePreAggregationFn, preAggregations: Record<string, PreAggregationDefinitionExtended>): PreAggregationForQuery[] {
    return Object.entries(preAggregations)
      .filter(([_k, a]) => PreAggregations.isRollupType(a))
      .map(([preAggregationName, preAggregation]) => this.evaluatedPreAggregationObj(cube, preAggregationName, preAggregation, canUsePreAggregation));
  }

  public getRollupPreAggregationByName(cube: string, preAggregationName: string): PreAggregationForQueryWithTableName | {} {
    const canUsePreAggregation: CanUsePreAggregationFn = () => ({ canUse: true, leafMeasureMatch: false });
    const preAggregations = this.query.cubeEvaluator.preAggregationsForCube(cube);
    const preAggregation = Object.hasOwn(preAggregations, preAggregationName) ? preAggregations[preAggregationName] : undefined;
    if (preAggregation && PreAggregations.isRollupType(preAggregation)) {
      const tableName = this.preAggregationTableName(cube, preAggregationName, preAggregation);
      const preAggObj = this.evaluatedPreAggregationObj(cube, preAggregationName, preAggregation, canUsePreAggregation);
      return {
        tableName,
        ...preAggObj
      };
    } else {
      return {};
    }
  }

  private collectJoinHintsFromRollupReferences(refs: PreAggregationReferences): (string | string[])[] {
    if (!refs.joinTree) {
      return [];
    }

    const hints: (string | string[])[] = [refs.joinTree.root];

    for (const j of refs.joinTree.joins) {
      hints.push([j.from, j.to]);
    }

    return hints;
  }

  // TODO check multiplication factor didn't change
  private buildRollupJoin(preAggObj: PreAggregationForQuery, preAggObjsToJoin: PreAggregationForQuery[]): RollupJoin {
    return this.query.cacheValue(
      ['buildRollupJoin', JSON.stringify(preAggObj), JSON.stringify(preAggObjsToJoin)],
      () => {
        // It's not enough to call buildJoin() directly on cubesFromPreAggregation()
        // because transitive joins won't be collected in that case.
        const builtJoinTree = this.query.joinTreeForHints(this.cubesHintsFromPreAggregation(preAggObj));

        if (!builtJoinTree) {
          throw new UserError(`Can't build join tree for pre-aggregation ${preAggObj.cube}.${preAggObj.preAggregationName}`);
        }

        const targetJoins = this.resolveJoinMembers(builtJoinTree);

        // TODO join hints?
        const existingJoins = preAggObjsToJoin
          .map(p => this.resolveJoinMembers(
            this.query.joinTreeForHints(this.cubesHintsFromPreAggregation(p))
          ))
          .flat();

        const nonExistingJoins = targetJoins.filter(target => !existingJoins.find(
          existing => existing.originalFrom === target.originalFrom &&
            existing.originalTo === target.originalTo &&
            R.equals(existing.fromMembers, target.fromMembers) &&
            R.equals(existing.toMembers, target.toMembers)
        ));
        if (!nonExistingJoins.length) {
          throw new UserError(`Nothing to join in rollup join. Target joins ${JSON.stringify(targetJoins)} are included in existing rollup joins ${JSON.stringify(existingJoins)}`);
        }
        return nonExistingJoins.map(join => {
          const fromPreAggObj = this.preAggObjForJoin(preAggObjsToJoin, join.fromMembers, join, `${preAggObj.cube}.${preAggObj.preAggregationName}`);
          const toPreAggObj = this.preAggObjForJoin(preAggObjsToJoin, join.toMembers, join, `${preAggObj.cube}.${preAggObj.preAggregationName}`);
          return {
            ...join,
            fromPreAggObj,
            toPreAggObj
          };
        });
      }
    );
  }

  private preAggObjForJoin(
    preAggObjsToJoin: PreAggregationForQuery[],
    joinMembers: string[],
    join: JoinEdgeWithMembers,
    rollupJoinPreAggName: string,
  ): PreAggregationForQuery {
    const fromPreAggObj = this.rollupsCarryingJoinMembers(preAggObjsToJoin, joinMembers);
    if (!fromPreAggObj.length) {
      const msg = `No rollups found that can be used for a rollup join from "${
        join.from}" (fromMembers: ${JSON.stringify(join.fromMembers)}) to "${join.to}" (toMembers: ${
        JSON.stringify(join.toMembers)}). Check the "${
        rollupJoinPreAggName}" pre-aggregation definition — you may have forgotten to specify the full dimension paths`;
      throw new UserError(msg);
    }
    if (fromPreAggObj.length > 1) {
      throw new UserError(
        `Multiple rollups found that can be used for rollup join ${JSON.stringify(join)}: ${fromPreAggObj.map(p => this.preAggregationId(p)).join(', ')}`,
      );
    }
    return fromPreAggObj[0];
  }

  /**
   * Rollups that can stand on one side of a hop. The wider reading — a key declared as a
   * rollup's time dimension — is limited to the native planner, the only one that renders the
   * granularity-suffixed column such a key lives in.
   */
  private rollupsCarryingJoinMembers(
    preAggObjsToJoin: PreAggregationForQuery[],
    joinMembers: string[],
  ): PreAggregationForQuery[] {
    const declaredAsDimensions = preAggObjsToJoin
      .filter(p => joinMembers.every(m => !!p.references.dimensions.find(d => m === d)));
    if (declaredAsDimensions.length || !this.query.canUseNativeSqlPlannerPreAggregation) {
      return declaredAsDimensions;
    }
    return preAggObjsToJoin
      .filter(p => joinMembers.every(m => !!p.references.dimensions.find(d => m === d) ||
        !!p.references.timeDimensions.find(td => m === td.dimension)));
  }

  private resolveJoinMembers(join: FinishedJoinTree): JoinEdgeWithMembers[] {
    const joinMap = new Set<string>();

    return join.joins.map(j => {
      joinMap.add(j.originalFrom);

      const memberPaths = this.query.collectMemberNamesFor(() => this.query.evaluateSql(j.originalFrom, j.join.sql)).map(m => m.split('.'));

      const invalidMembers = memberPaths.filter(m => !joinMap.has(m[0]) && m[0] !== j.originalTo);
      if (invalidMembers.length) {
        throw new UserError(`Members ${invalidMembers.join(', ')} in join from '${j.originalFrom}' to '${j.originalTo}' doesn't reference join cubes`);
      }
      const fromMembers = memberPaths.filter(m => joinMap.has(m[0])).map(m => m.join('.'));
      if (!fromMembers.length) {
        throw new UserError(`From members are not found in [${memberPaths.map(m => m.join('.')).join(', ')}] for join ${JSON.stringify(j)}. Please make sure join fields are referencing dimensions instead of columns.`);
      }
      const toMembers = memberPaths.filter(m => m[0] === j.originalTo).map(m => m.join('.'));
      if (!toMembers.length) {
        throw new UserError(`To members are not found in [${memberPaths.map(m => m.join('.')).join(', ')}] for join ${JSON.stringify(j)}. Please make sure join fields are referencing dimensions instead of columns.`);
      }
      joinMap.add(j.originalTo);

      return {
        ...j,
        fromMembers,
        toMembers,
      };
    });
  }

  private cubesHintsFromPreAggregation(preAggObj: PreAggregationForQuery): string[][] {
    return R.uniq(
      preAggObj.references.measures.concat(
        preAggObj.references.dimensions
      ).map(p => p.split('.').slice(0, -1))
    );
  }

  private evaluatedPreAggregationObj(
    cube: string,
    preAggregationName: string,
    preAggregation: PreAggregationDefinitionExtended,
    canUsePreAggregation: CanUsePreAggregationFn
  ): PreAggregationForQuery {
    const references = this.evaluateAllReferences(cube, preAggregation, preAggregationName);
    const rollupResult = preAggregation.type === 'rollup'
      ? canUsePreAggregation(references)
      : { canUse: false, leafMeasureMatch: false };
    const preAggObj: PreAggregationForQuery = {
      preAggregationName,
      preAggregation,
      cube,
      // For rollupJoin and rollupLambda we need to enrich references with data
      // from the underlying rollups which are collected later;
      canUsePreAggregation: rollupResult.canUse,
      leafMeasureMatch: rollupResult.leafMeasureMatch,
      references,
      preAggregationId: `${cube}.${preAggregationName}`
    };

    if (preAggregation.type === 'rollupJoin') {
      // TODO evaluation optimizations. Should be cached or moved to compile time.
      const preAggregationsToJoin = preAggObj.references.rollups.map(
        name => {
          const [joinCube, joinPreAggregationName] = this.query.cubeEvaluator.parsePath('preAggregations', name);
          return this.evaluatedPreAggregationObj(
            joinCube,
            joinPreAggregationName,
            this.query.cubeEvaluator.byPath('preAggregations', name) as PreAggregationDefinitionExtended,
            canUsePreAggregation
          );
        }
      );
      const joinReferences = PreAggregations.withRollupsReferences(references, preAggregationsToJoin);
      const joinResult = canUsePreAggregation(joinReferences);

      return {
        ...preAggObj,
        references: joinReferences,
        canUsePreAggregation: joinResult.canUse,
        leafMeasureMatch: joinResult.leafMeasureMatch,
        preAggregationsToJoin,
        resolveRollupJoin: () => this.buildRollupJoin(preAggObj, preAggregationsToJoin),
      };
    } else if (preAggregation.type === 'rollupLambda') {
      // TODO evaluation optimizations. Should be cached or moved to compile time.
      const referencedPreAggregations = preAggObj.references.rollups.map(
        name => {
          const [referencedCube, referencedPreAggregation] = this.query.cubeEvaluator.parsePath('preAggregations', name);
          return this.evaluatedPreAggregationObj(
            referencedCube,
            referencedPreAggregation,
            this.query.cubeEvaluator.byPath('preAggregations', name) as PreAggregationDefinitionExtended,
            canUsePreAggregation
          );
        }
      );
      if (referencedPreAggregations.length === 0) {
        throw new UserError(`rollupLambda '${cube}.${preAggregationName}' should reference at least one rollup`);
      }
      referencedPreAggregations.forEach((referencedPreAggregation, i) => {
        if (i === referencedPreAggregations.length - 1 && preAggObj.preAggregation.unionWithSourceData && preAggObj.cube !== referencedPreAggregations[i].cube) {
          throw new UserError(`unionWithSourceData can be enabled only for pre-aggregation within '${preAggObj.cube}' cube but '${referencedPreAggregations[i].preAggregationName}' pre-aggregation is defined within '${referencedPreAggregations[i].cube}' cube`);
        }
        referencedPreAggregations[i] = {
          ...referencedPreAggregations[i],
          preAggregation: {
            ...referencedPreAggregations[i].preAggregation,
            unionWithSourceData: i === referencedPreAggregations.length - 1 ? preAggObj.preAggregation.unionWithSourceData : false,
            rollupLambdaId: `${cube}.${preAggregationName}`,
            lastRollupLambda: i === referencedPreAggregations.length - 1,
            rollupLambdaTimeDimensionsReference: preAggObj.references.timeDimensions,
          }
        };
        if (i > 0) {
          const partitionGranularity = PreAggregations.checkPartitionGranularityDefined(cube, preAggregationName, referencedPreAggregations[i]);
          const prevReferencedPreAggregation = referencedPreAggregations[i - 1];
          const partitionGranularityPrev = PreAggregations.checkPartitionGranularityDefined(cube, preAggregationName, prevReferencedPreAggregation);
          const minGranularity = this.query.minGranularity(partitionGranularityPrev, partitionGranularity);
          if (minGranularity !== partitionGranularity) {
            throw new UserError(`'${prevReferencedPreAggregation.cube}.${prevReferencedPreAggregation.preAggregationName}' and '${referencedPreAggregation.cube}.${referencedPreAggregation.preAggregationName}' referenced by '${cube}.${preAggregationName}' rollupLambda have incompatible partition granularities. '${partitionGranularityPrev}' can't be padded by '${partitionGranularity}'`);
          }
        }
        PreAggregations.memberNameMismatchValidation(preAggObj, referencedPreAggregation, 'measures');
        PreAggregations.memberNameMismatchValidation(preAggObj, referencedPreAggregation, 'dimensions');
        PreAggregations.memberNameMismatchValidation(preAggObj, referencedPreAggregation, 'timeDimensions');
      });
      const lambdaReferences = PreAggregations.withRollupsReferences(references, referencedPreAggregations);
      const lambdaResult = canUsePreAggregation(lambdaReferences);
      return {
        ...preAggObj,
        references: lambdaReferences,
        canUsePreAggregation: lambdaResult.canUse,
        leafMeasureMatch: lambdaResult.leafMeasureMatch,
        referencedPreAggregations,
      };
    } else {
      return preAggObj;
    }
  }

  // `references` come memoized from the compiler cache and are shared by every query,
  // so they must be copied rather than mutated.
  private static withRollupsReferences(references: PreAggregationReferences, rollups: PreAggregationForQuery[]): PreAggregationReferences {
    return {
      ...references,
      rollupsReferences: references.rollupsReferences.concat(rollups.map(preAgg => preAgg.references)),
    };
  }

  public static checkPartitionGranularityDefined(cube: string, preAggregationName: string, preAggregation: PreAggregationForQuery): string {
    if (!preAggregation.preAggregation.partitionGranularity) {
      throw new UserError(`'${preAggregation.cube}.${preAggregation.preAggregationName}' referenced by '${cube}.${preAggregationName}' rollupLambda doesn't have partition granularity. Partition granularity is required if multiple rollups are provided.`);
    }
    return preAggregation.preAggregation.partitionGranularity;
  }

  public static memberNameMismatchValidation(preAggA: PreAggregationForQuery, preAggB: PreAggregationForQuery, memberType: 'measures' | 'dimensions' | 'timeDimensions') {
    const preAggAMemberNames = PreAggregations.memberShortNames(preAggA.references[memberType]);
    const preAggBMemberNames = PreAggregations.memberShortNames(preAggB.references[memberType]);
    if (!R.equals(
      preAggAMemberNames,
      preAggBMemberNames
    )) {
      throw new UserError(`Names for ${memberType} doesn't match between '${preAggA.cube}.${preAggA.preAggregationName}' and '${preAggB.cube}.${preAggB.preAggregationName}': ${JSON.stringify(preAggAMemberNames)} does not equal to ${JSON.stringify(preAggBMemberNames)}`);
    }
  }

  private static memberShortNames(memberArray: (string | PreAggregationTimeDimensionReference)[]): string[] {
    return memberArray.map(member => {
      if (typeof member !== 'string') {
        return `${member.dimension.split('.')[1]}.${member.granularity}`;
      } else {
        return member.split('.').at(-1)!;
      }
    });
  }

  public rollupMatchResultDescriptions() {
    return this.rollupMatchResults().map(p => ({
      name: this.query.cubeEvaluator.pathFromArray([p.cube, p.preAggregationName]),
      tableName: this.preAggregationTableName(p.cube, p.preAggregationName, p.preAggregation),
      references: p.references,
      canUsePreAggregation: p.canUsePreAggregation
    }));
  }

  public canUseTransformedQuery(): TransformedQuery {
    return PreAggregations.transformQueryToCanUseForm(this.query);
  }

  public static hasCumulativeMeasures(query: BaseQuery): boolean {
    const measures = [...query.measures, ...query.measureFilters];
    const collectLeafMeasures = query.collectLeafMeasures.bind(query);
    const leafMeasures = R.uniq(measures.flatMap(m => query.collectFrom([m], collectLeafMeasures, 'collectLeafMeasures')));
    return leafMeasures.map(p => query.newMeasure(p)).some(m => m.isCumulative());
  }

  public castGranularity(granularity: string): string {
    return granularity;
  }

  public collectOriginalSqlPreAggregations(fn: () => string) {
    const preAggregations: PreAggregationForQuery[] = [];
    const result = this.query.evaluateSymbolSqlWithContext(fn, { collectOriginalSqlPreAggregations: preAggregations });
    return { preAggregations, result };
  }

  private refreshRangeQuery(cube: string): BaseQuery {
    return this.query.newSubQueryForCube(
      cube,
      {
        rowLimit: null,
        offset: null,
        preAggregationQuery: true,
      }
    );
  }

  public originalSqlPreAggregationQuery(cube: string, aggregation: EvaluatedPreAggregationDefinition): BaseQuery {
    return this.query.newSubQueryForCube(
      cube,
      {
        rowLimit: null,
        offset: null,
        timeDimensions: aggregation.partitionTimeDimensions,
        preAggregationQuery: true,
        dataSource: this.query.cubeDataSource(cube),
      }
    );
  }

  public rollupPreAggregationQuery(
    cube: string,
    aggregation: PreAggregationDefinitionExtended,
    context: EvaluateReferencesContext = {},
    evaluatedReferences?: PreAggregationReferences
  ): BaseQuery {
    // `this.evaluateAllReferences` will retain not only members, but their join path as well, and pass join hints
    // to subquery. Otherwise, members in subquery would regenerate new join tree from clean state,
    // and it can be different from expected by join path in pre-aggregation declaration
    const references = evaluatedReferences || this.evaluateAllReferences(cube, aggregation, null, context);
    const cubeQuery = this.query.newSubQueryForCube(cube, {});
    return this.query.newSubQueryForCube(cube, {
      rowLimit: null,
      offset: null,
      measures: references.measures,
      dimensions: references.dimensions,
      timeDimensions: this.mergePartitionTimeDimensions(
        references,
        aggregation.partitionTimeDimensions
      ),
      preAggregationQuery: true,
      useOriginalSqlPreAggregationsInPreAggregation:
        aggregation.useOriginalSqlPreAggregations,
      ungrouped:
        cubeQuery.preAggregationAllowUngroupingWithPrimaryKey(
          cube,
          aggregation
        ) &&
        references.dimensions.some((d) => this.query.cubeEvaluator.dimensionByPath(
          // `d` can contain full join path, so we should trim it
          this.query.cubeEvaluator.memberShortNameFromPath(d)
        ).primaryKey),
    });
  }

  public autoRollupPreAggregationQuery(cube: string, aggregation: PreAggregationDefinitionExtended): BaseQuery {
    return this.query.newSubQueryForCube(
      cube,
      {
        rowLimit: null,
        offset: null,
        measures: aggregation.measures,
        dimensions: aggregation.dimensions,
        timeDimensions:
          this.mergePartitionTimeDimensions(aggregation, aggregation.partitionTimeDimensions),
        preAggregationQuery: true,
        useOriginalSqlPreAggregationsInPreAggregation: aggregation.useOriginalSqlPreAggregations,
      }
    );
  }

  private mergePartitionTimeDimensions(aggregation: PreAggregationReferences, partitionTimeDimensions?: PartitionTimeDimension[]) {
    if (!partitionTimeDimensions) {
      return aggregation.timeDimensions;
    }
    return aggregation.timeDimensions.map(d => {
      const toMerge = partitionTimeDimensions.find(
        // Both qd and d comes from PreaggregationReferences
        qd => qd.dimension === d.dimension
      );
      return toMerge ? { ...d, dateRange: toMerge.dateRange, boundaryDateRange: toMerge.boundaryDateRange } : d;
    });
  }

  private autoRollupNameSuffix(
    aggregation: { dimensions: string[]; timeDimensions: { dimension: string; granularity: string }[] }
  ): string {
    // eslint-disable-next-line prefer-template
    return '_' + aggregation.dimensions.concat(
      aggregation.timeDimensions.map(d => `${d.dimension}${d.granularity.substring(0, 1)}`)
    ).map(s => {
      const path = s.split('.');
      return `${path[0][0]}${path[1]}`;
    }).map(s => s.replace(/_/g, '')).join('_')
      .replace(/[.]/g, '')
      .toLowerCase();
  }

  private enrichMembersCubeJoinPath(cubeName: string, joinsMap: Record<string, string>): string[] {
    const path = [cubeName];
    const parentMap = joinsMap;
    while (parentMap[cubeName]) {
      cubeName = parentMap[cubeName];
      path.push(cubeName);
    }

    return path.reverse();
  }

  private buildMembersFullName(members: string[], joinsMap: Record<string, string>): string[] {
    return members.map(d => {
      const [cubeName, ...restPath] = d.split('.');
      const path = this.enrichMembersCubeJoinPath(cubeName, joinsMap);

      return `${path.join('.')}.${restPath.join('.')}`;
    });
  }

  private buildTimeDimensionsFullName(members: PreAggregationTimeDimensionReference[], joinsMap: Record<string, string>): PreAggregationTimeDimensionReference[] {
    return members.map(td => {
      const [cubeName, ...restPath] = td.dimension.split('.');
      const path = this.enrichMembersCubeJoinPath(cubeName, joinsMap);

      return {
        ...td,
        dimension: `${path.join('.')}.${restPath.join('.')}`,
      };
    });
  }

  private evaluateAllReferences(cube: string, aggregation: PreAggregationDefinitionExtended, preAggregationName: string | null = null, context: EvaluateReferencesContext = {}): PreAggregationReferences {
    const evaluateReferences = () => {
      const references = this.query.cubeEvaluator.evaluatePreAggregationReferences(cube, aggregation);
      // rollupJoin and rollupLambda have no SQL evaluation query: they're built from other rollups
      if (!context.inPreAggEvaluation && aggregation.type !== 'rollupJoin' && aggregation.type !== 'rollupLambda') {
        const preAggQuery = this.query.preAggregationQueryForSqlEvaluation(cube, aggregation, { inPreAggEvaluation: true });
        const aggregateMeasures = preAggQuery.fullKeyQueryAggregateMeasures({ hasMultipliedForPreAggregation: true });
        references.multipliedMeasures = aggregateMeasures.multipliedMeasures.map(m => m.measure);
        // We need to build a join tree for all references, so they would always include full join path
        // even for preaggregation references without join path. It is necessary to be able to match
        // query and preaggregation based on full join tree.
        references.joinTree = preAggQuery.join ?? undefined;
        const joinsMap: Record<string, string> = {};
        if (references.joinTree) {
          for (const j of references.joinTree.joins) {
            joinsMap[j.to] = j.from;
          }
        }

        references.dimensions = this.buildMembersFullName(references.dimensions, joinsMap);
        references.measures = this.buildMembersFullName(references.measures, joinsMap);
        references.timeDimensions = this.buildTimeDimensionsFullName(references.timeDimensions, joinsMap);
      }
      if (aggregation.type === 'rollupLambda') {
        if (references.rollups.length > 0) {
          const [firstLambdaCube] = this.query.cubeEvaluator.parsePath('preAggregations', references.rollups[0]);
          const firstLambdaPreAggregation = this.query.cubeEvaluator.byPath('preAggregations', references.rollups[0]) as PreAggregationDefinitionExtended;
          const firstLambdaReferences = this.query.cubeEvaluator.evaluatePreAggregationReferences(firstLambdaCube, firstLambdaPreAggregation);

          if (references.measures.length === 0 &&
            references.dimensions.length === 0 &&
            references.timeDimensions.length === 0) {
            return { ...firstLambdaReferences, rollups: references.rollups };
          } else {
            return references;
          }
        }
      }
      return references;
    };
    if (!preAggregationName) {
      return evaluateReferences();
    }

    // Using [cube, preAggregationName] alone as cache keys isn’t reliable,
    // as different queries can build distinct join graphs during pre-aggregation matching.
    // Because the matching logic compares join subgraphs — particularly for 'rollupJoin' and 'rollupLambda'
    // pre-aggregations — relying on such keys may cause incorrect results.
    return this.query.cacheValue(
      ['evaluateAllReferences', cube, preAggregationName, JSON.stringify(this.query.join)],
      evaluateReferences
    );
  }

  public originalSqlPreAggregationTable(preAggregationDescription: PreAggregationForCube): string {
    // eslint-disable-next-line prefer-const
    let { preAggregationName, preAggregation } = preAggregationDescription;

    // @todo Dont use sqlAlias directly, we needed to move it in preAggregationTableName
    if (preAggregation?.sqlAlias) {
      preAggregationName = preAggregation.sqlAlias;
    }

    return this.query.preAggregationTableName(
      preAggregationDescription.cube,
      preAggregationName
    );
  }

  private rollupLambdaUnion(preAggregationForQuery: PreAggregationForQuery, rollupGranularity: string): string {
    if (!preAggregationForQuery.referencedPreAggregations) {
      return this.preAggregationTableName(
        preAggregationForQuery.cube,
        preAggregationForQuery.preAggregationName,
        preAggregationForQuery.preAggregation
      );
    }

    const targetDimensionsReferences = this.dimensionsRenderedReference(preAggregationForQuery);
    const targetTimeDimensionsReferences = this.timeDimensionsRenderedReference(rollupGranularity, preAggregationForQuery);
    const targetMeasuresReferences = this.measureAliasesRenderedReference(preAggregationForQuery);

    const columnsFor = (
      targetReferences: Record<string, string>,
      references: Record<string, string>,
      preAggregation: PreAggregationForQuery
    ) => Object.keys(targetReferences).map(
      member => {
        const [, memberProp] = member.split('.');

        let refKey = references[member];

        if (refKey) {
          return `${refKey} ${targetReferences[member]}`;
        }

        refKey = references[this.query.cubeEvaluator.pathFromArray([preAggregation.cube, memberProp])];

        if (refKey) {
          return `${refKey} ${targetReferences[member]}`;
        }

        throw new Error(`Preaggregation "${preAggregation.preAggregationName}" referenced property "${member}" not found in cube "${preAggregation.cube}"`);
      }
    );

    const tables = preAggregationForQuery.referencedPreAggregations.map(preAggregation => {
      const dimensionsReferences = this.dimensionsRenderedReference(preAggregation);
      const timeDimensionsReferences = this.timeDimensionsRenderedReference(rollupGranularity, preAggregation);
      const measuresReferences = this.measureAliasesRenderedReference(preAggregation);

      return {
        tableName: this.preAggregationTableName(
          preAggregation.cube,
          preAggregation.preAggregationName,
          preAggregation.preAggregation
        ),
        columns: columnsFor(targetDimensionsReferences, dimensionsReferences, preAggregation)
          .concat(columnsFor(targetTimeDimensionsReferences, timeDimensionsReferences, preAggregation))
          .concat(columnsFor(targetMeasuresReferences, measuresReferences, preAggregation))
      };
    });
    if (tables.length === 1) {
      return tables[0].tableName;
    }
    const union = tables.map(table => `SELECT ${table.columns.join(', ')} FROM ${table.tableName}`).join(' UNION ALL ');
    return `(${union})`;
  }

  public rollupPreAggregation(preAggregationForQuery: PreAggregationForQuery, measures: BaseMeasure[], isFullSimpleQuery: boolean, filters?: FilterToWhere[]): string {
    let toJoin: JoinChain;
    // TODO granularity shouldn't be null?
    const rollupGranularity = preAggregationForQuery.references.timeDimensions[0]?.granularity || 'day';

    const sqlAndAlias = (preAgg: PreAggregationForQuery) => ({
      preAggregation: preAgg,
      alias: this.query.cubeAlias(this.query.cubeEvaluator.pathFromArray([preAgg.cube, preAgg.preAggregationName])),
      sql: this.rollupLambdaUnion(preAgg, rollupGranularity)
    });

    if (preAggregationForQuery.preAggregation.type === 'rollupJoin') {
      const join = preAggregationForQuery.resolveRollupJoin!();

      toJoin = [
        sqlAndAlias(join[0].fromPreAggObj),
        ...join.map(
          j => ({
            ...sqlAndAlias(j.toPreAggObj),
            on: this.query.evaluateSql(j.originalFrom, j.join.sql, {
              sqlResolveFn: (symbol: unknown, cube: string, n: string) => {
                const path = this.query.cubeEvaluator.pathFromArray([cube, n]);
                const member =
                  this.query.cubeEvaluator.isMeasure(path) ?
                    this.query.newMeasure(path) :
                    this.query.newDimension(path);
                return member.preAggregationColumnName();
              }
            })
          })
        )
      ];
    } else if (preAggregationForQuery.preAggregation.type === 'rollupLambda') {
      toJoin = [sqlAndAlias(preAggregationForQuery)];
    } else {
      toJoin = [sqlAndAlias(preAggregationForQuery)];
    }

    const from = this.query.joinSql(toJoin);

    const replacedFilters =
      filters || [...this.query.segments, ...this.query.filters, ...(
        this.query.timeDimensions.map(dimension => dimension.dateRange && ({
          filterToWhere: () => this.query.timeRangeFilter(
            this.query.dimensionSql(dimension),
            dimension.localDateTimeFromParam(),
            dimension.localDateTimeToParam(),
          ),
        }))
      )].filter(f => !!f);

    const renderedReference = {
      ...(this.measuresRenderedReference(preAggregationForQuery)),
      ...(this.dimensionsRenderedReference(preAggregationForQuery)),
      ...(this.timeDimensionsRenderedReference(rollupGranularity, preAggregationForQuery)),
    };

    return this.query.evaluateSymbolSqlWithContext(
      () => {
        // zeroRowLimitTopClause() is empty for every dialect that can express a zero row
        // limit as a trailing clause; T-SQL can not, and this statement has no topLimit()
        // eslint-disable-next-line prefer-template
        const query = `SELECT${this.query.zeroRowLimitTopClause()} ${this.query.selectAllDimensionsAndMeasures(measures)} FROM ${from} ${this.query.baseWhere(replacedFilters)}` +
          this.query.groupByClause();
        return isFullSimpleQuery ?
          this.query.baseHaving(query, this.query.measureFilters) +
          this.query.orderBy() +
          this.query.groupByDimensionLimit() : query;
      },
      {
        renderedReference,
        rollupQuery: true,
        rollupGranularity,
      }
    );
  }

  private measuresRenderedReference(preAggregationForQuery: PreAggregationForQuery): Record<string, string> {
    const measures = this.rollupMeasures(preAggregationForQuery);

    return Object.fromEntries(measures
      .flatMap(path => {
        const measure = this.query.newMeasure(path);

        // Skip non-additive measures in leaf-measure match mode —
        // they will be recomputed from their leaf measures
        if (preAggregationForQuery.leafMeasureMatch && !measure.isAdditive()) {
          return [];
        }

        const measurePath = measure.path();
        const column = this.query.ungrouped ? measure.preAggregationColumnName() : (this.query.aggregateOnGroupedColumn(
          measure.measureDefinition(),
          measure.preAggregationColumnName(),
          !this.query.safeEvaluateSymbolContext().overTimeSeriesAggregate,
          path,
        ) || `sum(${measure.preAggregationColumnName()})`);
        if (measurePath === null) {
          return [[path, column]];
        }
        const memberPath = this.query.cubeEvaluator.pathFromArray(measurePath);
        // Return both full join path and measure path
        return [
          [path, column],
          [memberPath, column],
        ];
      }));
  }

  private measureAliasesRenderedReference(preAggregationForQuery: PreAggregationForQuery): Record<string, string> {
    const measures = this.rollupMeasures(preAggregationForQuery);

    return Object.fromEntries(measures
      .flatMap(path => {
        const measure = this.query.newMeasure(path);
        const measurePath = measure.path();
        const alias = measure.preAggregationColumnName();
        if (measurePath === null) {
          return [[path, alias]];
        }
        const memberPath = this.query.cubeEvaluator.pathFromArray(measurePath);
        // Return both full join path and measure path
        return [
          [path, alias],
          [memberPath, alias],
        ];
      }));
  }

  private dimensionsRenderedReference(preAggregationForQuery: PreAggregationForQuery): Record<string, string> {
    const dimensions = this.rollupDimensions(preAggregationForQuery);

    return Object.fromEntries(dimensions
      .flatMap(path => {
        const dimension = this.query.newDimension(path);
        const dimensionPath = dimension.path();
        const column = dimension.preAggregationColumnName();
        if (dimensionPath === null) {
          return [[path, column]];
        }
        const memberPath = this.query.cubeEvaluator.pathFromArray(dimensionPath);
        // Return both full join path and dimension path
        return [
          [path, column],
          [memberPath, column],
        ];
      }));
  }

  private timeDimensionsRenderedReference(rollupGranularity: string, preAggregationForQuery: PreAggregationForQuery): Record<string, string> {
    const timeDimensions = this.rollupTimeDimensions(preAggregationForQuery);

    return Object.fromEntries(timeDimensions
      .flatMap(td => {
        const timeDimension = this.query.newTimeDimension(td);
        const column = timeDimension.preAggregationColumnName(rollupGranularity);
        const memberPath = this.query.cubeEvaluator.pathFromArray(timeDimension.path());
        // Return both full join path and dimension path
        return [
          [td.dimension, column],
          [memberPath, column],
        ];
      }));
  }

  private rollupMembers<T extends 'measures' | 'dimensions' | 'timeDimensions'>(preAggregationForQuery: PreAggregationForQuery, type: T): PreAggregationReferences[T] {
    return preAggregationForQuery.preAggregation.type === 'autoRollup' ?
      preAggregationForQuery.preAggregation[type] :
      this.evaluateAllReferences(preAggregationForQuery.cube, preAggregationForQuery.preAggregation, preAggregationForQuery.preAggregationName)[type];
  }

  public rollupMeasures(preAggregationForQuery: PreAggregationForQuery): string[] {
    return this.rollupMembers(preAggregationForQuery, 'measures');
  }

  public rollupDimensions(preAggregationForQuery: PreAggregationForQuery): string[] {
    return this.rollupMembers(preAggregationForQuery, 'dimensions');
  }

  public rollupTimeDimensions(preAggregationForQuery: PreAggregationForQuery): PreAggregationTimeDimensionReference[] {
    return this.rollupMembers(preAggregationForQuery, 'timeDimensions');
  }

  public preAggregationId(preAggregation: PreAggregationForQuery): string {
    return `${preAggregation.cube}.${preAggregation.preAggregationName}`;
  }
}
