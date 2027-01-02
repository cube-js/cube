import Meta from './Meta.js';
import { TimeDimensionGranularity } from './time.js';

export type DeeplyReadonly<T> = {
  readonly [K in keyof T]: DeeplyReadonly<T[K]>;
};

export type QueryOrder = 'asc' | 'desc' | 'none';

export type TQueryOrderObject = { [key: string]: QueryOrder };
export type TQueryOrderArray = Array<[string, QueryOrder]>;

export type GranularityAnnotation = {
  name: string;
  title: string;
  interval: string;
  offset?: string;
  origin?: string;
};

export type DimensionCustomTimeFormat = {
  type: 'custom-time';
  /** POSIX strftime format string (IEEE Std 1003.1 / POSIX.1) with d3-time-format extensions (e.g., '%Y-%m-%d', '%d/%m/%Y %H:%M:%S'). See https://d3js.org/d3-time-format */
  value: string;
};
export type CustomNumericFormat = {
  type: 'custom-numeric';
  /** d3-format specifier string (e.g., '.2f', ',.0f', '$,.2f', '.0%', '.2s'). See https://d3js.org/d3-format */
  value: string;
  /** Name of the predefined format (e.g., 'percent_2', 'currency_1'). Present only when a named format was used. */
  alias?: string;
};
export type DimensionLinkFormat = { type: 'link'; label: string };

type FormatDescriptionBaseName = 'number' | 'percent' | 'currency' | 'abbr' | 'accounting';
type FormatDescriptionPrecision = 0 | 1 | 2 | 3 | 4 | 5 | 6;
type FormatDescriptionName = 'custom' | 'id' | FormatDescriptionBaseName | `${FormatDescriptionBaseName}_${FormatDescriptionPrecision}`;

type NamedNumericPrecision = 0 | 1 | 2 | 3 | 4 | 5 | 6;
type NamedNumericFormatName =
  | `number_${NamedNumericPrecision}`
  | `percent_${NamedNumericPrecision}`
  | `currency_${NamedNumericPrecision}`
  | `decimal_${NamedNumericPrecision}`
  | `abbr_${NamedNumericPrecision}`
  | `accounting_${NamedNumericPrecision}`
  | 'decimal' | 'abbr' | 'accounting';

export type DimensionFormat = 'percent' | 'currency' | 'number' | 'imageUrl' | 'id' | 'link'
  | NamedNumericFormatName
  | DimensionLinkFormat | DimensionCustomTimeFormat | CustomNumericFormat;
/** Format evaluated per row by the measure's synthetic `<measure>___format` measure. */
export type MeasureSqlFormat = { type: 'sql' };
export type MeasureFormat = 'percent' | 'currency' | 'number' | NamedNumericFormatName | CustomNumericFormat | MeasureSqlFormat;

export type FormatDescription = {
  /** Predefined format name (e.g., 'percent_2', 'currency_1') or a base name like 'number' */
  name: FormatDescriptionName;
  /** d3-format specifier string (e.g., '.2f', ',.0f', '$,.2f'). See https://d3js.org/d3-format */
  specifier: string;
  /** ISO 4217 currency code in uppercase (e.g. USD, EUR). Present when a currency format is used. */
  currency?: string;
};

/**
 * A named drill query on a measure: its members, sort, limit and extra filters.
 * `ResultSet.drillDown()` builds a query from it when given its name.
 */
export type DrillQuery = {
  name: string;
  title: string;
  description?: string;
  /** Tabler icon name in kebab case */
  icon?: string;
  members: string[];
  membersGrouped: {
    measures: string[];
    dimensions: string[];
  };
  order?: { [member: string]: 'asc' | 'desc' };
  limit?: number;
  filters?: Filter[];
};

export type DrillDownOptions = {
  /** The name of a drill query on the clicked measure. Without it, `drillMembers` is used */
  drillQuery?: string;
};

export type Annotation = {
  title: string;
  shortTitle: string;
  type: string;
  meta?: any;
  format?: DimensionFormat | MeasureFormat;
  /** Resolved format description with the predefined name and d3-format specifier */
  formatDescription?: FormatDescription;
  /** ISO 4217 currency code in uppercase (e.g. USD, EUR) */
  currency?: string;
  drillMembers?: any[];
  drillMembersGrouped?: any;
  drillQueries?: DrillQuery[];
  granularity?: GranularityAnnotation;
};

export type QueryAnnotations = {
  dimensions: Record<string, Annotation>;
  measures: Record<string, Annotation>;
  timeDimensions: Record<string, Annotation>;
  segments: Record<string, Annotation>;
};

export type QueryType = 'regularQuery' | 'compareDateRangeQuery' | 'blendingQuery';

export type DateRange = string | [string, string];

export interface TimeDimensionBase {
  dimension: string;
  granularity?: TimeDimensionGranularity;
  dateRange?: DateRange;
}

export interface TimeDimensionComparison extends TimeDimensionBase {
  compareDateRange: Array<DateRange>;
}

export type TimeDimension = TimeDimensionBase | TimeDimensionComparison;

// eslint-disable-next-line no-use-before-define
export type Filter = BinaryFilter | UnaryFilter | LogicalOrFilter | LogicalAndFilter;

export type LogicalAndFilter = {
  and: Filter[];
};

export type LogicalOrFilter = {
  or: Filter[];
};

export type UnaryOperator = 'set' | 'notSet';

export type BinaryOperator =
  | 'equals'
  | 'notEquals'
  | 'contains'
  | 'notContains'
  | 'startsWith'
  | 'notStartsWith'
  | 'endsWith'
  | 'notEndsWith'
  | 'gt'
  | 'gte'
  | 'lt'
  | 'lte'
  | 'inDateRange'
  | 'notInDateRange'
  | 'beforeDate'
  | 'beforeOrOnDate'
  | 'afterDate'
  | 'afterOrOnDate';

export interface BinaryFilter {
  /**
   * @deprecated Use `member` instead.
   */
  dimension?: string;
  member?: string;
  operator: BinaryOperator;
  values: string[];
}

export interface UnaryFilter {
  /**
   * @deprecated Use `member` instead.
   */
  dimension?: string;
  member?: string;
  operator: UnaryOperator;
  values?: never;
}

export interface Query {
  measures?: string[];
  dimensions?: string[];
  filters?: Filter[];
  timeDimensions?: TimeDimension[];
  segments?: string[];
  limit?: null | number;
  rowLimit?: null | number;
  offset?: number;
  order?: TQueryOrderObject | TQueryOrderArray;
  timezone?: string;
  ungrouped?: boolean;
  responseFormat?: 'compact' | 'columnar' | 'default';
  total?: boolean;
}

export type PivotQuery = Query & {
  queryType: QueryType;
};

type LeafMeasure = {
  measure: string;
  additive: boolean;
  type: 'count' | 'countDistinct' | 'sum' | 'min' | 'max' | 'number' | 'countDistinctApprox'
};

export type TransformedQuery = {
  allFiltersWithinSelectedDimensions: boolean;
  granularityHierarchies: Record<string, string[]>;
  hasMultipliedMeasures: boolean;
  hasNoTimeDimensionsWithoutGranularity: boolean;
  isAdditive: boolean;
  leafMeasureAdditive: boolean;
  leafMeasures: string[];
  measures: string[];
  sortedDimensions: string[];
  sortedTimeDimensions: [[string, string]];
  measureToLeafMeasures?: Record<string, LeafMeasure[]>;
  ownedDimensions: string[];
  ownedTimeDimensionsAsIs: [[string, string | null]];
  ownedTimeDimensionsWithRollupGranularity: [[string, string]];
};

export type PreAggregationType = 'rollup' | 'rollupJoin' | 'rollupLambda' | 'originalSql';

export type UsedPreAggregation = {
  /**
   * Identity of the pre-aggregation in the data model, e.g. `Orders.main`.
   * Stable across rebuilds, unlike `targetTableName`.
   */
  preAggregationId?: string;
  /**
   * Physical table of one specific build, content and structure versions
   * included. Returned in dev mode and to the Playground only.
   */
  targetTableName?: string;
  lastUpdatedAt?: number;
  type: PreAggregationType;
};

export type LoadResponseResult<T> = {
  annotation: QueryAnnotations;
  lastRefreshTime: string;
  query: Query;
  data: T[];
  external: boolean | null;
  dbType: string;
  extDbType: string;
  requestId?: string;
  /**
   * Pre-aggregations this result was served from, keyed by pre-aggregation
   * table name. Absent when the query hit none. Only carries identity fields;
   * `refreshKeyValues` is added in dev mode and for the Playground.
   */
  usedPreAggregations?: Record<string, UsedPreAggregation>;
  transformedQuery?: TransformedQuery;
  total?: number;
};

export type LoadResponse<T> = {
  queryType: QueryType;
  results: LoadResponseResult<T>[];
  pivotQuery: PivotQuery;
  slowQuery?: boolean;
  [key: string]: any;
};

export type PivotRow = {
  xValues: Array<string | number>;
  yValuesArray: Array<[string[], string]>;
};

export type Pivot = any;
//   {
//     xValues: any;
//     yValuesArray: any[];
// };

/**
 * Configuration object that contains information about pivot axes and other options.
 *
 * Let's apply `pivotConfig` and see how it affects the axes
 * ```js
 * // Example query
 * {
 *   measures: ['Orders.count'],
 *   dimensions: ['Users.country', 'Users.gender']
 * }
 * ```
 * If we put the `Users.gender` dimension on **y** axis
 * ```js
 * resultSet.tablePivot({
 *   x: ['Users.country'],
 *   y: ['Users.gender', 'measures']
 * })
 * ```
 *
 * The resulting table will look the following way
 *
 * | Users Country | male, Orders.count | female, Orders.count |
 * | ------------- | ------------------ | -------------------- |
 * | Australia     | 3                  | 27                   |
 * | Germany       | 10                 | 12                   |
 * | US            | 5                  | 7                    |
 *
 * Now let's put the `Users.country` dimension on **y** axis instead
 * ```js
 * resultSet.tablePivot({
 *   x: ['Users.gender'],
 *   y: ['Users.country', 'measures'],
 * });
 * ```
 *
 * in this case the `Users.country` values will be laid out on **y** or **columns** axis
 *
 * | Users Gender | Australia, Orders.count | Germany, Orders.count | US, Orders.count |
 * | ------------ | ----------------------- | --------------------- | ---------------- |
 * | male         | 3                       | 10                    | 5                |
 * | female       | 27                      | 12                    | 7                |
 *
 * It's also possible to put the `measures` on **x** axis. But in either case it should always be the last item of the array.
 * ```js
 * resultSet.tablePivot({
 *   x: ['Users.gender', 'measures'],
 *   y: ['Users.country'],
 * });
 * ```
 *
 * | Users Gender | measures     | Australia | Germany | US  |
 * | ------------ | ------------ | --------- | ------- | --- |
 * | male         | Orders.count | 3         | 10      | 5   |
 * | female       | Orders.count | 27        | 12      | 7   |
 */
export type PivotConfig = {
  /**
   * If `true`, each row of a compare date range or data blending query has the **x** values of all the results in one label,
   * such as `2024-01-01T00:00:00.000, 2024-02-01T00:00:00.000`, instead of the **x** values of one result. `false` by default.
   * A function is accepted for backward compatibility: it's never called, and works as `true`.
   */
  joinDateRange?: boolean | ((pivots: Pivot[], joinDateRange: any) => PivotRow[]);
  /**
   * Dimensions to put on **x** or **rows** axis.
   */
  x?: string[];
  /**
   * Dimensions to put on **y** or **columns** axis.
   */
  y?: string[];
  /**
   * If `true` missing dates on the time dimensions will be filled with fillWithValue or `0` by default for all measures.Note: the `fillMissingDates` option set to `true` will override any **order** applied to the query.
   * Dates that the **limit** or **offset** of the query may have cut off aren't filled.
   * In compare date range and data blending queries, a result that may have lost a date has `null` measures there.
   */
  fillMissingDates?: boolean | null;
  /**
   * Value to autofill all the missing date's measure.
   */
  fillWithValue?: string | number | null;
  /**
   * Give each series a prefix alias. Should have one entry for each query:measure. See [chartPivot](#result-set-chart-pivot)
   */
  aliasSeries?: string[];
};

export type PivotConfigFull = Omit<PivotConfig, 'x' | 'y'> & {
  x: string[];
  y: string[];
};

export type DrillDownLocator = {
  xValues: string[];
  yValues?: string[];
};

export type Series<T> = {
  key: string;
  title: string;
  shortTitle: string;
  series: T[];
};

export type Column = {
  key: string;
  title: string;
  series: [];
};

export type SeriesNamesColumn = {
  key: string;
  title: string;
  shortTitle: string;
  yValues: string[];
};

export type ChartPivotRow = {
  x: string;
  xValues: string[];
  [key: string]: any;
};

export type TableColumn = {
  key: string;
  dataIndex: string;
  meta?: any;
  /** Member type. Carried over from the annotation. */
  type: Annotation['type'];
  title: string;
  shortTitle: string;
  /** Member format. Carried over from the annotation. */
  format?: Annotation['format'];
  /** ISO 4217 currency code in uppercase (e.g. USD, EUR). Carried over from the annotation for currency-formatted members. */
  currency?: string;
  /** Granularity name (e.g. 'day', 'month', 'year'). Carried over from the annotation for time dimensions. */
  granularity?: string;
  children?: TableColumn[];
};

export type SerializedResult<T = any> = {
  loadResponse: LoadResponse<T>;
};

export type ExtractTimeMember<T> =
  T extends { dimension: infer Dimension, granularity: infer Granularity }
    ? Dimension | `${Dimension & string}.${Granularity & string}`
    : never;

export type ExtractTimeMembers<T> =
  T extends readonly [infer First, ...infer Rest]
    ? ExtractTimeMember<First> | ExtractTimeMembers<Rest>
    : never;

export type MemberType = 'measures' | 'dimensions' | 'segments';

export type TOrderMember = {
  id: string;
  title: string;
  order: QueryOrder | 'none';
};

export type TCubeMemberType = 'time' | 'number' | 'string' | 'boolean';

// @see BaseCubeMember
// @deprecated
export type TCubeMember = {
  type: TCubeMemberType;
  name: string;
  title: string;
  shortTitle: string;
  description?: string;
  /**
   * @deprecated use `public` instead
   */
  isVisible?: boolean;
  public?: boolean;
  meta?: any;
};

export type BaseCubeMember = {
  type: TCubeMemberType;
  name: string;
  title: string;
  shortTitle: string;
  description?: string;
  /**
   * @deprecated use `public` instead
   */
  isVisible?: boolean;
  public?: boolean;
  meta?: any;
  aliasMember?: string;
};

export type TCubeMeasure = BaseCubeMember & {
  aggType: 'count' | 'number';
  cumulative: boolean;
  cumulativeTotal: boolean;
  drillMembers: string[];
  drillMembersGrouped: {
    measures: string[];
    dimensions: string[];
  };
  drillQueries?: DrillQuery[];
  format?: 'currency' | 'percent';
  /** ISO 4217 currency code in uppercase (e.g. USD, EUR) */
  currency?: string;
};

export type CubeTimeDimensionGranularity = {
  name: string;
  title: string;
};

export type BaseCubeDimension = BaseCubeMember & {
  primaryKey?: boolean;
  suggestFilterValues: boolean;
  format?: DimensionFormat;
  /** ISO 4217 currency code in uppercase (e.g. USD, EUR) */
  currency?: string;
  key?: string;
  /** Declared values of a `switch` dimension, in declaration order */
  values?: string[];
};

export type CubeTimeDimension = BaseCubeDimension &
  { type: 'time'; granularities?: CubeTimeDimensionGranularity[] };

export type TCubeDimension =
  (BaseCubeDimension & { type: Exclude<BaseCubeDimension['type'], 'time'> }) |
  CubeTimeDimension;

export type TCubeSegment = Omit<BaseCubeMember, 'type'>;

export type NotFoundMember = {
  title: string;
  error: string;
};

export type TCubeMemberByType<T> = T extends 'measures'
  ? TCubeMeasure
  : T extends 'dimensions'
    ? TCubeDimension
    : T extends 'segments'
      ? TCubeSegment
      : never;

export type CubeMember = TCubeMeasure | TCubeDimension | TCubeSegment;

export type TCubeFolder = {
  name: string;
  members: string[];
};

export type TCubeNestedFolder = {
  name: string;
  members: (string | TCubeNestedFolder)[];
};

export type TCubeHierarchy = {
  name: string;
  title?: string;
  levels: string[];
  public?: boolean;
};

/**
 * @deprecated use DryRunResponse
 */
export type TDryRunResponse = {
  queryType: QueryType;
  normalizedQueries: Query[];
  pivotQuery: PivotQuery;
  queryOrder: Array<{ [k: string]: QueryOrder }>;
  transformedQueries: TransformedQuery[];
};

export type DryRunResponse = {
  queryType: QueryType;
  normalizedQueries: Query[];
  pivotQuery: PivotQuery;
  queryOrder: Array<{ [k: string]: QueryOrder }>;
  transformedQueries: TransformedQuery[];
};

export type Cube = {
  name: string;
  title: string;
  description?: string;
  measures: TCubeMeasure[];
  dimensions: TCubeDimension[];
  segments: TCubeSegment[];
  folders: TCubeFolder[];
  nestedFolders: TCubeNestedFolder[];
  hierarchies: TCubeHierarchy[];
  connectedComponent?: number;
  type?: 'view' | 'cube';
  /**
   * @deprecated use `public` instead
   */
  isVisible?: boolean;
  public?: boolean;
  meta?: any;
  viewGroups?: string[];
};

export type CubeMap = {
  measures: Record<string, TCubeMeasure>;
  dimensions: Record<string, TCubeDimension>;
  segments: Record<string, TCubeSegment>;
};

export type CubesMap = Record<
  string,
  CubeMap
>;

export type ViewGroup = {
  name: string;
  title?: string;
  description?: string;
  /**
   * The group's own direct view references at this level.
   */
  views: string[];
  /**
   * Recursive representation: view names interleaved with nested view groups,
   * preserving authoring order. Present when the group is defined via
   * `includes` (including nested view groups).
   */
  includes?: (string | ViewGroup)[];
};

export type MetaResponse = {
  cubes: Cube[];
  viewGroups?: ViewGroup[];
};

export type FilterOperator = {
  name: string;
  title: string;
};

export type TSourceAxis = 'x' | 'y';

export type ChartType = 'line' | 'bar' | 'table' | 'area' | 'number' | 'pie';

export type TDefaultHeuristicsOptions = {
  meta: Meta;
  sessionGranularity?: TimeDimensionGranularity;
};

export type TDefaultHeuristicsResponse = {
  shouldApplyHeuristicOrder: boolean;
  pivotConfig: PivotConfig | null;
  query: Query;
  chartType?: ChartType;
  sessionGranularity?: TimeDimensionGranularity | null;
};

export type TDefaultHeuristicsState = {
  query: Query;
  chartType?: ChartType;
};

export interface TFlatFilter {
  /**
   * @deprecated Use `member` instead.
   */
  dimension?: string;
  member?: string;
  operator: BinaryOperator | UnaryOperator;
  values?: string[];
}

export type ProgressResponse = {
  stage: string;
  timeElapsed: number;
};

// NOTE: This type must be kept in sync with CacheMode in @cubejs-backend/shared (packages/cubejs-backend-shared/src/shared-types.ts)
// This duplication is intentional as @cubejs-client/core does not depend on @cubejs-backend/shared
/**
 * Cache mode options for query execution.
 *
 * - **stale-if-slow** (default):
 *   If refresh keys are up-to-date, returns the value from cache.
 *   If refresh keys are expired, tries to return the value from the database.
 *   Returns fresh value from the database if the query executed until the first "Continue wait" interval is reached.
 *   Returns stale value from cache otherwise.
 *
 * - **stale-while-revalidate**: AKA "backgroundRefresh".
 *   If refresh keys are up-to-date, returns the value from cache.
 *   If refresh keys are expired, returns stale data from cache.
 *   Updates the cache in background.
 *
 * - **must-revalidate**:
 *   If refresh keys are up-to-date, returns the value from cache.
 *   If refresh keys are expired, tries to return the value from the database.
 *   Returns fresh value from the database even if it takes minutes and many "Continue wait" intervals.
 *
 * - **no-cache**: AKA "forceRefresh".
 *   Skips refresh key checks.
 *   Returns fresh data from the database, even if it takes minutes and many "Continue wait" intervals.
 */
export type CacheMode = 'stale-if-slow' | 'stale-while-revalidate' | 'must-revalidate' | 'no-cache';
