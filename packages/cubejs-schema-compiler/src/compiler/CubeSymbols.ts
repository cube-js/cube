import R from 'ramda';
import { getEnv } from '@cubejs-backend/shared';
import { camelize } from 'inflection';

import { UserError } from './UserError';
import { DynamicReference } from './DynamicReference';
import {
  QUERY_CONTEXT_ONLY_IN_CASE,
  QueryContext,
  QueryContextConditionFn,
  isQueryContextPredicate,
} from './QueryContext';
import { camelizeCube, isFilterParamsPathStep } from './utils';
import {
  DrillQueryModel,
  ResolvedDrillQuery,
  mapDrillQuery,
  mergeDrillQueries,
  resolveCubeName,
  resolveDrillQuery,
  resolveViewName,
} from './DrillQueries';

import type { ErrorReporter } from './ErrorReporter';
import { TranspilerSymbolResolver } from './transpilers';
import { CompilerInterface } from './PrepareCompiler';
import { watermarksProxy } from './WatermarksProxy';

export const SHARED_DIMENSION_TYPES = ['string', 'number', 'boolean', 'time'];

export type ToString = { toString(): string };

/**
 * A data model `sql` function. Its arguments are resolved by parameter name
 * (cube and member proxies, FILTER_PARAMS, ...), so their types aren't known.
 */
export type SqlFn = (...args: Array<unknown>) => string;

export type SqlDefinition = {
  sql: SqlFn;
};

export type GranularityDefinition = {
  sql?: (...args: any[]) => string;
  name?: string;
  title?: string;
  interval?: string;
  offset?: string;
  origin?: string;
};

export type TimeshiftDefinition = {
  interval?: string;
  type?: string;
  name?: string;
  timeDimension?: (...args: any[]) => string;
};

export type CubeSymbolDefinition = {
  type?: string;
  sql?: (...args: any[]) => string;
  primaryKey?: boolean;
  granularities?: Record<string, GranularityDefinition>;
  timeShift?: TimeshiftDefinition[];
  format?: string;
  currency?: string;
  order?: 'asc' | 'desc';
  values?: string[];
  key?: (...args: any[]) => ToString;
  keyReference?: string;
};

export type HierarchyDefinition = {
  title?: string;
  public?: boolean;
  levels?: (...args: any[]) => string[];
};

export type EveryInterval = string;
type EveryCronInterval = string;
type EveryCronTimeZone = string;

export type CubeRefreshKeySqlVariant = {
  sql: () => string;
  every?: EveryInterval;
};

export type CubeRefreshKeyEveryVariant = {
  every: EveryInterval | EveryCronInterval;
  timezone?: EveryCronTimeZone;
  incremental?: boolean;
  updateWindow?: EveryInterval;
};

export type CubeRefreshKeyImmutableVariant = {
  immutable: true;
};

export type CubeRefreshKey =
  | CubeRefreshKeySqlVariant
  | CubeRefreshKeyEveryVariant
  | CubeRefreshKeyImmutableVariant;

/**
 * Every CubeRefreshKey variant flattened into one shape, for code that tells
 * them apart by reading fields rather than by narrowing.
 */
export type RefreshKeyDefinition = {
  sql?: () => string;
  every?: EveryInterval | EveryCronInterval;
  timezone?: EveryCronTimeZone;
  incremental?: boolean;
  updateWindow?: EveryInterval;
  immutable?: true;
};

export type PreAggregationIndexDefinition = {
  sql?: SqlFn;
  columns?: (...args: Array<unknown>) => Array<ToString>;
  type?: 'regular' | 'aggregate';
};

/**
 * An `outputColumnTypes` entry; `name` is the resolved member path.
 */
export type PreAggregationOutputColumnType = {
  member: () => ToString;
  type: string;
  name: string;
};

type BasePreAggregationDefinition = {
  allowNonStrictDateRangeMatch?: boolean;
  useOriginalSqlPreAggregations?: boolean;
  timeDimensionReference?: (...args: any[]) => ToString;
  indexes?: Record<string, any>;
  refreshKey?: CubeRefreshKey;
  /** The refresh groups the pre-aggregation is served with: `cube.group` paths once CubeEvaluator resolves them */
  refreshGroup?: string | string[];
  ownedByCube?: boolean;
};

export type PreAggregationDefinitionOriginalSql = BasePreAggregationDefinition & {
  type: 'originalSql';
  partitionGranularity?: string;
  // eslint-disable-next-line camelcase
  partition_granularity?: string;
  // eslint-disable-next-line camelcase
  time_dimension?: (...args: any[]) => ToString;
};

export type PreAggregationDefinitionRollup = BasePreAggregationDefinition & {
  type: 'autoRollup' | 'rollupJoin' | 'rollupLambda' | 'rollup';
  granularity: string;
  timeDimensionReferences: Array<{ dimension: () => ToString; granularity: string }>;
  dimensionReferences: (...args: any[]) => ToString[];
  segmentReferences: (...args: any[]) => ToString[];
  measureReferences: (...args: any[]) => ToString[];
  rollupReferences: (...args: any[]) => ToString[];
  scheduledRefresh: boolean;
  external: boolean;
};

// PreAggregationDefinition is widely used in the codebase, but it's assumed to be rollup,
// originalSql is not refreshed and so on.
export type PreAggregationDefinition = PreAggregationDefinitionRollup;

/**
 * Pre-aggregations of a refresh group are served from the tables they had at the end of the
 * same completed refresh, so a query never mixes tables refreshed at different times.
 */
export type RefreshGroupDefinition = {
  name: string;
  /** Where the source data has reached: the group moves to a new value once every member is current for it */
  watermark: {
    sql: (...args: any[]) => string;
    every?: string;
  };
};

export type JoinDefinition = {
  name: string,
  alias?: string,
  relationship: string,
  sql: (...args: any[]) => string,
};

export type Filter =
  | {
    member: string;
    memberReference?: string;
    [key: string]: any;
  }
  | {
    and?: Filter[];
    or?: Filter[];
    [key: string]: any;
  };

export type AccessPolicyDefinition = {
  group?: string;
  groups?: string[];
  rowLevel?: {
    filters: Filter[];
  };
  memberLevel?: {
    includes?: string | string[];
    excludes?: string | string[];
    includesMembers?: string[];
    excludesMembers?: string[];
  };
  memberMasking?: {
    includes?: string | string[];
    excludes?: string | string[];
    includesMembers?: string[];
    excludesMembers?: string[];
  };
  conditions?: {
    if: Function;
  }[]
};

export type ViewDefaultValueFilter = {
  member: (...args: Array<unknown>) => ToString;
  memberReference?: string;
  operator: string;
  values?: (...args: Array<unknown>) => Array<unknown>;
  valuesReferences?: Array<unknown>;
  unless?: (...args: Array<unknown>) => Array<ToString>;
  unlessReferences?: string[];
};

export type ViewIncludedMember = {
  type: string;
  memberPath: string;
  name: string;
  // The member's path through the view's join path, when it goes through a
  // join alias: `orders.customer.city`
  path?: string;
};

export type FolderJoinPathMember = {
  joinPath: () => ToString;
};

export type FolderMember = {
  type?: 'folder';
  name: string;
  includes?: FolderMember[];
};

export type FolderInclude = string | FolderJoinPathMember | FolderMember;

export type Folder = {
  name: string;
  includes: FolderInclude[] | '*';
};

/** Suffix of the synthetic measure evaluating the dynamic format of a measure. */
export const SYNTHETIC_FORMAT_SUFFIX = '___format';

// We can include by name and override some details
export type ViewCubeIncludeMember = {
  name: string;
  alias?: string;
  title?: string;
  description?: string;
  format?: string;
  meta?: any;
};

export type ViewCubeInclude = {
  joinPath: () => ToString;
  prefix?: boolean;
  split?: boolean;
  alias?: string;
  includes: '*' | (string | ViewCubeIncludeMember)[];
  excludes?: string[];
  // Shared dimension name -> full path of the dimension it stands for in this include
  dimensionRemap?: Record<string, string>;
};

export interface CubeDefinition {
  name: string;
  extends?: (...args: Array<unknown>) => { __cubeName: string };
  sql?: string | ((...args: any[]) => string);
  // eslint-disable-next-line camelcase
  sql_table?: string | ((...args: any[]) => string);
  sqlTable?: string | ((...args: any[]) => string);
  dataSource?: string;
  measures?: Record<string, CubeSymbolDefinition>;
  dimensions?: Record<string, CubeSymbolDefinition>;
  segments?: Record<string, CubeSymbolDefinition>;
  hierarchies?: Record<string, HierarchyDefinition>;
  preAggregations?: Record<string, PreAggregationDefinitionRollup | PreAggregationDefinitionOriginalSql>;
  // eslint-disable-next-line camelcase
  pre_aggregations?: Record<string, PreAggregationDefinitionRollup | PreAggregationDefinitionOriginalSql>;
  joins?: JoinDefinition[];
  refreshGroups?: RefreshGroupDefinition[];
  // eslint-disable-next-line camelcase
  refresh_groups?: RefreshGroupDefinition[];
  /** The cube's refresh groups, each as `cube.group` or a group name of the cube */
  refreshGroup?: string | string[];
  // eslint-disable-next-line camelcase
  refresh_group?: string | string[];
  accessPolicy?: AccessPolicyDefinition[];
  // eslint-disable-next-line camelcase
  access_policy?: any[];
  folders?: Folder[];
  includes?: any;
  excludes?: any;
  cubes?: any;
  isView?: boolean;
  viewGroup?: string | ((...args: any[]) => any);
  viewGroups?: string[] | ((...args: any[]) => any);
  defaultFilters?: ViewDefaultValueFilter[];
  calendar?: boolean;
  isSplitView?: boolean;
  includedMembers?: ViewIncludedMember[];
  joinMap?: string[][];
  fileName?: string;
}

export interface CubeDefinitionExtended extends CubeDefinition {
  allDefinitions: (type: 'measures' | 'dimensions' | 'segments' | 'hierarchies') => Record<string, any>;
  rawFolders: () => Folder[];
  rawCubes: () => ViewCubeInclude[];
}

interface SplitViews {
  [key: string]: any;
}

export interface CubeSymbolsBase {
  cubeName: () => string;
  cubeObj: () => CubeDefinitionExtended;
}

export type CubeSymbolsDefinition = CubeSymbolsBase & Record<string, CubeSymbolDefinition>;

type MemberSets = {
  resolvedMembers: Set<string>;
  allMembers: Set<string>;
};

type ViewResolvedMember = {
  member: string;
  // The cube the member is defined on, which the join path reaches
  cube: string;
  name: string;
  dimensionRemap?: Record<string, string>;
};

type SharedDimensionTarget = {
  path: string;
  dimension: CubeSymbolDefinition;
};

type ViewExcludedMember = {
  member: string;
};

// Anchored at the start of the source so a miss fails at once instead of rescanning the
// whole function body from every position.
const FunctionRegex = /^(?:function(?:\s+\w+)?\s*\(([^)]*)\)|\(([^)]*)\)\s*=>|(\w+)\s*=>)/;
export const CONTEXT_SYMBOLS = {
  SECURITY_CONTEXT: 'securityContext',
  // SECURITY_CONTEXT has been deprecated, however security_context (lowercase)
  // is allowed in RBAC policies for query-time attribute matching
  security_context: 'securityContext',
  securityContext: 'securityContext',
  FILTER_PARAMS: 'filterParams',
  FILTER_GROUP: 'filterGroup',
  SQL_UTILS: 'sqlUtils',
  QUERY_CONTEXT: 'queryContext',
  WATERMARKS: 'watermark',
};

export const CURRENT_CUBE_CONSTANTS = ['CUBE', 'TABLE'];

/**
 * Thrown for a reference to a cube that was not compiled. That cube's own error is reported
 * already, so whatever catches this must not report a second one.
 */
export class FailedCubeReferenceError extends Error {
  public constructor(public readonly cubeName: string) {
    super(`${cubeName} was not compiled`);
  }
}

export class CubeSymbols implements TranspilerSymbolResolver, CompilerInterface {
  public symbols: Record<string | symbol, CubeSymbolsDefinition>;

  private builtCubes: Record<string, CubeDefinitionExtended>;

  public cubeDefinitions: Record<string, CubeDefinition>;

  protected funcArgumentsValues: WeakMap<Function, string[]>;

  public cubeList: CubeDefinitionExtended[];

  private readonly evaluateViews: boolean;

  // Cubes and views that were not compiled: their own error, or the error of a cube, is reported already
  protected failedCubes: Set<string> = new Set();

  protected resolveSymbolsCallContext: any;

  public constructor(evaluateViews = false) {
    this.symbols = {};
    this.builtCubes = {};
    this.cubeDefinitions = {};
    this.funcArgumentsValues = new WeakMap();
    this.cubeList = [];
    this.evaluateViews = evaluateViews;
  }

  public free() {
    this.symbols = {};
    this.builtCubes = {};
    this.cubeDefinitions = {};
    this.funcArgumentsValues = new WeakMap();
    this.cubeList = [];
    this.failedCubes = new Set();
    this.resolveSymbolsCallContext = undefined;
  }

  public compile(cubes: CubeDefinition[], errorReporter: ErrorReporter) {
    this.cubeDefinitions = Object.fromEntries(
      cubes.map((c): [string, CubeDefinition] => [c.name, c])
    );

    this.cubeList = cubes.map(c => (c.name ? this.getCubeDefinition(c.name) : this.createCube(c)));
    // TODO support actual dependency sorting to allow using views inside views
    const sortedByDependency = R.pipe(
      R.sortBy((c: CubeDefinition) => !!c.isView),
    )(cubes);

    let cubeFailed = false;

    for (const cube of sortedByDependency) {
      // Views are compiled after cubes. Once a cube failed, a view built on it would report
      // its members and join paths as missing, in a file that has no error.
      if (cube.isView && cubeFailed) {
        this.failedCubes.add(cube.name);
      } else if (!this.compileCube(cube, errorReporter)) {
        this.failedCubes.add(cube.name);
        cubeFailed = cubeFailed || !cube.isView;
      }
    }
  }

  protected compileCube(cube: CubeDefinition, errorReporter: ErrorReporter): boolean {
    const splitViews: SplitViews = {};
    const cubeErrorReporter = errorReporter.inContext(`${cube.name} cube`, cube.fileName);
    let compiled = true;

    try {
      this.symbols[cube.name] = this.transform(cube.name, cubeErrorReporter, splitViews);

      if (!cube.isView) {
        this.evaluateDimensionKeys(this.getCubeDefinition(cube.name), cubeErrorReporter);
      }
    } catch (e: unknown) {
      this.reportThrown(e, cubeErrorReporter);
      compiled = false;
    }

    for (const viewName of Object.keys(splitViews)) {
      // TODO can we define it when cubeList is defined?
      this.cubeList.push(splitViews[viewName]);
      this.symbols[viewName] = splitViews[viewName];
      this.cubeDefinitions[viewName] = splitViews[viewName];
    }

    return compiled;
  }

  protected reportThrown(e: unknown, errorReporter: ErrorReporter): void {
    if (e instanceof FailedCubeReferenceError) {
      return;
    }

    // Thrown by the compiler's own code rather than for the model: the message alone would not say where
    if (e instanceof TypeError || e instanceof RangeError || e instanceof ReferenceError) {
      errorReporter.error({
        message: `${e.name}: ${e.message}`,
        compilerStack: e.stack?.split('\n').filter((line) => /^\s+at /.test(line)).join('\n'),
      });
    } else {
      errorReporter.error(e);
    }
  }

  /**
   * A view that was not compiled may not have created its split views, so a reference to one
   * is matched against the names its `split` includes would produce.
   */
  public isSplitViewOfFailedView(viewName: string): boolean {
    for (const failedName of this.failedCubes) {
      if (this.cubeDefinitions[failedName]?.isView && viewName.startsWith(`${failedName}_`)) {
        const splitIncludes = this.getCubeDefinition(failedName).rawCubes().filter((include) => include.split);

        if (splitIncludes.some((include) => `${failedName}_${this.splitViewCubeName(include)}` === viewName)) {
          return true;
        }
      }
    }

    return false;
  }

  protected splitViewCubeName(cubeInclude: ViewCubeInclude): string | undefined {
    if (cubeInclude.alias) {
      return cubeInclude.alias;
    }

    try {
      const fullPath: string = this.evaluateReferences(null, cubeInclude.joinPath as () => ToString, { collectJoinHints: true });

      return fullPath.split('.').pop();
    } catch (e: unknown) {
      // A path that starts at a cube that failed does not resolve, yet names that cube.
      // Any other path that does not resolve could not create a split view.
      return e instanceof FailedCubeReferenceError ? e.cubeName : undefined;
    }
  }

  public getCubeDefinition(cubeName: string): CubeDefinitionExtended {
    if (!this.builtCubes[cubeName]) {
      const cubeDefinition = this.cubeDefinitions[cubeName];
      this.builtCubes[cubeName] = this.createCube(cubeDefinition);
    }

    return this.builtCubes[cubeName];
  }

  public createCube(cubeDefinition: CubeDefinition): CubeDefinitionExtended {
    let preAggregations: CubeDefinition['preAggregations'];
    let joins: CubeDefinition['joins'];
    let measures: CubeDefinition['measures'];
    let dimensions: CubeDefinition['dimensions'];
    let segments: CubeDefinition['segments'];
    let hierarchies: CubeDefinition['hierarchies'];
    let accessPolicy: CubeDefinition['accessPolicy'];
    let folders: CubeDefinition['folders'];
    let cubes: CubeDefinition['cubes'];
    let refreshGroups: CubeDefinition['refreshGroups'];

    const cubeObject: CubeDefinitionExtended = Object.assign({
      allDefinitions(type: 'measures' | 'dimensions' | 'segments' | 'hierarchies') {
        if (cubeDefinition.extends) {
          return {
            ...super.allDefinitions(type),
            ...cubeDefinition[type]
          };
        } else {
          return { ...cubeDefinition[type] };
        }
      },

      // Folders are not a part of Cube Symbols and are constructed in the CubeEvaluator,
      // but views can extend other views, so we need the ability to access parent's folders.
      rawFolders() {
        if (!folders) {
          if (cubeDefinition.extends) {
            folders = [
              ...super.rawFolders(),
              ...(cubeDefinition.folders || [])
            ];
          } else {
            folders = [...(cubeDefinition.folders || [])];
          }
        }
        return folders;
      },

      // `Cubes` of a view are not a part of Cube Symbols,
      // but views can extend other views, so we need the ability to access parent view's cubes.
      rawCubes() {
        if (!cubes) {
          if (cubeDefinition.extends) {
            cubes = [
              ...super.rawCubes(),
              ...(cubeDefinition.cubes || [])
            ];
          } else {
            cubes = [...(cubeDefinition.cubes || [])];
          }
        }
        return cubes;
      },

      get preAggregations() {
        // For preAggregations order is important, and destructing parents cube pre-aggs first will lead to
        // unexpected results, so we can not use common approach with allDefinitions('preAggregations') here.
        if (!preAggregations) {
          const parentPreAggregations = cubeDefinition.extends ? super.preAggregations : null;
          // Unfortunately, cube is not camelized yet at this point :(
          const localPreAggregations = cubeDefinition.preAggregations || cubeDefinition.pre_aggregations;

          if (parentPreAggregations) {
            preAggregations = { ...localPreAggregations, ...parentPreAggregations, ...localPreAggregations };
          } else {
            preAggregations = { ...localPreAggregations };
          }
        }
        return preAggregations;
      },
      set preAggregations(_v) {
        // Dont allow to modify
      },

      get joins() {
        if (!joins) {
          // In dynamic models we still can hit the cases where joins are returned as map
          // instead of array, so we need to convert them here to array.
          // TODO: Simplify/Remove this when we drop map joins support totally.
          let parentJoins = cubeDefinition.extends ? super.joins : [];
          if (!Array.isArray(parentJoins)) {
            parentJoins = Object.entries(parentJoins).map(([name, join]: [string, any]) => {
              join.name = name;
              return join as JoinDefinition;
            });
          }

          let localJoins = cubeDefinition.joins || [];
          // TODO: Simplify/Remove this when we drop map joins support totally.
          if (!Array.isArray(localJoins)) {
            localJoins = Object.entries(localJoins).map(([name, join]: [string, any]) => {
              join.name = name;
              return join as JoinDefinition;
            });
          }

          joins = [...parentJoins, ...localJoins];
        }
        return joins;
      },
      set joins(_v) {
        // Dont allow to modify
      },

      get measures() {
        if (!measures) {
          measures = this.allDefinitions('measures');
        }
        return measures;
      },
      set measures(_v) {
        // Dont allow to modify
      },

      get dimensions() {
        if (!dimensions) {
          dimensions = this.allDefinitions('dimensions');
        }
        return dimensions;
      },
      set dimensions(_v) {
        // Dont allow to modify
      },

      get segments() {
        if (!segments) {
          segments = this.allDefinitions('segments');
        }
        return segments;
      },
      set segments(_v) {
        // Dont allow to modify
      },

      get hierarchies() {
        if (!hierarchies) {
          hierarchies = this.allDefinitions('hierarchies');
        }
        return hierarchies;
      },
      set hierarchies(_v) {
        // Dont allow to modify
      },

      get accessPolicy() {
        if (!accessPolicy) {
          const parentAcls = cubeDefinition.extends ? R.clone(super.accessPolicy) : [];
          const localAccessPolicy = cubeDefinition.accessPolicy || cubeDefinition.access_policy;
          accessPolicy = [...(parentAcls || []), ...(localAccessPolicy || [])];
        }
        // Schema validator expects accessPolicy to be not empty if defined
        if (accessPolicy.length) {
          return accessPolicy;
        } else {
          return undefined;
        }
      },
      set accessPolicy(_v) {
        // Dont allow to modify
      }
    },
    cubeDefinition);

    if (cubeDefinition.isView) {
      // Without this accessor, `Object.assign(cubeObject, cubeDefinition)` above would shadow
      // `cubes` with the view's own un-merged, un-camelized `cubeDefinition.cubes`, bypassing
      // `rawCubes()`. That breaks callers (e.g. `camelizeCube`) that read `cube.cubes` directly:
      // for a view that `extends` another, the parent's cube-include entries would only get
      // camelized (join_path -> joinPath) once the parent itself is transformed, making
      // compilation depend on schema file processing order. `cubes` is only defined for views
      // (see `viewSchema` in CubeValidator.ts), so this is scoped to `isView` to avoid adding
      // an unexpected `cubes` key to plain cubes.
      Object.defineProperty(cubeObject, 'cubes', {
        enumerable: true,
        configurable: true,
        get(this: CubeDefinitionExtended) {
          return this.rawCubes();
        },
        set(_v) {
          // Dont allow to modify
        },
      });
    }

    if (!cubeDefinition.isView && (cubeDefinition.extends || cubeDefinition.refreshGroups || cubeDefinition.refresh_groups)) {
      // A cube inherits the refresh groups of the cube it extends and overrides them by name
      Object.defineProperty(cubeObject, 'refreshGroups', {
        enumerable: true,
        configurable: true,
        get(this: CubeDefinitionExtended) {
          if (!refreshGroups) {
            // Unfortunately, cube is not camelized yet at this point :(
            const localRefreshGroups = cubeDefinition.refreshGroups || cubeDefinition.refresh_groups || [];
            const parentRefreshGroups: RefreshGroupDefinition[] = (cubeDefinition.extends && Object.getPrototypeOf(this).refreshGroups) || [];
            const localNames = new Set(localRefreshGroups.map(group => group.name));

            refreshGroups = [...parentRefreshGroups.filter(group => !localNames.has(group.name)), ...localRefreshGroups];
          }
          return refreshGroups.length ? refreshGroups : undefined;
        },
        set(_v) {
          // Dont allow to modify
        },
      });
    }

    if (cubeDefinition.extends) {
      const superCube = this.resolveSymbolsCall(cubeDefinition.extends, (name: string) => this.cubeReferenceProxy(name));
      // eslint-disable-next-line no-underscore-dangle
      const parentCube = superCube.__cubeName ? this.getCubeDefinition(superCube.__cubeName) : superCube as unknown as CubeDefinition;
      Object.setPrototypeOf(cubeObject, parentCube);

      // We have 2 different properties that are mutually exclusive: `sqlTable` & `sql`
      // And if in extending cube one of them is defined - we need to hide the other from parent cube definition
      // Unfortunately, cube is not camelized yet at this point :(
      if ((cubeDefinition.sqlTable || cubeDefinition.sql_table) && parentCube.sql) {
        cubeObject.sql = undefined;
      } else if (cubeDefinition.sql && (parentCube.sqlTable || parentCube.sql_table)) {
        cubeObject.sqlTable = undefined;
      }
    }

    return cubeObject;
  }

  protected transform(cubeName: string, errorReporter: ErrorReporter, splitViews: SplitViews): CubeSymbolsDefinition {
    const cube = this.getCubeDefinition(cubeName);
    const definitionNames = [cube.measures, cube.dimensions, cube.segments, cube.preAggregations, cube.hierarchies]
      .flatMap(definitions => (definitions ? Object.keys(definitions) : []));
    const duplicateNames = Object.entries(R.countBy(name => name, definitionNames))
      .filter(([_, count]) => count > 1)
      .map(([name]) => name);

    if (duplicateNames.length > 0) {
      errorReporter.error(`${duplicateNames.join(', ')} defined more than once`);
    }

    camelizeCube(cube);

    this.camelCaseTypes(cube.joins);
    this.camelCaseTypes(cube.measures);
    this.camelCaseTypes(cube.dimensions);
    this.camelCaseTypes(cube.segments);
    this.camelCaseTypes(cube.preAggregations);
    this.camelCaseTypes(cube.accessPolicy);

    if (cube.preAggregations) {
      this.transformPreAggregations(cube.preAggregations);
    }

    if (this.evaluateViews && !cube.isView) {
      this.generateSyntheticLinkDimensions(cube);
      Object.entries(cube.dimensions || {})
        .filter(([, dimension]) => (dimension as any).shared)
        .forEach(([name]) => errorReporter.error(`Dimension '${cube.name}.${name}' is shared, which only views can declare`));
    }

    if (this.evaluateViews) {
      // Before the includes are added, so a view only generates them for its own measures
      this.generateSyntheticFormatMeasures(cube);
      this.prepareIncludes(cube, errorReporter, splitViews);
    }

    return {
      cubeName: () => cube.name,
      cubeObj: () => cube,
      ...cube.measures || {},
      ...cube.dimensions || {},
      ...cube.segments || {},
      ...cube.preAggregations || {}
    } as CubeSymbolsDefinition;
  }

  private camelCaseTypes(obj: Object | Array<any> | undefined) {
    if (!obj) {
      return;
    }

    const members = Array.isArray(obj) ? obj : Object.values(obj);

    members.forEach(member => {
      if (member.type && member.type.indexOf('_') !== -1) {
        member.type = camelize(member.type, true);
      }
      if (member.relationship && member.relationship.indexOf('_') !== -1) {
        member.relationship = camelize(member.relationship, true);
      }
    });
  }

  private evaluateDimensionKeys(cube: CubeDefinition, errorReporter: ErrorReporter) {
    const dimensions = cube.dimensions || {};

    // eslint-disable-next-line no-restricted-syntax
    for (const [dimensionName, dimension] of Object.entries(dimensions)) {
      if (dimension.key) {
        const keyReference = this.evaluateReference(
          cube.name,
          dimension.key,
          `Dimension '${cube.name}.${dimensionName}' key`
        );

        const [refCubeName, refDimensionName] = keyReference.split('.');

        if (refCubeName !== cube.name) {
          errorReporter.error(
            `Dimension '${cube.name}.${dimensionName}' has a key that references dimension '${keyReference}' ` +
            'from a different cube. Key must reference a dimension within the same cube.'
          );
        } else if (!dimensions[refDimensionName]) {
          errorReporter.error(
            `Dimension '${cube.name}.${dimensionName}' references key dimension '${refDimensionName}' ` +
            `which does not exist in cube '${cube.name}'.`
          );
        } else {
          const referencedDimension = dimensions[refDimensionName];
          if (referencedDimension.key) {
            errorReporter.error(
              `Dimension '${cube.name}.${dimensionName}' references '${keyReference}' as its key, ` +
              `but '${keyReference}' already defines its own key. Nested keys are not allowed.`
            );
          } else {
            dimension.keyReference = keyReference;
          }
        }
      }
    }
  }

  protected generateSyntheticLinkDimensions(cube: any) {
    if (!cube.dimensions) {
      return;
    }

    const dims = cube.dimensions;

    for (const dimName of Object.keys(dims)) {
      const dimDef = dims[dimName];
      if (dimDef.links && Array.isArray(dimDef.links)) {
        for (const link of dimDef.links) {
          const linkName = typeof link.name === 'function' ? link.name() : link.name;
          if (!linkName) {
            return;
          }
          const syntheticName = `${dimName}___link_${linkName}_url`;
          if (dims[syntheticName] && !dims[syntheticName].synthetic) {
            throw new Error(`Link '${linkName}' on dimension '${dimName}' conflicts with existing dimension '${syntheticName}'`);
          }
          if (!dims[syntheticName]) {
            let baseSql;
            if (link.url) {
              baseSql = link.url;
            } else if (link.dashboard) {
              const dashboardId = link.dashboard;
              const escaped = dashboardId.replace(/'/g, "''");
              // eslint-disable-next-line no-new-func
              baseSql = new Function(`return \`'/dashboard/${escaped}'\``);
            }
            if (baseSql) {
              const sql = this.buildLinkSqlWithParams(cube.name, baseSql, link.params || []);
              dims[syntheticName] = {
                sql,
                type: 'string',
                synthetic: true,
                public: dimDef.public !== false,
                shown: dimDef.shown,
                meta: dimDef.meta,
              };
            }
          }
        }
      }
    }
  }

  /**
   * Generates a `<measure>___format` string measure for each measure with a dynamic
   * format, evaluating its `format.sql` per row like any other measure.
   */
  protected generateSyntheticFormatMeasures(cube: any) {
    if (!cube.measures) {
      return;
    }

    const { measures } = cube;

    for (const measureName of Object.keys(measures)) {
      const measureDef = measures[measureName];
      if (measureDef.format?.sql) {
        const syntheticName = `${measureName}${SYNTHETIC_FORMAT_SUFFIX}`;
        if (measures[syntheticName] && !measures[syntheticName].synthetic) {
          throw new Error(`Dynamic format of measure '${measureName}' conflicts with existing measure '${syntheticName}'`);
        }
        measures[syntheticName] = {
          sql: measureDef.format.sql,
          type: 'string',
          synthetic: true,
          public: measureDef.public !== false,
          shown: measureDef.shown,
          meta: measureDef.meta,
          ...(measureDef.format.multiStage && { multiStage: true }),
        };
      }
    }
  }

  /**
   * Auto-includes the synthetic format measures of the included measures with a dynamic format,
   * under the alias of the measure, if any. An include overriding the format with a static one
   * drops the dynamic format, and excluding a measure excludes its format measure too.
   */
  protected withSyntheticFormatIncludes(it: any) {
    const fullPath = this.evaluateReferences(null, it.joinPath, { collectJoinHints: true }) as string;
    const cubeRef = this.resolveJoinPathTarget(fullPath.split('.'));
    const measuresObj = this.symbols[cubeRef]?.cubeObj()?.measures || {};

    const excludes: string[] = it.excludes || [];
    const syntheticFormatExcludes = excludes
      .filter((name) => (measuresObj[name] as any)?.format?.sql)
      .map((name) => `${name}${SYNTHETIC_FORMAT_SUFFIX}`)
      .filter((name) => !excludes.includes(name));
    const withExcludes = syntheticFormatExcludes.length
      ? { ...it, excludes: excludes.concat(syntheticFormatExcludes) }
      : it;

    if (it.includes === '*') {
      return withExcludes;
    }

    const includes = it.includes as (string | ViewCubeIncludeMember)[];
    const includedNames = new Set(includes.map((include) => (typeof include === 'object' ? include.name : include)));

    const syntheticFormatMembers = includes.flatMap((include) => {
      const memberName = typeof include === 'object' ? include.name : include;
      const syntheticName = `${memberName}${SYNTHETIC_FORMAT_SUFFIX}`;
      const overridesFormat = typeof include === 'object' && !!include.format;
      if (overridesFormat || !(measuresObj[memberName] as any)?.format?.sql || !measuresObj[syntheticName] || includedNames.has(syntheticName)) {
        return [];
      }

      return [
        typeof include === 'object' && include.alias
          ? { name: syntheticName, alias: `${include.alias}${SYNTHETIC_FORMAT_SUFFIX}` }
          : syntheticName
      ];
    });

    return syntheticFormatMembers.length
      ? { ...withExcludes, includes: includes.concat(syntheticFormatMembers) }
      : withExcludes;
  }

  protected buildLinkSqlWithParams(cubeName: string, baseSql: any, params: Array<any>) {
    const resolvedParams = params.map((param) => {
      const rawKey = typeof param.key === 'function' ? param.key() : param.key;
      const encodedKey = encodeURIComponent(rawKey).replace(/'/g, "''");
      return { encodedKey, valueFn: param.value };
    });

    // Extract argument names from baseSql and each param value function
    const baseSqlArgs = this.funcArguments(baseSql);
    const paramArgSets = resolvedParams.map((p) => this.funcArguments(p.valueFn));

    // Collect all unique arg names (deduped, preserving order)
    const seenArgs = new Set([cubeName, 'SQL_UTILS']);
    const extraArgs: string[] = [];

    for (const arg of baseSqlArgs) {
      if (!seenArgs.has(arg)) {
        seenArgs.add(arg);
        extraArgs.push(arg);
      }
    }

    for (const argSet of paramArgSets) {
      for (const arg of argSet) {
        if (!seenArgs.has(arg)) {
          seenArgs.add(arg);
          extraArgs.push(arg);
        }
      }
    }

    const allArgs = [cubeName, 'SQL_UTILS', ...extraArgs];

    const body = `
      var base = \`\${(${baseSql.toString()})(${baseSqlArgs.join(', ')})}\`;
      ${resolvedParams.map((p, idx) => {
        const sep = idx === 0 ? '?' : '&';
        const paramArgs = paramArgSets[idx].join(', ');
        return `base += " || '${sep}${p.encodedKey}=' || " + SQL_UTILS.urlEncode((${p.valueFn.toString()})(${paramArgs}));`;
      }).join('\n      ')}
      return base;
    `;

    // eslint-disable-next-line no-new-func
    return new Function(...allArgs, body);
  }

  protected transformPreAggregations(preAggregations: Object) {
    // eslint-disable-next-line no-restricted-syntax
    for (const preAggregation of Object.values(preAggregations)) {
      // We don't want to set the defaults for the empty pre-aggs because
      // we want to throw instead.
      if (Object.keys(preAggregation).length > 0) {
        // Rollup is a default type for pre-aggregations
        if (!preAggregation.type) {
          preAggregation.type = 'rollup';
        }

        if (preAggregation.allowNonStrictDateRangeMatch === undefined &&
          ['originalSql', 'rollupJoin', 'rollup'].includes(preAggregation.type) &&
          (preAggregation.timeDimension || preAggregation.timeDimensions)) {
          preAggregation.allowNonStrictDateRangeMatch = getEnv('allowNonStrictDateRangeMatching');
        }

        if (preAggregation.scheduledRefresh === undefined && preAggregation.type !== 'rollupJoin' && preAggregation.type !== 'rollupLambda') {
          preAggregation.scheduledRefresh = getEnv('scheduledRefreshDefault');
        }

        if (preAggregation.external === undefined && preAggregation.type !== 'rollupLambda') {
          preAggregation.external =
            // TODO remove rollupJoin from this list and update validation
            ['rollup', 'rollupJoin'].includes(preAggregation.type) &&
            getEnv('externalDefault');
        }

        if (preAggregation.indexes) {
          this.transformPreAggregationIndexes(preAggregation.indexes);
        }
      }
    }
  }

  protected transformPreAggregationIndexes(indexes: Object) {
    for (const index of Object.values(indexes)) {
      if (!index.type) {
        index.type = 'regular';
      }
    }
  }

  protected prepareIncludes(cube: CubeDefinitionExtended, errorReporter: ErrorReporter, splitViews: SplitViews) {
    const includedCubes = cube.rawCubes();
    const remaps = this.prepareSharedDimensions(cube, includedCubes, errorReporter);
    if (!includedCubes.length) {
      return;
    }

    const memberSets: MemberSets = {
      resolvedMembers: new Set<string>(),
      allMembers: new Set<string>(),
    };

    const autoIncludeMembers = new Set<string>();
    // `hierarchies` must be processed first
    // It's also important `dimensions` to be processed BEFORE `measures`
    // because drillMembers processing for views in generateIncludeMembers() relies on this
    const types = ['hierarchies', 'dimensions', 'measures', 'segments'];

    const joinMap: string[][] = [];
    const plainJoinPaths: string[][] = [];

    const viewAllMembers: ViewResolvedMember[] = [];

    for (const type of types) {
      let cubeIncludes: ViewResolvedMember[] = [];

      // If the hierarchy is included all members from it should be included as well
      // Extend `includes` with members from hierarchies that should be auto-included
      const cubes = type === 'dimensions' ? includedCubes.map((it) => {
        const fullPath = this.evaluateReferences(null, it.joinPath, { collectJoinHints: true });
        const split = fullPath.split('.');
        const cubeRef = this.resolveJoinPathTarget(split);

        // No need to keep a simple direct cube joins in join map. Hints are
        // extended with cube names only, so the path is kept up to its first alias
        const plainPath = this.joinPathBeforeAlias(split);
        if (plainPath.length > 1) {
          joinMap.push(plainPath);
        }
        // A split include's members go to a view of their own.
        if (!it.split) {
          plainJoinPaths.push(plainPath);
        }

        if (it.includes === '*') {
          return it;
        }

        const currentCubeAutoIncludeMembers = Array.from(autoIncludeMembers)
          .filter((path) => path.startsWith(`${cubeRef}.`))
          .map((path) => path.split('.')[1])
          .filter(memberName => !(it.includes as (string | ViewCubeIncludeMember)[]).find((include) => ((typeof include === 'object' ? include.name : include)) === memberName));

        // Auto-include synthetic link dimensions for included dimensions that have links
        const syntheticLinkMembers: string[] = [];
        const membersObj = this.symbols[cubeRef]?.cubeObj()?.dimensions || {};

        for (const include of (it.includes as (string | ViewCubeIncludeMember)[])) {
          const memberName = typeof include === 'object' ? include.name : include;
          if (membersObj[memberName] && (membersObj[memberName] as any).links) {
            for (const key of Object.keys(membersObj)) {
              if (key.startsWith(`${memberName}___link_`) && key.endsWith('_url')) {
                if (!(it.includes as (string | ViewCubeIncludeMember)[]).find((inc) => ((typeof inc === 'object' ? inc.name : inc)) === key)) {
                  syntheticLinkMembers.push(key);
                }
              }
            }
          }
        }

        return {
          ...it,
          includes: (it.includes as (string | ViewCubeIncludeMember)[]).concat(currentCubeAutoIncludeMembers).concat(syntheticLinkMembers),
        };
      }) : includedCubes;

      const cubesWithFormats = type === 'measures' ? cubes.map((it) => this.withSyntheticFormatIncludes(it)) : cubes;
      cubeIncludes = this.membersFromCubes(cube, cubesWithFormats, type, errorReporter, splitViews, memberSets, remaps) || [];
      viewAllMembers.push(...cubeIncludes);

      if (type === 'hierarchies') {
        for (const member of cubeIncludes) {
          const path = member.member.split('.');
          const cubeName = member.cube;
          const hierarchyName = path[path.length - 1];
          const hierarchy = this.getResolvedMember(type, cubeName, hierarchyName);

          if (hierarchy) {
            // TODO recheck `this.getResolvedMember(...).levels` typing
            const levels = this.evaluateReferences(cubeName, this.getResolvedMember('hierarchies', cubeName, hierarchyName).levels as () => Array<ToString>, { originalSorting: true });

            levels.forEach((level) => autoIncludeMembers.add(level));
          }
        }
      }

      const includeMembers = this.generateIncludeMembers(cubeIncludes, type, cube, viewAllMembers);
      this.applyIncludeMembers(includeMembers, cube, type, errorReporter);

      const existing = cube.includedMembers ?? [];
      const seen = new Set(
        existing.map(({ type: t, memberPath, name }) => `${t}|${memberPath}|${name}`)
      );

      const additions: ViewIncludedMember[] = [];

      for (const { member, name, cube: memberCube } of cubeIncludes) {
        const parts = member.split('.');
        const memberPath = this.pathFromArray([memberCube, parts[parts.length - 1]]);
        const key = `${type}|${memberPath}|${name}`;

        if (!seen.has(key)) {
          seen.add(key);
          const joinPath = parts.slice(0, -1);
          const aliased = this.joinPathBeforeAlias(joinPath).length < joinPath.length;
          additions.push({ type, memberPath, name, ...(aliased ? { path: member } : {}) });
        }
      }

      if (additions.length) {
        cube.includedMembers = [...existing, ...additions];
      }
    }

    cube.joinMap = joinMap;

    if (getEnv('validateViewJoinPaths')) {
      this.reportConflictingJoinPaths(cube, plainJoinPaths, errorReporter);
    }

    [...memberSets.allMembers].filter(it => !memberSets.resolvedMembers.has(it)).forEach(it => {
      errorReporter.error(`Member '${it}' is included in '${cube.name}' but not defined in any cube`);
    });
  }

  // A cube joined by name is joined once per join tree, along one edge, so paths that
  // join it from different cubes would read the same rows unless no tree can hold both.
  protected reportConflictingJoinPaths(view: CubeDefinition, plainJoinPaths: string[][], errorReporter: ErrorReporter) {
    const seen = new Map<string, string[][]>();
    const reported = new Set<string>();
    const treeRoots = [...new Set(plainJoinPaths.map(path => path[0]))];
    const holds = (root: string, cubeName: string) => root === cubeName || this.joinsReach(root, cubeName);
    const shareTree = (a: string, b: string) => treeRoots.some(root => holds(root, a) && holds(root, b));

    for (const path of plainJoinPaths) {
      for (let i = 1; i < path.length; i++) {
        const cubeName = path[i];
        const route = path.slice(0, i + 1);
        const routes = seen.get(cubeName) ?? [];
        const conflict = routes.find(known => known[known.length - 2] !== path[i - 1] && shareTree(known[0], path[0]));

        if (conflict && !reported.has(cubeName)) {
          reported.add(cubeName);
          errorReporter.error(
            `View '${view.name}' reaches cube '${cubeName}' through two join paths: '${conflict.join('.')}' and '${route.join('.')}'. ` +
            'A cube is joined only once per query, so both paths would read the same rows. ' +
            `Join '${cubeName}' under a distinct join alias on each path, ` +
            'or set CUBEJS_VALIDATE_VIEW_JOIN_PATHS=false to turn this check off.'
          );
        }
        routes.push(route);
        seen.set(cubeName, routes);
      }
    }
  }

  // Whether `to` can be joined into a tree rooted at `from` through joins without an alias.
  protected joinsReach(from: string, to: string): boolean {
    const visited = new Set<string>([from]);
    const queue = [from];

    while (queue.length) {
      const joins = this.symbols[queue.shift()!]?.cubeObj?.()?.joins;
      // A `joins` object the transpiler did not turn into an array is keyed by the joined cube.
      const list = Array.isArray(joins) ? joins :
        Object.entries(joins ?? {}).map(([name, join]) => ({ ...(join as object), name }));

      for (const join of list as { name: string, alias?: string }[]) {
        if (join.alias || visited.has(join.name)) {
          continue;
        }
        if (join.name === to) {
          return true;
        }
        visited.add(join.name);
        queue.push(join.name);
      }
    }
    return false;
  }

  // `type` is any member collection key; the collections are written without knowing their member shape.
  protected applyIncludeMembers(includeMembers: any[], cube: CubeDefinition, type: string, errorReporter: ErrorReporter) {
    for (const [memberName, memberDefinition] of includeMembers) {
      if ((cube as Record<string, any>)[type]?.[memberName]) {
        errorReporter.error(`Included member '${memberName}' conflicts with existing member of '${cube.name}'. Please consider excluding this member or assigning it an alias.`);
      } else {
        (cube as Record<string, any>)[type][memberName] = memberDefinition;
      }
    }
  }

  protected membersFromCubes(
    parentCube: CubeDefinition,
    cubes: any[],
    type: string,
    errorReporter: ErrorReporter,
    splitViews: SplitViews,
    memberSets: MemberSets,
    remaps: (Record<string, string> | undefined)[] = [],
  ): ViewResolvedMember[] {
    const result: ViewResolvedMember[] = [];
    const seen = new Set<string>();

    for (const [index, cubeInclude] of cubes.entries()) {
      const fullPath = this.evaluateReferences(
        null,
        cubeInclude.joinPath as () => ToString,
        { collectJoinHints: true }
      );

      const split = fullPath.split('.');
      // The cube the path reaches, while its last segment, which may be a join
      // alias, names the members it includes
      const cubeReference = this.resolveJoinPathTarget(split);
      const cubeName = cubeInclude.alias || split[split.length - 1];

      const fullMemberName = (memberName: string) => (cubeInclude.prefix ? `${cubeName}_${memberName}` : memberName);

      let includes: any[];

      if (cubeInclude.includes === '*') {
        const membersObj = (this.symbols[cubeReference]?.cubeObj() as Record<string, any> | undefined)?.[type] || {};
        includes = Object.keys(membersObj).map((memberName) => ({
          member: `${fullPath}.${memberName}`,
          cube: cubeReference,
          name: fullMemberName(memberName),
        }));
      } else {
        includes = cubeInclude.includes.map((include: any) => {
          const member = include.alias || include.name || include;

          if (member.includes('.')) {
            errorReporter.error(
              `Paths aren't allowed in cube includes but '${member}' provided as include member`
            );
          }

          const name = fullMemberName(member);
          memberSets.allMembers.add(name);

          const includedMemberName = include.name || include;

          const resolved = this.getResolvedMember(
            type,
            cubeReference,
            includedMemberName
          );

          if (!resolved) {
            return undefined;
          }

          memberSets.resolvedMembers.add(name);

          if (include.drillQueries && type !== 'measures') {
            errorReporter.error(`Drill queries can be defined only on measures, but '${name}' isn't one`);
          }

          const override = (include.title || include.description || include.format || include.meta || include.currency || include.drillQueries)
            ? {
              title: include.title,
              description: include.description,
              format: include.format,
              meta: include.meta,
              currency: include.currency,
              drillQueries: include.drillQueries,
            }
            : undefined;

          return {
            member: `${fullPath}.${includedMemberName}`,
            cube: cubeReference,
            name,
            ...(override ? { override } : {}),
          };
        });
      }

      const excludes = (cubeInclude.excludes || [])
        .map((exclude: any) => {
          if (exclude.includes('.')) {
            errorReporter.error(
              `Paths aren't allowed in cube excludes but '${exclude}' provided as exclude member`
            );
          }

          const resolved = this.getResolvedMember(type, cubeReference, exclude);
          return resolved ? { member: `${fullPath}.${exclude}` } : undefined;
        })
        .filter(Boolean);

      const finalIncludes = this.diffByMember(
        includes.filter(Boolean),
        excludes
      );

      if (cubeInclude.split) {
        const viewName = `${parentCube.name}_${cubeName}`;
        let splitViewDef = splitViews[viewName];
        if (!splitViewDef) {
          splitViews[viewName] = this.createCube({
            name: viewName,
            isView: true,
            // TODO might worth adding to validation as it goes around it right now
            isSplitView: true,
            fileName: parentCube.fileName,
          });
          splitViewDef = splitViews[viewName];
        }

        const viewAllMembers: ViewResolvedMember[] = [];
        const includeMembers = this.generateIncludeMembers(finalIncludes, type, splitViewDef, viewAllMembers);
        this.applyIncludeMembers(includeMembers, splitViewDef, type, errorReporter);
      } else {
        const dimensionRemap = (type === 'measures' || type === 'dimensions') ? remaps[index] : undefined;

        for (const member of finalIncludes) {
          const key = `${member.member}|${member.name}`;
          if (!seen.has(key)) {
            seen.add(key);
            result.push(dimensionRemap ? { ...member, dimensionRemap } : member);
          }
        }
      }
    }

    return result;
  }

  // Defines the view's shared dimensions from the remaps of its includes, and
  // returns each include's remap: shared dimension name -> full path.
  protected prepareSharedDimensions(
    view: CubeDefinitionExtended,
    includes: ViewCubeInclude[],
    errorReporter: ErrorReporter
  ): (Record<string, string> | undefined)[] {
    const shared = Object.entries(view.dimensions || {})
      .filter(([, dimension]) => (dimension as any).shared)
      .map(([name]) => name);

    const remaps = includes.map(include => {
      if (!shared.length && !include.dimensionRemap) {
        return undefined;
      }
      const joinPath = this.evaluateReferences(null, include.joinPath, { collectJoinHints: true });
      if (include.split) {
        if (include.dimensionRemap) {
          errorReporter.error(`The dimension remap of '${joinPath}' can't be used together with split`);
        }
        return undefined;
      }
      return this.resolveDimensionRemap(view, shared, include.dimensionRemap || {}, joinPath, errorReporter);
    });

    for (const name of shared) {
      const targets = remaps.flatMap(remap => (remap?.[name] ? [remap[name]] : []));
      this.defineSharedDimension(view, name, targets, errorReporter);
    }

    return remaps.map(remap => remap && Object.fromEntries(
      Object.entries(remap).map(([name, target]) => [name, target.path])
    ));
  }

  protected resolveDimensionRemap(
    view: CubeDefinition,
    shared: string[],
    remap: Record<string, string>,
    joinPath: string,
    errorReporter: ErrorReporter
  ): Record<string, SharedDimensionTarget> {
    const result: Record<string, SharedDimensionTarget> = {};

    for (const [name, path] of Object.entries(remap)) {
      const prefix = `Dimension remap '${name}' of '${joinPath}'`;
      const dimension = shared.includes(name) ?
        this.resolveRemapTarget(path, joinPath) :
        `names no shared dimension of view '${view.name}'`;
      if (typeof dimension === 'string') {
        errorReporter.error(`${prefix}${shared.includes(name) ? ':' : ''} ${dimension}`);
      } else {
        result[name] = { path, dimension };
      }
    }

    const missing = shared.filter(name => !(name in remap));
    if (missing.length) {
      errorReporter.error(
        `'${joinPath}' doesn't remap the shared dimensions ${missing.map(name => `'${view.name}.${name}'`).join(', ')}`
      );
    }

    return result;
  }

  // A shared dimension takes the type of the dimensions it is remapped to, and
  // the custom granularities all of them define alike. A declared type only checks them.
  protected defineSharedDimension(
    view: CubeDefinitionExtended,
    name: string,
    targets: SharedDimensionTarget[],
    errorReporter: ErrorReporter
  ) {
    const dimensions = view.dimensions as Record<string, any>;
    const { type: declaredType, sql: _sql, included: _included, shared: _shared, granularities: _granularities, ...declared } = dimensions[name];
    const fullName = `${view.name}.${name}`;

    if (!targets.length) {
      errorReporter.error(`Shared dimension '${fullName}' is remapped by no include`);
      return;
    }

    const types = R.uniq(targets.map(target => target.dimension.type));
    if (types.length > 1) {
      errorReporter.error(
        `Shared dimension '${fullName}' is remapped to dimensions of different types: ${targets.map(target => `'${target.path}' (${target.dimension.type})`).join(', ')}`
      );
      return;
    }

    const unsupported = targets.filter(target => !SHARED_DIMENSION_TYPES.includes(target.dimension.type || ''));
    if (unsupported.length) {
      errorReporter.error(
        `Shared dimension '${fullName}' is remapped to ${unsupported.map(target => `'${target.path}' (${target.dimension.type})`).join(', ')}, but only ${SHARED_DIMENSION_TYPES.join(', ')} dimensions can be shared`
      );
      return;
    }

    const mismatched = targets.filter(target => declaredType && target.dimension.type !== declaredType);
    if (mismatched.length) {
      errorReporter.error(
        `Shared dimension '${fullName}' is of type '${declaredType}' but is remapped to ${mismatched.map(target => `'${target.path}' (${target.dimension.type})`).join(', ')}`
      );
      return;
    }

    const [first] = targets;
    // A leg buckets by the definition copied here, so every target must define it alike
    const sameAs = (a: any, b: any) => !!a && !a.sql && !b.sql &&
      a.interval === b.interval && a.origin === b.origin && a.offset === b.offset;
    const granularities = Object.entries(first.dimension.granularities || {})
      .filter(([granularity, definition]) => targets
        .every(target => sameAs(target.dimension.granularities?.[granularity], definition)));

    dimensions[name] = {
      ...declared,
      type: types[0],
      shared: true,
      ...(granularities.length ? { granularities: Object.fromEntries(granularities) } : {}),
    };
  }

  // The dimension a path from the include's join path, through joins by alias
  // or cube name, names; or why it names none.
  protected resolveRemapTarget(target: string, joinPath: string): CubeSymbolDefinition | string {
    if (!target.startsWith(`${joinPath}.`)) {
      return `'${target}' must start with the join path '${joinPath}'`;
    }

    const steps = target.slice(joinPath.length + 1).split('.');
    const memberName = steps.pop() as string;
    let cubeName = this.resolveJoinPathTarget(joinPath.split('.'));

    for (const step of steps) {
      const join = this.findJoin(cubeName, step);
      if (!join) {
        return `'${cubeName}' has no join '${step}' in '${target}'`;
      }
      cubeName = join.name;
    }

    return this.getResolvedMember('dimensions', cubeName, memberName) ??
      `'${target}' names no dimension of '${cubeName}'`;
  }

  protected diffByMember(includes: ViewResolvedMember[], excludes: ViewExcludedMember[]) {
    const excludesMap = new Map();

    for (const exclude of excludes) {
      excludesMap.set(exclude.member, true);
    }

    return includes.filter(include => !excludesMap.has(include.member));
  }

  // Callers read type-specific fields (levels, drillMembers, ...) off the result.
  protected getResolvedMember(type: string, cubeName: string, memberName: string) {
    return (this.symbols[cubeName]?.cubeObj() as Record<string, any> | undefined)?.[type]?.[memberName];
  }

  protected processKeyReferenceForView(
    keyReference: string,
    viewName: string,
    viewAllMembers: ViewResolvedMember[],
    dimensionName: string
  ): { keyReference: string } {
    const viewKeyMember = viewAllMembers.find(v => v.member === keyReference);

    if (!viewKeyMember) {
      throw new UserError(
        `Dimension '${dimensionName}' has key '${keyReference}' but the key dimension is not included in view '${viewName}'`
      );
    }

    return { keyReference: `${viewName}.${viewKeyMember.name}` };
  }

  protected generateIncludeMembers(members: any[], type: string, targetCube: CubeDefinitionExtended, viewAllMembers: ViewResolvedMember[]) {
    return members.map(memberRef => {
      const path = memberRef.member.split('.');
      const sourceCubeName = memberRef.cube ?? path[path.length - 2];
      const resolvedMember = this.getResolvedMember(type, sourceCubeName, path[path.length - 1]);
      if (!resolvedMember) {
        throw new Error(`Can't resolve '${memberRef.member}' while generating include members`);
      }

      let processedDrillMembers = resolvedMember.drillMembers;

      // We need to filter only included drillMembers for views
      if (type === 'measures' && resolvedMember.drillMembers && targetCube.isView) {
        const evaluatedDrillMembers = this.evaluateReferences(
          sourceCubeName,
          resolvedMember.drillMembers,
          { originalSorting: true }
        );

        const drillMembersArray = (Array.isArray(evaluatedDrillMembers)
          ? evaluatedDrillMembers
          : [evaluatedDrillMembers]);

        // Through a join alias the drill member belongs to the measure's own instance
        const ownInstancePath = `${path.slice(0, -1).join('.')}.`;
        const filteredDrillMembers = drillMembersArray.flatMap(member => {
          const ownMember = member.startsWith(`${sourceCubeName}.`) &&
            `${ownInstancePath}${member.slice(sourceCubeName.length + 1)}`;
          const found = (ownMember && viewAllMembers.find(v => v.member === ownMember)) ||
            viewAllMembers.find(v => v.member.endsWith(member) ||
              (v.cube && `${v.cube}.${v.member.split('.').pop()}` === member));
          if (!found) {
            return [];
          }

          return [`${targetCube.name}.${found.name}`];
        });

        processedDrillMembers = () => filteredDrillMembers;
      }

      const inheritedDrillQueries = type === 'measures' && targetCube.isView
        ? this.inheritDrillQueries(sourceCubeName, resolvedMember, path.slice(0, -1), targetCube.name, viewAllMembers)
        : [];

      // eslint-disable-next-line no-new-func
      const sql = new Function(path[0], `return \`\${${memberRef.member}}\`;`);
      let memberDefinition;
      const propagatedCurrency = memberRef.override?.currency || resolvedMember.currency;
      // `included` marks a member the view re-exports from `includes`, as opposed
      // to one declared in the view's own `measures` / `dimensions`.
      if (type === 'measures') {
        memberDefinition = {
          sql,
          included: true,
          type: CubeSymbols.toMemberDataType(resolvedMember.type),
          aggType: resolvedMember.type,
          meta: memberRef.override?.meta || resolvedMember.meta,
          title: memberRef.override?.title || resolvedMember.title,
          description: memberRef.override?.description || resolvedMember.description,
          format: memberRef.override?.format || resolvedMember.format,
          ...(propagatedCurrency ? { currency: propagatedCurrency } : {}),
          // Metadata only: view SQL still references the source measure, so
          // `rollingWindow` itself is not copied.
          ...((resolvedMember.cumulative || resolvedMember.rollingWindow) && { cumulative: true }),
          ...(resolvedMember.multiStage && { multiStage: resolvedMember.multiStage }),
          ...(resolvedMember.timeShift && { timeShift: resolvedMember.timeShift }),
          ...(resolvedMember.orderBy && { orderBy: resolvedMember.orderBy }),
          ...(processedDrillMembers && { drillMembers: processedDrillMembers }),
          ...(resolvedMember.drillMembersGrouped && { drillMembersGrouped: resolvedMember.drillMembersGrouped }),
          ...(inheritedDrillQueries.length ? { inheritedDrillQueries } : {}),
          ...(memberRef.override?.drillQueries ? { drillQueries: memberRef.override.drillQueries } : {}),
          ...(resolvedMember.mask !== undefined ? { mask: resolvedMember.mask } : {}),
          ...(resolvedMember.synthetic ? { synthetic: true } : {}),
          ...(memberRef.dimensionRemap && { dimensionRemap: memberRef.dimensionRemap }),
        };
      } else if (type === 'dimensions') {
        memberDefinition = {
          sql,
          included: true,
          type: resolvedMember.type,
          meta: memberRef.override?.meta || resolvedMember.meta,
          title: memberRef.override?.title || resolvedMember.title,
          description: memberRef.override?.description || resolvedMember.description,
          format: memberRef.override?.format || resolvedMember.format,
          ...(propagatedCurrency ? { currency: propagatedCurrency } : {}),
          ...(resolvedMember.granularities ? { granularities: resolvedMember.granularities } : {}),
          ...(resolvedMember.values ? { values: [...resolvedMember.values] } : {}),
          ...(resolvedMember.multiStage && { multiStage: resolvedMember.multiStage }),
          ...(resolvedMember.keyReference && this.processKeyReferenceForView(resolvedMember.keyReference, targetCube.name, viewAllMembers, memberRef.member)),
          ...(resolvedMember.mask !== undefined ? { mask: resolvedMember.mask } : {}),
          ...(resolvedMember.links ? { links: resolvedMember.links } : {}),
          ...(resolvedMember.synthetic ? { synthetic: true } : {}),
          ...(memberRef.dimensionRemap && { dimensionRemap: memberRef.dimensionRemap }),
        };
      } else if (type === 'segments') {
        memberDefinition = {
          sql,
          meta: memberRef.override?.meta || resolvedMember.meta,
          description: memberRef.override?.description || resolvedMember.description,
          title: memberRef.override?.title || resolvedMember.title,
          aliases: resolvedMember.aliases,
        };
      } else if (type === 'hierarchies') {
        memberDefinition = {
          title: memberRef.override?.title || resolvedMember.title,
          levels: resolvedMember.levels,
        };
      } else {
        throw new Error(`Unexpected member type: ${type}`);
      }
      return [memberRef.name || path[path.length - 1], memberDefinition];
    });
  }

  /**
   * Maps each member to the view member included through exactly the same join path;
   * invalid source drill queries are reported on the source.
   */
  protected inheritDrillQueries(
    sourceCubeName: string,
    resolvedMember: any,
    includePath: string[],
    viewName: string,
    viewAllMembers: ViewResolvedMember[]
  ): ResolvedDrillQuery[] {
    const definitions: unknown[] = Array.isArray(resolvedMember.drillQueries) ? resolvedMember.drillQueries : [];
    if (!definitions.length && !resolvedMember.inheritedDrillQueries?.length) {
      return [];
    }

    const model = this.drillQueryModel();
    const sourceIsView = !!model.isView(sourceCubeName);
    const viewMemberNames = new Map(viewAllMembers.map(v => [v.member, v.name]));

    const own = definitions.flatMap(definition => {
      try {
        return [resolveDrillQuery(
          model,
          definition,
          (name, allowSets) => (sourceIsView
            ? resolveViewName(model, sourceCubeName, name, allowSets)
            : resolveCubeName(model, sourceCubeName, name, allowSets))
        )];
      } catch {
        return [];
      }
    });
    const offered = sourceIsView ? mergeDrillQueries(resolvedMember.inheritedDrillQueries || [], own) : own;

    return offered.flatMap(query => {
      const inherited = mapDrillQuery(query, target => {
        if (sourceIsView && target.owner !== sourceCubeName) {
          return undefined;
        }
        const key = sourceIsView ? target.member : target.key;
        const viewMemberName = viewMemberNames.get([...includePath, key].join('.'));
        return viewMemberName === undefined ? undefined : `${viewName}.${viewMemberName}`;
      });
      return inherited ? [inherited] : [];
    });
  }

  /**
   * The model as drill queries see it, read off the cube symbols.
   */
  public drillQueryModel(): DrillQueryModel {
    const cubeObj = (name: string): any => this.symbols[name]?.cubeObj?.();
    const own = (obj: any, key: string) => (obj && Object.prototype.hasOwnProperty.call(obj, key) ? obj[key] : undefined);

    return {
      isView: (name) => {
        const cube = cubeObj(name);
        return cube ? !!cube.isView : undefined;
      },
      member: (cubeName, memberName) => {
        const cube = cubeObj(cubeName);

        for (const kind of ['dimensions', 'measures', 'segments'] as const) {
          const member = own(cube?.[kind], memberName);
          if (member) {
            return { kind, type: member.type };
          }
        }
        return undefined;
      },
      memberSets: (name) => {
        // A cube that `extends` another inherits its member sets, its own winning on a name
        const chain: Array<{ name: string; members: unknown }[]> = [];

        for (let obj = cubeObj(name); obj && obj !== Object.prototype; obj = Object.getPrototypeOf(obj)) {
          if (Object.prototype.hasOwnProperty.call(obj, 'memberSets') && Array.isArray(obj.memberSets)) {
            chain.unshift(obj.memberSets);
          }
        }
        // Merge by name across levels only, so that a duplicate within one level stays visible
        return chain.reduce<Array<{ name: string; members: unknown }>>((merged, level) => {
          const names = new Set(level.map(set => set.name));
          return [...merged.filter(set => !names.has(set.name)), ...level];
        }, []);
      },
      ancestors: (name) => {
        const names: string[] = [];

        for (let obj = cubeObj(name); obj && obj !== Object.prototype; obj = Object.getPrototypeOf(obj)) {
          const levelName = own(obj, 'name');
          if (typeof levelName === 'string' && levelName !== name && !names.includes(levelName)) {
            names.push(levelName);
          }
        }
        return names;
      },
      joinTarget: (cubeName, joinName) => {
        const join = this.findJoin(cubeName, joinName);
        return join ? { cube: join.name, aliased: !!join.alias } : undefined;
      },
      funcArguments: (fn) => this.funcArguments(fn),
    };
  }

  /**
   * This method is mainly used for evaluating RLS conditions and filters.
   * It allows referencing security_context (lowercase) in dynamic conditions or filter values.
   *
   * It currently does not support async calls because inner resolveSymbol and
   * resolveSymbolsCall are sync. Async support may be added later with deeper
   * refactoring.
   */
  public evaluateContextFunction(cube: any, contextFn: any, context: any = {}) {
    return this.resolveSymbolsCall(contextFn, (name: string) => {
      const resolvedSymbol = this.resolveSymbol(cube, name);
      if (resolvedSymbol) {
        return resolvedSymbol;
      }
      throw new UserError(
        `Cube references are not allowed when evaluating RLS conditions or filters. Found: ${name} in ${cube.name}`
      );
    }, {
      contextSymbols: {
        securityContext: context.securityContext,
      }
    });
  }

  /**
   * Resolvers that turn member references in a model function (`CUBE.member`,
   * `other_cube.member`, a bare member name) into `cube.member` paths.
   */
  protected referenceResolvers(cube: string | null, options: { collectJoinHints?: boolean } = {}) {
    const cubeEvaluator = this;

    // joinHints() may be a bare string or undefined, which the length check tolerates only untyped
    const fullPath = (joinHints: any, path: Array<string | null>): Array<string | null> => {
      if (joinHints?.length > 0) {
        return R.uniq<string | null>(joinHints.concat(path));
      } else {
        return path;
      }
    };

    const nameResolver = (name: string) => {
      const referencedCube = cubeEvaluator.symbols[name] && name || cube;
      const resolvedSymbol =
        cubeEvaluator.resolveSymbol(
          // A null cube is looked up as the key 'null', which no cube is named
          cube as string,
          name
        );
      // eslint-disable-next-line no-underscore-dangle
      if (resolvedSymbol?._objectWithResolvedProperties) {
        return resolvedSymbol;
      }
      return cubeEvaluator.pathFromArray(fullPath(cubeEvaluator.joinHints(), [referencedCube, name]));
    };

    const context = {
      // eslint-disable-next-line no-shadow
      sqlResolveFn: (symbol: unknown, currentCube: string, refProperty: string, propertyName?: string) => {
        const member = [refProperty, ...(propertyName ? [propertyName] : [])];
        // A path through a join alias names the instance by its alias, and
        // only the hints carry it
        const { joinAlias, joinHints } = cubeEvaluator.resolveSymbolsCallContext || {};
        if (joinAlias) {
          return cubeEvaluator.pathFromArray([...joinHints, ...member]);
        }
        return cubeEvaluator.pathFromArray(fullPath(cubeEvaluator.joinHints(), [currentCube, ...member]));
      },
      // eslint-disable-next-line no-shadow
      cubeAliasFn: (currentCube: string) => {
        const { joinAlias, joinHints } = cubeEvaluator.resolveSymbolsCallContext || {};
        if (joinAlias) {
          return cubeEvaluator.pathFromArray(joinHints);
        }
        return cubeEvaluator.pathFromArray(fullPath(cubeEvaluator.joinHints(), [currentCube]));
      },
      collectJoinHints: options.collectJoinHints,
    };

    return { nameResolver, context };
  }

  public evaluateReferences<T extends ToString | Array<ToString>>(
    cube: string | null,
    referencesFn: (...args: Array<unknown>) => T,
    options: { collectJoinHints?: boolean, originalSorting?: boolean } = {}
  ):
  T extends Array<ToString> ? Array<string> : T extends ToString ? string : string | Array<string> {
    const { nameResolver, context } = this.referenceResolvers(cube, options);
    const arrayOrSingle: T = this.resolveSymbolsCall(referencesFn, nameResolver, context);
    if (!Array.isArray(arrayOrSingle)) {
      // arrayOrSingle is of type `T`, and we just checked that it is not an array
      // Which means it `T` be an object with `toString`, and result must be `string`
      // For any branch of return type that can can contain just an object it's OK to return string
      return arrayOrSingle.toString() as any;
    }

    const references: Array<string> = arrayOrSingle.map(p => p.toString());
    // arrayOrSingle is of type `T`, and we just checked that it is an array
    // Which means that both `T` and result must be arrays
    // For any branch of return type that can contain array it's OK to return array
    return (options.originalSorting ? references : R.sortBy(R.identity, references)) as any;
  }

  /**
   * Runs a measure `case.when[].context` function against `queryContext`. Member
   * references resolve to `cube.member` paths, as in `sql`; QUERY_CONTEXT is the
   * only context symbol allowed, and the result must be a boolean.
   */
  public evaluateQueryContextCondition(
    cube: string,
    conditionFn: QueryContextConditionFn,
    queryContext: QueryContext,
  ): boolean {
    const foreignSymbol = this.funcArguments(conditionFn)
      .find(arg => arg !== 'QUERY_CONTEXT' && CONTEXT_SYMBOLS[arg as keyof typeof CONTEXT_SYMBOLS]);
    if (foreignSymbol) {
      throw new UserError(
        `Only QUERY_CONTEXT and member references are allowed in case.when[].context, found ${foreignSymbol}`
      );
    }

    const { nameResolver, context } = this.referenceResolvers(cube);
    const result = this.resolveSymbolsCall(conditionFn, nameResolver, {
      ...context,
      contextSymbols: { queryContext: QueryContext.symbol(queryContext) },
    });
    if (typeof result !== 'boolean') {
      throw new UserError(
        `case.when[].context must return a boolean, got ${typeof result}. Write the condition as a bare expression, not a template string`
      );
    }
    return result;
  }

  // Stands in for QUERY_CONTEXT outside case.when[].context. Only predicate access throws:
  // the symbols object is serialized and inspected, so `toJSON`, `then` etc. must stay inert
  public static queryContextUnavailable(): object {
    return new Proxy({}, {
      get(_target, prop) {
        if (prop === '_objectWithResolvedProperties') {
          return true;
        }
        if (typeof prop === 'string' && isQueryContextPredicate(prop)) {
          throw new UserError(QUERY_CONTEXT_ONLY_IN_CASE);
        }
        return undefined;
      },
    });
  }

  public evaluateReference(
    cube: string,
    referencesFn: (...args: Array<unknown>) => ToString,
    context: string
  ): string {
    const result = this.evaluateReferences(cube, referencesFn);
    if (Array.isArray(result)) {
      throw new UserError(`${context} must be a single reference, not an array`);
    }

    return result;
  }

  public pathFromArray(array: Array<string | null>): string {
    return array.join('.');
  }

  /**
   * Split join path to member to join hint and member path: `A.B.C.D.E.dim` => `[A, B, C, D, E]` + `E.dim`
   */
  public static joinHintFromPath(path: string): { path: string, joinHint: string[] } {
    const parts = path.split('.');
    if (parts.length > 2) {
      // Path contains join path
      const joinHint = parts.slice(0, -1);
      return {
        path: parts.slice(-2).join('.'),
        joinHint,
      };
    } else {
      return {
        path,
        joinHint: [],
      };
    }
  }

  public resolveSymbolsCall<T>(
    func: (...args: Array<unknown>) => T | DynamicReference<T>,
    nameResolver: (id: string) => unknown,
    context?: unknown,
  ): T {
    const oldContext = this.resolveSymbolsCallContext;
    this.resolveSymbolsCallContext = context;

    try {
      // eslint-disable-next-line prefer-spread
      const res = func.apply(null, this.funcArguments(func).map((id) => nameResolver(id.trim())));
      if (res instanceof DynamicReference) {
        return res.fn.apply(null, res.memberNames.map((id) => nameResolver(id.trim())));
      }
      return res;
    } finally {
      this.resolveSymbolsCallContext = oldContext;
    }
  }

  protected withSymbolsCallContext(func: Function, context: unknown) {
    const oldContext = this.resolveSymbolsCallContext;
    this.resolveSymbolsCallContext = context;

    try {
      return func();
    } finally {
      this.resolveSymbolsCallContext = oldContext;
    }
  }

  public funcArguments(func: Function): string[] {
    const cached = this.funcArgumentsValues.get(func);
    if (cached) {
      return cached;
    }

    const funcDefinition = func.toString();
    const match = funcDefinition.match(FunctionRegex);
    if (!match) {
      throw new Error(`Can't match args for: ${funcDefinition}`);
    }

    const argsDefinition = (match[1] || match[2] || match[3] || '').trim();
    const args = argsDefinition ? argsDefinition.split(',').map(s => s.trim()) : [];
    this.funcArgumentsValues.set(func, args);

    return args;
  }

  public joinHints(): string | string[] | undefined {
    const { joinHints } = this.resolveSymbolsCallContext || {};
    if (Array.isArray(joinHints)) {
      return R.uniq(joinHints);
    }
    return joinHints;
  }

  protected resolveSymbolsCallDeps(cubeName: string, sql: (...args: Array<unknown>) => unknown) {
    try {
      const deps: any[] = [];
      this.resolveSymbolsCall(sql, (name) => {
        deps.push({ name });
        const resolvedSymbol = this.resolveSymbol(
          cubeName,
          name
        );
        if (resolvedSymbol?._objectWithResolvedProperties) {
          return resolvedSymbol;
        }
        return '';
      }, {
        depsResolveFn: (name: string | symbol, parent: number) => {
          deps.push({ name, parent });
          return deps.length - 1;
        },
        currResolveIndexFn: () => deps.length - 1,
        contextSymbols: this.depsContextSymbols(),

      });
      return deps;
    } catch (e) {
      return [];
    }
  }

  protected depsContextSymbols() {
    return {
      filterParams: this.filtersProxyDep(),
      filterGroup: this.filterGroupFunctionDep(),
      securityContext: CubeSymbols.contextSymbolsProxyFrom({}, (param) => param),
      sqlUtils: {
        convertTz: (f: string) => f
      },
      queryContext: CubeSymbols.queryContextUnavailable(),
      watermark: () => '',
    };
  }

  protected filtersProxyDep() {
    return new Proxy({} as CubeSymbolsDefinition, {
      get: (target, name) => {
        if (name === '_objectWithResolvedProperties') {
          return true;
        }
        // allFilters is null whenever it's used to test if the member is owned by cube so it should always render to `1 = 1`
        // and do not check cube validity as it's part of compilation step.
        // @ts-ignore
        const cubeName = this.cubeNameFromPath(name);
        const followPathSteps = getEnv('nativeSqlPlanner');
        // `propertyName` is the member, or a path to it through join aliases.
        const memberProxy = (propertyName: string): object => new Proxy({}, {
          get: (memberTarget, prop) => {
            if (prop === 'filter') {
              return (column: unknown) => ({
                __column() {
                  return column;
                },
                __member: () => this.pathFromArray([cubeName, propertyName]),
                toString() {
                  return '';
                }
              });
            }
            // Paths through joins are a Tesseract feature; without it a path step reads as undefined.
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

  protected filterGroupFunctionDep() {
    return (...filterParamArgs: unknown[]) => '';
  }

  /**
   * The join of `cubeName` that a join path step names: by its alias, or by the cube name when it has none.
   */
  protected findJoin(cubeName: string, step: string): JoinDefinition | undefined {
    const joins = this.symbols[cubeName]?.cubeObj?.()?.joins;
    return Array.isArray(joins) ? joins.find(j => (j.alias ?? j.name) === step) : undefined;
  }

  /**
   * The cube `cubeName` joins under the alias `name`, if it declares one.
   */
  public joinAliasTarget(cubeName: string, name: string): string | undefined {
    const joins = this.symbols[cubeName]?.cubeObj?.()?.joins;
    if (!Array.isArray(joins)) {
      return undefined;
    }
    return joins.find(join => join.alias === name)?.name;
  }

  /**
   * Whether the cube `cubeName` joins `name` without an alias.
   */
  public joinsWithoutAlias(cubeName: string, name: string): boolean {
    const joins = this.symbols[cubeName]?.cubeObj?.()?.joins;
    return Array.isArray(joins) && joins.some(join => !join.alias && join.name === name);
  }

  /**
   * The cube a join path ends at: each step follows the joins of the cube
   * before it, so an aliased step leads to the cube that alias joins.
   */
  public resolveJoinPathTarget(path: string[]): string {
    let current = path[0];

    for (const segment of path.slice(1)) {
      current = this.joinAliasTarget(current, segment) ?? segment;
    }
    return current;
  }

  /**
   * The leading part of a join path that names cubes only, up to its first alias.
   */
  protected joinPathBeforeAlias(path: string[]): string[] {
    const end = path.findIndex((segment, i) => i > 0 && this.joinAliasTarget(path[i - 1], segment));
    return end === -1 ? path : path.slice(0, end);
  }

  /**
   * The path of the cube instance a reference is being resolved through, when
   * it goes through a join alias: `['orders', 'customer']`.
   */
  public joinAliasPath(): string[] | undefined {
    const { joinAlias, joinHints } = this.resolveSymbolsCallContext || {};
    return joinAlias && Array.isArray(joinHints) ? joinHints : undefined;
  }

  public resolveSymbol(cubeName: string, name: string) {
    const { sqlResolveFn, contextSymbols, collectJoinHints, depsResolveFn, currResolveIndexFn } = this.resolveSymbolsCallContext || {};
    if (name === 'USER_CONTEXT') {
      throw new Error('Support for USER_CONTEXT was removed, please migrate to SECURITY_CONTEXT.');
    }

    if (name === 'WATERMARKS') {
      if (contextSymbols && !contextSymbols.watermark) {
        throw new UserError('WATERMARKS is only available in the SQL of cubes and their pre-aggregations');
      }
      // Renders as the param standing for the watermark of a refresh group of the cube
      return watermarksProxy(group => (contextSymbols ? contextSymbols.watermark(cubeName, group) : ''));
    }

    if (CONTEXT_SYMBOLS[name as keyof typeof CONTEXT_SYMBOLS]) {
      // always resolves if contextSymbols aren't passed for transpile step
      const symbol = contextSymbols?.[CONTEXT_SYMBOLS[name as keyof typeof CONTEXT_SYMBOLS]] || {};
      // eslint-disable-next-line no-underscore-dangle
      symbol._objectWithResolvedProperties = true;
      return symbol;
    }

    // In proxied subProperty flow `name` will be set to parent dimension|measure name,
    // so there will be no cube = this.symbols[cubeName : name] found, but potentially
    // during cube definition evaluation some other deeper subProperty may be requested.
    // To distinguish such cases we pass the right now requested property name to
    // cubeReferenceProxy, so later if subProperty is requested we'll have all the required
    // information to construct the response.
    // An alias of a join the cube declares names the cube instance that join
    // reaches. It is local to the cube, so it comes before cube names.
    const aliasTarget = !this.isCurrentCube(name) && !this.symbols[cubeName]?.[name] ?
      this.joinAliasTarget(cubeName, name) : undefined;
    if (aliasTarget) {
      if (sqlResolveFn) {
        return this.cubeReferenceProxy(aliasTarget, [cubeName], undefined, name);
      } else if (depsResolveFn) {
        return this.cubeDependenciesProxy(currResolveIndexFn(), aliasTarget);
      }
      return this.symbols[aliasTarget];
    }

    let cube = this.symbols[this.isCurrentCube(name) ? cubeName : name];
    if (sqlResolveFn) {
      if (cube) {
        cube = this.cubeReferenceProxy(
          this.isCurrentCube(name) ? cubeName : name,
          collectJoinHints ? [] : undefined
        );
      } else if (this.symbols[cubeName]?.[name]) {
        cube = this.cubeReferenceProxy(
          cubeName,
          collectJoinHints ? [] : undefined,
          name
        );
      }
    } else if (depsResolveFn) {
      if (cube) {
        const newCubeName = this.isCurrentCube(name) ? cubeName : name;
        const parentIndex = currResolveIndexFn();
        cube = this.cubeDependenciesProxy(parentIndex, newCubeName);
        return cube;
      } else if (this.symbols[cubeName]?.[name] && this.symbols[cubeName][name].type === 'time') {
        const parentIndex = currResolveIndexFn();
        return this.timeDimDependenciesProxy(parentIndex);
      }
    }
    const resolved = cube || this.symbols[cubeName]?.[name];

    if (!resolved && this.failedCubes.has(name)) {
      throw new FailedCubeReferenceError(name);
    }

    return resolved;
  }

  /**
   * `segment` is set for a cube instance reached through a join alias: the
   * name the path knows it by, while `cubeName` is the cube it instantiates.
   * Its join hints then spell the path, alias included, down to the member.
   *
   * `refProperty` comes from the Proxy `get` key (string | symbol) and is used
   * as a string; typing it would need casts at each recursive call.
   */
  protected cubeReferenceProxy(cubeName: string, joinHints?: string[], refProperty?: any, segment?: string): CubeSymbolsDefinition {
    if (joinHints && !(segment && refProperty)) {
      joinHints = joinHints.concat(segment ?? cubeName);
    }
    const self = this;
    const { sqlResolveFn, cubeAliasFn, query, cubeReferencesUsed } = self.resolveSymbolsCallContext || {};
    return new Proxy({} as CubeSymbolsDefinition, {
      get: (v, propertyName) => {
        if (propertyName === '_objectWithResolvedProperties') {
          return true;
        }
        if (propertyName === '__cubeName') {
          return cubeName;
        }
        const cube = self.symbols[cubeName];
        // first phase of compilation
        if (!cube) {
          if (propertyName === 'toString') {
            return cubeName;
          }
          return undefined;
        }
        if (propertyName === 'toString') {
          if (refProperty) {
            return () => this.withSymbolsCallContext(
              () => sqlResolveFn(cube[refProperty], cubeName, refProperty),
              { ...this.resolveSymbolsCallContext, joinHints, joinAlias: segment }
            );
          }

          return () => {
            if (query && segment) {
              query.ensureNativePlannerForJoinAliases((joinHints ?? [cubeName]).join('.'));
            }
            if (query) {
              query.pushCubeNameForCollectionIfNecessary(cube.cubeName());
              query.pushJoinHints(joinHints);
            }
            if (cubeReferencesUsed) {
              cubeReferencesUsed.push(cube.cubeName());
            }
            return cubeAliasFn && this.withSymbolsCallContext(
              () => cubeAliasFn(cube.cubeName()),
              { ...this.resolveSymbolsCallContext, joinHints, joinAlias: segment }
            ) || cube.cubeName();
          };
        }
        if (propertyName === 'sql') {
          return () => query.cubeSql(cube.cubeName());
        }
        if (refProperty &&
          cube[refProperty].type === 'time' &&
          self.resolveGranularity([cubeName, refProperty, 'granularities', propertyName], cube)
        ) {
          return {
            toString: () => this.withSymbolsCallContext(
              () => sqlResolveFn(cube[refProperty], cubeName, refProperty, propertyName),
              segment ?
                { ...this.resolveSymbolsCallContext, joinHints, joinAlias: segment } :
                { ...this.resolveSymbolsCallContext },
            ),
          };
        }
        if (cube[propertyName as string]) {
          // We put cubeName at the beginning of the cubeReferenceProxy(), no need to add it again
          // so let's cut it off from joinHints
          if (segment) {
            return this.cubeReferenceProxy(cubeName, joinHints, propertyName, segment);
          }
          return this.cubeReferenceProxy(cubeName, joinHints?.slice(0, -1), propertyName);
        }
        const aliasTarget = typeof propertyName === 'string' ? self.joinAliasTarget(cubeName, propertyName) : undefined;
        if (aliasTarget) {
          return this.cubeReferenceProxy(aliasTarget, joinHints ?? [cubeName], undefined, propertyName as string);
        }
        // Every join below a join alias reaches a cube instance of its own
        if (segment && typeof propertyName === 'string' && self.joinsWithoutAlias(cubeName, propertyName)) {
          return this.cubeReferenceProxy(propertyName, joinHints, undefined, propertyName);
        }
        if (self.symbols[propertyName]) {
          return this.cubeReferenceProxy(propertyName as string, joinHints);
        }
        if (typeof propertyName === 'string') {
          throw new UserError(`${cubeName}${refProperty ? `.${refProperty}` : ''}.${propertyName} cannot be resolved. There's no such member or cube.`);
        }
        return undefined;
      }
    });
  }

  /**
   * Tries to resolve Granularity object.
   * For predefined granularity it constructs it on the fly.
   * @param {string|string[]} path
   * @param [refCube] Optional cube object to operate on
   */
  public resolveGranularity(path: string | string[], refCube?: any) {
    const [cubeName, dimName, gr, granName] = Array.isArray(path) ? path : path.split('.');
    const cube = refCube || this.symbols[cubeName];

    // Calendar cubes time dimensions may define custom sql for predefined granularities,
    // so we need to check if such granularity exists in cube definition.
    if (typeof granName === 'string' && /^(second|minute|hour|day|week|month|quarter|year)$/i.test(granName)) {
      const customGranularity = cube?.[dimName]?.[gr]?.[granName];
      if (customGranularity) {
        return {
          ...customGranularity,
          interval: `1 ${granName}`, // It's still important to have interval for granularity math
        };
      }

      return { interval: `1 ${granName}` };
    }

    return cube?.[dimName]?.[gr]?.[granName];
  }

  protected cubeDependenciesProxy(parentIndex: number, cubeName: string): CubeSymbolsDefinition {
    const self = this;
    const { depsResolveFn } = self.resolveSymbolsCallContext || {};
    return new Proxy({} as CubeSymbolsDefinition, {
      get: (v, propertyName) => {
        if (propertyName === '__cubeName') {
          depsResolveFn('__cubeName', parentIndex);
          return cubeName;
        }
        const cube = self.symbols[cubeName];

        if (propertyName === 'toString') {
          depsResolveFn('toString', parentIndex);
          return () => '';
        }
        if (propertyName === 'sql') {
          depsResolveFn('sql', parentIndex);
          return () => '';
        }
        if (propertyName === '_objectWithResolvedProperties') {
          return true;
        }
        if (cube[propertyName as string]) {
          const index = depsResolveFn(propertyName, parentIndex);
          if (cube[propertyName as string].type === 'time') {
            return this.timeDimDependenciesProxy(index);
          }

          return '';
        }
        if (self.symbols[propertyName]) {
          const index = depsResolveFn(propertyName, parentIndex);
          return this.cubeDependenciesProxy(index, propertyName as string);
        }
        if (typeof propertyName === 'string') {
          throw new UserError(`${cubeName}.${propertyName} cannot be resolved. There's no such member or cube.`);
        }
        return undefined;
      }
    });
  }

  protected timeDimDependenciesProxy(parentIndex: number) {
    const self = this;
    const { depsResolveFn } = self.resolveSymbolsCallContext || {};
    return new Proxy({} as CubeSymbolsDefinition, {
      get: (v, propertyName) => {
        if (propertyName === '_objectWithResolvedProperties') {
          return true;
        }
        if (propertyName === 'toString') {
          return () => '';
        }
        if (typeof propertyName === 'string') {
          depsResolveFn(propertyName, parentIndex);
        }
        return undefined;
      }
    });
  }

  public isCurrentCube(name: string) {
    return CURRENT_CUBE_CONSTANTS.indexOf(name) >= 0;
  }

  public static isCalculatedMeasureType(type: string): boolean {
    return type === 'number' || type === 'string' || type === 'time' || type === 'boolean';
  }

  /**
   TODO: support type qualifiers on min and max
   */
  public static toMemberDataType(type: string): string {
    return this.isCalculatedMeasureType(type) ? type : 'number';
  }

  public static contextSymbolsProxyFrom(symbols: object, allocateParam: (param: unknown) => unknown): object {
    const methods = (paramValue: unknown) => ({
      filter: (column: unknown) => {
        if (paramValue) {
          if (Array.isArray(paramValue)) {
            // An empty array means the user passed a filter value but
            // nothing matches (e.g. `groups: []`). Emitting
            // `col IN ()` produces invalid SQL in Postgres and other
            // dialects, so fall back to `1 = 0` (or the function callback
            // variant) to make the filter match nothing explicitly.
            if (paramValue.length === 0) {
              if (typeof column === 'function') {
                return column([]);
              } else {
                return '1 = 0';
              }
            }
            const values = paramValue.map(allocateParam);
            if (typeof column === 'function') {
              return column(values);
            } else {
              return `${column} IN (${values.join(', ')})`;
            }
          } else {
            const value = allocateParam(paramValue);
            if (typeof column === 'function') {
              return column(value);
            } else {
              return `${column} = ${value}`;
            }
          }
        } else {
          return '1 = 1';
        }
      },
      requiredFilter: (column: unknown) => {
        if (!paramValue) {
          throw new UserError(`Filter for ${column} is required`);
        }
        return methods(paramValue).filter(column);
      },
      unsafeValue: () => paramValue,
      toString: () => {
        if (paramValue !== undefined && paramValue !== null) {
          return Array.isArray(paramValue)
            ? paramValue.map(allocateParam).join(',')
            : String(allocateParam(paramValue));
        }
        return '';
      },
      [Symbol.toPrimitive]: () => {
        if (paramValue !== undefined && paramValue !== null) {
          return Array.isArray(paramValue)
            ? paramValue.map(allocateParam).join(',')
            : String(allocateParam(paramValue));
        }
        return '';
      }
    });

    // Chainable proxy for undefined/null values: supports both method calls
    // (filter, unsafeValue, etc.) and further property chaining for deeply
    // nested paths like SECURITY_CONTEXT.cubeCloud.tenantId.filter(...)
    // when the security context is empty during compilation/dep resolution.
    const undefinedChainableHandler: ProxyHandler<any> = {
      get: (target, name) => {
        if (name in target || typeof name === 'symbol') {
          return target[name];
        }
        return new Proxy(methods(undefined), undefinedChainableHandler);
      }
    };

    return new Proxy(symbols, {
      get: (target, name) => {
        const propValue = (target as Record<string | symbol, unknown>)[name];
        const methodOnTarget = (methods(target) as Record<string | symbol, unknown>)[name];
        if (methodOnTarget) {
          return methodOnTarget;
        }

        if (typeof propValue === 'object' && propValue !== null) {
          return CubeSymbols.contextSymbolsProxyFrom(propValue, allocateParam);
        }

        if (propValue !== undefined && propValue !== null) {
          return methods(propValue);
        }

        return new Proxy(methods(undefined), undefinedChainableHandler);
      }
    });
  }
}
