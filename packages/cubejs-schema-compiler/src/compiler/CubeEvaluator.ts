/* eslint-disable no-restricted-syntax */
import R from 'ramda';
import inflection from 'inflection';

import {
  AccessPolicyDefinition,
  CubeDefinitionExtended,
  CubeRefreshKey,
  CubeSymbols,
  FailedCubeReferenceError,
  Folder,
  FolderInclude,
  FolderMember,
  GranularityDefinition,
  HierarchyDefinition,
  JoinDefinition,
  PreAggregationDefinition,
  PreAggregationDefinitionOriginalSql,
  PreAggregationDefinitionRollup,
  type RefreshGroupDefinition,
  type SqlDefinition,
  type SqlFn,
  type ToString,
  ViewDefaultValueFilter,
  ViewIncludedMember
} from './CubeSymbols';
import { UserError } from './UserError';
import {
  QUERY_CONTEXT_ONLY_IN_CASE,
  QUERY_CONTEXT_PREDICATES,
  QueryContext,
  QueryContextConditionFn,
  QueryContextData,
  QueryContextPredicate,
  ValidatingQueryContext,
} from './QueryContext';
import { BaseQuery, PreAggregationDefinitionExtended } from '../adapter';
import { BooleanLiteral } from '../adapter/MemberSqlTemplateCompiler';
import type { CubeValidator } from './CubeValidator';
import type { ErrorReporter } from './ErrorReporter';
import { FinishedJoinTree } from './JoinGraph';
import { internStringsDeep } from './StringInterning';

export type SegmentDefinition = {
  type: string;
  sql(): string;
  primaryKey?: true;
  ownedByCube: boolean;
  fieldType?: string;
  // TODO should we have it here?
  multiStage?: boolean;
  aliasMember?: string;
};

export type MultiStageFilterIncludeMember = {
  member: string;
  operator: string;
  values?: string[];
};

export type MultiStageFilterIncludeItem =
  | MultiStageFilterIncludeMember
  | { and: MultiStageFilterIncludeItem[] }
  | { or: MultiStageFilterIncludeItem[] };

export type MultiStageFilterDirective = {
  mode?: 'relative' | 'fixed';
  exclude?: (...args: Array<unknown>) => Array<ToString>;
  keepOnly?: (...args: Array<unknown>) => Array<ToString>;
  include?: MultiStageFilterIncludeItem[];
  // Resolved sibling fields populated by `evaluateMultiStageReferences`.
  // The native bridge reads these (not the function forms above).
  excludeReferences?: string[];
  keepOnlyReferences?: string[];
};

export type MultiStageGrainDirective = {
  exclude?: (...args: Array<unknown>) => Array<ToString>;
  keepOnly?: (...args: Array<unknown>) => Array<ToString>;
  include?: (...args: Array<unknown>) => Array<ToString>;
  // Resolved sibling fields populated by `evaluateMultiStageReferences`.
  excludeReferences?: string[];
  keepOnlyReferences?: string[];
  includeReferences?: string[];
};

export type LinkDefinition = {
  name: string;
  label: string;
  url?: (...args: any[]) => string;
  dashboard?: string;
  icon?: string;
  target?: 'blank' | 'self';
  primary?: boolean;
  params?: Array<{ key: string; value: (...args: any[]) => string }>;
};

export type DimensionDefinition = {
  type: string;
  sql(): string;
  primaryKey?: true;
  ownedByCube: boolean;
  included?: boolean;
  /** A view dimension that stands for a dimension each include remaps it to */
  shared?: boolean;
  /** Shared dimension name -> full path of the dimension it stands for in this member's include */
  dimensionRemap?: Record<string, string>;
  fieldType?: string;
  multiStage?: boolean;
  shiftInterval?: string;
  order?: 'asc' | 'desc';
  key?: (...args: any[]) => ToString;
  keyReference?: string;
  addGroupBy?: (...args: Array<unknown>) => Array<ToString>;
  addGroupByReferences?: string[];
  filter?: MultiStageFilterDirective;
  links?: LinkDefinition[];
  granularities?: Record<string, GranularityDefinition>;
  subQuery?: boolean;
  propagateFiltersToSubQuery?: boolean;
  aliasMember?: string;
};

export type TimeShiftDefinition = {
  timeDimension?: (...args: Array<unknown>) => ToString;
  name?: string;
  interval?: string;
  type?: 'next' | 'prior';
};

export type TimeShiftDefinitionReference = {
  timeDimension?: string;
  name?: string;
  interval?: string;
  type?: 'next' | 'prior';
};

/**
 * A `fixed` rolling window, the default when `type` is omitted. `trailing`
 * and `leading` are intervals or `unbounded`.
 */
export type FixedRollingWindow = {
  type?: 'fixed';
  trailing?: string;
  leading?: string;
  offset?: 'start' | 'end';
};

export type ToDateRollingWindow = {
  type: 'to_date';
  granularity: string;
};

/**
 * @deprecated Use `to_date` with a `granularity`.
 */
export type LegacyToDateRollingWindow =
  | { type: 'year_to_date' }
  | { type: 'quarter_to_date' }
  | { type: 'month_to_date' };

export type RollingWindow = FixedRollingWindow | ToDateRollingWindow | LegacyToDateRollingWindow;

export type MeasureDefinition = {
  type: string;
  aggType?: string,
  sql(): string;
  ownedByCube: boolean;
  included?: boolean;
  rollingWindow?: RollingWindow;
  filters?: any
  filter?: MultiStageFilterDirective;
  primaryKey?: true;
  drillFilters?: any;
  multiStage?: boolean;
  groupBy?: (...args: Array<unknown>) => Array<ToString>;
  reduceBy?: (...args: Array<unknown>) => Array<ToString>;
  addGroupBy?: (...args: Array<unknown>) => Array<ToString>;
  grain?: MultiStageGrainDirective;
  timeShift?: TimeShiftDefinition[];
  groupByReferences?: string[];
  reduceByReferences?: string[];
  addGroupByReferences?: string[];
  timeShiftReferences?: TimeShiftDefinitionReference[];
  patchedFrom?: { cubeName: string; name: string };
  aliasMember?: string;
  case?: MemberCaseDefinition;
  /** Shared dimension name -> full path of the dimension it stands for in this member's include */
  dimensionRemap?: Record<string, string>;
};

export type CaseLabel = string | SqlDefinition;

/**
 * A member `case`, all forms flattened: `when`/`label` items, a `switch` with
 * `when`/`value` items and an `else.sql`, or `when`/`context` items whose
 * condition is a function over QUERY_CONTEXT.
 */
export type MemberCaseDefinition = {
  switch?: SqlFn;
  when: Array<{
    sql: SqlFn;
    label?: CaseLabel;
    value?: string;
    context?: QueryContextConditionFn;
  }>;
  else?: { label?: CaseLabel; sql?: SqlFn };
};

export type MemberMask = SqlDefinition | number | boolean | string;

export type MemberOrderBy = {
  sql: SqlFn;
  dir?: 'asc' | 'desc';
};

/**
 * Fields BaseQuery reads off a member definition. `type` and `sql` are typed required,
 * though segments have no `type` and count measures / case, geo, switch dimensions no `sql`.
 */
export type MemberSymbolDefinition = {
  type: string;
  aggType?: string;
  sql: SqlFn;
  case?: MemberCaseDefinition;
  mask?: MemberMask;
  subQuery?: boolean;
  latitude?: SqlDefinition;
  longitude?: SqlDefinition;
  orderBy?: MemberOrderBy[];
  filters?: SqlDefinition[];
  multiStage?: boolean;
  primaryKey?: boolean;
  ownedByCube?: boolean;
  shiftInterval?: string;
  aliasMember?: string;
  patchedFrom?: { cubeName: string; name: string };
};

export type PreAggregationFilters = {
  dataSources?: string[];
  cubes?: string[];
  preAggregationIds?: string[];
  scheduled?: boolean;
};

export type PreAggregationDefinitions = Record<string, PreAggregationDefinition>;

export type PreAggregationTimeDimensionReference = {
  dimension: string,
  // An originalSql pre-aggregation has a time dimension for partitioning only
  granularity?: string,
};

/// Strings in `dimensions`, `measures` and `timeDimensions[*].dimension` can contain full join path, not just `cube.member`
export type PreAggregationReferences = {
  allowNonStrictDateRangeMatch?: boolean,
  dimensions: Array<string>,
  measures: Array<string>,
  timeDimensions: Array<PreAggregationTimeDimensionReference>,
  rollups: Array<string>,
  rollupsReferences: Array<PreAggregationReferences>,
  multipliedMeasures?: Array<string>,
  joinTree?: FinishedJoinTree;
};

export type PreAggregationInfo = {
  id: string,
  preAggregationName: string,
  preAggregation: any,
  cube: string,
  dataSource: string,
  references: PreAggregationReferences,
  refreshKey: unknown,
  indexesReferences: unknown,
};

export type EvaluatedHierarchy = {
  name: string;
  title?: string;
  public?: boolean;
  levels: string[];
  aliasMember?: string;
  [key: string]: any;
};

export type EvaluatedFolder = {
  name: string;
  includes: (EvaluatedFolder | ViewIncludedMember)[];
  type: 'folder';
  [key: string]: any;
};

export type EvaluatedCube = {
  name: string;
  measures: Record<string, MeasureDefinition>;
  dimensions: Record<string, DimensionDefinition>;
  segments: Record<string, SegmentDefinition>;
  joins: JoinDefinition[];
  hierarchies: Record<string, HierarchyDefinition>;
  evaluatedHierarchies: EvaluatedHierarchy[];
  preAggregations: Record<string, PreAggregationDefinitionExtended>;
  dataSource?: string;
  folders: EvaluatedFolder[];
  sql?: (...args: any[]) => string;
  sqlTable?: (...args: any[]) => string;
  accessPolicy?: AccessPolicyDefinition[];
  isView?: boolean;
  includedMembers?: ViewIncludedMember[];
  defaultFilters?: ViewDefaultValueFilter[];
  refreshKey?: CubeRefreshKey;
  refreshGroups?: RefreshGroupDefinition[];
  joinMap?: string[][];
  rewriteQueries?: boolean;
  sqlAlias?: string;
};

/**
 * A member path resolved through its joins. An aliased join, or any join below
 * one, reaches a cube instance of its own: `orders.customer.city` is `users.city`.
 */
export type ResolvedMemberPath = {
  // The path as written, without a granularity.
  fullPath: string,
  // The cube instance the member belongs to: `orders.customer`, or a cube name.
  instancePath: string,
  targetCube: string,
  member: string,
  // The member in the data model: `users.city`.
  targetPath: string,
  granularity?: string,
  // Whether the member belongs to a joined cube instance.
  aliased: boolean,
};

const INTERNED_CUBE_COLLECTIONS = ['measures', 'dimensions', 'segments', 'hierarchies', 'preAggregations', 'joins'] as const;

// Deliberately broad: any date-filter value that isn't an absolute date is
// treated as relative, so a form Tesseract learns later is still recompiled.
const DATE_OPERATORS = ['inDateRange', 'notInDateRange', 'beforeDate', 'beforeOrOnDate', 'afterDate', 'afterOrOnDate', 'onTheDate'];
// The forms Tesseract parses: a date, or a date and time with seconds and an
// optional `Z` / `±HH:MM` offset.
const ABSOLUTE_DATE = /^\d{4}-\d{2}-\d{2}([T ]\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}:\d{2})?)?$/;

const hasRelativeDateValue = (item: any): boolean => {
  if (!item) {
    return false;
  }
  const group = item.or || item.and;
  if (group) {
    return group.some(hasRelativeDateValue);
  }
  return DATE_OPERATORS.includes(item.operator) && Array.isArray(item.values) &&
    item.values.some((value: unknown) => typeof value === 'string' && !ABSOLUTE_DATE.test(value.trim()));
};

export class CubeEvaluator extends CubeSymbols {
  public evaluatedCubes: Record<string, EvaluatedCube> = {};

  /** `cube.group` of each grouped cube's refresh group */
  protected cubeRefreshGroups: Record<string, string[]> = {};

  /** The pre-aggregations of each refresh group, built on first use */
  protected refreshGroupMembersByPath: Record<string, { cube: string, preAggregationName: string }[]> | null = null;

  public primaryKeys: Record<string, string[]> = {};

  public byFileName: Partial<Record<string, CubeDefinitionExtended[]>> = {};

  private isRbacEnabledCache: boolean | null = null;

  protected hasSharedDimensionsCache: boolean | null = null;

  protected hasSubQueryDimensionsCache: boolean | null = null;

  /**
   * Cubes with a multi-stage `filter.include` on a relative date range. Their
   * SQL depends on the current time.
   */
  public relativeDateFilterCubes: Set<string> = new Set();

  public constructor(
    protected readonly cubeValidator: CubeValidator,
    protected readonly options: { internStrings?: boolean } = {},
  ) {
    super(true);
  }

  public compile(cubes: any[], errorReporter: ErrorReporter) {
    this.relativeDateFilterCubes = new Set();
    this.cubeRefreshGroups = {};
    this.refreshGroupMembersByPath = null;
    super.compile(cubes, errorReporter);
    const validCubes = this.cubeList.filter(
      cube => this.cubeValidator.isCubeValid(cube) && !this.failedCubes.has(cube.name)
    ).sort((a, b) => {
      if (a.isView) {
        return 1;
      } else if (!a.isView && !b.isView) {
        return 0;
      } else {
        return -1;
      }
    });

    for (const cube of validCubes) {
      try {
        this.evaluatedCubes[cube.name] = this.prepareCube(cube, errorReporter.forFile(cube.fileName));
      } catch (e: unknown) {
        // A thrown message does not name the cube, and a file can define several
        this.reportThrown(e, errorReporter.inContext(`${cube.name} cube`, cube.fileName));
      }
    }

    // A group can be defined in any cube, so references resolve once every cube is prepared
    // A cube that failed to prepare already has its error, and its groups resolve to nothing
    for (const cube of validCubes.filter(c => this.evaluatedCubes[c.name])) {
      this.prepareRefreshGroupReferences(cube, errorReporter.forFile(cube.fileName));
    }

    for (const cube of validCubes.filter(c => this.evaluatedCubes[c.name])) {
      this.warnOfGroupedLambdaRollups(cube, errorReporter.forFile(cube.fileName));
      this.warnOfMemberNameCollisions(cube, errorReporter.forFile(cube.fileName));
    }

    if (this.options.internStrings) {
      for (const cube of validCubes) {
        this.internCubeStrings(cube);
      }
      // Member definitions resolved for references, a second copy of the members' strings
      internStringsDeep(this.symbols);
    }

    this.byFileName = R.groupBy(v => v.fileName || v.name, validCubes);
    this.primaryKeys = R.fromPairs(
      validCubes.map((v) => {
        const primaryKeyNamesToSymbols = R.compose(
          R.map((d: any) => d[0]),
          R.filter((d: any) => d[1].primaryKey),
          R.toPairs
        )(v.dimensions || {});
        return [v.name, primaryKeyNamesToSymbols];
      })
    );
  }

  private internCubeStrings(cube: CubeDefinitionExtended) {
    internStringsDeep(cube);

    // The walk skips accessors: read the memoized member maps here
    for (const collection of INTERNED_CUBE_COLLECTIONS) {
      internStringsDeep(cube[collection]);
    }
  }

  // Takes a CubeDefinitionExtended and mutates it in place into an EvaluatedCube.
  protected prepareCube(cube: any, errorReporter: ErrorReporter): EvaluatedCube {
    this.prepareJoins(cube, errorReporter);
    this.preparePreAggregations(cube, errorReporter);
    this.prepareMembers(cube.measures, cube, errorReporter);
    this.prepareMembers(cube.dimensions, cube, errorReporter);
    this.prepareMembers(cube.segments, cube, errorReporter);
    this.rejectMeasuresOverSharedDimensions(cube, errorReporter);

    this.evaluateMultiStageReferences(cube.name, cube.measures);
    this.evaluateMultiStageReferences(cube.name, cube.dimensions);
    this.prepareQueryContextConditions(cube, errorReporter);
    this.prepareQueryContextCaseRollups(cube, errorReporter);

    this.prepareHierarchies(cube, errorReporter);
    this.prepareFolders(cube, errorReporter);

    this.prepareAccessPolicy(cube, errorReporter);
    this.prepareViewFilters(cube, errorReporter);

    return cube;
  }

  private prepareViewFilters(cube: any, errorReporter: ErrorReporter) {
    if (!cube.defaultFilters) {
      return;
    }

    const included = (cube.includedMembers as ViewIncludedMember[] | undefined) || [];

    // Always returns view-scoped path `<view>.<member>` to match
    // MemberSymbol::full_name on the Rust side, which is what `unless` and
    // filter dispatch compare against.
    const resolveViewMember = (memberType: string, reference: string): string | null => {
      let lookupName = reference;
      let lookupPath: string | null = null;

      if (reference.indexOf('.') !== -1) {
        const parts = reference.split('.');
        if (parts[0] === cube.name) {
          lookupName = parts.slice(1).join('.');
        } else {
          lookupPath = reference;
        }
      }

      // A path through a join alias names one instance of the cube it reaches
      const match = lookupPath
        ? included.find((m) => m.path === lookupPath) ?? included.find((m) => m.memberPath === lookupPath)
        : included.find((m) => m.name === lookupName);

      // A view's own dimension, such as a shared one, is filtered like a query filter on it
      if (!match && !lookupPath && cube.dimensions?.[lookupName]) {
        return `${cube.name}.${lookupName}`;
      }

      if (!match) {
        errorReporter.error(
          `Member '${reference}' used as ${memberType} in default value filter is not included in view '${cube.name}'`
        );
        return null;
      }
      return `${cube.name}.${match.name}`;
    };

    // A view extending another one inherits its `default_filters` entries by
    // reference, so the resolved references have to go into a copy owned by this
    // view. Written in place they would resolve to whichever view is prepared
    // last, pointing the other views' filters at members they do not include.
    cube.defaultFilters = (cube.defaultFilters as ViewDefaultValueFilter[]).map(f => ({ ...f }));

    for (const filter of cube.defaultFilters as ViewDefaultValueFilter[]) {
      const rawMember = this.evaluateReferences(cube.name, filter.member);
      const resolved = resolveViewMember('member', rawMember);
      if (resolved !== null) {
        filter.memberReference = resolved;
      }

      if (filter.values) {
        const evaluated = filter.values();
        if (!Array.isArray(evaluated)) {
          errorReporter.error(
            `'values' in default value filter for view '${cube.name}' must evaluate to an array, got: ${typeof evaluated}`
          );
        } else {
          // Coerce to strings to match the FilterItem.values contract used by
          // regular query filters (Option<Vec<Option<String>>> on the Rust side).
          filter.valuesReferences = evaluated.map(
            (v) => (v === null || v === undefined ? null : String(v))
          );
        }
      }

      if (filter.unless) {
        const rawUnless = this.evaluateReferences(
          cube.name,
          filter.unless,
          { originalSorting: true }
        );
        const resolvedUnless: string[] = [];

        for (const ref of rawUnless) {
          const r = resolveViewMember('unless', ref);
          if (r !== null) {
            resolvedUnless.push(r);
          }
        }
        filter.unlessReferences = resolvedUnless;
      }
    }
  }

  private allMembersOrList(cube: any, specifier: string | string[]): string[] {
    const types = ['measures', 'dimensions', 'segments'];
    if (specifier === '*') {
      const allMembers = R.unnest(types.map(type => Object.keys(cube[type] || {})));
      return allMembers;
    } else {
      return specifier as string[] || [];
    }
  }

  private prepareAccessPolicy(cube: any, errorReporter: ErrorReporter) {
    if (!cube.accessPolicy) {
      return;
    }

    const memberMapper = (memberType: string) => (member: string) => {
      if (member.indexOf('.') !== -1) {
        const cubeName = member.split('.')[0];
        if (cubeName !== cube.name) {
          errorReporter.error(
            `Paths aren't allowed in the accessPolicy policy but '${member}' provided as ${memberType} for ${cube.name}`
          );
        }
        return member;
      }
      return this.pathFromArray([cube.name, member]);
    };

    const filterEvaluator = (filter: any) => {
      if (filter.member) {
        filter.memberReference = this.evaluateReferences(cube.name, filter.member);
        filter.memberReference = memberMapper('a filter member reference')(filter.memberReference);
      } else {
        if (filter.and) {
          filter.and.forEach(filterEvaluator);
        }
        if (filter.or) {
          filter.or.forEach(filterEvaluator);
        }
      }
    };

    for (const policy of cube.accessPolicy) {
      for (const filter of policy?.rowLevel?.filters || []) {
        filterEvaluator(filter);
      }

      if (policy.memberLevel) {
        policy.memberLevel.includesMembers = this.allMembersOrList(
          cube,
          policy.memberLevel.includes || '*'
        ).map(memberMapper('an includes member'));
        policy.memberLevel.excludesMembers = this.allMembersOrList(
          cube,
          policy.memberLevel.excludes || []
        ).map(memberMapper('an excludes member'));
      }

      if (policy.memberMasking) {
        if (!policy.memberLevel) {
          errorReporter.error(
            `accessPolicy for ${cube.name} defines memberMasking without memberLevel. memberLevel is required when memberMasking is used`
          );
        }
        policy.memberMasking.includesMembers = this.allMembersOrList(
          cube,
          policy.memberMasking.includes || '*'
        ).map(memberMapper('a masking includes member'));
        policy.memberMasking.excludesMembers = this.allMembersOrList(
          cube,
          policy.memberMasking.excludes || []
        ).map(memberMapper('a masking excludes member'));
      }
    }
  }

  private getFolderMembersFromJoinPath(cube: CubeDefinitionExtended, joinPath: () => ToString, folderName: string, errorReporter: ErrorReporter): ViewIncludedMember[] {
    const fullPath = this.evaluateReferences(null, joinPath, { collectJoinHints: true });

    const pathParts = fullPath.split('.');
    // A path through a join alias reaches one instance of the cube it ends at
    const pathCubeName = this.resolveJoinPathTarget(pathParts);
    const aliased = this.joinPathBeforeAlias(pathParts).length < pathParts.length;

    if (!this.cubeDefinitions[pathCubeName]) {
      errorReporter.error(
        `Cube '${pathCubeName}' not found for join path '${fullPath}' in folder '${folderName}'`
      );
      return [];
    }

    // Checked on the definition: a view evaluated after this one is not in evaluatedCubes yet
    if (this.cubeDefinitions[pathCubeName].isView) {
      errorReporter.error(
        `Cannot use view '${pathCubeName}' in join_path '${fullPath}' (folder '${folderName}' of '${cube.name}'). Only cubes are allowed`
      );
      return [];
    }

    const matchingCubeInclude = cube.rawCubes()?.find((c) => {
      const cubePath = this.evaluateReferences(null, c.joinPath, { collectJoinHints: true });
      return cubePath === fullPath;
    });

    if (!matchingCubeInclude) {
      errorReporter.error(
        `Join path '${fullPath}' included in folder '${folderName}' not found in view '${cube.name}' cubes definition`
      );
      return [];
    }

    if (cube.includedMembers) {
      return cube.includedMembers.filter((m: ViewIncludedMember) => {
        if (aliased) {
          return m.path?.split('.').slice(0, -1).join('.') === fullPath;
        }
        const memberPathParts = m.memberPath.split('.');
        const memberCubeName = memberPathParts[0];

        return memberCubeName === pathCubeName && m.path === undefined;
      });
    }

    return [];
  }

  private prepareFolders(cube: CubeDefinitionExtended, errorReporter: ErrorReporter): void {
    const folders = cube.rawFolders();
    if (!folders.length) {
      return;
    }

    const seen = new Set<string>();

    for (const folder of folders) {
      if (folder.name && seen.has(folder.name)) {
        errorReporter.error(
          `Folder names must be unique within a view. Found duplicate folder '${folder.name}' in view '${cube.name}'.`
        );
      }

      if (folder.name) {
        seen.add(folder.name);
      }
    }

    const checkMember = (memberName: string, folderName: string): ViewIncludedMember | null => {
      if (memberName.includes('.')) {
        errorReporter.error(
          `Paths aren't allowed in the 'folders' but '${memberName}' has been provided for ${cube.name}`
        );
      }

      const member = cube.includedMembers?.find((m: ViewIncludedMember) => m.name === memberName);
      if (!member) {
        errorReporter.error(
          `Member '${memberName}' included in folder '${folderName}' not found`
        );
        return null;
      }

      return member;
    };

    const processFolder = (folder: Folder | FolderMember): EvaluatedFolder => {
      let includedMembers: string[];
      let includes: (ViewIncludedMember | EvaluatedFolder | null)[] = [];

      if (folder.includes === '*') {
        includedMembers = this.allMembersOrList(cube, folder.includes);
        includes = includedMembers.map(m => checkMember(m, folder.name)).filter(Boolean);
      } else if (Array.isArray(folder.includes)) {
        includes = folder.includes.flatMap((item: FolderInclude | FolderMember): (ViewIncludedMember | EvaluatedFolder | null)[] => {
          // Handle joinPath syntax
          if (typeof item === 'object' && item !== null && 'joinPath' in item) {
            return this.getFolderMembersFromJoinPath(cube, item.joinPath, folder.name, errorReporter);
          }

          // Handle nested folders
          if (typeof item === 'object' && item !== null && 'name' in item) {
            return [processFolder(item as FolderMember)];
          }

          // Handle regular string member names
          return [checkMember(item as string, folder.name)];
        });
      }

      return {
        ...folder,
        type: 'folder' as const,
        includes: includes.filter((item): item is ViewIncludedMember | EvaluatedFolder => item !== null)
      };
    };

    (cube as unknown as EvaluatedCube).folders = folders.map(processFolder);
  }

  private prepareHierarchies(cube: any, errorReporter: ErrorReporter): void {
    // Hierarchies from views are not fully populated at this moment and are processed later,
    // so we should not pollute the cube hierarchies definition here.
    if (!cube.isView && Object.keys(cube.hierarchies).length) {
      cube.evaluatedHierarchies = Object.entries(cube.hierarchies).map(([name, hierarchy]) => ({
        name,
        ...(typeof hierarchy === 'object' ? hierarchy : {}),
        levels: this.evaluateReferences(
          cube.name,
          // @ts-ignore
          hierarchy.levels,
          { originalSorting: true }
        )
      }));
    }

    if (cube.isView && (cube.includedMembers || []).length) {
      const includedMemberPaths: string[] = R.uniq(cube.includedMembers.map((it: ViewIncludedMember) => it.memberPath));
      const includedCubeNames: string[] = R.uniq(includedMemberPaths.map(it => it.split('.')[0]));

      const hierarchyIncludes = cube.includedMembers.filter((it: ViewIncludedMember) => it.type === 'hierarchies');
      const includedHierarchyNames = hierarchyIncludes.map((it: ViewIncludedMember) => it.memberPath.split('.')[1]);
      // The instance a member is included through: a cube may be included
      // once per join alias, and a hierarchy reached through one reads its
      // levels from that instance or the cubes it joins, never another instance
      const instanceOf = (member: ViewIncludedMember) => member.path?.split('.').slice(0, -1).join('.');
      const plainMember = (level: string) => cube.includedMembers.find(
        (m: ViewIncludedMember) => m.memberPath === level && m.path === undefined
      );
      const levelMember = (level: string, hierarchyCube: string, instance?: string) => {
        if (instance === undefined) {
          return plainMember(level);
        }
        // A cube the instance joins without an alias is read through it, but
        // the hierarchy's own cube is only ever the instance itself
        const levelCube = level.split('.')[0];
        const plainlyBelow = (memberInstance: string) => {
          let current = hierarchyCube;
          return memberInstance.slice(instance.length + 1).split('.').every(step => {
            const joined = this.joinsWithoutAlias(current, step);
            current = step;
            return joined;
          });
        };
        return cube.includedMembers.find((m: ViewIncludedMember) => {
          const memberInstance = instanceOf(m);
          return m.memberPath === level && memberInstance !== undefined && (memberInstance === instance ||
            (levelCube !== hierarchyCube && memberInstance.startsWith(`${instance}.`) && plainlyBelow(memberInstance)));
        });
      };

      const includedHierarchies: any[] = [];

      for (const cubeName of includedCubeNames) {
        // As views come after cubes in the list, we can safely assume that cube is already evaluated
        const { evaluatedHierarchies: hierarchies } = this.evaluatedCubes[cubeName] || {};

        if (Array.isArray(hierarchies) && hierarchies.length) {
          const filteredHierarchies = hierarchies
            .filter(it => includedHierarchyNames.includes(it.name))
            .flatMap(it => {
              const aliasMember = [cubeName, it.name].join('.');
              const includes = hierarchyIncludes.filter(
                (include: ViewIncludedMember) => include.memberPath === aliasMember
              );
              if (!includes.length) {
                throw new UserError(`Hierarchy '${it.name}' not found in cube '${cubeName}'`);
              }

              return includes.map((include: ViewIncludedMember) => {
                const instance = instanceOf(include);
                const levels = it.levels.filter(level => {
                  const member = levelMember(level, cubeName, instance);
                  if (member && member.type !== 'dimensions') {
                    const memberName = level.split('.')[1] || level;
                    errorReporter.error(`Only dimensions can be part of a hierarchy. Please remove the '${memberName}' member from the '${it.name}' hierarchy.`);
                  } else if (member) {
                    return true;
                  }

                  return null;
                })
                  .filter(Boolean)
                  .map(level => [cube.name, levelMember(level, cubeName, instance)!.name].join('.'));

                return {
                  // Title might be overridden in the view
                  title: cube.hierarchies?.[it.name]?.override?.title || it.title,
                  ...it,
                  aliasMember,
                  name: include.name,
                  levels
                };
              });
            })
            .filter(it => it.levels.length);

          includedHierarchies.push(...filteredHierarchies);
        }
      }

      cube.evaluatedHierarchies = [
        ...(cube.evaluatedHierarchies || []).map((hierarchy: EvaluatedHierarchy) => ({
          ...hierarchy,
          levels: hierarchy.levels.map((level) => {
            const member = plainMember(level) ??
              cube.includedMembers.find((m: ViewIncludedMember) => m.memberPath === level);

            if (!member) {
              return null;
            }

            return [cube.name, member.name].join('.');
          }).filter(Boolean)
        })),
        ...includedHierarchies,
      ];
    }
  }

  // Whether a model function of the member other than `case.when[].context` names
  // QUERY_CONTEXT. `meta` is user data and may hold anything; a function the argument
  // parser cannot read is not a transpiled one and cannot name it either.
  protected usesQueryContextOutsideCase(member: any): boolean {
    const visited = new Set<object>();
    const walk = (value: any): Function[] => {
      if (typeof value === 'function') {
        return [value];
      }
      if (!value || typeof value !== 'object' || visited.has(value)) {
        return [];
      }
      visited.add(value);
      return Object.values(value).flatMap(walk);
    };
    const { meta: _meta, ...model } = member;
    const contextFns = new Set((member.case?.when || []).map((item: any) => item.context));
    return walk(model).filter(fn => !contextFns.has(fn)).some(fn => {
      try {
        return this.funcArguments(fn).includes('QUERY_CONTEXT');
      } catch {
        return false;
      }
    });
  }

  // Runs every `case.when[].context` once, like `sql`: members on the path a run takes fail
  // at compile time, the rest when a query reaches them
  protected prepareQueryContextConditions(cube: any, errorReporter: ErrorReporter) {
    for (const [measureName, measure] of Object.entries<MeasureDefinition>(cube.measures || {})) {
      measure.case?.when?.forEach((item, index) => {
        if (!item.context) {
          return;
        }
        const errors = new Set<string>();
        // A bad member is recorded, not thrown, so one run reports every bad reference it reaches
        const check = (predicate: QueryContextPredicate, path: string) => {
          try {
            this.checkQueryContextMember(predicate, path);
          } catch (e: any) {
            errors.add(e.message);
          }
        };

        try {
          this.evaluateQueryContextCondition(cube.name, item.context, new ValidatingQueryContext(check));
        } catch (e: any) {
          errors.add(e.message);
        }

        for (const message of errors) {
          errorReporter.error(`Measure '${cube.name}.${measureName}' case.when[${index}].context: ${message}`);
        }
      });
    }
  }

  // A rollup stores one branch, chosen by the build query, and is matched by measure name,
  // so a query taking another branch would read the wrong value from it
  protected prepareQueryContextCaseRollups(cube: any, errorReporter: ErrorReporter) {
    // A bad reference is reported where the rollup references are evaluated
    const measuresOf = (preAggregation: any): string[] => {
      try {
        return ([] as string[]).concat(this.evaluateReferences(cube.name, preAggregation.measureReferences));
      } catch {
        return [];
      }
    };

    for (const [name, preAggregation] of Object.entries<any>(cube.preAggregations || {})) {
      for (const path of preAggregation.measureReferences ? measuresOf(preAggregation) : []) {
        const contextCase = this.queryContextCaseReachedBy(path, new Set());
        if (contextCase === path) {
          errorReporter.error(
            `Pre-aggregation '${cube.name}.${name}' cannot store measure '${path}': its QUERY_CONTEXT case depends on the query`
          );
        } else if (contextCase) {
          errorReporter.error(
            `Pre-aggregation '${cube.name}.${name}' cannot store measure '${path}': it reads '${contextCase}', whose QUERY_CONTEXT case depends on the query`
          );
        }
      }
    }
  }

  // The first context-case measure the measure at `path` reads, itself included,
  // through its `sql` and case branches
  protected queryContextCaseReachedBy(path: string, visited: Set<string>): string | undefined {
    if (visited.has(path)) {
      return undefined;
    }
    visited.add(path);
    const measure = this.measureDefinitionAt(path);
    if (!measure) {
      return undefined;
    }
    if (measure.case?.when?.some((item: any) => item.context)) {
      return path;
    }
    const [cubeName] = path.split('.');
    const sqlFns: unknown[] = [measure.sql, measure.case?.switch, measure.case?.else?.sql]
      .concat((measure.case?.when || []).map((item: any) => item.sql));

    for (const fn of sqlFns.filter((candidate): candidate is SqlFn => typeof candidate === 'function')) {
      for (const reference of this.measurePathsReadBy(cubeName, fn)) {
        const found = this.queryContextCaseReachedBy(reference, visited);
        if (found) {
          return found;
        }
      }
    }
    return undefined;
  }

  // Read from the built cube: an inherited measure is missing from the raw definition
  protected measureDefinitionAt(path: string): MeasureDefinition | undefined {
    const [cubeName, measureName, ...rest] = path.split('.');
    if (rest.length > 0 || !this.cubeDefinitions[cubeName]) {
      return undefined;
    }
    return this.getCubeDefinition(cubeName).measures?.[measureName] as MeasureDefinition | undefined;
  }

  // A bad reference is reported where the member itself is prepared
  protected measurePathsReadBy(cubeName: string, sqlFn: SqlFn): string[] {
    try {
      return this.collectUsedCubeReferences(cubeName, sqlFn).pathReferencesUsed
        .map(reference => reference.join('.'))
        .filter(path => this.measureDefinitionAt(path));
    } catch {
      return [];
    }
  }

  /** The context a condition is evaluated against at query time. */
  public queryContextFor(data: QueryContextData): QueryContext {
    return new QueryContext(data, (predicate, path) => this.checkQueryContextMember(predicate, path));
  }

  protected checkQueryContextMember(predicate: QueryContextPredicate, path: string) {
    const [cubeName, memberName, ...rest] = path.split('.');
    const cube = this.cubeDefinitions[cubeName] && this.getCubeDefinition(cubeName);
    // The planner names the cube member a view includes, so a view path would never match
    if (cube?.isView) {
      throw new UserError(`QUERY_CONTEXT.${predicate}() refers to view member '${path}'; name the cube member it includes`);
    }
    const kind = rest.length === 0 && cube && (['measures', 'dimensions', 'segments'] as const)
      .find(type => cube[type]?.[memberName]);
    if (!kind) {
      throw new UserError(`QUERY_CONTEXT.${predicate}() refers to '${path}', which is not a member`);
    }
    const { memberKinds } = QUERY_CONTEXT_PREDICATES[predicate];
    if (!(memberKinds as string[]).includes(kind)) {
      throw new UserError(
        `QUERY_CONTEXT.${predicate}() expects a ${memberKinds.map(t => t.slice(0, -1)).join(' or ')}, got ${kind.slice(0, -1)} '${path}'`
      );
    }
  }

  private evaluateMultiStageReferences(cubeName: string, obj: { [key: string]: MeasureDefinition }) {
    if (!obj) {
      return;
    }

    // eslint-disable-next-line no-restricted-syntax
    for (const member of Object.values(obj)) {
      if (member.multiStage) {
        if (member.groupBy) {
          member.groupByReferences = this.evaluateReferences(cubeName, member.groupBy);
        }
        if (member.reduceBy) {
          member.reduceByReferences = this.evaluateReferences(cubeName, member.reduceBy);
        }
        if (member.addGroupBy) {
          member.addGroupByReferences = this.evaluateReferences(cubeName, member.addGroupBy);
        }
        if (member.timeShift) {
          member.timeShiftReferences = member.timeShift.map((s): TimeShiftDefinitionReference => ({
            name: s.name,
            interval: s.interval,
            type: s.type,
            ...(typeof s.timeDimension === 'function'
              ? { timeDimension: this.evaluateReferences(cubeName, s.timeDimension) }
              : {}),
          }));
        }
        // `filter` and `grain` are nested objects, and a cube extending another
        // one inherits them by reference, so the resolved references have to go
        // into a copy owned by this cube. Written in place they would resolve to
        // whichever cube is prepared last, pointing every member of the other
        // cubes at that cube's dimensions.
        if (member.filter) {
          const filter = { ...member.filter };
          if (typeof filter.exclude === 'function') {
            filter.excludeReferences = this.evaluateReferences(cubeName, filter.exclude);
          }
          if (typeof filter.keepOnly === 'function') {
            filter.keepOnlyReferences = this.evaluateReferences(cubeName, filter.keepOnly);
          }
          if (Array.isArray(filter.include) && filter.include.some(hasRelativeDateValue)) {
            this.relativeDateFilterCubes.add(cubeName);
          }
          member.filter = filter;
        }
        if (member.grain) {
          const grain = { ...member.grain };
          if (typeof grain.exclude === 'function') {
            grain.excludeReferences = this.evaluateReferences(cubeName, grain.exclude);
          }
          if (typeof grain.keepOnly === 'function') {
            grain.keepOnlyReferences = this.evaluateReferences(cubeName, grain.keepOnly);
          }
          if (typeof grain.include === 'function') {
            grain.includeReferences = this.evaluateReferences(cubeName, grain.include);
          }
          member.grain = grain;
        }
      }
    }
  }

  protected prepareJoins(cube: any, errorReporter: ErrorReporter) {
    if (!cube.joins) {
      return;
    }

    const transformRelationship = (relationship: string): string => {
      switch (relationship) {
        case 'belongs_to':
        case 'many_to_one':
        case 'manyToOne':
          return 'belongsTo';
        case 'has_many':
        case 'one_to_many':
        case 'oneToMany':
          return 'hasMany';
        case 'has_one':
        case 'one_to_one':
        case 'oneToOne':
          return 'hasOne';
        default:
          return relationship;
      }
    };

    let joins: JoinDefinition[] = [];

    if (Array.isArray(cube.joins)) {
      joins = cube.joins.map((join: JoinDefinition) => {
        join.relationship = transformRelationship(join.relationship);
        return join;
      });
    } else if (typeof cube.joins === 'object') {
      joins = Object.entries(cube.joins).map(([name, join]: [string, any]) => {
        join.relationship = transformRelationship(join.relationship);
        join.name = name;
        return join as JoinDefinition;
      });
    } else {
      errorReporter.error(`Invalid joins definition for cube '${cube.name}': expected an array or an object.`);
    }

    cube.joins = joins;
  }

  protected preparePreAggregations(cube: any, errorReporter: ErrorReporter) {
    if (cube.preAggregations) {
      // eslint-disable-next-line no-restricted-syntax
      for (const [preAggregationName, preAggregation] of Object.entries(cube.preAggregations) as any) {
        // preAggregation is actually (PreAggregationDefinitionRollup | PreAggregationDefinitionOriginalSql)
        if (preAggregation.timeDimension) {
          preAggregation.timeDimensionReference = preAggregation.timeDimension;
          delete preAggregation.timeDimension;
        }

        if (preAggregation.timeDimensions) {
          preAggregation.timeDimensionReferences = preAggregation.timeDimensions;
          delete preAggregation.timeDimensions;
        }

        if (preAggregation.dimensions) {
          preAggregation.dimensionReferences = preAggregation.dimensions;
          delete preAggregation.dimensions;
        }

        if (preAggregation.measures) {
          preAggregation.measureReferences = preAggregation.measures;
          delete preAggregation.measures;
        }

        if (preAggregation.segments) {
          preAggregation.segmentReferences = preAggregation.segments;
          delete preAggregation.segments;
        }

        if (preAggregation.rollups) {
          preAggregation.rollupReferences = preAggregation.rollups;
          delete preAggregation.rollups;
        }

        // The build range bounds the partitions only, so without them there's no range to fall back outside of
        if (preAggregation.fallbackToSourceOutsideBuildRange && !preAggregation.partitionGranularity) {
          errorReporter.error(
            `Pre-aggregation '${cube.name}.${preAggregationName}' sets fallback_to_source_outside_build_range, ` +
            'which takes effect only with partition_granularity'
          );
        }

        if (preAggregation.buildRangeStart) {
          if (preAggregation.refreshRangeStart) {
            errorReporter.warning({
              message: 'You specified both buildRangeStart and refreshRangeStart, buildRangeStart will be used.',
              loc: null,
            });
          }

          preAggregation.refreshRangeStart = preAggregation.buildRangeStart;
          delete preAggregation.buildRangeStart;
        }

        if (preAggregation.buildRangeEnd) {
          if (preAggregation.refreshRangeEnd) {
            errorReporter.warning({
              message: 'You specified both buildRangeEnd and refreshRangeEnd, buildRangeEnd will be used.',
              loc: null,
            });
          }

          preAggregation.refreshRangeEnd = preAggregation.buildRangeEnd;
          delete preAggregation.buildRangeEnd;
        }

        // `outputColumnTypes` names are resolved against this cube, and a cube
        // extending another one inherits the pre-aggregation by reference, so
        // both the entry and its columns have to be copies owned by this cube.
        if (preAggregation.outputColumnTypes) {
          cube.preAggregations[preAggregationName] = {
            ...preAggregation,
            outputColumnTypes: preAggregation.outputColumnTypes.map(
              (column: { member: () => ToString, type: string }) => ({
                ...column,
                name: this.evaluateReferences(cube.name, column.member, { originalSorting: true }),
              })
            ),
          };
        }
      }
    }
  }

  protected memberSqlReferences(cubeName: string, memberName: string, sql: any) {
    try {
      return this.collectUsedCubeReferences(cubeName, sql);
    } catch (e: any) {
      // What the SQL throws names the reference that failed, but not the member it is in
      if (!(e instanceof FailedCubeReferenceError) && typeof e?.message === 'string') {
        e.message = `Member '${cubeName}.${memberName}': ${e.message}`;
      }

      throw e;
    }
  }

  /**
   * The shared dimensions of a view that its member at `path` reads, directly or through
   * the view's own dimensions and segments built on them.
   */
  public sharedDimensionsReadBy(path: string): string[] {
    const [viewName, memberName, ...rest] = path.split('.');
    const view = this.evaluatedCubes[viewName];
    if (rest.length || !view?.isView) {
      return [];
    }

    const result = new Set<string>();
    const seen = new Set<string>();
    const pending = [memberName];
    while (pending.length) {
      const name = pending.pop() as string;
      const member = (view.dimensions as Record<string, any>)?.[name] ?? (view.segments as Record<string, any>)?.[name];
      if (!seen.has(name) && member && !member.aliasMember) {
        seen.add(name);

        if (member.shared) {
          result.add(`${viewName}.${name}`);
        } else {
          pending.push(...this.ownMembersReadBy(viewName, member));
        }
      }
    }
    return [...result];
  }

  // The members of `cubeName` that `member` reads in any of its SQL.
  protected ownMembersReadBy(cubeName: string, member: any): string[] {
    return [
      member.sql,
      member.case?.switch,
      ...(member.case?.when || []).flatMap((item: any) => [item.sql, item.label?.sql]),
      member.case?.else?.sql,
      member.case?.else?.label?.sql,
      ...(member.filters || []).map((filter: any) => filter.sql),
      ...(member.orderBy || []).map((order: any) => order.sql),
    ]
      .filter(sql => typeof sql === 'function')
      .flatMap(sql => this.collectUsedCubeReferences(cubeName, sql).pathReferencesUsed)
      .filter(([name]) => name === cubeName)
      .map(([, name]) => name);
  }

  // A shared dimension stands for a member of the include of the query's measure, and a
  // view's own measure has no include. Its dimensions and segments built on one stand for it alike.
  protected rejectMeasuresOverSharedDimensions(cube: any, errorReporter: ErrorReporter) {
    const dimensions: Record<string, any> = cube.dimensions || {};
    const shared = new Set(Object.keys(dimensions).filter(name => dimensions[name].shared));
    if (!cube.isView || !shared.size) {
      return;
    }
    const sharedIn = (member: any) => this.ownMembersReadBy(cube.name, member).find(name => shared.has(name));

    const builtOn = Object.entries<any>({ ...dimensions, ...cube.segments });
    let grown = true;
    while (grown) {
      grown = false;
      for (const [name, member] of builtOn) {
        if (!shared.has(name) && sharedIn(member)) {
          shared.add(name);
          grown = true;
        }
      }
    }

    // A multi-stage measure's grain names members, not SQL
    const sharedInGrain = (measure: any) => [measure.groupBy, measure.reduceBy, measure.addGroupBy]
      .filter(references => typeof references === 'function')
      .flatMap(references => this.evaluateReferences(cube.name, references))
      .map((path: string) => path.split('.'))
      .filter(([cubeName]) => cubeName === cube.name)
      .map(([, name]) => name)
      .find(name => shared.has(name));

    for (const [name, measure] of Object.entries<any>(cube.measures || {})) {
      const dimension = sharedIn(measure) || sharedInGrain(measure);
      if (dimension) {
        errorReporter.error(
          `Measure '${cube.name}.${name}' references '${cube.name}.${dimension}', which reads a shared dimension: only members of an include have a remap for it`
        );
      }
    }
  }

  /**
   * Checks the cube's refresh groups and rewrites each pre-aggregation's `refreshGroup` into the
   * list of `cube.group` paths of the groups it names.
   */
  protected prepareRefreshGroupReferences(cube: any, errorReporter: ErrorReporter) {
    const groupNames = new Set<string>();

    for (const group of (cube.refreshGroups || []) as RefreshGroupDefinition[]) {
      if (groupNames.has(group.name)) {
        errorReporter.error(`Refresh group '${cube.name}.${group.name}' is defined more than once`);
      }
      groupNames.add(group.name);
    }

    const cubeGroups = this.validRefreshGroupPaths(
      cube,
      this.refreshGroupPaths(cube.name, cube.refreshGroup),
      `Cube '${cube.name}'`,
      errorReporter
    );
    if (cubeGroups.length) {
      this.cubeRefreshGroups[cube.name] = cubeGroups;
    }

    for (const [preAggregationName, preAggregation] of Object.entries(cube.preAggregations || {}) as [string, any][]) {
      // Pre-aggregations of a grouped cube are built and served with its groups
      if (cubeGroups.length && !preAggregation.refreshGroup && (preAggregation.type === 'rollup' || preAggregation.type === 'originalSql') &&
        preAggregation.scheduledRefresh) {
        cube.preAggregations[preAggregationName] = { ...preAggregation, refreshGroup: cubeGroups };
      }
    }

    const grouped = (Object.entries(cube.preAggregations || {}) as [string, any][])
      .filter(([, preAggregation]) => preAggregation.refreshGroup);

    for (const [preAggregationName, preAggregation] of grouped) {
      const paths = this.refreshGroupPaths(cube.name, preAggregation.refreshGroup);
      const preAggregationId = `${cube.name}.${preAggregationName}`;
      const missingCubeGroup = cubeGroups.find(path => !paths.includes(path));

      if (missingCubeGroup) {
        errorReporter.error(
          `Pre-aggregation '${preAggregationId}' isn't in refresh group '${missingCubeGroup}' of its cube: ` +
          'a pre-aggregation of a grouped cube is in each of the cube\'s groups'
        );
      } else if (preAggregation.type !== 'rollup' && preAggregation.type !== 'originalSql') {
        errorReporter.error(
          `Pre-aggregation '${preAggregationId}' of type ${preAggregation.type} can't have a refresh_group: ` +
          'only rollup and original_sql pre-aggregations are built, put the rollups it references in the group instead'
        );
      } else if (!preAggregation.scheduledRefresh) {
        errorReporter.error(
          `Pre-aggregation '${preAggregationId}' has a refresh_group but no scheduled_refresh: ` +
          'the refresh worker records which tables a refresh group serves'
        );
      } else {
        const valid = this.validRefreshGroupPaths(cube, paths, `Pre-aggregation '${preAggregationId}'`, errorReporter);
        if (!R.equals(valid, preAggregation.refreshGroup)) {
          // An inherited pre-aggregation is shared with the parent cube
          cube.preAggregations[preAggregationName] = { ...preAggregation, refreshGroup: valid.length ? valid : undefined };
        }
      }
    }
  }

  /**
   * Warns of a lambda over grouped rollups: it unions them with live data, so it reads their
   * newest tables. Run once every cube's group references are resolved.
   */
  protected warnOfGroupedLambdaRollups(cube: any, errorReporter: ErrorReporter) {
    const lambdas = (Object.entries(cube.preAggregations || {}) as [string, any][])
      .filter(([, preAggregation]) => preAggregation.type === 'rollupLambda' && preAggregation.rollupReferences);

    for (const [lambdaName, lambda] of lambdas) {
      const groupedRollups = this.lambdaRollups(cube, lambda).filter(path => {
        const separator = path.lastIndexOf('.');
        return this.evaluatedCubes[path.substring(0, separator)]?.preAggregations?.[path.substring(separator + 1)]?.refreshGroup;
      });

      if (groupedRollups.length) {
        errorReporter.warning({
          message: `Rollup lambda '${cube.name}.${lambdaName}' reads the newest tables of ${groupedRollups.join(', ')}, ` +
            'not the tables of their refresh group: queries it serves may mix values of the group\'s refresh key',
          loc: null,
        });
      }
    }
  }

  /**
   * Warns of members of one cube that cannot be told apart: they get the same SQL alias
   * (aliases are built like BaseQuery.canonicalAliasName does), so a query asking for both
   * returns one column, or their names are equal ignoring case, which the SQL API does not
   * distinguish. Not an error, so models that already have such members keep compiling.
   */
  protected warnOfMemberNameCollisions(cube: any, errorReporter: ErrorReporter) {
    const members: { kind: string, name: string }[] = [];
    for (const [collection, kind] of [['measures', 'measure'], ['dimensions', 'dimension'], ['segments', 'segment']]) {
      for (const name of Object.keys(cube[collection] || {})) {
        members.push({ kind, name });
      }
    }

    const alias = (name: string) => inflection.underscore(`${cube.sqlAlias ?? cube.name}.${name}`).replace(/\./g, '__');
    const describe = (m: { kind: string, name: string }) => `${m.kind} '${m.name}'`;

    const groupBy = (key: (name: string) => string, of = members) => {
      const groups = new Map<string, { kind: string, name: string }[]>();
      for (const m of of) {
        const k = key(m.name);
        groups.set(k, [...(groups.get(k) || []), m]);
      }
      return groups;
    };

    const warned = new Set<string>();
    const warnPair = (first: any, other: any, reason: string) => {
      warned.add(`${first.kind}.${first.name}|${other.kind}.${other.name}`);
      errorReporter.warning({
        message: `Cube '${cube.name}' has the ${describe(first)} and the ${describe(other)} that ${reason}. ` +
          'Consider renaming one of them',
        loc: null,
      });
    };

    // Segments are only conditions, never columns of a result, so only their names can clash
    const columns = members.filter(m => m.kind !== 'segment');
    for (const [sqlAlias, group] of groupBy(alias, columns)) {
      for (const other of group.slice(1)) {
        warnPair(group[0], other, `get the same SQL alias '${sqlAlias}', so a query asking for both returns one column`);
      }
    }

    for (const group of groupBy(name => name.toLowerCase()).values()) {
      for (const other of group.slice(1)) {
        if (!warned.has(`${group[0].kind}.${group[0].name}|${other.kind}.${other.name}`) &&
          alias(group[0].name) !== alias(other.name)) {
          warnPair(group[0], other, 'have the same name ignoring case, which the SQL API treats as one member');
        }
      }
    }
  }

  protected lambdaRollups(cube: any, lambda: any): string[] {
    try {
      return ([] as string[]).concat(this.evaluateReferences(cube.name, lambda.rollupReferences, { originalSorting: true }));
    } catch {
      // Reported where the lambda is resolved
      return [];
    }
  }

  protected refreshGroupPath(cubeName: string, group: string): string {
    return group.includes('.') ? group : `${cubeName}.${group}`;
  }

  // `refresh_group` names one group or a list of them
  protected refreshGroupPaths(cubeName: string, groups: string | string[] | undefined): string[] {
    return R.uniq((groups === undefined ? [] : ([] as string[]).concat(groups)).map(group => this.refreshGroupPath(cubeName, group)));
  }

  /**
   * `cube.group` of each refresh group the cube is in: `WATERMARKS.<group>` in its SQL reads
   * any of them.
   */
  public cubeRefreshGroupIds(cubeName: string): string[] {
    return this.cubeRefreshGroups[cubeName] || [];
  }

  // The paths that name a defined group of the cube's data source, reporting the others
  protected validRefreshGroupPaths(cube: any, paths: string[], subject: string, errorReporter: ErrorReporter): string[] {
    return paths.filter(path => {
      const group = this.refreshGroupByPath(path);
      if (!group) {
        if (!this.refreshGroupCubeFailed(path)) {
          errorReporter.error(`${subject} references refresh group '${path}', which is not defined`);
        }
        return false;
      }
      if ((cube.dataSource || 'default') !== this.cubeDataSource(group.cube)) {
        // The watermark query runs alongside the queries of the cube and its pre-aggregations
        errorReporter.error(`${subject} references refresh group '${path}' of another data source`);
        return false;
      }
      return true;
    });
  }

  /**
   * Whether the cube that would define the group exists but failed to compile: its own error
   * covers the references to its groups.
   */
  protected refreshGroupCubeFailed(path: string): boolean {
    const cubeName = path.substring(0, path.lastIndexOf('.'));
    return !this.evaluatedCubes[cubeName] && this.cubeList.some(cube => cube.name === cubeName);
  }

  /**
   * The pre-aggregations in the refresh group, of any cube, sorted by cube and name.
   */
  public refreshGroupMembers(path: string): { cube: string, preAggregationName: string }[] {
    if (!this.refreshGroupMembersByPath) {
      const byPath: Record<string, { cube: string, preAggregationName: string }[]> = {};

      for (const cube of Object.keys(this.evaluatedCubes).sort()) {
        const preAggregations = this.evaluatedCubes[cube].preAggregations || {};

        for (const preAggregationName of Object.keys(preAggregations).sort()) {
          for (const groupPath of ([] as string[]).concat(preAggregations[preAggregationName].refreshGroup || [])) {
            (byPath[groupPath] = byPath[groupPath] || []).push({ cube, preAggregationName });
          }
        }
      }
      this.refreshGroupMembersByPath = byPath;
    }
    return this.refreshGroupMembersByPath[path] || [];
  }

  public refreshGroupByPath(path: string): (RefreshGroupDefinition & { cube: string, id: string }) | undefined {
    const separator = path.lastIndexOf('.');
    const cubeName = path.substring(0, separator);
    const groupName = path.substring(separator + 1);
    const group = (this.evaluatedCubes[cubeName]?.refreshGroups || []).find(g => g.name === groupName);
    return group && { ...group, cube: cubeName, id: `${cubeName}.${groupName}` };
  }

  protected prepareMembers(members: any, cube: any, errorReporter: ErrorReporter) {
    members = members || {};

    for (const memberName of Object.keys(members)) {
      let ownedByCube = true;
      let aliasMember;

      const member = members[memberName];
      // A shared dimension has no SQL: each include remaps it to a member of its own.
      if (member.type === 'switch' || member.multiStage || member.shared) {
        ownedByCube = false;
      }
      if (this.usesQueryContextOutsideCase(member)) {
        errorReporter.error(`Member '${cube.name}.${memberName}': ${QUERY_CONTEXT_ONLY_IN_CASE}`);
        // eslint-disable-next-line no-continue
        continue;
      }
      if (member.sql && !member.subQuery) {
        const funcArgs = this.funcArguments(member.sql);
        const { cubeReferencesUsed, evaluatedSql, pathReferencesUsed, joinAliasUsed } = this.memberSqlReferences(cube.name, memberName, member.sql);
        // We won't check for FILTER_PARAMS here as it shouldn't affect ownership, and it should obey the same reference rules.
        // To affect ownership FILTER_PARAMS can be declared as `${FILTER_PARAMS.Foo.bar.filter(`${Foo.bar}`)}`.
        // It isn't owned if there are non {CUBE} references
        if (funcArgs.length > 0 && cubeReferencesUsed.length === 0) {
          ownedByCube = false;
        }
        // Aliases one to one some another member as in case of views
        // Note: Segments do not have type set
        // A reference through a join alias names a member of a cube instance,
        // not the member of the cube it instantiates
        if (!ownedByCube && !joinAliasUsed && !member.filters && (!member.type || CubeSymbols.isCalculatedMeasureType(member.type)) && pathReferencesUsed.length === 1 && this.pathFromArray(pathReferencesUsed[0]) === evaluatedSql) {
          aliasMember = this.pathFromArray(pathReferencesUsed[0]);
        }
        const foreignCubes = cubeReferencesUsed.filter(usedCube => usedCube !== cube.name);
        if (foreignCubes.length > 0) {
          errorReporter.error(`Member '${cube.name}.${memberName}' references foreign cubes: ${foreignCubes.join(', ')}. Please split and move this definition to corresponding cubes.`);
        }
      }

      if (ownedByCube && cube.isView) {
        errorReporter.error(`View '${cube.name}' defines own member '${cube.name}.${memberName}'. Please move this member definition to one of the cubes.`);
      }

      members[memberName] = { ...members[memberName], ownedByCube };
      if (aliasMember) {
        members[memberName].aliasMember = aliasMember;
      }

      // Expose maskSql getter for the Tesseract bridge. It normalizes both
      // SQL masks (mask.sql) and static masks into a callable function.
      // Non-enumerable so it doesn't pollute serialization.
      const memberMask = members[memberName].mask;
      if (memberMask !== undefined && memberMask !== null) {
        if (typeof memberMask === 'object' && memberMask.sql) {
          Object.defineProperty(members[memberName], 'maskSql', {
            get: () => memberMask.sql,
            enumerable: false,
          });
        } else if (typeof memberMask === 'boolean') {
          const maskFn = () => new BooleanLiteral(memberMask);
          Object.defineProperty(members[memberName], 'maskSql', {
            get: () => maskFn,
            enumerable: false,
          });
        } else {
          let maskLiteral: string;
          if (typeof memberMask === 'number') {
            maskLiteral = `(${memberMask})`;
          } else {
            maskLiteral = `'${String(memberMask).replace(/'/g, "''")}'`;
          }
          // eslint-disable-next-line no-new-func
          const maskFn = new Function(`return \`${maskLiteral}\`;`);
          Object.defineProperty(members[memberName], 'maskSql', {
            get: () => maskFn,
            enumerable: false,
          });
        }
      }
    }
  }

  public cubesByFileName(fileName: string): CubeDefinitionExtended[] {
    return this.byFileName[fileName] || [];
  }

  public timeDimensionPathsForCube(cube: string): string[] {
    return Object.entries(this.evaluatedCubes[cube].dimensions || {})
      .filter(([_, d]) => d.type === 'time')
      .map(([dimName]) => `${cube}.${dimName}`);
  }

  public measuresForCube(cube: string): Record<string, MeasureDefinition> {
    return this.cubeFromPath(cube).measures || {};
  }

  public timeDimensionsForCube(cube: string): Record<string, DimensionDefinition> {
    return R.filter(
      (d: any) => d.type === 'time',
      this.cubeFromPath(cube).dimensions || {}
    );
  }

  public preAggregationsForCube(path: string): Record<string, PreAggregationDefinitionExtended> {
    return this.cubeFromPath(path).preAggregations || {};
  }

  public preAggregationsForCubeAsArray(path: string) {
    return Object.entries(this.cubeFromPath(path).preAggregations || {}).map(([name, preAggregation]) => ({
      name,
      ...(preAggregation as Record<string, any>)
    }));
  }

  public preAggregationDescriptionByName(cubeName: string, preAggName: string) {
    const cube = this.cubeFromPath(cubeName);
    const preAggregations = cube.preAggregations || {};

    const preAgg = preAggregations[preAggName];

    if (!preAgg) {
      return undefined;
    }

    return {
      name: preAggName,
      ...(preAgg as Record<string, any>)
    };
  }

  /**
   * Returns pre-aggregations filtered by the specified selector.
   */
  public preAggregations(filter: PreAggregationFilters): Array<PreAggregationInfo> {
    const { scheduled, dataSources, cubes, preAggregationIds } = filter || {};
    const idFactory = ({ cube, preAggregationName }: { cube: string, preAggregationName: string }) => (
      `${cube}.${preAggregationName}`
    );

    return Object.keys(this.evaluatedCubes)
      .filter((cube) => (
        (
          !cubes ||
          (cubes && cubes.length === 0) ||
          cubes.includes(cube)
        ) && (
          !dataSources ||
          (dataSources && dataSources.length === 0) ||
          dataSources.includes(this.cubeDataSource(cube))
        )
      ))
      .flatMap(cube => {
        const preAggregations = this.preAggregationsForCube(cube);
        return Object.keys(preAggregations)
          .filter(
            preAggregationName => (
              !scheduled ||
              preAggregations[preAggregationName].scheduledRefresh
            ) && (
              !preAggregationIds ||
              (preAggregationIds && preAggregationIds.length === 0) ||
              preAggregationIds.includes(idFactory({
                cube, preAggregationName
              }))
            )
          )
          .map(preAggregationName => {
            const { indexes, refreshKey } = preAggregations[preAggregationName];
            return {
              id: idFactory({ cube, preAggregationName }),
              preAggregationName,
              preAggregation: preAggregations[preAggregationName],
              cube,
              dataSource: this.cubeDataSource(cube),
              references: this.evaluatePreAggregationReferences(cube, preAggregations[preAggregationName]),
              refreshKey,
              indexesReferences: indexes && Object.keys(indexes).reduce<Record<string, unknown>>((obj, indexName) => {
                obj[indexName] = {
                  columns: this.evaluateReferences(
                    cube,
                    indexes[indexName].columns,
                    { originalSorting: true }
                  ),
                  type: indexes[indexName].type
                };
                return obj;
              }, {})
            };
          });
      });
  }

  public scheduledPreAggregations(): Array<PreAggregationInfo> {
    return this.preAggregations({ scheduled: true });
  }

  public cubeNames(): string[] {
    return Object.keys(this.evaluatedCubes);
  }

  public isMeasure(measurePath: string | string[]): boolean {
    return this.isInstanceOfType('measures', measurePath);
  }

  public isDimension(path: string | string[]): boolean {
    return this.isInstanceOfType('dimensions', path);
  }

  public isSegment(path: string | string[]): boolean {
    return this.isInstanceOfType('segments', path);
  }

  public measureByPath(measurePath: string | string[]): MeasureDefinition {
    return this.byPath('measures', measurePath) as MeasureDefinition;
  }

  public dimensionByPath(dimensionPath: string | string[]): DimensionDefinition {
    return this.byPath('dimensions', dimensionPath) as DimensionDefinition;
  }

  public segmentByPath(segmentPath: string | string[]): SegmentDefinition {
    return this.byPath('segments', segmentPath) as SegmentDefinition;
  }

  public cubeExists(cube: string): boolean {
    return !!this.evaluatedCubes[cube];
  }

  public memberShortNameFromPath(path: string | string[]): string {
    if (!Array.isArray(path)) {
      path = path.split('.');
    }

    if (path.length < 2) {
      throw new UserError(`Not full member name provided: ${path[0]}`);
    }

    return path.slice(-2).join('.');
  }

  public cubeFromPath(path: string): EvaluatedCube {
    return this.evaluatedCubes[this.cubeNameFromPath(path)];
  }

  public cubeDataSource(path: string): string {
    return this.cubeFromPath(path).dataSource || 'default';
  }

  public cubeNameFromPath(path: string) {
    const cubeAndName = path.split('.');
    if (!this.evaluatedCubes[cubeAndName[0]]) {
      throw new UserError(`Cube '${cubeAndName[0]}' not found for path '${path}'`);
    }
    return cubeAndName[0];
  }

  public isInstanceOfType(type: 'measures' | 'dimensions' | 'segments', path: string | string[]): boolean {
    const cubeAndName = Array.isArray(path) ? path : path.split('.');
    const symbol = this.evaluatedCubes[cubeAndName[0]]?.[type]?.[cubeAndName[1]];
    return symbol !== undefined;
  }

  public byPathAnyType(path: string | string[]) {
    if (this.isInstanceOfType('measures', path)) {
      return this.byPath('measures', path);
    }

    if (this.isInstanceOfType('dimensions', path)) {
      return this.byPath('dimensions', path);
    }

    if (this.isInstanceOfType('segments', path)) {
      return this.byPath('segments', path);
    }

    throw new UserError(`Can't resolve member '${Array.isArray(path) ? path.join('.') : path}'`);
  }

  public byPath<T extends 'measures' | 'dimensions' | 'segments' | 'preAggregations'>(type: T, path: string | string[]): EvaluatedCube[T][string] {
    if (!type) {
      throw new Error(`Type can't be undefined for '${path}'`);
    }

    if (!path) {
      throw new Error('Path can\'t be undefined');
    }

    const cubeAndName = Array.isArray(path) ? path : path.split('.');
    const cube = this.evaluatedCubes[cubeAndName[0]];
    if (cube === undefined) {
      throw new UserError(`Cube '${cubeAndName[0]}' not found for path '${path}'`);
    }

    const typeMembers = cube[type];
    if (typeMembers === undefined) {
      throw new UserError(`${type} not defined for path '${path}'`);
    }

    const member = typeMembers[cubeAndName[1]];
    if (member === undefined) {
      throw new UserError(`'${cubeAndName[1]}' not found for path '${path}'`);
    }

    return member as EvaluatedCube[T][string];
  }

  public parsePath(type: 'measures' | 'dimensions' | 'segments' | 'preAggregations', path: string): string[] {
    // Should throw UserError in case of parse error
    this.byPath(type, path);
    return path.split('.');
  }

  /**
   * Resolves a member path the way the SQL planner does, or `null` when it
   * names no member. A path through no aliased join resolves to the member of
   * the last cube it names, as `A.B.dim` always has.
   */
  public resolveMemberPath(path: string | string[]): ResolvedMemberPath | null {
    const parts = Array.isArray(path) ? path : path.split('.');
    if (parts.length < 2 || !this.evaluatedCubes[parts[0]]) {
      return null;
    }
    let instancePath = parts[0];
    let targetCube = parts[0];
    let aliased = false;

    for (let i = 1; i < parts.length; i++) {
      const part = parts[i];
      const rest = parts.length - i - 1;
      const cube = this.evaluatedCubes[targetCube];
      const dimension = cube.dimensions?.[part];
      const isMember = dimension || cube.measures?.[part] || cube.segments?.[part];
      if (isMember && (rest === 0 || (rest === 1 && dimension?.type === 'time'))) {
        return {
          fullPath: [...parts.slice(0, i), part].join('.'),
          instancePath,
          targetCube,
          member: part,
          targetPath: `${targetCube}.${part}`,
          granularity: rest === 1 ? parts[i + 1] : undefined,
          aliased,
        };
      }
      // Inside an instance the cube's own name means the instance itself
      if (!aliased || part !== targetCube) {
        const join = (cube.joins || []).find(j => (j.alias ?? j.name) === part);
        if (join && (join.alias || aliased)) {
          instancePath = `${instancePath}.${part}`;
          targetCube = join.name;
          aliased = true;
        } else if (!aliased && this.evaluatedCubes[part]) {
          instancePath = part;
          targetCube = part;
        } else {
          return null;
        }
      }
    }
    return null;
  }

  public isRbacEnabledForCube(cube: any): boolean {
    return cube.accessPolicy?.length;
  }

  public hasSharedDimensions(): boolean {
    if (this.hasSharedDimensionsCache === null) {
      this.hasSharedDimensionsCache = Object.values(this.evaluatedCubes).some(
        cube => cube.isView && Object.values(cube.dimensions || {}).some(dimension => dimension.shared)
      );
    }
    return this.hasSharedDimensionsCache;
  }

  public hasSubQueryDimensions(): boolean {
    if (this.hasSubQueryDimensionsCache === null) {
      this.hasSubQueryDimensionsCache = Object.values(this.evaluatedCubes).some(
        cube => Object.values(cube.dimensions || {}).some(dimension => dimension.subQuery)
      );
    }
    return this.hasSubQueryDimensionsCache;
  }

  public isRbacEnabled(): boolean {
    if (this.isRbacEnabledCache === null) {
      this.isRbacEnabledCache = this.cubeNames().some(
        cubeName => this.isRbacEnabledForCube(this.cubeFromPath(cubeName))
      );
    }
    return this.isRbacEnabledCache;
  }

  public parsePathAnyType(path: string): string[] {
    // Should throw UserError in case of parse error
    this.byPathAnyType(path);
    return path.split('.');
  }

  public collectUsedCubeReferences(cube: any, sqlFn: any) {
    const cubeEvaluator = this;

    const cubeReferencesUsed: string[] = [];
    const pathReferencesUsed: string[][] = [];
    // The cube that declares the join alias a reference goes through, by reference
    const joinAliasRoots = new Map<string[], string>();
    let joinAliasUsed = false;

    const evaluatedSql = cubeEvaluator.resolveSymbolsCall(sqlFn, (name) => {
      const referencedCube = cubeEvaluator.symbols[name] && name || cube;
      const resolvedSymbol =
        cubeEvaluator.resolveSymbol(
          cube,
          name
        );
      // eslint-disable-next-line no-underscore-dangle
      if (resolvedSymbol._objectWithResolvedProperties) {
        return resolvedSymbol;
      }
      const path = [referencedCube, name];
      pathReferencesUsed.push(path);
      return cubeEvaluator.pathFromArray(path);
    }, {
      // eslint-disable-next-line no-shadow
      sqlResolveFn: (_symbol: unknown, cubeName: string, memberName: string) => {
        if (cubeEvaluator.resolveSymbolsCallContext?.joinAlias) {
          joinAliasUsed = true;
        }
        const path = [cubeName, memberName];
        pathReferencesUsed.push(path);
        const aliasPath = cubeEvaluator.joinAliasPath();
        if (aliasPath?.length) {
          joinAliasRoots.set(path, aliasPath[0]);
        }
        return cubeEvaluator.pathFromArray(path);
      },
      contextSymbols: BaseQuery.emptyParametrizedContextSymbols(this, () => '$empty_param$'),
      cubeReferencesUsed,
    });
    return { cubeReferencesUsed, pathReferencesUsed, evaluatedSql, joinAliasUsed, joinAliasRoots };
  }

  /**
   * Evaluates rollup references for retrieving rollupReference used in Tesseract.
   * This is a temporary solution until Tesseract takes ownership of all pre-aggregations.
   */
  public evaluateRollupReferences<T extends ToString | Array<ToString>>(cube: string, rollupReferences: (...args: Array<unknown>) => T) {
    return this.evaluateReferences(cube, rollupReferences, { originalSorting: true });
  }

  public evaluatePreAggregationReferences(cube: string, aggregation: PreAggregationDefinitionRollup | PreAggregationDefinitionOriginalSql): PreAggregationReferences {
    const timeDimensions: Array<PreAggregationTimeDimensionReference> = [];

    if (aggregation.timeDimensionReference) {
      timeDimensions.push({
        dimension: this.evaluateReferences(cube, aggregation.timeDimensionReference, { collectJoinHints: true }),
        granularity: aggregation.type === 'originalSql' ? undefined : aggregation.granularity
      });
    }
    if (aggregation.type === 'originalSql') {
      return {
        allowNonStrictDateRangeMatch: aggregation.allowNonStrictDateRangeMatch,
        dimensions: [],
        measures: [],
        timeDimensions,
        rollups: [],
        rollupsReferences: [],
      };
    }
    if (!aggregation.timeDimensionReference && aggregation.timeDimensionReferences) {
      // eslint-disable-next-line guard-for-in
      for (const timeDimensionReference of aggregation.timeDimensionReferences) {
        timeDimensions.push({
          dimension: this.evaluateReferences(cube, timeDimensionReference.dimension, { collectJoinHints: true }),
          granularity: timeDimensionReference.granularity
        });
      }
    }
    return {
      allowNonStrictDateRangeMatch: aggregation.allowNonStrictDateRangeMatch,
      dimensions:
        (aggregation.dimensionReferences && this.evaluateReferences(cube, aggregation.dimensionReferences, { collectJoinHints: true }) || [])
          .concat(
            aggregation.segmentReferences && this.evaluateReferences(cube, aggregation.segmentReferences, { collectJoinHints: true }) || []
          ),
      measures:
        (aggregation.measureReferences && this.evaluateReferences(cube, aggregation.measureReferences, { collectJoinHints: true }) || []),
      timeDimensions,
      rollups:
        aggregation.rollupReferences && this.evaluateReferences(cube, aggregation.rollupReferences, { originalSorting: true }) || [],
      rollupsReferences: [], // Filled on a copy in PreAggregations.evaluatedPreAggregationObj()
    };
  }
}
