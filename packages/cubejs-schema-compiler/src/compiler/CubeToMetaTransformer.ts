import inflection from 'inflection';
import camelCase from 'camelcase';

import { getEnv } from '@cubejs-backend/shared';
import {
  CubeSymbolDefinition,
  CubeSymbols,
  Folder,
  FolderMember,
  GranularityDefinition,
} from './CubeSymbols';
import { UserError } from './UserError';
import { memoizeString } from './utils';
import { internStringsDeep } from './StringInterning';
import { BaseMeasure } from '../adapter';
import type { CubeDefinitionExtended } from './CubeSymbols';
import type { CubeValidator } from './CubeValidator';
import type { CubeEvaluator, RollingWindow } from './CubeEvaluator';
import type { ContextEvaluator } from './ContextEvaluator';
import type { ViewGroupEvaluator, CompiledViewGroup } from './ViewGroupEvaluator';
import type { JoinGraph } from './JoinGraph';
import type { DrillQueryEvaluator } from './DrillQueryEvaluator';
import { DrillQueryConfig, drillQueryConfig } from './DrillQueries';
import type { ErrorReporter } from './ErrorReporter';
import { CompilerInterface } from './PrepareCompiler';
import { resolveNamedNumericFormat, STANDARD_FORMAT_SPECIFIERS, DEFAULT_FORMAT_SPECIFIER } from './named-numeric-formats';

export type CustomNumericFormat = { type: 'custom-numeric'; value: string; alias?: string };
export type DimensionCustomTimeFormat = { type: 'custom-time'; value: string };
export type DimensionLinkFormat = { type: 'link'; label?: string };
export type DimensionFormat = string | DimensionLinkFormat | DimensionCustomTimeFormat | CustomNumericFormat;
// Format evaluated per row by the measure's synthetic `___format` measure
export type SqlFormat = { type: 'sql' };
export type MeasureFormat = string | CustomNumericFormat | SqlFormat;

export type FormatDescription = {
  name: string;
  specifier: string;
  currency?: string;
};

const EXCLUDED_MEASURE_TYPES = new Set(['string', 'boolean', 'time']);

// Extended types for cube symbols with all runtime properties
export interface ExtendedCubeSymbolDefinition extends CubeSymbolDefinition {
  description?: string;
  meta?: any;
  title?: string;
  public?: boolean;
  visible?: boolean;
  shown?: boolean;
  suggestFilterValues?: boolean;
  aliasMember?: string;
  aliasMemberPath?: string;
  drillMembers?: any;
  drillMemberReferences?: any;
  cumulative?: boolean;
  rollingWindow?: RollingWindow;
  aggType?: string;
  keyReference?: string;
  currency?: string;
  links?: Array<{
    name: string;
    label: string;
    url?: (...args: any[]) => string;
    dashboard?: string;
    icon?: string;
    target?: 'blank' | 'self';
    params?: Array<{ key: string; value: (...args: any[]) => string }>;
  }>;
  synthetic?: boolean;
}

interface ExtendedCubeDefinition extends CubeDefinitionExtended {
  title?: string;
  description?: string;
  meta?: any;
  evaluatedHierarchies?: Array<{
    name: string;
    public?: boolean;
    [key: string]: any;
  }>;
}

export type FlatFolder = {
  name: string;
  members: string[];
};

export type NestedFolder = {
  name: string;
  members: Array<string | NestedFolder>;
};

export type MeasureConfig = {
  name: string;
  title: string;
  description?: string;
  shortTitle: string;
  format?: MeasureFormat;
  formatDescription?: FormatDescription;
  currency?: string;
  cumulativeTotal: boolean;
  cumulative: boolean;
  type: string;
  aggType: string;
  drillMembers: string[];
  drillMembersGrouped: {
    measures: string[];
    dimensions: string[];
  };
  drillQueries?: DrillQueryConfig[];
  aliasMember?: string;
  meta?: any;
  isVisible: boolean;
  public: boolean;
  synthetic?: boolean;
};

export type LinkConfig = {
  name: string;
  label: string;
  dashboard?: string;
  icon?: string;
  target?: 'blank' | 'self';
  primary?: boolean;
  params?: string[];
};

export type DimensionConfig = {
  name: string;
  title: string;
  type: string;
  description?: string;
  shortTitle: string;
  suggestFilterValues: boolean;
  format?: DimensionFormat;
  formatDescription?: FormatDescription;
  currency?: string;
  meta?: any;
  isVisible: boolean;
  public: boolean;
  primaryKey: boolean;
  aliasMember?: string;
  aliasMemberPath?: string;
  granularities?: GranularityDefinition[];
  order?: 'asc' | 'desc';
  /** Declared values of a `switch` dimension, in declaration order. */
  values?: string[];
  key?: string;
  links?: LinkConfig[];
  synthetic?: boolean;
};

export type SegmentConfig = {
  name: string;
  title: string;
  shortTitle: string;
  description?: string;
  meta?: any;
  isVisible: boolean;
  public: boolean;
};

export type HierarchyConfig = {
  name: string;
  public: boolean;
  [key: string]: any;
};

export type CubeConfig = {
  name: string;
  type: 'view' | 'cube';
  title: string;
  isVisible: boolean;
  public: boolean;
  description?: string;
  viewGroups?: string[];
  connectedComponent: number;
  meta?: any;
  measures: MeasureConfig[];
  dimensions: DimensionConfig[];
  segments: SegmentConfig[];
  hierarchies: HierarchyConfig[];
  folders: FlatFolder[];
  nestedFolders: NestedFolder[];
};

export type TransformedCube = {
  config: CubeConfig;
};

const titleize = memoizeString((name: string) => {
  const titleized = inflection.titleize(inflection.underscore(camelCase(name, { pascalCase: true })));
  // Capitalize common identifier acronyms so e.g. `userId` reads as "User ID"
  // rather than "User Id" and an `id` member becomes "ID" instead of "Id".
  return titleized.replace(/\bId(s?)\b/g, (_match, plural) => `ID${plural}`);
});

export class CubeToMetaTransformer implements CompilerInterface {
  private readonly cubeValidator: CubeValidator;

  private readonly cubeSymbols: CubeEvaluator;

  public readonly cubeEvaluator: CubeEvaluator;

  private readonly contextEvaluator: ContextEvaluator;

  private readonly viewGroupEvaluator: ViewGroupEvaluator;

  private readonly joinGraph: JoinGraph;

  public cubes: TransformedCube[];

  /**
   * @deprecated
   */
  public queries: TransformedCube[];

  public constructor(
    cubeValidator: CubeValidator,
    cubeEvaluator: CubeEvaluator,
    contextEvaluator: ContextEvaluator,
    viewGroupEvaluator: ViewGroupEvaluator,
    joinGraph: JoinGraph,
    private readonly options: { internStrings?: boolean } = {},
    protected readonly drillQueryEvaluator?: DrillQueryEvaluator,
  ) {
    this.cubeValidator = cubeValidator;
    this.cubeSymbols = cubeEvaluator;
    this.cubeEvaluator = cubeEvaluator;
    this.contextEvaluator = contextEvaluator;
    this.viewGroupEvaluator = viewGroupEvaluator;
    this.joinGraph = joinGraph;
    this.cubes = [];
    this.queries = [];
  }

  public get viewGroups(): CompiledViewGroup[] {
    return this.viewGroupEvaluator.compiledViewGroups;
  }

  public compile(_cubes: any[], errorReporter: ErrorReporter): void {
    this.cubes = this.cubeSymbols.cubeList
      // A cube that failed to evaluate has reported its error already
      .filter((v) => this.cubeValidator.isCubeValid(v) && this.cubeEvaluator.cubeExists(v.name))
      .map((v) => this.transform(v, errorReporter.inContext(`${v.name} cube`, v.fileName)));
    if (this.options.internStrings) {
      internStringsDeep(this.cubes);
    }

    this.queries = this.cubes;
  }

  protected transform(cube: CubeDefinitionExtended, _errorReporter?: ErrorReporter): TransformedCube {
    const extendedCube = cube as ExtendedCubeDefinition;
    const cubeName = extendedCube.name;
    const cubeTitle = extendedCube.title || titleize(cubeName);

    const isCubeVisible = this.isVisible(extendedCube, true);

    const flatFolderSeparator = getEnv('nestedFoldersDelimiter');
    const flatFolders: FlatFolder[] = [];

    const processFolder = (folder: Folder, path: string[] = [], mergedMembers: string[] = []): NestedFolder => {
      const flatMembers: string[] = [];
      // After evaluation in CubeEvaluator, folder.includes contains resolved FolderMember items
      const nestedMembers: Array<string | NestedFolder> = (folder.includes as FolderMember[]).map((member: FolderMember) => {
        if (member.type === 'folder' && member.includes) {
          return processFolder(member as Folder, [...path, folder.name], flatMembers);
        }
        const memberName = `${cubeName}.${member.name}`;
        flatMembers.push(memberName);

        return memberName;
      });

      if (flatFolderSeparator !== '') {
        flatFolders.push({
          name: [...path, folder.name].join(flatFolderSeparator),
          members: flatMembers,
        });
      } else if (path.length > 0) {
        mergedMembers.push(...flatMembers);
      } else { // We're at the root level
        flatFolders.push({
          name: folder.name,
          members: [...new Set(flatMembers)],
        });
      }

      return {
        name: folder.name,
        members: nestedMembers,
      };
    };

    const nestedFolders: NestedFolder[] = (extendedCube.folders || []).map((f: Folder) => processFolder(f));

    const viewGroupNames = extendedCube.isView
      ? this.viewGroupEvaluator.viewGroupsForView(cubeName)
      : [];

    return {
      config: {
        name: cubeName,
        type: extendedCube.isView ? 'view' : 'cube',
        title: cubeTitle,
        isVisible: isCubeVisible,
        public: isCubeVisible,
        description: extendedCube.description,
        ...(viewGroupNames.length > 0 ? { viewGroups: viewGroupNames } : {}),
        connectedComponent: this.joinGraph.connectedComponents()[cubeName],
        meta: extendedCube.meta,
        measures: Object.entries(extendedCube.measures || {}).map((nameToMetric: [string, any]) => {
          const metricDef = nameToMetric[1] as ExtendedCubeSymbolDefinition;
          const measureVisibility = isCubeVisible ? this.isVisible(metricDef, true) : false;
          return {
            ...this.measureConfig(cubeName, cubeTitle, nameToMetric),
            isVisible: measureVisibility,
            public: measureVisibility,
          };
        }),
        dimensions: Object.entries(extendedCube.dimensions || {}).map((nameToDimension: [string, any]) => {
          const [dimensionName, dimDef] = nameToDimension;
          const extendedDimDef = dimDef as ExtendedCubeSymbolDefinition;
          const dimensionVisibility = isCubeVisible
            ? this.isVisible(extendedDimDef, !extendedDimDef.primaryKey)
            : false;
          const granularitiesObj = extendedDimDef.granularities;
          const dimType = this.dimensionDataType(extendedDimDef.type || 'string');
          const dimFormat = this.transformDimensionFormat(extendedDimDef);
          const dimCurrency = extendedDimDef.currency?.toUpperCase();

          return {
            name: `${cubeName}.${dimensionName}`,
            title: this.title(cubeTitle, nameToDimension, false),
            type: dimType,
            description: extendedDimDef.description,
            shortTitle: this.title(cubeTitle, nameToDimension, true),
            suggestFilterValues:
              extendedDimDef.suggestFilterValues == null
                ? true
                : extendedDimDef.suggestFilterValues,
            format: dimFormat,
            formatDescription: this.resolveFormatDescription(dimFormat, dimType, false, dimCurrency),
            currency: dimCurrency,
            meta: extendedDimDef.meta,
            isVisible: dimensionVisibility,
            public: dimensionVisibility,
            primaryKey: !!extendedDimDef.primaryKey,
            aliasMember: extendedDimDef.aliasMember,
            aliasMemberPath: extendedDimDef.aliasMember && extendedDimDef.aliasMemberPath,
            granularities:
              granularitiesObj
                ? Object.entries(granularitiesObj).map(([gName, gDef]: [string, any]) => ({
                  name: gName,
                  title: this.title(cubeTitle, [gName, gDef], true),
                  interval: gDef.interval,
                  offset: gDef.offset,
                  origin: gDef.origin,
                }))
                : undefined,
            order: extendedDimDef.order,
            ...(extendedDimDef.values ? { values: [...extendedDimDef.values] } : {}),
            key: extendedDimDef.keyReference,
            ...(extendedDimDef.links ? { links: extendedDimDef.links.map((link: any) => ({
              name: link.name,
              label: link.label,
              ...(link.dashboard ? { dashboard: typeof link.dashboard === 'function' ? link.dashboard() : link.dashboard } : {}),
              icon: link.icon,
              ...(link.target ? { target: link.target } : {}),
              ...(link.primary ? { primary: true } : {}),
              ...(link.params && Array.isArray(link.params) && link.params.length > 0
                ? { params: link.params.map((p: any) => (typeof p.key === 'function' ? p.key() : p.key)) }
                : {}),
            })) } : {}),
            ...(extendedDimDef.synthetic ? { synthetic: true } : {}),
          };
        }),
        segments: Object.entries(extendedCube.segments || {}).map((nameToSegment: [string, any]) => {
          const [segmentName, segmentDef] = nameToSegment;
          const extendedSegmentDef = segmentDef as ExtendedCubeSymbolDefinition;
          const segmentVisibility = isCubeVisible ? this.isVisible(extendedSegmentDef, true) : false;
          return {
            name: `${cubeName}.${segmentName}`,
            title: this.title(cubeTitle, nameToSegment, false),
            shortTitle: this.title(cubeTitle, nameToSegment, true),
            description: extendedSegmentDef.description,
            meta: extendedSegmentDef.meta,
            isVisible: segmentVisibility,
            public: segmentVisibility,
          };
        }),
        hierarchies: (extendedCube.evaluatedHierarchies || []).map((it: any) => ({
          ...it,
          public: it.public ?? true,
          name: `${cubeName}.${it.name}`,
        })),
        folders: flatFolders,
        nestedFolders,
      },
    };
  }

  public queriesForContext(contextId: string | null | undefined): TransformedCube[] {
    // return All queries if no context pass
    if (contextId == null || contextId.length === 0) {
      return this.queries;
    }

    const context = (this.contextEvaluator as any).contextDefinitions[contextId];

    // If contextId is wrong
    if (context == null) {
      throw new UserError(`Context ${contextId} doesn't exist`);
    }

    // As for now context works on the cubes level
    return this.queries.filter(
      (query) => context.contextMembers.includes(query.config.name)
    );
  }

  /**
   * @protected
   */
  protected isVisible(symbol: any, defaultValue: boolean): boolean {
    if (symbol.public != null) {
      return symbol.public;
    }

    // TODO: Deprecated, should be removed in the future
    if (symbol.visible != null) {
      return symbol.visible;
    }

    // TODO: Deprecated, should be removed in the futur
    if (symbol.shown != null) {
      return symbol.shown;
    }

    return defaultValue;
  }

  private dimensionDataType(dimensionType: string): string {
    return dimensionType === 'switch' ? 'string' : dimensionType;
  }

  private measureConfig(cubeName: string, cubeTitle: string, nameToMetric: [string, any]): Omit<MeasureConfig, 'isVisible' | 'public'> {
    const [metricName, metricDef] = nameToMetric;
    const extendedMetricDef = metricDef as ExtendedCubeSymbolDefinition;
    const name = `${cubeName}.${metricName}`;

    // Support both old 'drillMemberReferences' and new 'drillMembers' keys
    const drillMembers = extendedMetricDef.drillMembers || extendedMetricDef.drillMemberReferences;

    const drillMembersArray: string[] = (drillMembers && this.cubeEvaluator.evaluateReferences(
      cubeName, drillMembers, { originalSorting: true }
    )) || [];

    const type = CubeSymbols.toMemberDataType(extendedMetricDef.type || 'number');
    const isCumulative = extendedMetricDef.cumulative || BaseMeasure.isCumulative(extendedMetricDef);

    const drillMembersGrouped: { measures: string[]; dimensions: string[] } = { measures: [], dimensions: [] };

    for (const member of drillMembersArray) {
      if (this.cubeEvaluator.isMeasure(member)) {
        drillMembersGrouped.measures.push(member);
      } else if (this.cubeEvaluator.isDimension(member)) {
        drillMembersGrouped.dimensions.push(member);
      }
    }

    const format = this.transformMeasureFormat(extendedMetricDef.format);
    const currency = extendedMetricDef.currency?.toUpperCase();
    const drillQueries = (this.drillQueryEvaluator?.drillQueries(name) || [])
      .map(query => drillQueryConfig(query, titleize));

    return {
      name,
      title: this.title(cubeTitle, nameToMetric, false),
      description: extendedMetricDef.description,
      shortTitle: this.title(cubeTitle, nameToMetric, true),
      format,
      formatDescription: this.resolveFormatDescription(format, type, true, currency),
      currency,
      cumulativeTotal: isCumulative,
      cumulative: isCumulative,
      type,
      aggType: extendedMetricDef.aggType || extendedMetricDef.type || '',
      drillMembers: drillMembersArray,
      drillMembersGrouped,
      ...(drillQueries.length ? { drillQueries } : {}),
      aliasMember: extendedMetricDef.aliasMember,
      meta: extendedMetricDef.meta,
      ...(extendedMetricDef.synthetic ? { synthetic: true } : {}),
    };
  }

  private title(cubeTitle: string, nameToDef: [string, any], short: boolean): string {
    const prefix = short ? '' : `${cubeTitle} `;
    const def = nameToDef[1] as ExtendedCubeSymbolDefinition;
    const suffix = def.title || titleize(nameToDef[0]);
    return `${prefix}${suffix}`;
  }

  private transformDimensionFormat({ format: formatOrName, type }: ExtendedCubeSymbolDefinition): DimensionFormat | undefined {
    if (!formatOrName || typeof formatOrName === 'object') {
      return formatOrName;
    }

    // Resolve named numeric formats (abbr, accounting, number_X, percent_X, etc.)
    const resolved = resolveNamedNumericFormat(formatOrName);
    if (resolved) {
      return { type: 'custom-numeric', value: resolved, alias: formatOrName };
    }

    // Existing standard formats stay as-is (breaking change to convert these)
    const standardFormats = ['imageUrl', 'currency', 'percent', 'number', 'id'];
    if (standardFormats.includes(formatOrName)) {
      return formatOrName;
    }

    // Custom time format for time dimensions
    if (type === 'time') {
      return { type: 'custom-time', value: formatOrName };
    }

    // Custom numeric format for number dimensions (raw d3-format specifier)
    if (type === 'number') {
      return { type: 'custom-numeric', value: formatOrName };
    }

    return formatOrName;
  }

  private transformMeasureFormat(formatOrName: string | object | undefined): MeasureFormat | undefined {
    if (!formatOrName) {
      return undefined;
    }

    if (typeof formatOrName === 'object') {
      // The format SQL itself is not exposed; other objects come from view include overrides
      return 'sql' in formatOrName ? { type: 'sql' } : formatOrName as MeasureFormat;
    }

    // Resolve named numeric formats (abbr, accounting, number_X, percent_X, etc.)
    const resolved = resolveNamedNumericFormat(formatOrName);
    if (resolved) {
      return { type: 'custom-numeric', value: resolved, alias: formatOrName };
    }

    // Existing standard formats stay as-is (breaking change to convert these)
    const standardFormats = ['percent', 'currency', 'number'];
    if (standardFormats.includes(formatOrName)) {
      return formatOrName;
    }

    // Custom numeric format (raw d3-format specifier)
    return { type: 'custom-numeric', value: formatOrName };
  }

  /**
   * Resolves a format into a FormatDescription.
   * - Measures: returned for all types except string, boolean, and time.
   * - Dimensions: returned only for number type.
   */
  private resolveFormatDescription(
    format: MeasureFormat | DimensionFormat | undefined,
    type: string,
    isMeasure: boolean,
    currency?: string,
  ): FormatDescription | undefined {
    if (isMeasure) {
      if (EXCLUDED_MEASURE_TYPES.has(type)) {
        return undefined;
      }
    } else if (type !== 'number') {
      return undefined;
    }

    // A dynamic format has no single specifier
    if (format && typeof format === 'object' && format.type === 'sql') {
      return undefined;
    }

    let desc: FormatDescription;

    if (format && typeof format === 'object' && format.type === 'custom-numeric') {
      desc = {
        name: format.alias || 'custom',
        specifier: format.value,
      };
    } else if (typeof format === 'string' && STANDARD_FORMAT_SPECIFIERS[format]) {
      desc = { ...STANDARD_FORMAT_SPECIFIERS[format] };
    } else {
      desc = { ...DEFAULT_FORMAT_SPECIFIER };
    }

    if (currency) {
      desc.currency = currency;
    }

    return desc;
  }
}
