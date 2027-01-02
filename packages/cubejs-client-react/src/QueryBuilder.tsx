import React from 'react';
import { clone, equals, indexBy, pick, prop, uniq, uniqBy } from 'ramda';
import {
  defaultHeuristics,
  defaultOrder,
  flattenFilters,
  getQueryMembers,
  isQueryPresent,
  moveItemInArray,
  movePivotItem,
  validateQuery,
  ResultSet,
  removeEmptyQueryFields
} from '@cubejs-client/core';
import type {
  CubeApi,
  CubeMember,
  DryRunResponse,
  Meta,
  NotFoundMember,
  PivotConfig,
  PivotQuery,
  Query,
  QueryOrder,
  RequestError,
  TCubeDimension,
  TCubeMeasure,
  TCubeSegment,
  TDefaultHeuristicsState,
  TOrderMember,
} from '@cubejs-client/core';

import QueryRenderer from './QueryRenderer';
import CubeContext from './CubeContext';
import { removeEmpty } from './utils';
import type {
  AvailableCube,
  AvailableMembers,
  ChartType,
  CubeContextProps,
  FilterUpdateInput,
  GranularityOption,
  IndexedDimension,
  IndexedMeasure,
  IndexedSegment,
  MemberUpdater,
  MemberUpdaterFactory,
  MetaErrorSource,
  MutexObj,
  PivotConfigUpdaterArgs,
  QueryBuilderInternalState,
  QueryBuilderProps,
  QueryBuilderRenderProps,
  QueryBuilderState,
  QueryBuilderStateUpdate,
  QueryMemberType,
  QueryRendererRenderProps,
  ResolvedFilter,
  ResolveMemberArgs,
  ResolvedTimeDimension,
  TimeDimensionComparisonUpdateFields,
  TimeDimensionRangedUpdateFields,
  TimeDimensionUpdateInput,
  TimeDimensionWithExtraFields,
} from './types';

// A change to any of these query fields can change the dry run response
const DRY_RUN_QUERY_FIELDS: (keyof Query)[] = ['measures', 'dimensions', 'timeDimensions', 'segments', 'filters'];

const MEMBER_ARRAYS = ['measures', 'dimensions', 'segments', 'timeDimensions', 'filters'] as const;

type MemberArrayType = typeof MEMBER_ARRAYS[number];

// What a member of a query array is about: heuristics may change a time dimension's
// granularity, but not its dimension
const memberKey = (member: unknown): string => {
  if (typeof member === 'string') {
    return member;
  }

  const { dimension, member: name, operator } = (member || {}) as Record<string, unknown>;
  return dimension || name ? `${dimension || name}:${operator || ''}` : JSON.stringify(member);
};

// Finds `member` in a rewritten array: an equal member, or else the only one with its key
const findMember = (members: unknown[], member: unknown): number => {
  const equal = members.findIndex((m) => equals(m, member));
  if (equal !== -1) {
    return equal;
  }

  const sameKey = members.flatMap((m, i) => (memberKey(m) === memberKey(member) ? [i] : []));
  return sameKey.length === 1 ? sameKey[0] : -1;
};

const granularities: GranularityOption[] = [
  { name: undefined, title: 'w/o grouping' },
  { name: 'second', title: 'Second' },
  { name: 'minute', title: 'Minute' },
  { name: 'hour', title: 'Hour' },
  { name: 'day', title: 'Day' },
  { name: 'week', title: 'Week' },
  { name: 'month', title: 'Month' },
  { name: 'quarter', title: 'Quarter' },
  { name: 'year', title: 'Year' },
];

// The built-in granularities, then the custom ones of the dimension. A custom
// granularity that overrides a built-in one has the same name, so it's listed once.
function granularitiesOf(dimension: TCubeDimension): GranularityOption[] {
  const custom = (dimension.type === 'time' && dimension.granularities) || [];

  return [
    ...granularities,
    ...custom.filter(({ name }) => !granularities.some((g) => g.name === name)),
  ];
}

/**
 * `<QueryBuilder />` is used to build interactive analytics query builders. It abstracts state management and API calls to Cube Backend. It uses render prop technique and doesn’t render anything itself, but calls the render function instead.
 *
 * **Example**
 *
 * [Open in CodeSandbox](https://codesandbox.io/s/z6r7qj8wm)
 * ```js
 * import React from 'react';
 * import ReactDOM from 'react-dom';
 * import { Layout, Divider, Empty, Select } from 'antd';
 * import { QueryBuilder } from '@cubejs-client/react';
 * import cube from '@cubejs-client/core';
 * import 'antd/dist/antd.css';
 *
 * import ChartRenderer from './ChartRenderer';
 *
 * const cubeApi = cube('YOUR-CUBE-API-TOKEN', {
 *   apiUrl: 'http://localhost:4000/cubejs-api/v1',
 * });
 *
 * const App = () => (
 *   <QueryBuilder
 *     query={{
 *       timeDimensions: [
 *         {
 *           dimension: 'LineItems.createdAt',
 *           granularity: 'month',
 *         },
 *       ],
 *     }}
 *     cubeApi={cubeApi}
 *     render={({ resultSet, measures, availableMeasures, updateMeasures }) => (
 *       <Layout.Content style={{ padding: '20px' }}>
 *         <Select
 *           mode="multiple"
 *           style={{ width: '100%' }}
 *           placeholder="Please select"
 *           onSelect={(measure) => updateMeasures.add(measure)}
 *           onDeselect={(measure) => updateMeasures.remove(measure)}
 *         >
 *           {availableMeasures.map((measure) => (
 *             <Select.Option key={measure.name} value={measure}>
 *               {measure.title}
 *             </Select.Option>
 *           ))}
 *         </Select>
 *         <Divider />
 *         {measures.length > 0 ? (
 *           <ChartRenderer resultSet={resultSet} />
 *         ) : (
 *           <Empty description="Select measure or dimension to get started" />
 *         )}
 *       </Layout.Content>
 *     )}
 *   />
 * );
 *
 * const rootElement = document.getElementById("root");
 * ReactDOM.render(<App />, rootElement);
 * ```
 * @stickyTypes QueryBuilderProps, QueryBuilderRenderProps, QueryBuilderState
 * @noInheritDoc
 * @order 2
 */
export default class QueryBuilder extends React.Component<QueryBuilderProps, QueryBuilderInternalState> {
  static contextType = CubeContext;

  context!: React.ContextType<typeof CubeContext>;

  static defaultProps = {
    cubeApi: null,
    stateChangeHeuristics: null,
    disableHeuristics: false,
    render: null,
    wrapWithQueryRenderer: true,
    defaultChartType: 'line',
    defaultQuery: {},
    initialVizState: null,
    onVizStateChanged: null,

    // deprecated
    query: null,
    setQuery: null,
    vizState: null,
    setVizState: null,
  };

  // This is an anti-pattern, only kept for backward compatibility
  // https://reactjs.org/blog/2018/06/07/you-probably-dont-need-derived-state.html#anti-pattern-unconditionally-copying-props-to-state
  static getDerivedStateFromProps(props: QueryBuilderProps, state: QueryBuilderInternalState) {
    if (props.query || props.vizState) {
      const nextState = {
        ...state,
        ...(props.vizState || {}),
      };

      if (Array.isArray(props.query)) {
        throw new Error('Array of queries is not supported.');
      }

      return {
        ...nextState,
        query: {
          ...nextState.query,
          ...(props.query || {}),
        },
      };
    }
    return null;
  }

  static resolveMember(
    type: QueryMemberType,
    { meta, query }: ResolveMemberArgs
  ): unknown[] {
    if (!meta) {
      return [];
    }

    if (Array.isArray(query)) {
      return query.reduce<unknown[]>(
        (memo, currentQuery) => memo.concat(
          QueryBuilder.resolveMember(type, {
            meta,
            query: currentQuery,
          })
        ),
        []
      );
    }

    if (type === 'timeDimensions') {
      return (query.timeDimensions || []).map((m, index) => {
        const dimension = meta.resolveMember(m.dimension, 'dimensions') as TCubeDimension;

        return {
          ...m,
          dimension: {
            ...dimension,
            granularities: granularitiesOf(dimension),
          },
          index,
        };
      });
    }

    return (query[type] || []).map((m, index) => ({
      index,
      ...(meta.resolveMember(m, type) as CubeMember),
    }));
  }

  constructor(props: QueryBuilderProps) {
    super(props);

    this.state = {
      query: (props.defaultQuery || props.query) as Query,
      chartType: props.defaultChartType,
      validatedQuery: props.query, // deprecated, validatedQuery should not be set until after dry-run for safety
      missingMembers: [],
      // todo: rename to `isMetaReady`
      isFetchingMeta: true,
      dryRunResponse: null,
      ...props.vizState, // deprecated
      ...props.initialVizState,
    };

    this.mutexObj = {};
    this.orderMembersOrderKeys = [];
  }

  async componentDidMount() {
    this.prevContext = this.context;
    await this.fetchMeta();
  }

  async componentDidUpdate(prevProps: QueryBuilderProps) {
    const { schemaVersion, onSchemaChange } = this.props;
    const { meta } = this.state;

    if (this.prevContext?.cubeApi !== this.context?.cubeApi) {
      this.prevContext = this.context;
      await this.fetchMeta();
    }

    if (prevProps.schemaVersion !== schemaVersion) {
      try {
        const newMeta = await this.cubeApi().meta();
        if (!equals(newMeta, meta) && typeof onSchemaChange === 'function') {
          onSchemaChange({
            schemaVersion: schemaVersion as number,
            refresh: async () => {
              await this.fetchMeta();
            },
          });
        }
      } catch (error) {
        // eslint-disable-next-line
        this.setState({ metaError: error as Error });
      }
    }
  }

  // These sit after the lifecycle methods because `react/sort-comp` sorts
  // TypeScript field declarations into `everything-else`, which the configured
  // order puts after `lifecycle`. Runtime is unaffected: field initializers run
  // right after `super()`, so the constructor's assignments still win.
  private mutexObj: MutexObj;

  private orderMembersOrderKeys: string[];

  private prevContext?: CubeContextProps;

  // The updates `setState` hasn't applied yet. React applies them later, so
  // `this.state` lags behind while one event handler calls several updaters.
  protected pendingUpdate: QueryBuilderStateUpdate | null = null;

  // Where each member of the rendered query (`this.state.query`) sits now, once
  // updates since that render removed members. `null` marks a removed member, and
  // `byKey` an array that something other than a member updater rewrote.
  protected memberPositions: {
    query: Query | null,
    byType: Partial<Record<MemberArrayType, (number | null)[] | 'byKey'>>,
  } = { query: null, byType: {} };

  // The change the running member updater asks for, checked against what the update did
  protected memberChange: { memberType: MemberArrayType, members: unknown[], removed?: number } | null = null;

  // The order heuristics set until the dry run returns the server's order, see `defaultHeuristics`
  protected heuristicOrder: Query['order'] | null = null;

  // Counts `updateVizState` calls, so that a superseded call can drop its dry run
  protected vizStateVersion = 0;

  // Set while the latest update's dry run runs. Superseded updates leave it to the latest one.
  protected isDryRunInFlight = false;

  fetchMeta = async () => {
    if (!this.cubeApi()) {
      return;
    }

    let meta: Meta | undefined;
    let metaError: MetaErrorSource | null = null;
    let richMetaError: Error | null = null;
    let metaErrorStack: string | null = null;

    try {
      this.setState({ isFetchingMeta: true });
      meta = await this.cubeApi().meta();
    } catch (error) {
      const requestError = error as RequestError;

      metaError = requestError.response?.plainError || requestError;
      richMetaError = requestError;
      metaErrorStack = requestError.response?.stack?.replace(requestError.message || '', '') || '';
    }

    this.setState(
      {
        meta,
        metaError: metaError ? new Error(metaError.message || metaError.toString()) : null,
        richMetaError,
        metaErrorStack,
        isFetchingMeta: false,
      },
      () => {
        // Run update query to force viz state update
        // This will catch any new missing members, and also validate the query against the new meta
        this.updateQuery({});
      }
    );
  };

  cubeApi(): CubeApi {
    const { cubeApi } = this.props;
    // eslint-disable-next-line react/destructuring-assignment
    return cubeApi || (this.context && this.context.cubeApi);
  }

  getMissingMembers(query: Query, meta?: Meta) {
    if (!meta) {
      return [];
    }

    return getQueryMembers(query)
      .map((member) => {
        const resolvedMember = meta.resolveMember(member, ['measures', 'dimensions', 'segments']) as NotFoundMember;
        if (resolvedMember.error) {
          return member;
        }
        return false;
      })
      .filter(Boolean) as string[];
  }

  // Updaters build on this, not on `this.state`, so that calls in a row all apply
  protected latestState(): QueryBuilderInternalState {
    return this.pendingUpdate
      ? { ...this.state, ...this.pendingUpdate } as QueryBuilderInternalState
      : this.state;
  }

  protected setPendingState(update: QueryBuilderStateUpdate, callback?: () => void) {
    const pendingUpdate = { ...this.pendingUpdate, ...update };
    this.pendingUpdate = pendingUpdate;

    this.setState(update as QueryBuilderInternalState, () => {
      if (this.pendingUpdate === pendingUpdate) {
        this.pendingUpdate = null;
      }
      callback?.();
    });
  }

  protected memberPositionsOf(memberType: MemberArrayType) {
    if (this.memberPositions.query !== this.state.query) {
      this.memberPositions = { query: this.state.query, byType: {} };
    }

    const rendered = (this.state.query[memberType] || []) as unknown[];
    return this.memberPositions.byType[memberType] || rendered.map((_, i) => i);
  }

  // Where the member at `index` of the rendered query sits in the latest query
  protected currentMemberIndex(memberType: MemberArrayType, index: number): number | null {
    const positions = this.memberPositionsOf(memberType);

    if (positions === 'byKey') {
      const rendered = (this.state.query[memberType] || []) as unknown[];
      const latest = (this.latestState().query[memberType] || []) as unknown[];
      const position = index in rendered ? findMember(latest, rendered[index]) : -1;

      return position === -1 ? null : position;
    }

    return index < positions.length ? positions[index] : index;
  }

  // Keeps `memberPositions` in line with what an update did to each member array
  protected trackMemberPositions(change: typeof this.memberChange, previousQuery: Query, nextQuery: Query) {
    MEMBER_ARRAYS.forEach((memberType) => {
      const previous = (previousQuery[memberType] || []) as unknown[];
      const next = (nextQuery[memberType] || []) as unknown[];
      const positions = this.memberPositionsOf(memberType);

      if (change?.memberType === memberType && equals(next, change.members)) {
        const { removed } = change;
        if (removed !== undefined && positions !== 'byKey') {
          this.memberPositions.byType[memberType] = positions.map((position) => {
            if (position === null || position === removed) {
              return null;
            }
            return position > removed ? position - 1 : position;
          });
        }
      } else if (!equals(previous, next)) {
        this.memberPositions.byType[memberType] = 'byKey';
      }
    });
  }

  protected getOrderMembers(
    query: Query,
    measures: IndexedMeasure[],
    dimensions: IndexedDimension[],
    timeDimensions: ResolvedTimeDimension[]
  ): TOrderMember[] {
    const activeOrder = Array.isArray(query.order) ? Object.fromEntries(query.order) : query.order;
    const members = [
      ...measures,
      ...dimensions,
      ...timeDimensions.map(({ dimension }) => dimension)
    ];

    let orderMembers = uniqBy(prop('id'), [
      // uniqBy prefers first, so these will only be added if not already in the query
      ...members.map(({ name, title }) => ({ id: name, title, order: activeOrder?.[name] || 'none' })),
    ]);

    const keys = new Set(this.orderMembersOrderKeys);
    if (orderMembers.length !== keys.size || orderMembers.some(({ id }) => !keys.has(id))) {
      this.orderMembersOrderKeys = orderMembers.map(({ id }) => id);
    }

    if (this.orderMembersOrderKeys.length) {
      // Preserve order until the members change or manually re-ordered
      // This is needed so that when an order member becomes active, it doesn't jump to the top of the list
      orderMembers = (this.orderMembersOrderKeys || [])
        .map((id) => orderMembers.find((member) => member.id === id))
        .filter(Boolean) as TOrderMember[];
    }

    return orderMembers;
  }

  protected getLatestOrderMembers(): TOrderMember[] {
    const state = this.latestState();

    return this.getOrderMembers(
      state.query,
      QueryBuilder.resolveMember('measures', state) as IndexedMeasure[],
      QueryBuilder.resolveMember('dimensions', state) as IndexedDimension[],
      QueryBuilder.resolveMember('timeDimensions', state) as ResolvedTimeDimension[]
    );
  }

  isQueryPresent() {
    const { query } = this.state;
    return QueryRenderer.isQueryPresent(query);
  }

  prepareRenderProps(queryRendererProps?: QueryRendererRenderProps): QueryBuilderRenderProps {
    const getName = (member: unknown) => (member as CubeMember).name;

    const toTimeDimension = (member: TimeDimensionUpdateInput) => {
      const rangeSelection = member.compareDateRange
        ? { compareDateRange: member.compareDateRange }
        : { dateRange: member.dateRange };

      return removeEmpty({
        dimension: member.dimension.name,
        granularity: member.granularity,
        ...rangeSelection,
      });
    };

    const toFilter = ({ member, dimension, operator, values }: FilterUpdateInput) => {
      // Editing a resolved filter can supply a new dimension alongside the previous member name.
      const memberName = typeof member === 'string'
        ? dimension?.name || member
        : member?.name || dimension?.name;

      return {
        member: memberName,
        operator,
        ...(['set', 'notSet'].includes(operator) ? {} : { values }),
      };
    };

    const updateMembers = (memberType: MemberArrayType, members: unknown[], removed?: number) => {
      this.memberChange = { memberType, members, removed };
      this.updateQuery({ [memberType]: members } as Query);
    };

    const updateMethods: MemberUpdaterFactory = (memberType, toQuery = getName) => ({
      add: (member) => {
        const { query } = this.latestState();
        updateMembers(memberType, ((query[memberType] || []) as unknown[]).concat(toQuery(member)));
      },
      // `member.index` points into the query of the render that passed the member,
      // and an earlier call in the same handler may have moved the member since
      remove: (member) => {
        const index = this.currentMemberIndex(memberType, member.index);
        if (index === null) {
          return;
        }

        const { query } = this.latestState();
        updateMembers(memberType, ((query[memberType] || []) as unknown[]).filter((_, i) => i !== index), index);
      },
      update: (member, updateWith) => {
        const index = this.currentMemberIndex(memberType, member.index);
        if (index === null) {
          return;
        }

        const { query } = this.latestState();
        const members = ((query[memberType] || []) as unknown[]).concat([]);
        members.splice(index, 1, toQuery(updateWith));
        updateMembers(memberType, members);
      },
    });

    const {
      meta,
      metaError,
      richMetaError,
      query,
      queryError,
      chartType,
      pivotConfig,
      validatedQuery,
      missingMembers,
      isFetchingMeta,
      dryRunResponse,
      metaErrorStack
    } = this.state;

    const flatFilters = uniqBy((filter) => `${prop('member', filter)}${prop('operator', filter)}`,
      flattenFilters((meta && query.filters) || []).map((filter) => ({
        ...filter,
        member: filter.member || filter.dimension,
      })));

    const filters: ResolvedFilter[] = flatFilters.map((m, i) => ({
      ...m,
      dimension: meta!.resolveMember(
        m.member || m.dimension!,
        ['dimensions', 'measures']
      ) as TCubeDimension | TCubeMeasure,
      operators: meta!.filterOperatorsForMember(m.member || m.dimension!, ['dimensions', 'measures']),
      index: i,
    }));

    const measures = QueryBuilder.resolveMember('measures', this.state) as IndexedMeasure[];
    const dimensions = QueryBuilder.resolveMember('dimensions', this.state) as IndexedDimension[];
    const timeDimensions = QueryBuilder.resolveMember('timeDimensions', this.state) as ResolvedTimeDimension[];
    const segments: IndexedSegment[] = ((meta && query.segments) || []).map((m, i) => ({
      index: i,
      ...(meta!.resolveMember(m, 'segments') as TCubeSegment),
    }));

    let availableMeasures: TCubeMeasure[] = [];
    let availableDimensions: TCubeDimension[] = [];
    let availableSegments: TCubeSegment[] = [];
    let availableFilterMembers: Array<AvailableCube<TCubeMeasure> | AvailableCube<TCubeDimension>> = [];

    const availableMembers: AvailableMembers = meta?.membersGroupedByCube() || {
      measures: [],
      dimensions: [],
      segments: [],
      timeDimensions: [],
    };

    if (meta) {
      availableMeasures = meta.membersForQuery(query, 'measures') as TCubeMeasure[];
      availableDimensions = meta.membersForQuery(query, 'dimensions') as TCubeDimension[];
      availableSegments = meta.membersForQuery(query, 'segments') as TCubeSegment[];

      const indexedMeasures = indexBy(prop('cubeName'), availableMembers.measures);
      const indexedDimensions = indexBy(prop('cubeName'), availableMembers.dimensions);
      const cubeNames = uniq([...Object.keys(indexedMeasures), ...Object.keys(indexedDimensions)]).sort();

      // Measures and dimensions of a cube are merged into one member list, which
      // the declared type describes as either one or the other
      availableFilterMembers = cubeNames.map((name): AvailableCube<TCubeMeasure | TCubeDimension> => {
        const cube = indexedMeasures[name] || indexedDimensions[name];

        return {
          ...cube,
          members: [
            ...indexedMeasures[name]?.members,
            ...indexedDimensions[name]?.members
          ].sort((a, b) => (a.shortTitle > b.shortTitle ? 1 : -1)),
        };
      }) as Array<AvailableCube<TCubeMeasure> | AvailableCube<TCubeDimension>>;
    }

    const orderMembers = this.getOrderMembers(query, measures, dimensions, timeDimensions);

    return {
      meta,
      metaError,
      richMetaError,
      metaErrorStack,
      query,
      error: queryError, // Match same name as QueryRenderer prop
      validatedQuery: validatedQuery as Query,
      isQueryPresent: this.isQueryPresent(),
      chartType,
      measures,
      dimensions,
      // The declared granularity options require a `name`, which the
      // "w/o grouping" option leaves out
      timeDimensions: timeDimensions as (TimeDimensionWithExtraFields & { index: number })[],
      segments,
      filters,
      orderMembers,
      availableMeasures,
      availableDimensions,
      availableTimeDimensions: availableDimensions.filter((m) => m.type === 'time'),
      availableSegments,
      availableMembers,
      availableFilterMembers,
      updateQuery: (queryUpdate) => this.updateQuery(queryUpdate),
      updateMeasures: updateMethods<TCubeMeasure>('measures'),
      updateDimensions: updateMethods<TCubeDimension>('dimensions'),
      updateSegments: updateMethods<TCubeSegment>('segments'),
      updateTimeDimensions: updateMethods<TimeDimensionUpdateInput>('timeDimensions', toTimeDimension) as
        MemberUpdater<TimeDimensionRangedUpdateFields | TimeDimensionComparisonUpdateFields>,
      updateFilters: updateMethods('filters', toFilter),
      updateChartType: (newChartType: ChartType) => this.updateVizState({ chartType: newChartType }),
      updateOrder: {
        set: (memberId: string, newOrder: QueryOrder | 'none' = 'asc') => {
          this.updateQuery({
            order: this.getLatestOrderMembers()
              .map((orderMember) => ({
                ...orderMember,
                order: orderMember.id === memberId ? newOrder : orderMember.order,
              }))
              .reduce<[string, QueryOrder][]>(
                (acc, { id, order }) => (order !== 'none' ? [...acc, [id, order]] : acc),
                []
              ),
          });
        },
        update: (order) => {
          this.updateQuery({
            order,
          });
        },
        reorder: (sourceIndex: number, destinationIndex: number) => {
          if (sourceIndex == null || destinationIndex == null) {
            return;
          }

          // The indexes point into the rendered list, which earlier calls may have changed
          const latestOrderMembers = this.getLatestOrderMembers();
          const latestIndex = (index: number) => latestOrderMembers.findIndex(
            ({ id }) => id === orderMembers[index]?.id
          );
          const from = latestIndex(sourceIndex);
          if (from === -1) {
            return;
          }

          const to = latestIndex(destinationIndex);
          const nextArray = moveItemInArray(
            latestOrderMembers,
            from,
            to === -1 ? Math.min(destinationIndex, latestOrderMembers.length - 1) : to
          );
          this.orderMembersOrderKeys = nextArray.map(({ id }) => id);

          this.updateQuery({
            order: nextArray.reduce<[string, QueryOrder][]>(
              (acc, { id, order }) => (order !== 'none' ? [...acc, [id, order]] : acc),
              []
            ),
          });
        },
      },
      pivotConfig,
      updatePivotConfig: {
        moveItem: ({ sourceIndex, destinationIndex, sourceAxis, destinationAxis }: PivotConfigUpdaterArgs) => {
          // The indexes point into the rendered axes, which earlier calls may have changed
          const latestPivotConfig = this.latestState().pivotConfig as PivotConfig;
          const renderedAxis = (axis: 'x' | 'y') => pivotConfig?.[axis] || [];
          const latestAxis = (axis: 'x' | 'y') => latestPivotConfig?.[axis] || [];

          const from = latestAxis(sourceAxis).indexOf(renderedAxis(sourceAxis)[sourceIndex]);
          if (from === -1) {
            return;
          }

          const to = latestAxis(destinationAxis).indexOf(renderedAxis(destinationAxis)[destinationIndex]);

          this.updateVizState({
            pivotConfig: movePivotItem(
              latestPivotConfig,
              from,
              to === -1 ? Math.min(destinationIndex, latestAxis(destinationAxis).length) : to,
              sourceAxis,
              destinationAxis
            ),
          });
        },
        update: (config) => {
          const { limit } = config;
          const latest = this.latestState();

          this.updateVizState({
            pivotConfig: {
              ...latest.pivotConfig,
              ...config,
            },
            ...(limit ? { query: { ...latest.query, limit } } : null),
          });
        },
      },
      missingMembers,
      refresh: this.fetchMeta,
      isFetchingMeta,
      dryRunResponse: dryRunResponse as DryRunResponse | undefined,
      ...queryRendererProps,
    };
  }

  updateQuery(queryUpdate: Query) {
    const { query } = this.latestState();

    this.updateVizState({
      query: removeEmptyQueryFields({
        ...query,
        ...queryUpdate,
      }),
    });
  }

  async updateVizState(state: QueryBuilderStateUpdate) {
    const { setQuery, setVizState } = this.props;
    const { query: stateQuery, pivotConfig: statePivotConfig, chartType, meta } = this.latestState();
    const { memberChange } = this;
    this.memberChange = null;
    this.vizStateVersion += 1;
    const version = this.vizStateVersion;

    const finalState = this.applyStateChangeHeuristics(state);
    if (!finalState.query) {
      finalState.query = { ...stateQuery };
    }

    let vizStateSent: QueryBuilderState | null = null;
    const handleVizStateChange = (currentState: QueryBuilderStateUpdate) => {
      const { onVizStateChanged } = this.props;
      if (onVizStateChanged) {
        const newVizState = pick(['chartType', 'pivotConfig', 'query'], currentState) as QueryBuilderState;
        // Don't run callbacks more than once unless the viz state has changed since last time
        if (!vizStateSent || !equals(vizStateSent, newVizState)) {
          onVizStateChanged(newVizState);
          // use clone to make sure we don't save object references
          vizStateSent = clone(newVizState);
        }
      }
    };

    // deprecated, setters replaced by onVizStateChanged
    const runSetters = (currentState: QueryBuilderStateUpdate) => {
      if (setVizState) {
        setVizState(pick(['chartType', 'pivotConfig', 'query'], currentState) as QueryBuilderState);
      }
      if (currentState.query && setQuery) {
        setQuery(currentState.query);
      }
    };

    this.trackMemberPositions(memberChange, stateQuery, finalState.query);

    if (finalState.shouldApplyHeuristicOrder) {
      finalState.query.order = defaultOrder(finalState.query);
      this.heuristicOrder = finalState.query.order;
    }

    finalState.pivotConfig = ResultSet.getNormalizedPivotConfig(
      finalState.query as PivotQuery,
      (finalState.pivotConfig !== undefined ? finalState.pivotConfig : statePivotConfig) as PivotConfig | undefined
    );

    finalState.missingMembers = this.getMissingMembers(finalState.query, meta);
    finalState.chartType = finalState.chartType || state.chartType || chartType;

    // deprecated
    runSetters({
      ...state,
      query: finalState.query,
    });

    // Update optimistically so that UI does not stutter
    this.setPendingState({
      ...finalState,
      queryError: null,
    });

    handleVizStateChange(finalState);

    // An in-flight dry run belongs to an older call, which will drop its result
    const shouldFetchDryRun = this.isDryRunInFlight || !equals(
      pick(DRY_RUN_QUERY_FIELDS, stateQuery),
      pick(DRY_RUN_QUERY_FIELDS, finalState.query)
    );

    if (shouldFetchDryRun && isQueryPresent(finalState.query) && finalState.missingMembers.length === 0) {
      this.isDryRunInFlight = true;

      try {
        const response = await this.cubeApi().dryRun(finalState.query, {
          mutexObj: this.mutexObj,
        });

        if (version !== this.vizStateVersion) {
          return;
        }

        // A superseded update may have set the order, which waits for the server's order unless changed since
        if (this.heuristicOrder && equals(finalState.query.order, this.heuristicOrder)) {
          finalState.query.order = (response.queryOrder || []).reduce((memo, current) => ({ ...memo, ...current }), {});
        }

        finalState.pivotConfig = ResultSet.getNormalizedPivotConfig(response.pivotQuery, finalState.pivotConfig);
        finalState.validatedQuery = this.validatedQuery(finalState);
        finalState.dryRunResponse = response;

        // deprecated
        if (isQueryPresent(stateQuery)) {
          runSetters({
            ...this.latestState(),
            ...finalState,
          });
        }
      } catch (error) {
        if (version !== this.vizStateVersion) {
          return;
        }

        const requestError = error as RequestError;

        this.setPendingState({
          queryError: new Error(requestError.response?.plainError || requestError.message),
          richQueryError: new Error(requestError.message || requestError.toString())
        });
      }
    }

    this.isDryRunInFlight = false;
    this.heuristicOrder = null;
    this.setPendingState(finalState, () => handleVizStateChange(this.state));
  }

  validatedQuery(state?: QueryBuilderStateUpdate) {
    const { query } = state || this.state;

    return validateQuery(query);
  }

  defaultHeuristics(newState: QueryBuilderStateUpdate): QueryBuilderStateUpdate {
    const { query, sessionGranularity, meta } = this.latestState();

    return defaultHeuristics(newState as TDefaultHeuristicsState, query, {
      meta: meta as Meta,
      sessionGranularity: sessionGranularity || 'day',
    }) as QueryBuilderStateUpdate;
  }

  applyStateChangeHeuristics(newState: QueryBuilderStateUpdate): QueryBuilderStateUpdate {
    const { stateChangeHeuristics, disableHeuristics } = this.props;
    if (disableHeuristics) {
      return newState;
    }
    return (stateChangeHeuristics && stateChangeHeuristics(this.latestState(), newState))
      || this.defaultHeuristics(newState);
  }

  render() {
    const { query } = this.state;
    const { cubeApi, render, wrapWithQueryRenderer } = this.props;

    if (wrapWithQueryRenderer) {
      return (
        <QueryRenderer
          query={query}
          cubeApi={cubeApi}
          resetResultSetOnChange={false}
          render={(queryRendererProps) => {
            if (render) {
              return render(this.prepareRenderProps(queryRendererProps));
            }
            return null;
          }}
        />
      );
    } else {
      if (render) {
        return render(this.prepareRenderProps());
      }
      return null;
    }
  }
}
