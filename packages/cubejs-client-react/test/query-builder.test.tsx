import React, { act } from 'react';
import { createRoot } from 'react-dom/client';
import type { Root } from 'react-dom/client';
import { Meta } from '@cubejs-client/core';
import type { Query } from '@cubejs-client/core';

import QueryBuilder from '../src/QueryBuilder';
import type { QueryBuilderProps, QueryBuilderRenderProps } from '../src/types';

(globalThis as typeof globalThis & { IS_REACT_ACT_ENVIRONMENT: boolean })
  .IS_REACT_ACT_ENVIRONMENT = true;

const member = (name: string, type: string) => ({
  name: `Orders.${name}`,
  title: `Orders ${name}`,
  shortTitle: name,
  type,
  isVisible: true,
  public: true,
});

const meta = new Meta({
  cubes: [{
    name: 'Orders',
    title: 'Orders',
    type: 'cube',
    public: true,
    isVisible: true,
    measures: ['count', 'amount', 'total', 'average'].map((name) => ({
      ...member(name, 'number'),
      aggType: 'count',
      drillMembers: [],
      drillMembersGrouped: { measures: [], dimensions: [] },
    })),
    dimensions: [
      member('status', 'string'),
      member('city', 'string'),
      member('createdAt', 'time'),
      member('updatedAt', 'time'),
    ],
    segments: [],
  }],
} as any);

const dryRunResponse = (query: Query) => ({
  queryType: 'regularQuery',
  normalizedQueries: [query],
  pivotQuery: { ...query, queryType: 'regularQuery' },
  queryOrder: [],
});

const tick = (ms = 0) => new Promise((resolve) => { setTimeout(resolve, ms); });

describe('QueryBuilder updaters', () => {
  let root: Root;
  let props: QueryBuilderRenderProps;
  let cubeApi: { meta: jest.Mock; dryRun: jest.Mock };

  const defaultQuery: Query = {
    measures: ['Orders.count', 'Orders.amount', 'Orders.total'],
    dimensions: ['Orders.status'],
  };

  async function renderBuilder(extraProps: Partial<QueryBuilderProps> = {}) {
    await act(async () => {
      root.render(
        <QueryBuilder
          cubeApi={cubeApi as any}
          disableHeuristics
          wrapWithQueryRenderer={false}
          defaultQuery={defaultQuery}
          render={(renderProps) => {
            props = renderProps;
            return null;
          }}
          {...extraProps}
        />
      );
    });
  }

  beforeEach(() => {
    cubeApi = {
      meta: jest.fn(async () => meta),
      dryRun: jest.fn(async (query: Query) => dryRunResponse(query)),
    };
    root = createRoot(document.createElement('div'));
  });

  afterEach(() => {
    act(() => root.unmount());
  });

  it('applies remove for every measure called in one handler', async () => {
    await renderBuilder();
    expect(props.measures).toHaveLength(3);

    await act(async () => {
      props.measures.forEach((measure) => props.updateMeasures.remove(measure));
    });

    expect(props.query).toEqual({ dimensions: ['Orders.status'] });
  });

  it('removes the members a render passed, even after an earlier call shifts them', async () => {
    await renderBuilder();

    await act(async () => {
      props.updateMeasures.remove(props.measures[0]);
      props.updateMeasures.remove(props.measures[1]);
    });

    expect(props.query.measures).toEqual(['Orders.total']);
  });

  it('updates the members a render passed, even after an earlier call shifts them', async () => {
    await renderBuilder();

    await act(async () => {
      props.updateMeasures.remove(props.measures[0]);
      props.updateMeasures.update(props.measures[2], { name: 'Orders.average' } as any);
    });

    expect(props.query.measures).toEqual(['Orders.amount', 'Orders.average']);
  });

  it('applies the last of two updates to one member in one handler', async () => {
    await renderBuilder();

    await act(async () => {
      props.updateMeasures.update(props.measures[1], { name: 'Orders.average' } as any);
      props.updateMeasures.update(props.measures[1], { name: 'Orders.count' } as any);
    });

    expect(props.query.measures).toEqual(['Orders.count', 'Orders.count', 'Orders.total']);
  });

  it('removes a member that a heuristic changed earlier in the same handler', async () => {
    await renderBuilder({
      disableHeuristics: false,
      defaultQuery: {
        measures: ['Orders.count'],
        dimensions: ['Orders.status'],
        timeDimensions: [{ dimension: 'Orders.createdAt', dateRange: 'last 7 days' }],
      },
    });

    await act(async () => {
      // Removing the last dimension makes the heuristics add a granularity to the time dimension
      props.updateDimensions.remove(props.dimensions[0]);
      props.updateTimeDimensions.remove(props.timeDimensions[0]);
    });

    expect(props.query.dimensions).toBeUndefined();
    expect(props.query.timeDimensions).toBeUndefined();
  });

  it('leaves a member a heuristic dropped earlier in the same handler alone', async () => {
    await renderBuilder({
      disableHeuristics: false,
      defaultQuery: {
        measures: ['Orders.count'],
        timeDimensions: [
          { dimension: 'Orders.updatedAt', granularity: 'month' },
          { dimension: 'Orders.createdAt', granularity: 'day' },
        ],
      },
    });

    await act(async () => {
      // Swapping the only measure makes the heuristics replace the time dimensions
      props.updateMeasures.update(props.measures[0], { name: 'Orders.amount' } as any);
      props.updateTimeDimensions.remove(props.timeDimensions[0]);
    });

    expect(props.query.measures).toEqual(['Orders.amount']);
    expect(props.query.timeDimensions).toEqual([{ dimension: 'Orders.createdAt', granularity: 'month' }]);
  });

  it('removes a member that updateQuery moved earlier in the same handler', async () => {
    await renderBuilder();

    await act(async () => {
      props.updateQuery({ measures: ['Orders.total', 'Orders.amount', 'Orders.count'] });
      props.updateMeasures.remove(props.measures[0]);
    });

    expect(props.query.measures).toEqual(['Orders.total', 'Orders.amount']);
  });

  it('tells apart members with one dimension in an array rewritten earlier in the same handler', async () => {
    const day = { dimension: 'Orders.createdAt', granularity: 'day' };
    const month = { dimension: 'Orders.createdAt', granularity: 'month' };
    await renderBuilder({ defaultQuery: { measures: ['Orders.count'], timeDimensions: [day, month] } });

    await act(async () => {
      props.updateQuery({ timeDimensions: [month, day] });
      props.updateTimeDimensions.remove(props.timeDimensions[0]);
    });

    expect(props.query.timeDimensions).toEqual([month]);
  });

  it('can remove a member after a custom heuristic vetoed its removal', async () => {
    let veto = true;
    await renderBuilder({
      disableHeuristics: false,
      stateChangeHeuristics: (state, newState) => (veto ? { ...newState, query: state.query } : newState),
    });

    await act(async () => {
      props.updateMeasures.remove(props.measures[0]);
    });
    expect(props.query.measures).toEqual(['Orders.count', 'Orders.amount', 'Orders.total']);

    veto = false;
    await act(async () => {
      props.updateMeasures.remove(props.measures[0]);
    });
    expect(props.query.measures).toEqual(['Orders.amount', 'Orders.total']);
  });

  it('works with updaters kept from an earlier render', async () => {
    await renderBuilder();
    const { updateMeasures } = props;

    await act(async () => {
      props.updateMeasures.remove(props.measures[0]);
    });
    await act(async () => {
      updateMeasures.remove(props.measures[0]);
      updateMeasures.update(props.measures[1], { name: 'Orders.average' } as any);
    });

    expect(props.query.measures).toEqual(['Orders.average']);
  });

  it('applies updaters of different member types called in one handler', async () => {
    await renderBuilder();

    await act(async () => {
      props.updateDimensions.add({ name: 'Orders.city' } as any);
      props.updateMeasures.remove(props.measures[0]);
      props.updateTimeDimensions.add({ dimension: { name: 'Orders.createdAt' }, granularity: 'day' } as any);
    });

    expect(props.query).toEqual({
      measures: ['Orders.amount', 'Orders.total'],
      dimensions: ['Orders.status', 'Orders.city'],
      timeDimensions: [{ dimension: 'Orders.createdAt', granularity: 'day' }],
    });
  });

  it('adds and removes several filters in one handler', async () => {
    await renderBuilder();

    await act(async () => {
      props.updateFilters.add({ member: 'Orders.status', operator: 'equals', values: ['shipped'] } as any);
      props.updateFilters.add({ member: 'Orders.city', operator: 'set' } as any);
    });

    expect(props.query.filters).toEqual([
      { member: 'Orders.status', operator: 'equals', values: ['shipped'] },
      { member: 'Orders.city', operator: 'set' },
    ]);
    expect(props.filters).toHaveLength(2);

    await act(async () => {
      props.filters.forEach((filter) => props.updateFilters.remove(filter));
    });

    expect(props.query.filters).toBeUndefined();
  });

  it('applies updateQuery called twice in one handler', async () => {
    await renderBuilder();

    await act(async () => {
      props.updateQuery({ measures: ['Orders.count'] });
      props.updateQuery({ dimensions: ['Orders.city'] });
    });

    expect(props.query).toEqual({ measures: ['Orders.count'], dimensions: ['Orders.city'] });
  });

  it('applies updateOrder.set called twice in one handler', async () => {
    await renderBuilder();

    await act(async () => {
      props.updateOrder.set('Orders.count', 'desc');
      props.updateOrder.set('Orders.status', 'asc');
    });

    expect(props.query.order).toEqual([['Orders.count', 'desc'], ['Orders.status', 'asc']]);
  });

  it('orders by a measure added earlier in the same handler', async () => {
    await renderBuilder();

    await act(async () => {
      props.updateMeasures.add({ name: 'Orders.average' } as any);
      props.updateOrder.set('Orders.average', 'desc');
    });

    expect(props.query.measures).toEqual(['Orders.count', 'Orders.amount', 'Orders.total', 'Orders.average']);
    expect(props.query.order).toEqual([['Orders.average', 'desc']]);
  });

  it('orders by a dimension that replaced another in the same handler', async () => {
    await renderBuilder();

    await act(async () => {
      props.updateDimensions.remove(props.dimensions[0]);
      props.updateDimensions.add({ name: 'Orders.city' } as any);
      props.updateOrder.set('Orders.city', 'asc');
    });

    expect(props.query.dimensions).toEqual(['Orders.city']);
    expect(props.query.order).toEqual([['Orders.city', 'asc']]);
  });

  it('reorders the members a render passed after an earlier call removed one', async () => {
    await renderBuilder();
    await act(async () => {
      props.updateOrder.set('Orders.amount', 'desc');
      props.updateOrder.set('Orders.status', 'asc');
    });
    expect(props.orderMembers.map(({ id }) => id)).toEqual(['Orders.count', 'Orders.amount', 'Orders.total', 'Orders.status']);

    await act(async () => {
      props.updateMeasures.remove(props.measures[0]);
      // Move `Orders.amount` to where `Orders.status` is
      props.updateOrder.reorder(1, 3);
    });

    expect(props.query.order).toEqual([['Orders.status', 'asc'], ['Orders.amount', 'desc']]);
  });

  it('moves the pivot item a render passed after an earlier call reshaped the axes', async () => {
    await renderBuilder({ defaultQuery: { measures: ['Orders.count'], dimensions: ['Orders.status', 'Orders.city'] } });
    expect(props.pivotConfig).toEqual(expect.objectContaining({ x: ['Orders.status', 'Orders.city'], y: ['measures'] }));

    await act(async () => {
      props.updateDimensions.remove(props.dimensions[0]);
      props.updatePivotConfig.moveItem({ sourceIndex: 1, sourceAxis: 'x', destinationIndex: 0, destinationAxis: 'y' });
    });

    expect(props.pivotConfig).toEqual(expect.objectContaining({ x: [], y: ['Orders.city', 'measures'] }));
  });

  it('reorders onto a place whose member an earlier call removed', async () => {
    await renderBuilder();
    await act(async () => {
      props.updateOrder.set('Orders.count', 'desc');
      props.updateOrder.set('Orders.total', 'asc');
    });

    await act(async () => {
      props.updateDimensions.remove(props.dimensions[0]);
      // Move `Orders.count` to where `Orders.status` was, the end of the list
      props.updateOrder.reorder(0, 3);
    });

    expect(props.query.order).toEqual([['Orders.total', 'asc'], ['Orders.count', 'desc']]);
  });

  it('moves a pivot item onto a place an earlier call emptied', async () => {
    await renderBuilder({
      defaultQuery: { measures: ['Orders.count'], dimensions: ['Orders.status', 'Orders.city', 'Orders.createdAt'] },
    });

    await act(async () => {
      props.updatePivotConfig.moveItem({ sourceIndex: 2, sourceAxis: 'x', destinationIndex: 0, destinationAxis: 'y' });
      props.updatePivotConfig.moveItem({ sourceIndex: 0, sourceAxis: 'x', destinationIndex: 2, destinationAxis: 'x' });
    });

    expect(props.pivotConfig).toEqual(expect.objectContaining({
      x: ['Orders.city', 'Orders.status'],
      y: ['Orders.createdAt', 'measures'],
    }));
  });

  it('keeps an order set after the heuristics when a newer update supersedes their dry run', async () => {
    cubeApi.dryRun.mockImplementation(async (query: Query) => ({
      ...dryRunResponse(query),
      queryOrder: [{ 'Orders.count': 'asc' }],
    }));
    await renderBuilder({ disableHeuristics: false, defaultQuery: {} });

    await act(async () => {
      props.updateMeasures.add({ name: 'Orders.count' } as any);
      props.updateOrder.update({ 'Orders.count': 'desc' });
    });

    expect(props.query.order).toEqual({ 'Orders.count': 'desc' });
  });

  it('keeps the order from the dry run when a newer update supersedes it', async () => {
    cubeApi.dryRun.mockImplementation(async (query: Query) => ({
      ...dryRunResponse(query),
      queryOrder: [{ 'Orders.count': 'asc' }],
    }));
    await renderBuilder({ disableHeuristics: false, defaultQuery: {} });

    await act(async () => {
      // Adding the first measure orders the query by the dry run's `queryOrder`
      props.updateMeasures.add({ name: 'Orders.count' } as any);
      props.updateChartType('bar');
    });

    expect(props.chartType).toBe('bar');
    expect(props.query.order).toEqual({ 'Orders.count': 'asc' });
  });

  it('keeps a query change made before updatePivotConfig.update in the same handler', async () => {
    await renderBuilder();

    await act(async () => {
      props.updateMeasures.remove(props.measures[0]);
      props.updatePivotConfig.update({ limit: 10 });
    });

    expect(props.query).toEqual({
      measures: ['Orders.amount', 'Orders.total'],
      dimensions: ['Orders.status'],
      limit: 10,
    });
  });

  it('reports every change of the handler to onVizStateChanged', async () => {
    const onVizStateChanged = jest.fn();
    await renderBuilder({ onVizStateChanged });

    await act(async () => {
      props.updateMeasures.remove(props.measures[0]);
      props.updateMeasures.remove(props.measures[1]);
    });

    const lastCall = onVizStateChanged.mock.calls[onVizStateChanged.mock.calls.length - 1][0];
    expect(lastCall.query.measures).toEqual(['Orders.total']);
  });

  it('ignores a dry run that a newer update superseded', async () => {
    await renderBuilder();

    let resolveFirst: (value: null) => void = () => undefined;
    cubeApi.dryRun
      // CubeApi resolves a dry run with `null` once a newer one shares its mutex
      .mockImplementationOnce(() => new Promise((resolve) => { resolveFirst = resolve; }))
      .mockImplementation(async (query: Query) => dryRunResponse(query));

    await act(async () => {
      props.updateQuery({ measures: ['Orders.count'] });
    });
    await act(async () => {
      props.updateQuery({ measures: ['Orders.amount'] });
    });
    await act(async () => {
      resolveFirst(null);
      await tick();
    });

    expect(props.query.measures).toEqual(['Orders.amount']);
    expect(props.validatedQuery.measures).toEqual(['Orders.amount']);
    expect(props.error).toBeNull();
  });

  it('runs the dry run again when a newer update supersedes it without changing members', async () => {
    await renderBuilder();

    let resolveFirst: (value: unknown) => void = () => undefined;
    cubeApi.dryRun
      .mockImplementationOnce((query: Query) => new Promise((resolve) => {
        resolveFirst = () => resolve(dryRunResponse(query));
      }))
      .mockImplementation(async (query: Query) => dryRunResponse(query));

    await act(async () => {
      props.updateQuery({ measures: ['Orders.count'] });
    });
    await act(async () => {
      props.updateOrder.set('Orders.count', 'desc');
    });
    await act(async () => {
      resolveFirst(undefined);
      await tick();
    });

    expect(props.query).toEqual({
      measures: ['Orders.count'],
      dimensions: ['Orders.status'],
      order: [['Orders.count', 'desc']],
    });
    expect(props.validatedQuery).toEqual(props.query);
  });

  it('builds on state that changed outside the updaters, such as refreshed meta', async () => {
    const [cube] = (meta as any).meta.cubes;
    const metaWithoutAverage = new Meta({
      cubes: [{ ...cube, measures: cube.measures.filter((m: any) => m.name !== 'Orders.average') }],
    } as any);
    cubeApi.meta.mockImplementationOnce(async () => metaWithoutAverage);
    await renderBuilder();

    await act(async () => {
      props.updateQuery({ measures: ['Orders.count'] });
    });
    await act(async () => {
      await props.refresh();
    });
    await act(async () => {
      props.updateMeasures.add({ name: 'Orders.average' } as any);
    });

    expect(props.query.measures).toEqual(['Orders.count', 'Orders.average']);
    expect(props.missingMembers).toEqual([]);
    expect(props.validatedQuery.measures).toEqual(['Orders.count', 'Orders.average']);
  });

  it('builds on a controlled query prop once an update commits', async () => {
    const setQuery = jest.fn();
    await renderBuilder({ query: { measures: ['Orders.count'] }, setQuery });

    await act(async () => {
      props.updateMeasures.add({ name: 'Orders.amount' } as any);
    });
    // The parent didn't pass the new query back, so the prop still wins
    expect(props.query.measures).toEqual(['Orders.count']);

    await act(async () => {
      props.updateMeasures.add({ name: 'Orders.total' } as any);
    });
    expect(setQuery).toHaveBeenLastCalledWith(expect.objectContaining({ measures: ['Orders.count', 'Orders.total'] }));
  });

  it('sends one dry run per call outside a batch', async () => {
    await renderBuilder();
    cubeApi.dryRun.mockClear();

    await act(async () => {
      props.updateMeasures.remove(props.measures[0]);
    });

    expect(cubeApi.dryRun).toHaveBeenCalledTimes(1);
    expect(cubeApi.dryRun.mock.calls[0][0]).toEqual({
      measures: ['Orders.amount', 'Orders.total'],
      dimensions: ['Orders.status'],
    });
    expect(props.validatedQuery).toEqual(props.query);
  });
});
