import React, { act } from 'react';
import { createRoot } from 'react-dom/client';
import type { Root } from 'react-dom/client';
import cube, { Meta } from '@cubejs-client/core';
import type { Query } from '@cubejs-client/core';

import { QueryBuilder, QueryRenderer, useCubeQuery, useCubeSql, useDryRun } from '../src';
import type { QueryBuilderRenderProps, QueryRendererProps } from '../src';

(globalThis as typeof globalThis & { IS_REACT_ACT_ENVIRONMENT: boolean })
  .IS_REACT_ACT_ENVIRONMENT = true;

// The sequence of the keys in an `order` object sets the sort priority
describe('a new key sequence in an order object', () => {
  const base: Query = { measures: ['Orders.count'], dimensions: ['Orders.status'] };
  const byStatus: Query = { ...base, order: { 'Orders.status': 'asc', 'Orders.count': 'desc' } };
  const byCount: Query = { ...base, order: { 'Orders.count': 'desc', 'Orders.status': 'asc' } };

  let root: Root;

  const cubeApi = cube('token', { apiUrl: 'http://localhost/cubejs-api/v1' });
  const load = jest.fn();
  const sql = jest.fn();
  const dryRun = jest.fn();
  Object.assign(cubeApi, {
    load,
    meta: async () => new Meta({ cubes: [] }),
    dryRun,
    sql,
  });

  async function renderQuery(props: Partial<QueryRendererProps>) {
    await act(async () => {
      root.render(
        <QueryRenderer cubeApi={cubeApi} {...props as QueryRendererProps} render={() => null} />
      );
    });
  }

  const sentOrders = () => load.mock.calls.map(
    ([query]) => [query].flat().map(({ order }: Query) => Object.keys(order || {}))
  );

  beforeEach(() => {
    [load, sql, dryRun].forEach((method) => {
      method.mockReset();
      method.mockImplementation(() => new Promise(() => undefined));
    });
    root = createRoot(document.createElement('div'));
  });

  afterEach(() => {
    act(() => root.unmount());
  });

  describe.each([false, true])('with updateOnlyOnStateChange: %s', (updateOnlyOnStateChange) => {
    it.each<[string, (query: Query) => Partial<QueryRendererProps>]>([
      ['query', (query) => ({ query })],
      ['an array of queries', (query) => ({ query: [base, query] })],
      ['queries', (query) => ({ queries: { totals: base, main: query } })],
    ])('QueryRenderer runs %s again', async (_name, propsOf) => {
      await renderQuery({ ...propsOf(byStatus), updateOnlyOnStateChange });
      const requestCount = load.mock.calls.length;

      await renderQuery({ ...propsOf({ ...byStatus }), updateOnlyOnStateChange });
      expect(load).toHaveBeenCalledTimes(requestCount);

      await renderQuery({ ...propsOf(byCount), updateOnlyOnStateChange });
      expect(load).toHaveBeenCalledTimes(requestCount * 2);
      expect(sentOrders().pop()!.pop()).toEqual(['Orders.count', 'Orders.status']);
    });
  });

  describe.each([
    ['useCubeQuery', useCubeQuery, load],
    ['useCubeSql', useCubeSql, sql],
    ['useDryRun', useDryRun, dryRun],
  ])('%s', (_hook, useHook, method) => {
    it.each<[string, (query: Query) => Query | Query[]]>([
      ['a query', (query) => query],
      ['an array of queries', (query) => [base, query]],
    ])('runs %s again', async (_name, inputOf) => {
      const Hook = ({ query }: { query: Query | Query[] }) => {
        useHook(query as Query, { cubeApi });
        return null;
      };
      const renderHook = (query: Query) => act(async () => root.render(<Hook query={inputOf(query)} />));

      await renderHook(byStatus);
      await renderHook({ ...byStatus });
      expect(method).toHaveBeenCalledTimes(1);

      await renderHook(byCount);
      expect(method).toHaveBeenCalledTimes(2);
    });
  });

  it('useCubeQuery replaces the previous result of an array of queries', async () => {
    const states: { isLoading: boolean; resultSet: unknown }[] = [];
    const Hook = ({ query }: { query: Query[] }) => {
      const { isLoading, resultSet } = useCubeQuery(query as unknown as Query, { cubeApi });
      states.push({ isLoading, resultSet });
      return null;
    };
    const resultSet = { name: 'by status' };
    const newResultSet = { name: 'by count' };
    let resolveLoad!: (value: unknown) => void;
    load
      .mockResolvedValueOnce(resultSet)
      .mockReturnValueOnce(new Promise((resolve) => {
        resolveLoad = resolve;
      }));

    await act(async () => root.render(<Hook query={[base, byStatus]} />));
    expect(states.pop()).toEqual({ isLoading: false, resultSet });

    states.length = 0;
    await act(async () => root.render(<Hook query={[base, byCount]} />));

    // Every render since the change, including the first one
    expect(states.length).toBeGreaterThan(0);
    states.forEach((state) => expect(state).toEqual({ isLoading: true, resultSet: null }));

    await act(async () => resolveLoad(newResultSet));
    expect(states.pop()).toEqual({ isLoading: false, resultSet: newResultSet });
  });

  it('QueryBuilder runs the query again', async () => {
    let renderProps!: QueryBuilderRenderProps;

    await act(async () => {
      root.render(
        <QueryBuilder
          cubeApi={cubeApi}
          disableHeuristics
          defaultQuery={byStatus}
          render={(props) => {
            renderProps = props;
            return null;
          }}
        />
      );
    });
    expect(load).toHaveBeenCalledTimes(1);

    await act(async () => renderProps.updateQuery({ order: byCount.order }));

    expect(load).toHaveBeenCalledTimes(2);
    expect(sentOrders().pop()!.pop()).toEqual(['Orders.count', 'Orders.status']);
  });
});
