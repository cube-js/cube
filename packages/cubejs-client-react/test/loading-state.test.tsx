import React, { act } from 'react';
import { createRoot } from 'react-dom/client';
import type { Root } from 'react-dom/client';
import cube, { Meta } from '@cubejs-client/core';
import type { Query, ResultSet } from '@cubejs-client/core';

import { QueryBuilder, QueryRenderer } from '../src';
import type { QueryBuilderRenderProps, QueryRendererProps, QueryRendererRenderProps } from '../src';

(globalThis as typeof globalThis & { IS_REACT_ACT_ENVIRONMENT: boolean })
  .IS_REACT_ACT_ENVIRONMENT = true;

type PendingLoad = {
  resolve: (resultSet: ResultSet) => void;
  reject: (error: Error) => void;
};

describe('loading state of QueryRenderer and QueryBuilder', () => {
  const query: Query = { measures: ['Orders.count'] };
  const emptyQuery: Query = { measures: [], dimensions: [], timeDimensions: [], filters: [] };

  let root: Root;
  let renders: QueryRendererRenderProps[];
  let pendingLoads: PendingLoad[];

  const cubeApi = cube('token', { apiUrl: 'http://localhost/cubejs-api/v1' });
  const load = jest.fn();
  Object.assign(cubeApi, {
    load,
    meta: async () => new Meta({ cubes: [] }),
  });

  const lastRender = () => renders[renders.length - 1];
  const resultOf = (name: string) => ({ name }) as unknown as ResultSet;

  async function renderQuery(props: Partial<QueryRendererProps>) {
    await act(async () => {
      root.render(
        <QueryRenderer
          cubeApi={cubeApi}
          {...props as QueryRendererProps}
          render={(renderProps) => {
            renders.push(renderProps);
            return null;
          }}
        />
      );
    });
  }

  beforeEach(() => {
    renders = [];
    pendingLoads = [];
    load.mockReset();
    load.mockImplementation(() => new Promise((resolve, reject) => {
      pendingLoads.push({ resolve, reject });
    }));
    root = createRoot(document.createElement('div'));
  });

  afterEach(() => {
    act(() => root.unmount());
  });

  it.each([
    ['{}', {}],
    ['a query with no members', emptyQuery],
  ])('QueryRenderer is not loading with %s', async (_name, value) => {
    await renderQuery({ query: value });

    expect(load).not.toHaveBeenCalled();
    expect(lastRender().loadingState.isLoading).toBe(false);
  });

  it('QueryRenderer is loading until a query with members finishes', async () => {
    await renderQuery({ query });
    expect(lastRender().loadingState.isLoading).toBe(true);

    const resultSet = resultOf('result');
    await act(async () => pendingLoads[0].resolve(resultSet));

    expect(lastRender().loadingState.isLoading).toBe(false);
    expect(lastRender().resultSet).toBe(resultSet);
  });

  it('QueryRenderer stops loading when the query becomes empty', async () => {
    await renderQuery({ query });
    await renderQuery({ query: emptyQuery });

    expect(lastRender().loadingState.isLoading).toBe(false);
  });

  it('QueryRenderer ignores a result that arrives after the query became empty', async () => {
    await renderQuery({ query });
    await renderQuery({ query: emptyQuery });
    await act(async () => pendingLoads[0].resolve(resultOf('stale')));

    expect(lastRender().resultSet).toBeNull();
    expect(lastRender().loadingState.isLoading).toBe(false);
  });

  it('QueryRenderer ignores an error that arrives after the query became empty', async () => {
    await renderQuery({ query });
    await renderQuery({ query: emptyQuery });
    await act(async () => pendingLoads[0].reject(new Error('stale')));

    expect(lastRender().error).toBeNull();
  });

  it('QueryRenderer keeps loading a new query when the previous one finishes', async () => {
    await renderQuery({ query });
    await renderQuery({ query: { measures: ['Orders.total'] } });
    await act(async () => pendingLoads[0].resolve(resultOf('stale')));

    expect(lastRender().loadingState.isLoading).toBe(true);
    expect(lastRender().resultSet).toBeNull();

    const resultSet = resultOf('current');
    await act(async () => pendingLoads[1].resolve(resultSet));

    expect(lastRender().loadingState.isLoading).toBe(false);
    expect(lastRender().resultSet).toBe(resultSet);
  });

  it('QueryRenderer keeps loading new queries when the previous ones finish', async () => {
    await renderQuery({ queries: { main: query } });
    await renderQuery({ queries: { main: { measures: ['Orders.total'] } } });
    await act(async () => pendingLoads[0].resolve(resultOf('stale')));

    expect(lastRender().loadingState.isLoading).toBe(true);
    expect(lastRender().resultSet).toBeNull();

    const resultSet = resultOf('current');
    await act(async () => pendingLoads[1].resolve(resultSet));

    expect(lastRender().loadingState.isLoading).toBe(false);
    expect(lastRender().resultSet).toEqual({ main: resultSet });
  });

  it('QueryRenderer ignores an error of queries that were replaced', async () => {
    await renderQuery({ queries: { main: query } });
    await renderQuery({ queries: { main: { measures: ['Orders.total'] } } });
    await act(async () => pendingLoads[0].reject(new Error('stale')));

    expect(lastRender().loadingState.isLoading).toBe(true);
    expect(lastRender().error).toBeNull();
  });

  it('QueryRenderer keeps loading a query that replaces queries', async () => {
    await renderQuery({ queries: { main: query } });
    await renderQuery({ query });
    await act(async () => pendingLoads[0].resolve(resultOf('stale')));

    expect(pendingLoads).toHaveLength(2);
    expect(lastRender().loadingState.isLoading).toBe(true);
    expect(lastRender().resultSet).toBeNull();

    const resultSet = resultOf('current');
    await act(async () => pendingLoads[1].resolve(resultSet));

    expect(lastRender().loadingState.isLoading).toBe(false);
    expect(lastRender().resultSet).toBe(resultSet);
  });

  it('QueryRenderer stops loading when queries are removed', async () => {
    await renderQuery({ queries: { main: query } });
    await renderQuery({});
    await act(async () => pendingLoads[0].resolve(resultOf('stale')));

    expect(lastRender().loadingState.isLoading).toBe(false);
    expect(lastRender().resultSet).toBeNull();
  });

  // A single result and a map of results can't stand in for each other
  it.each<[string, Partial<QueryRendererProps>, Partial<QueryRendererProps>]>([
    ['queries to query', { queries: { main: query } }, { query }],
    ['query to queries', { query }, { queries: { main: query } }],
  ])('QueryRenderer drops the previous result on a switch from %s', async (_name, before, after) => {
    await renderQuery({ ...before, resetResultSetOnChange: false });
    await act(async () => pendingLoads[0].resolve(resultOf('previous')));
    const { resultSet: previous } = lastRender();
    await renderQuery({ ...after, resetResultSetOnChange: false });

    expect(previous).toBeTruthy();
    expect(lastRender().loadingState.isLoading).toBe(true);
    expect(lastRender().resultSet).toBeNull();
  });

  it('QueryBuilder is not loading without a default query', async () => {
    let renderProps!: QueryBuilderRenderProps;

    await act(async () => {
      root.render(
        <QueryBuilder
          cubeApi={cubeApi}
          render={(props) => {
            renderProps = props;
            return null;
          }}
        />
      );
    });

    expect(load).not.toHaveBeenCalled();
    expect(renderProps.isQueryPresent).toBe(false);
    expect(renderProps.loadingState?.isLoading).toBe(false);
  });
});
