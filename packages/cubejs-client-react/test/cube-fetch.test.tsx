import React, { act, StrictMode } from 'react';
import { createRoot } from 'react-dom/client';
import type { Root } from 'react-dom/client';
import cube from '@cubejs-client/core';
import type { CubeApi, ITransport, Query } from '@cubejs-client/core';

import { useCubeMeta, useCubeSql, useDryRun, useLazyDryRun } from '../src';

(globalThis as typeof globalThis & { IS_REACT_ACT_ENVIRONMENT: boolean })
  .IS_REACT_ACT_ENVIRONMENT = true;

type HookState = { response: unknown; isLoading: boolean; error: Error | null };
type HookProps = { query: Query; cubeApi: CubeApi };
type Respond = (body: unknown, status?: number) => Promise<void>;
type Fail = (error: Error) => Promise<void>;

const countQuery: Query = { measures: ['Orders.count'] };
const totalQuery: Query = { measures: ['Orders.total'] };

describe('useCubeFetch with overlapping requests', () => {
  let root: Root;
  let state: HookState;
  let start: () => Promise<void>;
  let requests: Respond[];
  let failures: Fail[];

  // A real client, because it's the one that resolves a replaced request with `null`
  function createApi() {
    const transport = {
      request: () => ({
        subscribe: (callback: (response: unknown, next: () => void) => unknown) => new Promise((resolve, reject) => {
          failures.push((error) => act(async () => reject(error)));
          requests.push((body, status = 200) => act(async () => {
            const response = { status, text: async () => JSON.stringify(body) };
            Promise.resolve(callback(response, () => undefined)).then(resolve, reject);
          }));
        }),
      }),
    } as unknown as ITransport<any>;

    return cube('token', { apiUrl: 'http://localhost/cubejs-api/v1', transport });
  }

  function DryRun({ query, cubeApi }: HookProps) {
    const { refetch, ...result } = useDryRun(query, { cubeApi });
    state = result as HookState;
    start = refetch;
    return null;
  }

  function Sql({ query, cubeApi }: HookProps) {
    state = useCubeSql(query, { cubeApi }) as unknown as HookState;
    return null;
  }

  function CubeMeta({ cubeApi }: HookProps) {
    state = useCubeMeta({ cubeApi }) as unknown as HookState;
    return null;
  }

  function LazyDryRun({ query, cubeApi }: HookProps) {
    const [load, result] = useLazyDryRun(query, { cubeApi });
    state = result as HookState;
    start = load;
    return null;
  }

  const render = (element: React.ReactElement) => act(async () => root.render(element));

  beforeEach(() => {
    requests = [];
    failures = [];
    root = createRoot(document.createElement('div'));
  });

  afterEach(() => {
    act(() => root.unmount());
  });

  it('keeps the response for the new query when the older one arrives last', async () => {
    const cubeApi = createApi();
    await render(<DryRun query={countQuery} cubeApi={cubeApi} />);
    await render(<DryRun query={totalQuery} cubeApi={cubeApi} />);

    await requests[1]({ queryType: 'new' });
    await requests[0]({ queryType: 'old' });

    expect(state).toEqual({ response: { queryType: 'new' }, isLoading: false, error: null });
  });

  it('keeps loading when the older response arrives first', async () => {
    const cubeApi = createApi();
    await render(<DryRun query={countQuery} cubeApi={cubeApi} />);
    await render(<DryRun query={totalQuery} cubeApi={cubeApi} />);

    await requests[0]({ queryType: 'old' });
    expect(state).toEqual({ response: null, isLoading: true, error: null });

    await requests[1]({ queryType: 'new' });
    expect(state).toEqual({ response: { queryType: 'new' }, isLoading: false, error: null });
  });

  it('keeps the SQL for the new query', async () => {
    const cubeApi = createApi();
    await render(<Sql query={countQuery} cubeApi={cubeApi} />);
    await render(<Sql query={totalQuery} cubeApi={cubeApi} />);

    await requests[1]({ sql: { sql: ['SELECT total', []] } });
    await requests[0]({ sql: { sql: ['SELECT count', []] } });

    expect((state.response as { sql: () => string }).sql()).toBe('SELECT total');
    expect(state.isLoading).toBe(false);
  });

  it('keeps the metadata of a new client', async () => {
    await render(<CubeMeta query={countQuery} cubeApi={createApi()} />);
    await render(<CubeMeta query={countQuery} cubeApi={createApi()} />);
    expect(requests).toHaveLength(2);

    await requests[1]({ cubes: [{ name: 'New', measures: [], dimensions: [], segments: [] }] });
    await requests[0]({ cubes: [{ name: 'Old', measures: [], dimensions: [], segments: [] }] });

    expect((state.response as { cubes: { name: string }[] }).cubes[0].name).toBe('New');
    expect(state.isLoading).toBe(false);
  });

  it('ignores an error of a replaced request', async () => {
    const cubeApi = createApi();
    await render(<DryRun query={countQuery} cubeApi={cubeApi} />);
    await render(<DryRun query={totalQuery} cubeApi={cubeApi} />);

    await requests[1]({ queryType: 'new' });
    // `CubeApi` passes on an error of the transport even if the request was replaced
    await failures[0](new Error('old'));

    expect(state).toEqual({ response: { queryType: 'new' }, isLoading: false, error: null });
  });

  it('shows an error of the latest request', async () => {
    const cubeApi = createApi();
    await render(<DryRun query={countQuery} cubeApi={cubeApi} />);
    await render(<DryRun query={totalQuery} cubeApi={cubeApi} />);

    await requests[1]({ error: 'new' }, 400);
    await requests[0]({ queryType: 'old' });

    expect(state.error?.message).toBe('new');
    expect(state.isLoading).toBe(false);
  });

  it('keeps the response of the last refetch', async () => {
    await render(<DryRun query={countQuery} cubeApi={createApi()} />);
    await act(async () => { start(); });

    await requests[1]({ queryType: 'refetched' });
    await requests[0]({ queryType: 'old' });

    expect(state).toEqual({ response: { queryType: 'refetched' }, isLoading: false, error: null });
  });

  it('keeps the response when StrictMode sends the request twice', async () => {
    await render(<StrictMode><DryRun query={countQuery} cubeApi={createApi()} /></StrictMode>);
    expect(requests).toHaveLength(2);

    await requests[1]({ queryType: 'second' });
    await requests[0]({ queryType: 'first' });

    expect(state).toEqual({ response: { queryType: 'second' }, isLoading: false, error: null });
  });

  it('finishes a lazy request when the query changes, as no new request replaces it', async () => {
    const cubeApi = createApi();
    await render(<LazyDryRun query={countQuery} cubeApi={cubeApi} />);
    await act(async () => { start(); });
    await render(<LazyDryRun query={totalQuery} cubeApi={cubeApi} />);

    await requests[0]({ queryType: 'lazy' });

    expect(requests).toHaveLength(1);
    expect(state).toEqual({ response: { queryType: 'lazy' }, isLoading: false, error: null });
  });
});
