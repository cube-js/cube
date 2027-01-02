/**
 * @license MIT License
 * @copyright Cube Dev, Inc.
 * @fileoverview Test the networkErrorRetries budget for network errors and HTTP 502 responses
 */

import { afterEach, beforeEach, describe, expect, test, vi } from 'vitest';

import cube, { CubeApi, CubeApiOptions, Query } from '../src/index.js';
import RequestError from '../src/RequestError.js';
import { DescriptiveQueryRequest, DescriptiveQueryResponse } from './helpers.js';

const POLL_INTERVAL = 5;
const query = DescriptiveQueryRequest as Query;

const badGateway = async () => new Response('Bad Gateway', { status: 502 });
const networkError = async () => {
  throw new TypeError('Failed to fetch');
};
const loaded = async () => new Response(JSON.stringify(DescriptiveQueryResponse));

const fetchMock = vi.fn<typeof fetch>();

function createApi(options: Partial<CubeApiOptions> = {}): CubeApi {
  return cube('token', {
    apiUrl: 'http://localhost:4000/cubejs-api/v1',
    pollInterval: POLL_INTERVAL,
    ...options,
  });
}

// Records how a call ends, so a test can tell a pending call from a rejected one
function track(promise: Promise<unknown>) {
  const state: { error?: unknown, settled: boolean } = { settled: false };
  promise.then(
    () => { state.settled = true; },
    (error: unknown) => { state.settled = true; state.error = error; }
  );
  return state;
}

const waitForRetries = (count: number) => vi.advanceTimersByTimeAsync(count * POLL_INTERVAL * 1000);

describe('networkErrorRetries', () => {
  beforeEach(() => {
    vi.useFakeTimers();
    vi.stubGlobal('fetch', fetchMock);
  });

  afterEach(() => {
    fetchMock.mockReset();
    vi.unstubAllGlobals();
    vi.useRealTimers();
  });

  const methods: [string, (api: CubeApi) => Promise<unknown>][] = [
    ['load', (api) => api.load(query)],
    ['cubeSql', (api) => api.cubeSql('SELECT 1')],
    ['meta', (api) => api.meta()],
  ];

  test.each(methods)('%s rejects with the 502 after networkErrorRetries + 1 attempts', async (_name, call) => {
    fetchMock.mockImplementation(badGateway);
    const state = track(call(createApi({ networkErrorRetries: 3 })));

    await waitForRetries(2);
    expect(fetchMock).toHaveBeenCalledTimes(3);
    expect(state.settled).toBe(false);

    await waitForRetries(10);
    expect(fetchMock).toHaveBeenCalledTimes(4);
    expect(state.error).toBeInstanceOf(RequestError);
    expect(state.error).toMatchObject({ status: 502, message: 'Bad Gateway' });
  });

  test('rejects on the first 502 by default', async () => {
    fetchMock.mockImplementation(badGateway);
    const state = track(createApi().load(query));

    await waitForRetries(10);
    expect(fetchMock).toHaveBeenCalledTimes(1);
    expect(state.error).toMatchObject({ status: 502 });
  });

  test('resolves when a retry after a 502 succeeds', async () => {
    fetchMock.mockImplementationOnce(badGateway).mockImplementation(loaded);
    const result = createApi({ networkErrorRetries: 1 }).load(query);

    await waitForRetries(1);
    expect((await result).rawData()).toEqual(DescriptiveQueryResponse.results[0].data);
    expect(fetchMock).toHaveBeenCalledTimes(2);
  });

  test('502 responses and network errors share one budget', async () => {
    fetchMock
      .mockImplementationOnce(networkError)
      .mockImplementationOnce(badGateway)
      .mockImplementation(networkError);
    const state = track(createApi({ networkErrorRetries: 2 }).load(query));

    await waitForRetries(10);
    expect(fetchMock).toHaveBeenCalledTimes(3);
    expect(state.error).toMatchObject({ message: 'network Error' });
  });

  test('each call gets its own budget', async () => {
    fetchMock.mockImplementation(badGateway);
    const api = createApi({ networkErrorRetries: 1 });

    track(api.load(query));
    await waitForRetries(10);
    expect(fetchMock).toHaveBeenCalledTimes(2);

    track(api.load(query));
    await waitForRetries(10);
    expect(fetchMock).toHaveBeenCalledTimes(4);
  });

  test('a subscription reports the 502 to its callback and keeps polling', async () => {
    fetchMock
      .mockImplementationOnce(badGateway)
      .mockImplementationOnce(badGateway)
      .mockImplementation(loaded);
    const callback = vi.fn();
    const subscription = createApi({ networkErrorRetries: 1 }).subscribe(query, {}, callback);

    await waitForRetries(1);
    expect(fetchMock).toHaveBeenCalledTimes(2);
    expect(callback).toHaveBeenCalledTimes(1);
    expect(callback.mock.calls[0][0]).toMatchObject({ status: 502 });

    await waitForRetries(1);
    expect(callback).toHaveBeenCalledTimes(2);
    expect(callback.mock.calls[1][0]).toBeNull();

    await subscription.unsubscribe();
  });

  test('a call aborted while it waits to retry a 502 stops', async () => {
    // Like fetch, rejects with the abort reason when the signal is already aborted
    fetchMock.mockImplementation(async (_url, init) => {
      init?.signal?.throwIfAborted();
      return badGateway();
    });
    const controller = new AbortController();
    const state = track(createApi({ networkErrorRetries: 5 }).load(query, { signal: controller.signal }));

    await waitForRetries(1);
    expect(fetchMock).toHaveBeenCalledTimes(2);
    controller.abort();

    await waitForRetries(10);
    expect(fetchMock).toHaveBeenCalledTimes(3);
    expect(state.error).toMatchObject({ message: 'aborted' });
  });
});
