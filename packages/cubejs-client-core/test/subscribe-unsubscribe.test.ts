import { vi } from 'vitest';

import { CubeApi } from '../src/index.js';
import { DescriptiveQueryResponse } from './helpers.js';

const okResponse = () => ({
  status: 200,
  text: () => Promise.resolve(JSON.stringify(DescriptiveQueryResponse)),
} as any);

const badGatewayResponse = () => ({
  status: 502,
  text: () => Promise.resolve('Bad Gateway'),
} as any);

// A transport whose `request()` returns no `unsubscribe`, like HttpTransport, so `subscribe` polls
const pollingTransport = (respond: (requestNo: number) => Promise<any>, extra: Record<string, unknown> = {}) => {
  let requests = 0;
  const transport = {
    request: () => ({
      async subscribe(cb: any): Promise<any> {
        requests++;
        const response = await respond(requests);
        return cb(response, () => this.subscribe(cb));
      },
      ...extra,
    }),
    authorization: undefined,
  };
  return { transport, requests: () => requests };
};

const subscribe = (transport: any, options = {}, onResult: (...args: any[]) => void = () => undefined) => {
  const callback = vi.fn(onResult);
  const cubeApi = new CubeApi('token', { apiUrl: 'http://localhost:4000/cubejs-api/v1', transport, pollInterval: 1 });
  const subscription = cubeApi.subscribe({ measures: ['Orders.count'] }, options, callback);
  return { callback, subscription };
};

// A response the test sends when it chooses
const deferred = () => {
  let resolve: (response: any) => void = () => undefined;
  const promise = new Promise<any>((r) => {
    resolve = r;
  });
  return { promise, resolve };
};

describe('subscribe over a polling transport, then unsubscribe', () => {
  beforeEach(() => {
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  test('polls once per pollInterval until unsubscribed', async () => {
    const { transport, requests } = pollingTransport(async () => okResponse());
    const { callback, subscription } = subscribe(transport);

    await vi.advanceTimersByTimeAsync(2500);
    expect(requests()).toBe(3);
    expect(callback).toHaveBeenCalledTimes(3);

    await subscription.unsubscribe();
  });

  test('a pending poll sends no request and calls no callback', async () => {
    const { transport, requests } = pollingTransport(async () => okResponse());
    const { callback, subscription } = subscribe(transport);

    await vi.advanceTimersByTimeAsync(0);
    expect(callback).toHaveBeenCalledTimes(1);
    expect(vi.getTimerCount()).toBe(1);

    await subscription.unsubscribe();
    expect(vi.getTimerCount()).toBe(0);

    await vi.advanceTimersByTimeAsync(5000);
    expect(requests()).toBe(1);
    expect(callback).toHaveBeenCalledTimes(1);
  });

  test('a pending retry after a 502 sends no request', async () => {
    const { transport, requests } = pollingTransport(async (n) => (n === 1 ? badGatewayResponse() : okResponse()));
    const { callback, subscription } = subscribe(transport);

    await vi.advanceTimersByTimeAsync(0);
    expect(vi.getTimerCount()).toBe(1);

    await subscription.unsubscribe();
    expect(vi.getTimerCount()).toBe(0);

    await vi.advanceTimersByTimeAsync(5000);
    expect(requests()).toBe(1);
    expect(callback).not.toHaveBeenCalled();
  });

  test('the response to a request in flight is dropped', async () => {
    const response = deferred();
    const { transport, requests } = pollingTransport(() => response.promise);
    const { callback, subscription } = subscribe(transport);

    await vi.advanceTimersByTimeAsync(0);
    expect(requests()).toBe(1);

    await subscription.unsubscribe();
    response.resolve(okResponse());

    await vi.advanceTimersByTimeAsync(5000);
    expect(requests()).toBe(1);
    expect(callback).not.toHaveBeenCalled();
    expect(vi.getTimerCount()).toBe(0);
  });

  test('a "Continue wait" response in flight is dropped without a progress callback', async () => {
    const response = deferred();
    const { transport, requests } = pollingTransport(() => response.promise);
    const progressCallback = vi.fn();
    const { callback, subscription } = subscribe(transport, { progressCallback });

    await vi.advanceTimersByTimeAsync(0);
    await subscription.unsubscribe();
    response.resolve({ status: 200, text: () => Promise.resolve(JSON.stringify({ error: 'Continue wait' })) });

    await vi.advanceTimersByTimeAsync(5000);
    expect(requests()).toBe(1);
    expect(progressCallback).not.toHaveBeenCalled();
    expect(callback).not.toHaveBeenCalled();
  });

  test('unsubscribe right after subscribe sends no request', async () => {
    const { transport, requests } = pollingTransport(async () => okResponse());
    const { callback, subscription } = subscribe(transport);

    await subscription.unsubscribe();

    await vi.advanceTimersByTimeAsync(5000);
    expect(requests()).toBe(0);
    expect(callback).not.toHaveBeenCalled();
  });

  test('unsubscribe while the response body is read calls no callback', async () => {
    const body = deferred();
    const { transport, requests } = pollingTransport(async () => ({ status: 200, text: () => body.promise }));
    const { callback, subscription } = subscribe(transport);

    await vi.advanceTimersByTimeAsync(0);
    await subscription.unsubscribe();
    body.resolve(JSON.stringify(DescriptiveQueryResponse));

    await vi.advanceTimersByTimeAsync(5000);
    expect(requests()).toBe(1);
    expect(callback).not.toHaveBeenCalled();
  });

  test('unsubscribe from inside the callback leaves no pending poll', async () => {
    const { transport, requests } = pollingTransport(async () => okResponse());
    const { callback, subscription } = subscribe(transport, {}, () => subscription.unsubscribe());

    await vi.advanceTimersByTimeAsync(0);
    expect(callback).toHaveBeenCalledTimes(1);
    expect(vi.getTimerCount()).toBe(0);

    await vi.advanceTimersByTimeAsync(5000);
    expect(requests()).toBe(1);
    expect(callback).toHaveBeenCalledTimes(1);
  });

  test('a transport with unsubscribe still gets the first request when unsubscribed before it', async () => {
    const transportUnsubscribe = vi.fn(async () => undefined);
    const { transport, requests } = pollingTransport(() => deferred().promise, { unsubscribe: transportUnsubscribe });
    const { callback, subscription } = subscribe(transport);

    await subscription.unsubscribe();
    await vi.advanceTimersByTimeAsync(5000);

    expect(requests()).toBe(1);
    expect(transportUnsubscribe).toHaveBeenCalledTimes(1);
    expect(callback).not.toHaveBeenCalled();
  });

  test('a transport with unsubscribe gets it called and is not polled', async () => {
    const transportUnsubscribe = vi.fn(async () => undefined);
    const pushed = deferred();
    const { transport, requests } = pollingTransport(
      (n) => (n === 1 ? Promise.resolve(okResponse()) : pushed.promise),
      { unsubscribe: transportUnsubscribe }
    );
    const { callback, subscription } = subscribe(transport);

    await vi.advanceTimersByTimeAsync(0);
    expect(callback).toHaveBeenCalledTimes(1);
    expect(requests()).toBe(2);
    expect(vi.getTimerCount()).toBe(0);

    await subscription.unsubscribe();
    expect(transportUnsubscribe).toHaveBeenCalledTimes(1);

    pushed.resolve(okResponse());
    await vi.advanceTimersByTimeAsync(5000);
    expect(callback).toHaveBeenCalledTimes(1);
  });
});
