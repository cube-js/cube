/// <reference types="node" />
// @vitest-environment node
import { createServer, type Server } from 'node:http';
import { once } from 'node:events';
import { afterAll, afterEach, beforeAll, describe, expect, test, vi } from 'vitest';
import HttpTransport from '../src/HttpTransport.js';
import { CubeApi } from '../src/index.js';
import RequestError from '../src/RequestError.js';

// The server accepts every request and never answers, so only an abort ends one.
let server: Server;
let apiUrl: string;

const listen = async (target: Server) => {
  target.listen(0, '127.0.0.1');
  await once(target, 'listening');
  const address = target.address();
  if (!address || typeof address === 'string') {
    throw new Error('Expected a TCP server address');
  }
  return `http://127.0.0.1:${address.port}`;
};

beforeAll(async () => {
  server = createServer();
  apiUrl = await listen(server);
});

afterEach(() => {
  vi.restoreAllMocks();
});

afterAll(async () => {
  server.closeAllConnections();
  await new Promise<void>((resolve, reject) => {
    server.close(error => (error ? reject(error) : resolve()));
  });
});

const load = (transport: HttpTransport, params: Record<string, unknown> = {}) => transport.request('load', params).subscribe(response => response);

const abortAfter = (ms: number, reason?: unknown) => {
  const controller = new AbortController();
  setTimeout(() => controller.abort(reason), ms);
  return controller.signal;
};

describe('native fetch cancellation', () => {
  test.each(['constructor', 'request'] as const)('reports a %s fetchTimeout as timeout', async (source) => {
    const transport = new HttpTransport({
      apiUrl,
      ...(source === 'constructor' ? { fetchTimeout: 20 } : {}),
    });
    const result = await load(transport, source === 'request' ? { fetchTimeout: 20 } : {});
    expect(result).toEqual({ error: 'timeout' });
  });

  test.each([
    ['AbortSignal.timeout', 'timeout', () => AbortSignal.timeout(20)],
    ['AbortSignal.any over a timeout', 'timeout', () => AbortSignal.any([AbortSignal.timeout(20), new AbortController().signal])],
    ['controller.abort()', 'aborted', () => abortAfter(20)],
    ['controller.abort() with an Error reason', 'aborted', () => abortAfter(20, new Error('user left'))],
    ['controller.abort() with a string reason', 'aborted', () => abortAfter(20, 'user left')],
  ] as const)('reports a caller signal aborted by %s as %s', async (_, expected, makeSignal) => {
    const transport = new HttpTransport({ apiUrl });
    const result = await load(transport, { signal: makeSignal() });
    expect(result).toEqual({ error: expected });
  });

  test('preserves explicit cancellation as aborted', async () => {
    const controller = new AbortController();
    controller.abort();
    const transport = new HttpTransport({ apiUrl, signal: controller.signal });
    expect(await load(transport)).toEqual({ error: 'aborted' });
  });

  test('reports a TimeoutError as timeout when a polyfilled signal has no reason', async () => {
    vi.spyOn(globalThis, 'fetch').mockRejectedValue(new DOMException('The operation timed out.', 'TimeoutError'));
    const signal = { aborted: true, reason: undefined } as unknown as AbortSignal;
    const transport = new HttpTransport({ apiUrl, signal });
    expect(await load(transport)).toEqual({ error: 'timeout' });
  });

  test('still reports a refused connection as network Error', async () => {
    const closed = createServer();
    const closedUrl = await listen(closed);
    await new Promise(resolve => closed.close(resolve));
    const transport = new HttpTransport({ apiUrl: closedUrl, fetchTimeout: 5000 });
    expect(await load(transport)).toEqual({ error: 'network Error' });
  });
});

describe('CubeApi.load on an aborted request', () => {
  test.each([
    ['fetchTimeout', () => ({}), { fetchTimeout: 50 }, 'timeout'],
    ['caller timeout signal', () => ({ signal: AbortSignal.timeout(50) }), {}, 'timeout'],
    ['caller abort with a custom reason', () => ({ signal: abortAfter(50, new Error('user left')) }), {}, 'aborted'],
  ] as const)('rejects at once on %s without spending networkErrorRetries', async (_, makeLoadOptions, apiOptions, expected) => {
    const fetchSpy = vi.spyOn(globalThis, 'fetch');
    const cubeApi = new CubeApi('token', { apiUrl, networkErrorRetries: 2, pollInterval: 0.01, ...apiOptions });

    const error = await cubeApi.load({ measures: ['Orders.count'] }, makeLoadOptions()).catch(e => e);

    expect(error).toBeInstanceOf(RequestError);
    expect(error.message).toBe(expected);
    expect(fetchSpy).toHaveBeenCalledTimes(1);
  });
});
