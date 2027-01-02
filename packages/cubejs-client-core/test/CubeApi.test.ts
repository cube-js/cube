/**
 * @license MIT License
 * @copyright Cube Dev, Inc.
 * @fileoverview Test signal parameter in CubeApi
 */

/* eslint-disable import/first */
import { vi } from 'vitest';

import { CubeApi as CubeApiOriginal, CubeSqlParam, Query } from '../src/index.js';
import HttpTransport from '../src/HttpTransport.js';
import RequestError from '../src/RequestError.js';
import {
  DescriptiveQueryRequest,
  DescriptiveQueryRequestCompact,
  DescriptiveQueryResponse,
  NumericCastedData
} from './helpers.js';
import ResultSet from '../src/ResultSet.js';

class CubeApi extends CubeApiOriginal {
  public getTransport(): any {
    return this.transport;
  }

  public makeRequest(method: string, params?: any): any {
    return this.request(method, params);
  }
}

describe('CubeApi Constructor', () => {
  test('throw error if no api url', async () => {
    try {
      const _cubeApi = new CubeApi('token', {} as any);
      throw new Error('Should not get here');
    } catch (e: any) {
      expect(e.message).toBe('The `apiUrl` option is required');
    }
  });
});

describe('CubeApi Load', () => {
  afterEach(() => {
    vi.clearAllMocks();
    vi.restoreAllMocks();
  });

  test('simple query, no options', async () => {
    // Create a spy on the request method
    vi.spyOn(HttpTransport.prototype, 'request').mockImplementation(() => ({
      subscribe: (cb) => Promise.resolve(cb({
        status: 200,
        text: () => Promise.resolve(JSON.stringify(DescriptiveQueryResponse)),
        json: () => Promise.resolve(DescriptiveQueryResponse)
      } as any,
      async () => undefined as any))
    }));

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1',
    });

    const res = await cubeApi.load(DescriptiveQueryRequest as Query);
    expect(res).toBeInstanceOf(ResultSet);
    expect(res.rawData()).toEqual(DescriptiveQueryResponse.results[0].data);
  });

  test('simple query + { mutexKey, castNumerics }', async () => {
    // Create a spy on the request method
    vi.spyOn(HttpTransport.prototype, 'request').mockImplementation(() => ({
      subscribe: (cb) => Promise.resolve(cb({
        status: 200,
        text: () => Promise.resolve(JSON.stringify(DescriptiveQueryResponse)),
        json: () => Promise.resolve(DescriptiveQueryResponse)
      } as any,
      async () => undefined as any))
    }));

    const cubeApi = new CubeApi({
      apiUrl: 'http://localhost:4000/cubejs-api/v1',
    });

    const res = await cubeApi.load(DescriptiveQueryRequest as Query, { mutexKey: 'mutexKey', castNumerics: true });
    expect(res).toBeInstanceOf(ResultSet);
    expect(res.rawData()).toEqual(NumericCastedData);
  });

  test('simple query + compact response format', async () => {
    // Create a spy on the request method
    vi.spyOn(HttpTransport.prototype, 'request').mockImplementation(() => ({
      subscribe: (cb) => Promise.resolve(cb({
        status: 200,
        text: () => Promise.resolve(JSON.stringify(DescriptiveQueryResponse)),
        json: () => Promise.resolve(DescriptiveQueryResponse)
      } as any,
      async () => undefined as any))
    }));

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1',
    });

    const res = await cubeApi.load(DescriptiveQueryRequestCompact as Query, undefined, undefined, 'compact');
    expect(res).toBeInstanceOf(ResultSet);
    expect(res.rawData()).toEqual(DescriptiveQueryResponse.results[0].data);
  });

  test('2 queries', async () => {
    // Create a spy on the request method
    vi.spyOn(HttpTransport.prototype, 'request').mockImplementation(() => ({
      subscribe: (cb) => Promise.resolve(cb({
        status: 200,
        text: () => Promise.resolve(JSON.stringify(DescriptiveQueryResponse)),
        json: () => Promise.resolve(DescriptiveQueryResponse)
      } as any,
      async () => undefined as any))
    }));

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1',
    });

    const res = await cubeApi.load([DescriptiveQueryRequest as Query, DescriptiveQueryRequest as Query]);
    expect(res).toBeInstanceOf(ResultSet);
    expect(res.rawData()).toEqual(DescriptiveQueryResponse.results[0].data);
  });

  test('simple query + { cache: "no-cache" }', async () => {
    const requestSpy = vi.spyOn(HttpTransport.prototype, 'request').mockImplementation(() => ({
      subscribe: (cb) => Promise.resolve(cb({
        status: 200,
        text: () => Promise.resolve(JSON.stringify(DescriptiveQueryResponse)),
        json: () => Promise.resolve(DescriptiveQueryResponse)
      } as any,
      async () => undefined as any))
    }));

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1',
    });

    const res = await cubeApi.load(DescriptiveQueryRequest as Query, { cache: 'no-cache' });
    expect(res).toBeInstanceOf(ResultSet);
    expect(requestSpy).toHaveBeenCalled();
    expect(requestSpy.mock.calls[0]?.[1]?.cache).toBe('no-cache');
  });

  test('simple query + { cache: "must-revalidate" }', async () => {
    const requestSpy = vi.spyOn(HttpTransport.prototype, 'request').mockImplementation(() => ({
      subscribe: (cb) => Promise.resolve(cb({
        status: 200,
        text: () => Promise.resolve(JSON.stringify(DescriptiveQueryResponse)),
        json: () => Promise.resolve(DescriptiveQueryResponse)
      } as any,
      async () => undefined as any))
    }));

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1',
    });

    const res = await cubeApi.load(DescriptiveQueryRequest as Query, { cache: 'must-revalidate' });
    expect(res).toBeInstanceOf(ResultSet);
    expect(requestSpy).toHaveBeenCalled();
    expect(requestSpy.mock.calls[0]?.[1]?.cache).toBe('must-revalidate');
  });

  test.each([
    ['{ cache: "no-cache" }', { cache: 'no-cache' as const }, 'no-cache'],
    ['no cache option', {}, undefined],
  ])('subscribe + %s', async (_name, options, expected) => {
    const requestSpy = vi.spyOn(HttpTransport.prototype, 'request').mockImplementation(() => ({
      subscribe: (cb) => Promise.resolve(cb({
        status: 200,
        text: () => Promise.resolve(JSON.stringify(DescriptiveQueryResponse)),
        json: () => Promise.resolve(DescriptiveQueryResponse)
      } as any,
      async () => undefined as any))
    }));

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1',
    });

    const result = await new Promise((resolve, reject) => {
      cubeApi.subscribe(DescriptiveQueryRequest as Query, options, (error, resultSet) => (
        error ? reject(error) : resolve(resultSet)
      ));
    });

    expect(result).toBeInstanceOf(ResultSet);
    expect(requestSpy).toHaveBeenCalledTimes(1);
    expect(requestSpy.mock.calls[0]?.[0]).toBe('subscribe');
    expect(requestSpy.mock.calls[0]?.[1]?.cache).toBe(expected);
    expect('cache' in requestSpy.mock.calls[0][1]).toBe(expected !== undefined);
  });

  test('2 queries + compact response format', async () => {
    // Create a spy on the request method
    vi.spyOn(HttpTransport.prototype, 'request').mockImplementation(() => ({
      subscribe: (cb) => Promise.resolve(cb({
        status: 200,
        text: () => Promise.resolve(JSON.stringify(DescriptiveQueryResponse)),
        json: () => Promise.resolve(DescriptiveQueryResponse)
      } as any,
      async () => undefined as any))
    }));

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1',
    });

    const res = await cubeApi.load([DescriptiveQueryRequestCompact as Query, DescriptiveQueryRequestCompact as Query], undefined, undefined, 'compact');
    expect(res).toBeInstanceOf(ResultSet);
    expect(res.rawData()).toEqual(DescriptiveQueryResponse.results[0].data);
  });
});

// https://github.com/cube-js/cube/issues/6149
describe('CubeApi Load with a 200 response that is not a load response', () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  const mockResponse = (text: string) => {
    vi.spyOn(HttpTransport.prototype, 'request').mockImplementation(() => ({
      subscribe: (cb) => Promise.resolve(cb({
        status: 200,
        text: () => Promise.resolve(text),
        json: () => Promise.resolve(JSON.parse(text))
      } as any,
      async () => undefined as any)),
      // Without it, a subscription's `subscribeNext` polls `next()` on a 5s timer that outlives the test
      unsubscribe: async () => undefined,
    }));
  };

  const cubeApi = () => new CubeApi('token', {
    apiUrl: 'http://localhost:4000/cubejs-api/v1',
  });

  test('non-JSON body is a RequestError carrying the body text', async () => {
    mockResponse('[object Blob]');

    const error = await cubeApi().load({ measures: ['Foo.count'] }).catch((e) => e);

    expect(error).toBeInstanceOf(RequestError);
    expect(error.message).toContain('[object Blob]');
    expect(error.status).toBe(200);
  });

  test('JSON body without `results` is a RequestError', async () => {
    mockResponse(JSON.stringify({ foo: 'bar' }));

    const error = await cubeApi().load({ measures: ['Foo.count'] }).catch((e) => e);

    expect(error).toBeInstanceOf(RequestError);
    expect(error.message).toContain('{"foo":"bar"}');
    expect(error.response).toEqual({ foo: 'bar' });
    expect(error.status).toBe(200);
  });

  test('subscribe passes the RequestError to the callback', async () => {
    mockResponse(JSON.stringify({ foo: 'bar' }));

    const error = await new Promise((resolve) => {
      const sub = cubeApi().subscribe({ measures: ['Foo.count'] }, null, (e) => {
        sub.unsubscribe();
        resolve(e);
      });
    });

    expect(error).toBeInstanceOf(RequestError);
  });
});

describe('CubeApi with a 200 response whose body cannot be read', () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  const cubeApi = () => new CubeApi('token', {
    apiUrl: 'http://localhost:4000/cubejs-api/v1',
  });

  const calls: [string, () => Promise<any>][] = [
    ['cubeSql', () => cubeApi().cubeSql('SELECT id FROM orders')],
    ['load', () => cubeApi().load({ measures: ['Orders.count'] })],
  ];

  // Chrome's `text()` for a body over its string length limit
  test.each(calls)('%s reports an empty body as empty or too large', async (_name, call) => {
    vi.spyOn(globalThis, 'fetch').mockImplementation(async () => new Response('', { status: 200 }));

    const error = await call().catch((e) => e);

    expect(error).toBeInstanceOf(RequestError);
    expect(error.message).toContain('empty or too large to read');
    expect(error.status).toBe(200);
  });

  test.each(calls)('%s reports a body over the string length limit of Node.js the same way', async (_name, call) => {
    const response = new Response('', { status: 200 });
    vi.spyOn(response, 'text').mockRejectedValue(
      Object.assign(new Error('Cannot create a string longer than 0x1fffffe8 characters'), { code: 'ERR_STRING_TOO_LONG' })
    );
    vi.spyOn(globalThis, 'fetch').mockResolvedValue(response);

    const error = await call().catch((e) => e);

    expect(error).toBeInstanceOf(RequestError);
    expect(error.message).toContain('empty or too large to read');
  });

  test.each(calls)('%s reports why reading the body failed', async (_name, call) => {
    vi.spyOn(globalThis, 'fetch').mockImplementation(async () => new Response(
      new ReadableStream({
        start(controller) {
          controller.enqueue(new TextEncoder().encode('{"schema":[]}\n'));
          controller.error(new TypeError('network connection lost'));
        }
      }),
      { status: 200 }
    ));

    const error = await call().catch((e) => e);

    expect(error).toBeInstanceOf(RequestError);
    expect(error.message).toBe('Failed to read the response: network connection lost');
    expect(error.status).toBe(200);
  });

  test.each([
    ['TimeoutError', 'timeout'],
    ['AbortError', 'aborted'],
  ])('a %s while the body loads reads as "%s"', async (name, message) => {
    const response = new Response('', { status: 200 });
    vi.spyOn(response, 'text').mockRejectedValue(new DOMException('signal fired', name));
    vi.spyOn(globalThis, 'fetch').mockResolvedValue(response);

    const error = await cubeApi().cubeSql('SELECT id FROM orders').catch((e) => e);

    expect(error).toBeInstanceOf(RequestError);
    expect(error.message).toBe(message);
  });

  test('an empty body with an error status keeps the status', async () => {
    vi.spyOn(globalThis, 'fetch').mockImplementation(async () => new Response('', { status: 500 }));

    const error = await cubeApi().cubeSql('SELECT id FROM orders').catch((e) => e);

    expect(error).toBeInstanceOf(RequestError);
    expect(error.message).toBe('');
    expect(error.status).toBe(500);
  });
});

describe('CubeApi with Abort Signal', () => {
  afterEach(() => {
    vi.clearAllMocks();
    vi.restoreAllMocks();
  });

  test('should pass signal from constructor to request', async () => {
    const controller = new AbortController();
    const { signal } = controller;

    // Create a spy on the request method
    const requestSpy = vi.spyOn(HttpTransport.prototype, 'request').mockImplementation(() => ({
      subscribe: (cb) => Promise.resolve(cb({
        status: 200,
        text: () => Promise.resolve('{"results":[]}'),
        json: () => Promise.resolve({ results: [] })
      } as any,
      async () => undefined as any))
    }));

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1',
      signal
    });

    // Create a second spy on the load method to verify signal is passed to HttpTransport
    vi.spyOn(cubeApi, 'load');
    await cubeApi.load({
      measures: ['Orders.count']
    });

    // Check if the signal was passed to request method through load
    expect(requestSpy).toHaveBeenCalled();

    // The request method should receive the signal in the call
    // Create a request in the same way as CubeApi.load does
    cubeApi.makeRequest('load', {
      query: { measures: ['Orders.count'] },
      queryType: 'multi'
    });

    // Verify the transport is using the signal
    expect(cubeApi.getTransport().signal).toBe(signal);
  });

  test('should pass signal from options to request', async () => {
    const controller = new AbortController();
    const { signal } = controller;

    // Mock for this specific test
    const requestSpy = vi.spyOn(HttpTransport.prototype, 'request').mockImplementation(() => ({
      subscribe: (cb) => Promise.resolve(cb({
        status: 200,
        text: () => Promise.resolve('{"results":[]}'),
        json: () => Promise.resolve({ results: [] })
      } as any,
      async () => undefined as any))
    }));

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1'
    });

    await cubeApi.load(
      { measures: ['Orders.count'] },
      { signal }
    );

    expect(requestSpy).toHaveBeenCalled();
    expect(requestSpy.mock.calls[0]?.[1]?.signal).toBe(signal);
  });

  test('options signal should override constructor signal', async () => {
    const constructorController = new AbortController();
    const optionsController = new AbortController();

    // Mock for this specific test
    const requestSpy = vi.spyOn(HttpTransport.prototype, 'request').mockImplementation(() => ({
      subscribe: (cb) => Promise.resolve(cb({
        status: 200,
        text: () => Promise.resolve('{"results":[]}'),
        json: () => Promise.resolve({ results: [] })
      } as any,
      async () => undefined as any))
    }));

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1',
      signal: constructorController.signal
    });

    await cubeApi.load(
      { measures: ['Orders.count'] },
      { signal: optionsController.signal }
    );

    expect(requestSpy).toHaveBeenCalled();
    expect(requestSpy.mock.calls[0]?.[1]?.signal).toBe(optionsController.signal);
    expect(requestSpy.mock.calls[0]?.[1]?.signal).not.toBe(constructorController.signal);
  });

  test('should pass signal to meta request', async () => {
    const controller = new AbortController();
    const { signal } = controller;

    // Mock for meta with proper format - include dimensions, segments, and measures with required properties
    const requestSpy = vi.spyOn(HttpTransport.prototype, 'request').mockImplementation(() => ({
      subscribe: (cb) => Promise.resolve(cb({
        status: 200,
        text: () => Promise.resolve(JSON.stringify({
          cubes: [{
            name: 'Orders',
            title: 'Orders',
            measures: [{
              name: 'count',
              title: 'Count',
              shortTitle: 'Count',
              type: 'number'
            }],
            dimensions: [{
              name: 'status',
              title: 'Status',
              type: 'string'
            }],
            segments: []
          }]
        })),
        json: () => Promise.resolve({
          cubes: [{
            name: 'Orders',
            title: 'Orders',
            measures: [{
              name: 'count',
              title: 'Count',
              shortTitle: 'Count',
              type: 'number'
            }],
            dimensions: [{
              name: 'status',
              title: 'Status',
              type: 'string'
            }],
            segments: []
          }]
        })
      } as any,
      async () => undefined as any))
    }));

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1'
    });

    await cubeApi.meta({ signal });

    expect(requestSpy).toHaveBeenCalled();
    expect(requestSpy.mock.calls[0]?.[1]?.signal).toBe(signal);
  });

  test('should pass signal to sql request', async () => {
    const controller = new AbortController();
    const { signal } = controller;

    // Mock for SQL response
    const requestSpy = vi.spyOn(HttpTransport.prototype, 'request').mockImplementation(() => ({
      subscribe: (cb) => Promise.resolve(cb({
        status: 200,
        text: () => Promise.resolve('{"sql":{"sql":"SELECT * FROM orders"}}'),
        json: () => Promise.resolve({ sql: { sql: 'SELECT * FROM orders' } })
      } as any,
      async () => undefined as any))
    }));

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1'
    });

    await cubeApi.sql(
      { measures: ['Orders.count'] },
      { signal }
    );

    expect(requestSpy).toHaveBeenCalled();
    expect(requestSpy.mock.calls[0]?.[1]?.signal).toBe(signal);
  });

  test('should pass signal to dryRun request', async () => {
    const controller = new AbortController();
    const { signal } = controller;

    // Mock for dryRun response
    const requestSpy = vi.spyOn(HttpTransport.prototype, 'request').mockImplementation(() => ({
      subscribe: (cb) => Promise.resolve(cb({
        status: 200,
        text: () => Promise.resolve('{"queryType":"regular"}'),
        json: () => Promise.resolve({ queryType: 'regular' })
      } as any,
      async () => undefined as any))
    }));

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1'
    });

    await cubeApi.dryRun(
      { measures: ['Orders.count'] },
      { signal }
    );

    expect(requestSpy).toHaveBeenCalled();
    expect(requestSpy.mock.calls[0]?.[1]?.signal).toBe(signal);
  });
});

describe('CubeApi cubeSql', () => {
  afterEach(() => {
    vi.clearAllMocks();
    vi.restoreAllMocks();
  });

  const cubeSqlResponseBody = [
    JSON.stringify({
      schema: [
        { name: 'status', column_type: 'String' },
        { name: 'measure(orders_transactions.count)', column_type: 'Int64' }
      ],
      lastRefreshTime: '2026-02-24T00:34:01.594Z'
    }),
    JSON.stringify({ data: [['Cancelled', '27090'], ['Returned', '18232']] }),
    JSON.stringify({ data: [['Shipped', '45102']] }),
  ].join('\n');

  // The SQL API reports the pre-aggregations behind a result next to
  // `lastRefreshTime` on the schema line, so a client can match the result to the
  // build behind it (CORE-664).
  const cubeSqlResponseBodyWithPreAggregations = [
    JSON.stringify({
      schema: [
        { name: 'status', column_type: 'String' },
      ],
      lastRefreshTime: '2026-02-24T00:34:01.594Z',
      external: true,
      usedPreAggregations: {
        'dev_pre_aggregations.orders_main': {
          preAggregationId: 'Orders.main',
          lastUpdatedAt: 1771893241594,
          type: 'rollup',
        },
      },
    }),
    JSON.stringify({ data: [['Active']] }),
  ].join('\n');

  const cubeSqlResponseBodyNoRefreshTime = [
    JSON.stringify({
      schema: [
        { name: 'status', column_type: 'String' },
      ],
    }),
    JSON.stringify({ data: [['Active']] }),
  ].join('\n');

  // The backend streams a schema chunk, then (on a post-processing failure) an error
  // chunk. The error must surface as a rejection instead of being concatenated as an
  // `undefined` phantom row.
  const cubeSqlResponseBodyWithError = [
    JSON.stringify({
      schema: [
        { name: 'created_date', column_type: 'String' },
      ],
    }),
    JSON.stringify({
      error: 'Post-Processing Error: Cast error: Error parsing \'2026-05-01\' as timestamp',
      requestId: '2fbe44e4-df6f-420d-ae39-376c802323b4-span-1',
    }),
  ].join('\n');

  test('should parse lastRefreshTime from response', async () => {
    vi.spyOn(HttpTransport.prototype, 'request').mockImplementation(() => ({
      subscribe: (cb) => Promise.resolve(cb({
        status: 200,
        text: () => Promise.resolve(JSON.stringify({ error: cubeSqlResponseBody })),
      } as any,
      async () => undefined as any))
    }));

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1',
    });

    const res = await cubeApi.cubeSql('SELECT status, measure(count) FROM orders_transactions');
    expect(res.lastRefreshTime).toBe('2026-02-24T00:34:01.594Z');
    expect(res.schema).toEqual([
      { name: 'status', column_type: 'String' },
      { name: 'measure(orders_transactions.count)', column_type: 'Int64' }
    ]);
    expect(res.data).toEqual([
      ['Cancelled', '27090'],
      ['Returned', '18232'],
      ['Shipped', '45102'],
    ]);
  });

  test('should omit lastRefreshTime when not present in response', async () => {
    vi.spyOn(HttpTransport.prototype, 'request').mockImplementation(() => ({
      subscribe: (cb) => Promise.resolve(cb({
        status: 200,
        text: () => Promise.resolve(JSON.stringify({ error: cubeSqlResponseBodyNoRefreshTime })),
      } as any,
      async () => undefined as any))
    }));

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1',
    });

    const res = await cubeApi.cubeSql('SELECT status FROM users');
    expect(res.lastRefreshTime).toBeUndefined();
    expect(res.schema).toEqual([{ name: 'status', column_type: 'String' }]);
    expect(res.data).toEqual([['Active']]);
  });

  test('should surface an error chunk that follows the schema instead of swallowing it', async () => {
    vi.spyOn(HttpTransport.prototype, 'request').mockImplementation(() => ({
      subscribe: (cb) => Promise.resolve(cb({
        status: 200,
        text: () => Promise.resolve(JSON.stringify({ error: cubeSqlResponseBodyWithError })),
      } as any,
      async () => undefined as any))
    }));

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1',
    });

    await expect(
      cubeApi.cubeSql('SELECT created_date FROM deals')
    ).rejects.toThrow('Post-Processing Error: Cast error: Error parsing \'2026-05-01\' as timestamp');
  });

  // The SQL API sends its errors with status 200, so they are found while the body is parsed
  test.each([
    ['a planning error', 'Error during planning: Invalid identifier \'nope\'', 'Error during planning: Invalid identifier \'nope\''],
    ['an error chunk after the schema', cubeSqlResponseBodyWithError, 'Post-Processing Error: Cast error: Error parsing \'2026-05-01\' as timestamp'],
  ])('should pass %s to the callback', async (_name, body, message) => {
    vi.spyOn(HttpTransport.prototype, 'request').mockImplementation(() => ({
      subscribe: (cb) => Promise.resolve(cb({
        status: 200,
        text: () => Promise.resolve(JSON.stringify({ error: body })),
      } as any,
      async () => undefined as any))
    }));

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1',
    });

    const callback = vi.fn();
    cubeApi.cubeSql('SELECT nope FROM orders', {}, callback);

    await vi.waitFor(() => expect(callback).toHaveBeenCalled());
    expect(callback).toHaveBeenCalledTimes(1);
    expect(callback.mock.calls[0][0]).toBeInstanceOf(Error);
    expect(callback.mock.calls[0][0].message).toBe(message);
  });

  // Regression: a large result returned in a single data chunk must not be spread
  // into `rows.push(...)` — beyond ~123k elements that overflows V8's argument-count
  // limit with "RangeError: Maximum call stack size exceeded".
  test('should handle a large single-chunk result without a call-stack overflow', async () => {
    const rowCount = 130000;
    const largeResponseBody = [
      JSON.stringify({ schema: [{ name: 'id', column_type: 'Int64' }] }),
      JSON.stringify({ data: Array.from({ length: rowCount }, (_, i) => [String(i)]) }),
    ].join('\n');

    vi.spyOn(HttpTransport.prototype, 'request').mockImplementation(() => ({
      subscribe: (cb) => Promise.resolve(cb({
        status: 200,
        text: () => Promise.resolve(JSON.stringify({ error: largeResponseBody })),
      } as any,
      async () => undefined as any))
    }));

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1',
    });

    const res = await cubeApi.cubeSql('SELECT id FROM big_table');
    expect(res.data).toHaveLength(rowCount);
    expect(res.data[0]).toEqual(['0']);
    expect(res.data[rowCount - 1]).toEqual([String(rowCount - 1)]);
  });

  // Regression: `cubeSql` used to build its request params from a fixed whitelist,
  // so a `timezone` option compiled (after a cast) but never reached the request body
  // and the query silently ran in the deployment's default time zone.
  test('should forward the timezone option to the request params', async () => {
    const requestSpy = vi.spyOn(HttpTransport.prototype, 'request').mockImplementation(() => ({
      subscribe: (cb) => Promise.resolve(cb({
        status: 200,
        text: () => Promise.resolve(JSON.stringify({ error: cubeSqlResponseBodyNoRefreshTime })),
      } as any,
      async () => undefined as any))
    }));

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1',
    });

    await cubeApi.cubeSql('SELECT status FROM users', { timezone: 'America/Los_Angeles' });
    expect(requestSpy).toHaveBeenCalled();
    expect(requestSpy.mock.calls[0]?.[0]).toBe('cubesql');
    expect(requestSpy.mock.calls[0]?.[1]?.timezone).toBe('America/Los_Angeles');
  });

  test('should omit timezone from the request params when not set', async () => {
    const requestSpy = vi.spyOn(HttpTransport.prototype, 'request').mockImplementation(() => ({
      subscribe: (cb) => Promise.resolve(cb({
        status: 200,
        text: () => Promise.resolve(JSON.stringify({ error: cubeSqlResponseBodyNoRefreshTime })),
      } as any,
      async () => undefined as any))
    }));

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1',
    });

    await cubeApi.cubeSql('SELECT status FROM users');
    expect(requestSpy).toHaveBeenCalled();
    expect(requestSpy.mock.calls[0]?.[1]).not.toHaveProperty('timezone');
  });

  test('should forward the timezone option to the stream request params', async () => {
    const requestStreamSpy = vi.spyOn(HttpTransport.prototype, 'requestStream').mockImplementation(() => ({
      stream: async () => (async function* generate() {
        yield new TextEncoder().encode(`${cubeSqlResponseBodyNoRefreshTime}\n`);
      }()),
    }));

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1',
    });

    const chunks: unknown[] = [];
    for await (const chunk of cubeApi.cubeSqlStream('SELECT status FROM users', { timezone: 'America/Los_Angeles' })) {
      chunks.push(chunk);
    }

    expect(chunks.length).toBeGreaterThan(0);
    expect(requestStreamSpy).toHaveBeenCalled();
    expect(requestStreamSpy.mock.calls[0]?.[0]).toBe('cubesql');
    expect(requestStreamSpy.mock.calls[0]?.[1]?.params?.timezone).toBe('America/Los_Angeles');
  });

  test('should omit timezone from the stream request params when not set', async () => {
    const requestStreamSpy = vi.spyOn(HttpTransport.prototype, 'requestStream').mockImplementation(() => ({
      stream: async () => (async function* generate() {
        yield new TextEncoder().encode(`${cubeSqlResponseBodyNoRefreshTime}\n`);
      }()),
    }));

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1',
    });

    // eslint-disable-next-line @typescript-eslint/no-unused-vars
    for await (const chunk of cubeApi.cubeSqlStream('SELECT status FROM users')) {
      // drain the stream
    }

    expect(requestStreamSpy).toHaveBeenCalled();
    // `undefined` is dropped both by JSON.stringify (POST body) and by
    // requestStream's query-string builder, so it never reaches the wire.
    expect(requestStreamSpy.mock.calls[0]?.[1]?.params?.timezone).toBeUndefined();
  });

  const sqlParams: CubeSqlParam[] = [
    { name: 'status', value: 'completed', type: 'string' },
    { name: 'minAmount', value: 10, type: 'number' },
    { name: 'since', value: null, type: 'time' },
  ];

  test('should forward the params option to the request body', async () => {
    const requestSpy = vi.spyOn(HttpTransport.prototype, 'request').mockImplementation(() => ({
      subscribe: (cb) => Promise.resolve(cb({
        status: 200,
        text: () => Promise.resolve(JSON.stringify({ error: cubeSqlResponseBodyNoRefreshTime })),
      } as any,
      async () => undefined as any))
    }));

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1',
    });

    await cubeApi.cubeSql('SELECT status FROM users WHERE status = :status', { params: sqlParams });
    expect(requestSpy).toHaveBeenCalled();
    expect(requestSpy.mock.calls[0]?.[0]).toBe('cubesql');
    expect(requestSpy.mock.calls[0]?.[1]?.params).toEqual(sqlParams);
  });

  // A server predating parameter support rejects an unknown `params` key, so a
  // query without parameters must not send one.
  test('should omit params from the request body when not set', async () => {
    const requestSpy = vi.spyOn(HttpTransport.prototype, 'request').mockImplementation(() => ({
      subscribe: (cb) => Promise.resolve(cb({
        status: 200,
        text: () => Promise.resolve(JSON.stringify({ error: cubeSqlResponseBodyNoRefreshTime })),
      } as any,
      async () => undefined as any))
    }));

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1',
    });

    await cubeApi.cubeSql('SELECT status FROM users');
    expect(requestSpy).toHaveBeenCalled();
    expect(requestSpy.mock.calls[0]?.[1]).not.toHaveProperty('params');
  });

  test('should send params in the POST body as an array', async () => {
    const fetchSpy = vi.spyOn(globalThis, 'fetch').mockResolvedValue({
      status: 200,
      text: () => Promise.resolve(JSON.stringify({ error: cubeSqlResponseBodyNoRefreshTime })),
    } as any);

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1',
    });

    await cubeApi.cubeSql('SELECT status FROM users WHERE status = :status', { params: sqlParams });
    expect(fetchSpy).toHaveBeenCalled();
    const [url, init] = fetchSpy.mock.calls[0] as [string, RequestInit];
    expect(url).toBe('http://localhost:4000/cubejs-api/v1/cubesql');
    expect(init.method).toBe('POST');
    expect(JSON.parse(init.body as string).params).toEqual(sqlParams);
  });

  test('should forward the params option to the stream request params', async () => {
    const requestStreamSpy = vi.spyOn(HttpTransport.prototype, 'requestStream').mockImplementation(() => ({
      stream: async () => (async function* generate() {
        yield new TextEncoder().encode(`${cubeSqlResponseBodyNoRefreshTime}\n`);
      }()),
    }));

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1',
    });

    // eslint-disable-next-line @typescript-eslint/no-unused-vars
    for await (const chunk of cubeApi.cubeSqlStream('SELECT status FROM users WHERE status = :status', { params: sqlParams })) {
      // drain the stream
    }

    expect(requestStreamSpy).toHaveBeenCalled();
    expect(requestStreamSpy.mock.calls[0]?.[0]).toBe('cubesql');
    expect(requestStreamSpy.mock.calls[0]?.[1]?.params?.params).toEqual(sqlParams);
  });

  test('should list the query parameters with cubeSqlParams', async () => {
    const described = [
      { name: 'status', type: 'string' },
      { name: 'since', type: 'time' },
      { name: 'other', type: 'unknown' },
    ];
    const fetchSpy = vi.spyOn(globalThis, 'fetch').mockResolvedValue({
      status: 200,
      text: () => Promise.resolve(JSON.stringify({ params: described })),
    } as any);

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1',
    });

    const sql = 'SELECT status FROM users WHERE status = :status AND created_at > :since';
    const result = await cubeApi.cubeSqlParams(sql);

    expect(result).toEqual(described);
    const [url, init] = fetchSpy.mock.calls[0] as [string, RequestInit];
    // The endpoint only accepts POST, whatever the URL length would pick.
    expect(url).toBe('http://localhost:4000/cubejs-api/v1/cubesql/params');
    expect(init.method).toBe('POST');
    expect(JSON.parse(init.body as string)).toEqual({ query: sql });
  });

  test('should reject cubeSqlParams with the server error for an invalid query', async () => {
    vi.spyOn(globalThis, 'fetch').mockResolvedValue({
      status: 400,
      text: () => Promise.resolve(JSON.stringify({ error: 'Error during planning: table "nope" not found' })),
    } as any);

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1',
    });

    await expect(cubeApi.cubeSqlParams('SELECT * FROM nope WHERE x = :x'))
      .rejects.toThrow('Error during planning: table "nope" not found');
  });

  test('should parse usedPreAggregations from response', async () => {
    vi.spyOn(HttpTransport.prototype, 'request').mockImplementation(() => ({
      subscribe: (cb) => Promise.resolve(cb({
        status: 200,
        text: () => Promise.resolve(JSON.stringify({ error: cubeSqlResponseBodyWithPreAggregations })),
      } as any,
      async () => undefined as any))
    }));

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1',
    });

    const res = await cubeApi.cubeSql('SELECT status FROM orders');
    expect(res.usedPreAggregations).toEqual({
      'dev_pre_aggregations.orders_main': {
        preAggregationId: 'Orders.main',
        lastUpdatedAt: 1771893241594,
        type: 'rollup',
      },
    });
    // The metadata fields are independent: reading one must not drop the others.
    expect(res.lastRefreshTime).toBe('2026-02-24T00:34:01.594Z');
    expect(res.external).toBe(true);
    expect(res.data).toEqual([['Active']]);
  });

  test('should omit usedPreAggregations when the query hit no pre-aggregation', async () => {
    vi.spyOn(HttpTransport.prototype, 'request').mockImplementation(() => ({
      subscribe: (cb) => Promise.resolve(cb({
        status: 200,
        text: () => Promise.resolve(JSON.stringify({ error: cubeSqlResponseBodyNoRefreshTime })),
      } as any,
      async () => undefined as any))
    }));

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1',
    });

    const res = await cubeApi.cubeSql('SELECT status FROM users');
    expect(res.usedPreAggregations).toBeUndefined();
    expect(res.external).toBeUndefined();
    // Absent must stay ABSENT, not become an explicit `undefined` key.
    expect('usedPreAggregations' in res).toBe(false);
    expect('external' in res).toBe(false);
  });

  test('should emit usedPreAggregations on the stream schema chunk', async () => {
    vi.spyOn(HttpTransport.prototype, 'requestStream').mockImplementation(() => ({
      stream: async () => (async function* generate() {
        yield new TextEncoder().encode(`${cubeSqlResponseBodyWithPreAggregations}\n`);
      }()),
    }));

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1',
    });

    const chunks: any[] = [];
    for await (const chunk of cubeApi.cubeSqlStream('SELECT status FROM orders')) {
      chunks.push(chunk);
    }

    const schemaChunk = chunks.find((chunk) => chunk.type === 'schema');
    expect(schemaChunk?.usedPreAggregations).toEqual({
      'dev_pre_aggregations.orders_main': {
        preAggregationId: 'Orders.main',
        lastUpdatedAt: 1771893241594,
        type: 'rollup',
      },
    });
    expect(schemaChunk?.lastRefreshTime).toBe('2026-02-24T00:34:01.594Z');
  });

  test('should emit usedPreAggregations when the schema arrives in the trailing buffer', async () => {
    // No newline after the schema line, so it is only flushed by the
    // end-of-stream drain — a second, easily-forgotten copy of the same spread.
    vi.spyOn(HttpTransport.prototype, 'requestStream').mockImplementation(() => ({
      stream: async () => (async function* generate() {
        yield new TextEncoder().encode(cubeSqlResponseBodyWithPreAggregations.split('\n')[0]);
      }()),
    }));

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1',
    });

    const chunks: any[] = [];
    for await (const chunk of cubeApi.cubeSqlStream('SELECT status FROM orders')) {
      chunks.push(chunk);
    }

    const schemaChunk = chunks.find((chunk) => chunk.type === 'schema');
    expect(schemaChunk?.usedPreAggregations).toEqual({
      'dev_pre_aggregations.orders_main': {
        preAggregationId: 'Orders.main',
        lastUpdatedAt: 1771893241594,
        type: 'rollup',
      },
    });
  });
});

describe('CubeApi cubeSqlStream request headers', () => {
  const streamBody = [
    JSON.stringify({ schema: [{ name: 'status', column_type: 'String' }] }),
    JSON.stringify({ data: [['completed']] }),
  ].join('\n');

  let fetchSpy: ReturnType<typeof vi.fn>;

  beforeEach(() => {
    fetchSpy = vi.fn(async () => new Response(streamBody, { status: 200 }));
    vi.stubGlobal('fetch', fetchSpy);
  });

  afterEach(() => {
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  const sentHeaders = (call: number): Record<string, string> => fetchSpy.mock.calls[call]?.[1]?.headers;

  const drain = async (stream: AsyncGenerator<unknown>) => {
    const chunks: unknown[] = [];
    for await (const chunk of stream) {
      chunks.push(chunk);
    }
    return chunks;
  };

  test('calls the token function when the stream is the first request', async () => {
    const tokenFn = vi.fn(async () => 'fresh-token');
    const cubeApi = new CubeApi(tokenFn, { apiUrl: 'http://localhost:4000/cubejs-api/v1' });

    const chunks = await drain(cubeApi.cubeSqlStream('SELECT status FROM orders'));

    expect(tokenFn).toHaveBeenCalledTimes(1);
    expect(fetchSpy).toHaveBeenCalledTimes(1);
    expect(sentHeaders(0).Authorization).toBe('fresh-token');
    expect(chunks).toEqual([
      { type: 'schema', schema: [{ name: 'status', column_type: 'String' }] },
      { type: 'data', data: [['completed']] },
    ]);
  });

  test('calls the token function again for each stream', async () => {
    const tokenFn = vi.fn()
      .mockResolvedValueOnce('token-1')
      .mockResolvedValueOnce('token-2');
    const cubeApi = new CubeApi(tokenFn, { apiUrl: 'http://localhost:4000/cubejs-api/v1' });

    await drain(cubeApi.cubeSqlStream('SELECT status FROM orders'));
    await drain(cubeApi.cubeSqlStream('SELECT status FROM orders'));

    expect(tokenFn).toHaveBeenCalledTimes(2);
    expect(sentHeaders(0).Authorization).toBe('token-1');
    expect(sentHeaders(1).Authorization).toBe('token-2');
  });

  test('throws the token function error without sending the request', async () => {
    const cubeApi = new CubeApi(async () => {
      throw new Error('token unavailable');
    }, { apiUrl: 'http://localhost:4000/cubejs-api/v1' });

    await expect(drain(cubeApi.cubeSqlStream('SELECT status FROM orders'))).rejects.toThrow('token unavailable');
    expect(fetchSpy).not.toHaveBeenCalled();
  });

  test('keeps a string token', async () => {
    const cubeApi = new CubeApi('static-token', { apiUrl: 'http://localhost:4000/cubejs-api/v1' });

    await drain(cubeApi.cubeSqlStream('SELECT status FROM orders'));

    expect(sentHeaders(0).Authorization).toBe('static-token');
  });

  test('sends baseRequestId from options as the request ID', async () => {
    const cubeApi = new CubeApi('token', { apiUrl: 'http://localhost:4000/cubejs-api/v1' });

    await drain(cubeApi.cubeSqlStream('SELECT status FROM orders', { baseRequestId: 'custom-request-id-123' }));

    expect(sentHeaders(0)['x-request-id']).toBe('custom-request-id-123');
  });

  test('generates a distinct request ID per stream without baseRequestId', async () => {
    const cubeApi = new CubeApi('token', { apiUrl: 'http://localhost:4000/cubejs-api/v1' });

    await drain(cubeApi.cubeSqlStream('SELECT status FROM orders'));
    await drain(cubeApi.cubeSqlStream('SELECT status FROM orders'));

    const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
    expect(sentHeaders(0)['x-request-id']).toMatch(uuid);
    expect(sentHeaders(1)['x-request-id']).toMatch(uuid);
    expect(sentHeaders(0)['x-request-id']).not.toBe(sentHeaders(1)['x-request-id']);
  });
});

describe('CubeApi with baseRequestId', () => {
  afterEach(() => {
    vi.clearAllMocks();
    vi.restoreAllMocks();
  });

  test('should pass baseRequestId from options to request', async () => {
    const baseRequestId = 'custom-request-id-123';

    const requestSpy = vi.spyOn(HttpTransport.prototype, 'request').mockImplementation(() => ({
      subscribe: (cb) => Promise.resolve(cb({
        status: 200,
        text: () => Promise.resolve('{"results":[]}'),
        json: () => Promise.resolve({ results: [] })
      } as any,
      async () => undefined as any))
    }));

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1'
    });

    await cubeApi.load(
      { measures: ['Orders.count'] },
      { baseRequestId }
    );

    expect(requestSpy).toHaveBeenCalled();
    expect(requestSpy.mock.calls[0]?.[1]?.baseRequestId).toBe(baseRequestId);
  });

  test('should generate baseRequestId if not provided', async () => {
    const requestSpy = vi.spyOn(HttpTransport.prototype, 'request').mockImplementation(() => ({
      subscribe: (cb) => Promise.resolve(cb({
        status: 200,
        text: () => Promise.resolve('{"results":[]}'),
        json: () => Promise.resolve({ results: [] })
      } as any,
      async () => undefined as any))
    }));

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1'
    });

    await cubeApi.load(
      { measures: ['Orders.count'] }
    );

    expect(requestSpy).toHaveBeenCalled();
    // Should have a baseRequestId (generated via uuidv4)
    expect(requestSpy.mock.calls[0]?.[1]?.baseRequestId).toBeDefined();
    expect(typeof requestSpy.mock.calls[0]?.[1]?.baseRequestId).toBe('string');
  });

  test('should pass baseRequestId to sql request', async () => {
    const baseRequestId = 'sql-request-id-456';

    const requestSpy = vi.spyOn(HttpTransport.prototype, 'request').mockImplementation(() => ({
      subscribe: (cb) => Promise.resolve(cb({
        status: 200,
        text: () => Promise.resolve('{"sql":{"sql":"SELECT * FROM orders"}}'),
        json: () => Promise.resolve({ sql: { sql: 'SELECT * FROM orders' } })
      } as any,
      async () => undefined as any))
    }));

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1'
    });

    await cubeApi.sql(
      { measures: ['Orders.count'] },
      { baseRequestId }
    );

    expect(requestSpy).toHaveBeenCalled();
    expect(requestSpy.mock.calls[0]?.[1]?.baseRequestId).toBe(baseRequestId);
  });

  test('should pass baseRequestId to dryRun request', async () => {
    const baseRequestId = 'dryrun-request-id-789';

    const requestSpy = vi.spyOn(HttpTransport.prototype, 'request').mockImplementation(() => ({
      subscribe: (cb) => Promise.resolve(cb({
        status: 200,
        text: () => Promise.resolve('{"queryType":"regular"}'),
        json: () => Promise.resolve({ queryType: 'regular' })
      } as any,
      async () => undefined as any))
    }));

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1'
    });

    await cubeApi.dryRun(
      { measures: ['Orders.count'] },
      { baseRequestId }
    );

    expect(requestSpy).toHaveBeenCalled();
    expect(requestSpy.mock.calls[0]?.[1]?.baseRequestId).toBe(baseRequestId);
  });

  test('should pass baseRequestId to subscribe request', async () => {
    const baseRequestId = 'subscribe-request-id-abc';

    const requestSpy = vi.spyOn(HttpTransport.prototype, 'request').mockImplementation(() => ({
      subscribe: (cb) => Promise.resolve(cb({
        status: 200,
        text: () => Promise.resolve('{"results":[]}'),
        json: () => Promise.resolve({ results: [] })
      } as any,
      async () => undefined as any))
    }));

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1'
    });

    const subscription = cubeApi.subscribe(
      { measures: ['Orders.count'] },
      { baseRequestId },
      // eslint-disable-next-line @typescript-eslint/no-empty-function
      () => {}
    );

    // Wait for the subscription to be initiated
    await new Promise(resolve => setTimeout(resolve, 0));

    expect(requestSpy).toHaveBeenCalled();
    expect(requestSpy.mock.calls[0]?.[1]?.baseRequestId).toBe(baseRequestId);

    subscription.unsubscribe();
  });

  test('should pass baseRequestId with multiple queries', async () => {
    const baseRequestId = 'multi-query-request-id';

    const requestSpy = vi.spyOn(HttpTransport.prototype, 'request').mockImplementation(() => ({
      subscribe: (cb) => Promise.resolve(cb({
        status: 200,
        text: () => Promise.resolve(JSON.stringify(DescriptiveQueryResponse)),
        json: () => Promise.resolve(DescriptiveQueryResponse)
      } as any,
      async () => undefined as any))
    }));

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1'
    });

    await cubeApi.load(
      [
        { measures: ['Orders.count'] },
        { measures: ['Users.count'] }
      ],
      { baseRequestId }
    );

    expect(requestSpy).toHaveBeenCalled();
    expect(requestSpy.mock.calls[0]?.[1]?.baseRequestId).toBe(baseRequestId);
  });

  test('should pass baseRequestId to meta request', async () => {
    const baseRequestId = 'meta-request-id-def';

    const requestSpy = vi.spyOn(HttpTransport.prototype, 'request').mockImplementation(() => ({
      subscribe: (cb) => Promise.resolve(cb({
        status: 200,
        text: () => Promise.resolve(JSON.stringify({
          cubes: [{
            name: 'Orders',
            title: 'Orders',
            measures: [{
              name: 'count',
              title: 'Count',
              shortTitle: 'Count',
              type: 'number'
            }],
            dimensions: [{
              name: 'status',
              title: 'Status',
              type: 'string'
            }],
            segments: []
          }]
        })),
        json: () => Promise.resolve({
          cubes: [{
            name: 'Orders',
            title: 'Orders',
            measures: [{
              name: 'count',
              title: 'Count',
              shortTitle: 'Count',
              type: 'number'
            }],
            dimensions: [{
              name: 'status',
              title: 'Status',
              type: 'string'
            }],
            segments: []
          }]
        })
      } as any,
      async () => undefined as any))
    }));

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1'
    });

    await cubeApi.meta({ baseRequestId });

    expect(requestSpy).toHaveBeenCalled();
    expect(requestSpy.mock.calls[0]?.[1]?.baseRequestId).toBe(baseRequestId);
  });
});

describe('CubeApi meta onlyViews', () => {
  afterEach(() => {
    vi.clearAllMocks();
    vi.restoreAllMocks();
  });

  const metaResponse = {
    cubes: [{
      name: 'OrdersView',
      title: 'Orders View',
      type: 'view',
      measures: [{
        name: 'count',
        title: 'Count',
        shortTitle: 'Count',
        type: 'number'
      }],
      dimensions: [],
      segments: []
    }]
  };

  const mockMetaRequest = () => vi.spyOn(HttpTransport.prototype, 'request').mockImplementation(() => ({
    subscribe: (cb) => Promise.resolve(cb({
      status: 200,
      text: () => Promise.resolve(JSON.stringify(metaResponse)),
      json: () => Promise.resolve(metaResponse)
    } as any,
    async () => undefined as any))
  }));

  test('should pass onlyViews to meta request', async () => {
    const requestSpy = mockMetaRequest();

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1'
    });

    await cubeApi.meta({ onlyViews: true });

    expect(requestSpy).toHaveBeenCalled();
    expect(requestSpy.mock.calls[0]?.[1]?.onlyViews).toBe(true);
  });

  test('should not send onlyViews when the option is omitted', async () => {
    const requestSpy = mockMetaRequest();

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1'
    });

    await cubeApi.meta();

    expect(requestSpy).toHaveBeenCalled();
    expect(requestSpy.mock.calls[0]?.[1]).not.toHaveProperty('onlyViews');
  });

  test('should not send onlyViews when the option is false', async () => {
    const requestSpy = mockMetaRequest();

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1'
    });

    await cubeApi.meta({ onlyViews: false });

    expect(requestSpy).toHaveBeenCalled();
    expect(requestSpy.mock.calls[0]?.[1]).not.toHaveProperty('onlyViews');
  });

  test('should keep other meta options working alongside onlyViews', async () => {
    const controller = new AbortController();
    const { signal } = controller;
    const baseRequestId = 'meta-only-views-request-id';

    const requestSpy = mockMetaRequest();

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1'
    });

    await cubeApi.meta({ onlyViews: true, signal, baseRequestId });

    expect(requestSpy).toHaveBeenCalled();
    expect(requestSpy.mock.calls[0]?.[1]?.onlyViews).toBe(true);
    expect(requestSpy.mock.calls[0]?.[1]?.signal).toBe(signal);
    expect(requestSpy.mock.calls[0]?.[1]?.baseRequestId).toBe(baseRequestId);
  });
});

describe('CubeApi with a token function that throws', () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  const query: Query = { measures: ['Orders.count'] };
  const tokenError = new Error('no token');

  const mockRequest = () => vi.spyOn(HttpTransport.prototype, 'request').mockImplementation(() => ({
    subscribe(cb) {
      return Promise.resolve(cb({
        status: 200,
        text: () => Promise.resolve(JSON.stringify(DescriptiveQueryResponse)),
      } as any, () => this.subscribe(cb)));
    }
  }));

  const createApi = (token: () => Promise<string>, pollInterval = 0.01) => new CubeApi(token, {
    apiUrl: 'http://localhost:4000/cubejs-api/v1',
    pollInterval,
  });

  test.each<[string, (api: CubeApi, callback: any) => any]>([
    ['load', (api, callback) => api.load(query, {}, callback)],
    ['sql', (api, callback) => api.sql(query, {}, callback)],
    ['meta', (api, callback) => api.meta({}, callback)],
    ['dryRun', (api, callback) => api.dryRun(query, {}, callback)],
    ['cubeSql', (api, callback) => api.cubeSql('SELECT 1', {}, callback)],
  ])('%s passes the error to the callback once and sends no request', async (_name, run) => {
    const request = mockRequest();
    const callback = vi.fn();
    const { unsubscribe } = run(createApi(async () => { throw tokenError; }), callback);

    await vi.waitFor(() => expect(callback).toHaveBeenCalled());
    await unsubscribe();
    expect(callback.mock.calls).toEqual([[tokenError]]);
    expect(request).not.toHaveBeenCalled();
  });

  test('load without a callback rejects with the error', async () => {
    mockRequest();
    await expect(createApi(async () => { throw tokenError; }).load(query)).rejects.toBe(tokenError);
  });

  test('load does not report the error of a superseded request', async () => {
    mockRequest();
    const mutexObj = {};
    const superseded = vi.fn();
    const callback = vi.fn();
    const api = createApi(async () => { throw tokenError; });
    api.load(query, { mutexObj, mutexKey: 'query' }, superseded);
    api.load(query, { mutexObj, mutexKey: 'query' }, callback);

    await vi.waitFor(() => expect(callback).toHaveBeenCalledWith(tokenError));
    expect(superseded).not.toHaveBeenCalled();
  });

  test.each([
    ['rejects', () => vi.fn(async () => 'token').mockRejectedValueOnce(tokenError)],
    ['throws synchronously', () => vi.fn(async () => 'token').mockImplementationOnce(() => { throw tokenError; })],
  ])('subscribe tries again on the next poll when the first call %s', async (_name, createToken) => {
    mockRequest();
    const token = createToken();
    const callback = vi.fn();
    const subscription = createApi(token).subscribe(query, {}, callback);

    await vi.waitFor(() => expect(callback.mock.calls.length).toBeGreaterThanOrEqual(2));
    await subscription.unsubscribe();
    expect(callback.mock.calls[0]).toEqual([tokenError]);
    expect(callback.mock.calls[1]).toEqual([null, expect.any(ResultSet)]);
  });

  test('subscribe reports the error of a later call, keeps the result and goes on polling', async () => {
    mockRequest();
    const token = vi.fn(async () => 'token')
      .mockResolvedValueOnce('token')
      .mockResolvedValueOnce('token')
      .mockRejectedValueOnce(tokenError);
    const callback = vi.fn();
    const subscription = createApi(token).subscribe(query, {}, callback);

    await vi.waitFor(() => expect(callback.mock.calls.length).toBeGreaterThanOrEqual(4));
    await subscription.unsubscribe();
    expect(callback.mock.calls.slice(0, 4)).toEqual([
      [null, expect.any(ResultSet)],
      [tokenError],
      [null, expect.any(ResultSet)],
      [null, expect.any(ResultSet)],
    ]);
  });

  test('unsubscribe during the first call of the token function stops the subscription', async () => {
    const request = mockRequest();
    let failToken: (e: Error) => void = () => undefined;
    const token = vi.fn(() => new Promise<string>((_resolve, reject) => { failToken = reject; }));
    const callback = vi.fn();
    const unsubscribed = createApi(token).subscribe(query, {}, callback).unsubscribe();

    failToken(tokenError);
    await unsubscribed;
    expect(callback).not.toHaveBeenCalled();
    expect(token).toHaveBeenCalledTimes(1);
    expect(request).not.toHaveBeenCalled();
  });

  test('unsubscribe in the callback of a later token error stops further calls', async () => {
    mockRequest();
    const token = vi.fn(async () => 'token')
      .mockResolvedValueOnce('token')
      .mockResolvedValueOnce('token')
      .mockRejectedValueOnce(tokenError);
    const calls: unknown[] = [];
    let unsubscribed: Promise<void> | undefined;
    const subscription = createApi(token).subscribe(query, {}, (error) => {
      calls.push(error);
      if (error) {
        unsubscribed = subscription.unsubscribe();
      }
    });

    await vi.waitFor(() => expect(unsubscribed).toBeDefined());
    await unsubscribed;
    await new Promise(resolve => setTimeout(resolve, 50));
    expect(calls).toEqual([null, tokenError]);
  });

  test('a subscription superseded while it waits to retry sends no request', async () => {
    const request = mockRequest();
    const mutexObj: Record<string, unknown> = {};
    const token = vi.fn(async () => 'token').mockRejectedValueOnce(tokenError);
    const callback = vi.fn(() => { mutexObj.query = 'newer'; });
    // Superseded right after the callback, so the wait has to start first
    createApi(token).subscribe(query, { mutexObj, mutexKey: 'query' }, () => { setTimeout(callback, 0); });

    await vi.waitFor(() => expect(callback).toHaveBeenCalledTimes(1), { interval: 1 });
    await new Promise(resolve => setTimeout(resolve, 50));
    expect(token).toHaveBeenCalledTimes(1);
    expect(request).not.toHaveBeenCalled();
  });

  test('unsubscribe while the token is pending sends no request once it arrives', async () => {
    const request = mockRequest();
    let resolveToken: (token: string) => void = () => undefined;
    const callback = vi.fn();
    const unsubscribed = createApi(() => new Promise<string>(resolve => { resolveToken = resolve; }))
      .subscribe(query, {}, callback)
      .unsubscribe();

    resolveToken('token');
    await unsubscribed;
    expect(callback).not.toHaveBeenCalled();
    expect(request).not.toHaveBeenCalled();
  });

  test('unsubscribe stops the retries without waiting for the next poll', async () => {
    const request = mockRequest();
    const token = vi.fn(async () => { throw tokenError; });
    const callback = vi.fn();
    const subscription = createApi(token, 60).subscribe(query, {}, callback);

    await vi.waitFor(() => expect(callback).toHaveBeenCalledTimes(1));
    await subscription.unsubscribe();
    expect(token).toHaveBeenCalledTimes(1);
    expect(request).not.toHaveBeenCalled();
  });
});

describe('CubeApi Mutex Cancellation', () => {
  afterEach(() => {
    vi.clearAllMocks();
    vi.restoreAllMocks();
  });

  test('should return null for cancelled query when a newer query invalidates it', async () => {
    vi.spyOn(HttpTransport.prototype, 'request').mockImplementation(() => ({
      subscribe: (cb) => Promise.resolve(cb({
        status: 200,
        text: () => Promise.resolve(JSON.stringify(DescriptiveQueryResponse)),
        json: () => Promise.resolve(DescriptiveQueryResponse)
      } as any,
      async () => undefined as any))
    }));

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1',
    });

    const mutexObj: Record<string, number> = {};
    const query = DescriptiveQueryRequest as Query;

    // Fire two concurrent loads with the same mutexObj and mutexKey.
    // The second call overwrites mutexObj['key'] before either resolves,
    // so the first call's checkMutex() detects a mismatch and gets cancelled.
    const [first, second] = await Promise.all([
      cubeApi.load(query, { mutexObj, mutexKey: 'key' }),
      cubeApi.load(query, { mutexObj, mutexKey: 'key' }),
    ]);

    expect(first).toBeNull();
    expect(second).toBeInstanceOf(ResultSet);
  });

  test('should return ResultSet when no mutex cancellation occurs', async () => {
    vi.spyOn(HttpTransport.prototype, 'request').mockImplementation(() => ({
      subscribe: (cb) => Promise.resolve(cb({
        status: 200,
        text: () => Promise.resolve(JSON.stringify(DescriptiveQueryResponse)),
        json: () => Promise.resolve(DescriptiveQueryResponse)
      } as any,
      async () => undefined as any))
    }));

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1',
    });

    const mutexObj: Record<string, number> = {};
    const res = await cubeApi.load(DescriptiveQueryRequest as Query, { mutexObj, mutexKey: 'key' });

    expect(res).toBeInstanceOf(ResultSet);
    expect(res.rawData()).toEqual(DescriptiveQueryResponse.results[0].data);
  });

  test('should propagate non-mutex errors', async () => {
    const errorBody = { error: 'Internal Server Error' };

    vi.spyOn(HttpTransport.prototype, 'request').mockImplementation(() => ({
      subscribe: (cb) => Promise.resolve(cb({
        status: 500,
        text: () => Promise.resolve(JSON.stringify(errorBody)),
        json: () => Promise.resolve(errorBody)
      } as any,
      async () => undefined as any))
    }));

    const cubeApi = new CubeApi('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1',
    });

    const mutexObj: Record<string, number> = {};

    await expect(
      cubeApi.load(DescriptiveQueryRequest as Query, { mutexObj, mutexKey: 'key' })
    ).rejects.toThrow(RequestError);
  });
});

describe('CubeApi subscribe with a token function', () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  const query: Query = { measures: ['Orders.count'] };

  const createTokenFunction = () => {
    let calls = 0;
    return vi.fn(async () => `T${++calls}`);
  };

  test('every request over HTTP carries a new token', async () => {
    const tokens: (string | undefined)[] = [];
    vi.spyOn(HttpTransport.prototype, 'request').mockImplementation(function request(this: HttpTransport) {
      const send = (cb: any): Promise<any> => {
        tokens.push(this.authorization);
        return Promise.resolve(cb({
          status: 200,
          text: () => Promise.resolve(JSON.stringify(DescriptiveQueryResponse)),
        }, () => send(cb)));
      };
      return { subscribe: send };
    });

    const subscription = new CubeApi(createTokenFunction(), {
      apiUrl: 'http://localhost:4000/cubejs-api/v1',
      pollInterval: 0.01,
    }).subscribe(query, {}, vi.fn());

    await vi.waitFor(() => expect(tokens.length).toBeGreaterThanOrEqual(4));
    await subscription.unsubscribe();
    expect(tokens.slice(0, 4)).toEqual(['T1', 'T2', 'T3', 'T4']);
  });

  test('the first result over a persistent connection does not change its token', async () => {
    const token = createTokenFunction();
    const transport = {
      authorization: undefined,
      request: () => ({
        // Sends one result, then waits for the next one
        subscribe: (cb: any) => Promise.resolve(cb({
          status: 200,
          text: () => Promise.resolve(JSON.stringify(DescriptiveQueryResponse)),
        }, () => new Promise(() => undefined))),
        unsubscribe: async () => undefined,
      }),
    };
    const callback = vi.fn();
    const subscription = new CubeApi(token, {
      apiUrl: 'ws://localhost:4000',
      transport: transport as any,
    }).subscribe(query, {}, callback);

    await vi.waitFor(() => expect(callback).toHaveBeenCalledWith(null, expect.any(ResultSet)));
    await subscription.unsubscribe();
    expect(token).toHaveBeenCalledTimes(1);
    expect(transport.authorization).toBe('T1');
  });
});

describe('CubeApi subscribe with a signal over HTTP', () => {
  const query: Query = { measures: ['Orders.count'] };
  const pollInterval = 0.01;
  // Long enough for several more polls
  const waitForPolls = () => new Promise(resolve => setTimeout(resolve, pollInterval * 1000 * 10));

  // Like `fetch`: fails when the signal is aborted. Requests after the first `answered` ones stay pending
  const mockFetch = (answered = Infinity) => {
    let requests = 0;
    return vi.spyOn(globalThis, 'fetch').mockImplementation((_url, init) => new Promise((resolve, reject) => {
      const signal = init!.signal!;
      const fail = () => reject(signal.reason);
      if (signal.aborted) {
        fail();
        return;
      }
      signal.addEventListener('abort', fail);
      if (++requests <= answered) {
        resolve(new Response(JSON.stringify(DescriptiveQueryResponse)));
      }
    }));
  };

  const createApi = (options = {}, token: string | (() => Promise<string>) = 'token') => new CubeApi(token, {
    apiUrl: 'http://localhost:4000/cubejs-api/v1',
    pollInterval,
    ...options,
  });

  const errorsOf = (callback: any) => callback.mock.calls.map(([e]: any) => e?.message).filter(Boolean);

  afterEach(() => {
    vi.restoreAllMocks();
  });

  test('an abort during a request reports one error and stops polling', async () => {
    const fetchMock = mockFetch(1);
    const controller = new AbortController();
    const callback = vi.fn();
    createApi().subscribe(query, { signal: controller.signal }, callback);

    await vi.waitFor(() => expect(fetchMock).toHaveBeenCalledTimes(2));
    controller.abort();
    await waitForPolls();

    expect(errorsOf(callback)).toEqual(['aborted']);
    expect(fetchMock).toHaveBeenCalledTimes(2);
  });

  test('an abort between polls reports one error and stops polling', async () => {
    mockFetch();
    const controller = new AbortController();
    const callback = vi.fn();
    createApi().subscribe(query, { signal: controller.signal }, callback);

    await vi.waitFor(() => expect(callback).toHaveBeenCalledWith(null, expect.any(ResultSet)));
    // The callback has returned, so the subscription waits for its next poll
    controller.abort();
    await waitForPolls();

    expect(errorsOf(callback)).toEqual(['aborted']);
  });

  test('an abort with a reason is not retried', async () => {
    const fetchMock = mockFetch(1);
    const controller = new AbortController();
    const callback = vi.fn();
    createApi({ networkErrorRetries: 3 }).subscribe(query, { signal: controller.signal }, callback);

    await vi.waitFor(() => expect(fetchMock).toHaveBeenCalledTimes(2));
    controller.abort(new Error('closed'));
    await waitForPolls();

    expect(errorsOf(callback)).toEqual(['network Error']);
    expect(fetchMock).toHaveBeenCalledTimes(2);
  });

  test.each([
    [502, 0],
    [502, 1],
    [500, 0],
  ])('an abort before the body of a %i response is read is reported as aborted (%i retries)', async (status, networkErrorRetries) => {
    mockFetch().mockImplementationOnce(async (_url, init) => new Response(new ReadableStream({
      // Like `fetch`: an abort fails a body that isn't read yet
      start: (body) => init!.signal!.addEventListener('abort', () => body.error(init!.signal!.reason)),
    }), { status }));
    const controller = new AbortController();
    let tokenCalls = 0;
    const token = async () => {
      // The second call comes after the response, before its body is read
      if (++tokenCalls === 2) {
        controller.abort();
      }
      return 'token';
    };
    const callback = vi.fn();
    createApi({ networkErrorRetries }, token).subscribe(query, { signal: controller.signal }, callback);

    await vi.waitFor(() => expect(callback).toHaveBeenCalled());
    await waitForPolls();

    expect(errorsOf(callback)).toEqual(['aborted']);
    expect(callback).toHaveBeenCalledTimes(1);
  });

  test('an abort in the callback stops polling', async () => {
    const fetchMock = mockFetch();
    const controller = new AbortController();
    const callback = vi.fn(() => controller.abort());
    createApi().subscribe(query, { signal: controller.signal }, callback);

    await vi.waitFor(() => expect(callback).toHaveBeenCalled());
    await waitForPolls();

    expect(callback).toHaveBeenCalledTimes(1);
    expect(fetchMock).toHaveBeenCalledTimes(1);
  });

  test.each([
    ['client', (signal: AbortSignal) => ({ signal })],
    ['transport', (signal: AbortSignal) => ({
      transport: new HttpTransport({ authorization: 'token', apiUrl: 'http://localhost:4000/cubejs-api/v1', signal }),
    })],
  ])('aborting the signal of the %s stops polling', async (_name, createOptions) => {
    const fetchMock = mockFetch(1);
    const controller = new AbortController();
    const callback = vi.fn();
    createApi(createOptions(controller.signal)).subscribe(query, {}, callback);

    await vi.waitFor(() => expect(fetchMock).toHaveBeenCalledTimes(2));
    controller.abort();
    await waitForPolls();

    expect(errorsOf(callback)).toEqual(['aborted']);
  });

  test('the signal of a call takes precedence over the signal of the client', async () => {
    const fetchMock = mockFetch();
    const callback = vi.fn();
    const subscription = createApi({ signal: AbortSignal.abort() })
      .subscribe(query, { signal: new AbortController().signal }, callback);

    await vi.waitFor(() => expect(fetchMock.mock.calls.length).toBeGreaterThanOrEqual(3));
    await subscription.unsubscribe();

    expect(errorsOf(callback)).toEqual([]);
  });

  test('an abort stops the retries of a token function that throws', async () => {
    const controller = new AbortController();
    const token = vi.fn(async () => {
      throw new Error('no token');
    });
    const callback = vi.fn(() => controller.abort());
    createApi({}, token).subscribe(query, { signal: controller.signal }, callback);

    await vi.waitFor(() => expect(callback).toHaveBeenCalled());
    await waitForPolls();

    expect(token).toHaveBeenCalledTimes(1);
    expect(errorsOf(callback)).toEqual(['no token']);
  });
});
