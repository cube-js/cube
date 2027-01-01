import { vi, MockedFunction, expectTypeOf } from 'vitest';
import HttpTransport, { TransportOptions } from '../src/HttpTransport.js';

const mockedFetch = vi.fn() as MockedFunction<typeof fetch>;

describe('HttpTransport', () => {
  const apiUrl = 'http://localhost:3000/cubejs-api/v1';
  const query = {
    measures: ['Orders.count'],
    dimensions: ['Users.country']
  };
  const queryUrlEncoded = '%7B%22measures%22%3A%5B%22Orders.count%22%5D%2C%22dimensions%22%3A%5B%22Users.country%22%5D%7D';
  const queryJson = '{"query":{"measures":["Orders.count"],"dimensions":["Users.country"]}}';

  const ids = [];
  for (let i = 0; i < 40; i++) {
    ids.push('a40b2052-4137-11eb-b378-0242ac130002');
  }
  const LargeQuery = {
    measures: ['Orders.count'],
    dimensions: ['Users.country'],
    filters: [
      {
        member: 'Users.id',
        operator: 'equals',
        values: ids
      }
    ]
  };
  const largeQueryJson = `{"query":{"measures":["Orders.count"],"dimensions":["Users.country"],"filters":[{"member":"Users.id","operator":"equals","values":${JSON.stringify(ids)}}]}}`;

  beforeAll(() => {
    vi.stubGlobal('fetch', mockedFetch);
    mockedFetch.mockReturnValue(Promise.resolve({ ok: true } as Response));
  });

  afterAll(() => {
    vi.unstubAllGlobals();
  });

  afterEach(() => {
    mockedFetch.mockClear();
  });

  test('it serializes the query object and sends it in the query string', async () => {
    const transport = new HttpTransport({
      authorization: 'token',
      apiUrl,
    });
    const req = transport.request('load', { query });
    await req.subscribe(() => { console.log('subscribe cb'); });
    expect(mockedFetch).toHaveBeenCalledTimes(1);
    expect(mockedFetch).toHaveBeenCalledWith(`${apiUrl}/load?query=${queryUrlEncoded}`, {
      method: 'GET',
      headers: {
        Authorization: 'token',
      },
      body: null
    });
  });

  test('it passes extra headers and serializes extra params', async () => {
    const extraParams = { foo: 'bar' };
    const serializedExtraParams = encodeURIComponent(JSON.stringify(extraParams));
    const transport = new HttpTransport({
      authorization: 'token',
      apiUrl,
      headers: {
        'X-Extra-Header': '42'
      }
    });
    const req = transport.request('meta', { extraParams });
    await req.subscribe(() => { console.log('subscribe cb'); });
    expect(mockedFetch).toHaveBeenCalledTimes(1);
    expect(mockedFetch).toHaveBeenCalledWith(`${apiUrl}/meta?extraParams=${serializedExtraParams}`, {
      method: 'GET',
      headers: {
        Authorization: 'token',
        'X-Extra-Header': '42'
      },
      body: null
    });
  });

  test('it sends the meta request with no query string when there are no params', async () => {
    const transport = new HttpTransport({
      authorization: 'token',
      apiUrl,
    });
    const req = transport.request('meta', { signal: undefined, baseRequestId: undefined });
    await req.subscribe(() => { console.log('subscribe cb'); });
    expect(mockedFetch).toHaveBeenCalledTimes(1);
    expect(mockedFetch.mock.calls[0]?.[0]).toBe(`${apiUrl}/meta`);
  });

  // CubeApi.meta() sends the boolean; URLSearchParams renders it as `onlyViews=true`,
  // which is what the gateway's `req.query.onlyViews === 'true'` check expects.
  test('it sends onlyViews in the meta query string', async () => {
    const transport = new HttpTransport({
      authorization: 'token',
      apiUrl,
    });
    const req = transport.request('meta', { signal: undefined, baseRequestId: undefined, onlyViews: true });
    await req.subscribe(() => { console.log('subscribe cb'); });
    expect(mockedFetch).toHaveBeenCalledTimes(1);
    expect(mockedFetch.mock.calls[0]?.[0]).toBe(`${apiUrl}/meta?onlyViews=true`);
  });

  test('it sends meta as GET when the transport method is POST', async () => {
    const transport = new HttpTransport({
      authorization: 'token',
      apiUrl,
      method: 'POST',
    });
    await transport.request('meta', { signal: undefined, baseRequestId: undefined, onlyViews: true }).subscribe(() => undefined);
    expect(mockedFetch).toHaveBeenCalledTimes(1);
    expect(mockedFetch.mock.calls[0]?.[0]).toBe(`${apiUrl}/meta?onlyViews=true`);
    expect(mockedFetch.mock.calls[0]?.[1]).toMatchObject({ method: 'GET', body: null });
    expect(mockedFetch.mock.calls[0]?.[1]?.headers).not.toHaveProperty('Content-Type');
  });

  test('it sends meta as GET even when the URL is 2000 characters or longer', async () => {
    const longApiUrl = `http://localhost:3000/${'a'.repeat(2000)}/cubejs-api/v1`;
    const transport = new HttpTransport({
      authorization: 'token',
      apiUrl: longApiUrl,
    });
    await transport.request('meta', {}).subscribe(() => undefined);
    expect(mockedFetch).toHaveBeenCalledTimes(1);
    expect(mockedFetch.mock.calls[0]?.[0]).toBe(`${longApiUrl}/meta`);
    expect(mockedFetch.mock.calls[0]?.[1]).toMatchObject({ method: 'GET', body: null });
  });

  test('it accepts only GET and POST as the method', () => {
    expectTypeOf<'GET' | 'POST' | undefined>().toEqualTypeOf<TransportOptions['method']>();
  });

  test('it serializes the query object and sends it in the body', async () => {
    const transport = new HttpTransport({
      authorization: 'token',
      apiUrl,
      method: 'POST'
    });
    const req = transport.request('load', { query });
    await req.subscribe(() => { console.log('subscribe cb'); });
    expect(mockedFetch).toHaveBeenCalledTimes(1);
    expect(mockedFetch).toHaveBeenCalledWith(`${apiUrl}/load`, {
      method: 'POST',
      headers: {
        Authorization: 'token',
        'Content-Type': 'application/json'
      },
      body: queryJson
    });
  });

  test('it use POST over GET if url length is more than 2000 characters', async () => {
    const transport = new HttpTransport({
      authorization: 'token',
      apiUrl
    });
    const req = transport.request('load', { query: LargeQuery });
    await req.subscribe(() => { console.log('subscribe cb'); });
    expect(mockedFetch).toHaveBeenCalledTimes(1);
    expect(mockedFetch).toHaveBeenCalledWith(`${apiUrl}/load`, {
      method: 'POST',
      headers: {
        Authorization: 'token',
        'Content-Type': 'application/json'
      },
      body: largeQueryJson
    });
  });

  test('it does not add Content-Type to the shared headers on POST', async () => {
    const headers = { 'X-Custom': 'value' };
    const transport = new HttpTransport({
      authorization: 'token',
      apiUrl,
      headers,
    });
    await transport.request('load', { query: LargeQuery }).subscribe(() => undefined);
    await transport.request('load', { query }).subscribe(() => undefined);

    expect(headers).toEqual({ 'X-Custom': 'value' });
    expect(mockedFetch.mock.calls[0]?.[1]?.headers).toMatchObject({ 'Content-Type': 'application/json' });
    expect(mockedFetch.mock.calls[1]?.[1]?.headers).not.toHaveProperty('Content-Type');
  });

  // Signal tests from src/tests/HttpTransport.test.js
  describe('Signal functionality', () => {
    beforeEach(() => {
      // Default mock implementation for signal tests
      mockedFetch.mockImplementation(() => Promise.resolve({
        json: () => Promise.resolve({ data: 'test data' }),
        ok: true,
        status: 200
      }) as any);
    });

    afterEach(() => {
      mockedFetch.mockClear();
    });

    test('should pass the signal to fetch when provided in constructor', async () => {
      const controller = new AbortController();
      const { signal } = controller;

      const transport = new HttpTransport({
        authorization: 'token',
        apiUrl: 'http://localhost:4000/cubejs-api/v1',
        signal
      });

      const request = transport.request('load', { query: { measures: ['Orders.count'] } });

      // Start the request
      const promise = request.subscribe((result) => result);

      // Wait for fetch to be called
      await Promise.resolve();

      // Ensure fetch was called with the signal
      expect(mockedFetch).toHaveBeenCalledTimes(1);
      expect(mockedFetch.mock.calls[0]?.[1]?.signal).toBe(signal);

      await promise;
    });

    test('should pass the signal to fetch when provided in request method', async () => {
      const controller = new AbortController();
      const { signal } = controller;

      const transport = new HttpTransport({
        authorization: 'token',
        apiUrl: 'http://localhost:4000/cubejs-api/v1'
      });

      const request = transport.request('load', {
        query: { measures: ['Orders.count'] },
        signal
      });

      // Start the request
      const promise = request.subscribe((result) => result);

      // Wait for fetch to be called
      await Promise.resolve();

      // Ensure fetch was called with the signal
      expect(mockedFetch).toHaveBeenCalledTimes(1);
      expect(mockedFetch.mock.calls[0]?.[1]?.signal).toBe(signal);

      await promise;
    });

    test('should prioritize request signal over constructor signal', async () => {
      const controller1 = new AbortController();
      const controller2 = new AbortController();

      const transport = new HttpTransport({
        authorization: 'token',
        apiUrl: 'http://localhost:4000/cubejs-api/v1',
        signal: controller1.signal
      });

      const request = transport.request('load', {
        query: { measures: ['Orders.count'] },
        signal: controller2.signal
      });

      // Start the request
      const promise = request.subscribe((result) => result);

      // Wait for fetch to be called
      await Promise.resolve();

      // Ensure fetch was called with the request signal, not the constructor signal
      expect(mockedFetch).toHaveBeenCalledTimes(1);
      expect(mockedFetch.mock.calls[0]?.[1]?.signal).toBe(controller2.signal);
      expect(mockedFetch.mock.calls[0]?.[1]?.signal).not.toBe(controller1.signal);

      await promise;
    });

    test('should create AbortSignal.timeout from fetchTimeout if signal not provided', async () => {
      // Mock AbortSignal.timeout
      const originalTimeout = AbortSignal.timeout;
      const mockTimeoutSignal = {};
      AbortSignal.timeout = vi.fn().mockReturnValue(mockTimeoutSignal);

      const transport = new HttpTransport({
        authorization: 'token',
        apiUrl: 'http://localhost:4000/cubejs-api/v1',
        fetchTimeout: 5000
      });

      const request = transport.request('load', {
        query: { measures: ['Orders.count'] }
      });

      // Start the request
      const promise = request.subscribe((result) => result);

      // Wait for fetch to be called
      await Promise.resolve();

      // Ensure fetch was called with the timeout signal
      expect(mockedFetch).toHaveBeenCalledTimes(1);
      expect(mockedFetch.mock.calls[0]?.[1]?.signal).toBe(mockTimeoutSignal);
      expect(AbortSignal.timeout).toHaveBeenCalledWith(5000);

      // Restore original implementation
      AbortSignal.timeout = originalTimeout;

      await promise;
    });

    test('should handle request abortion', async () => {
      // Create a mock Promise and resolver function to control Promise completion
      let resolveFetch;
      const fetchPromise = new Promise<Response>(resolve => {
        resolveFetch = resolve;
      });

      // Mock fetch to return our controlled Promise
      mockedFetch.mockImplementationOnce(() => fetchPromise);

      const controller = new AbortController();
      const { signal } = controller;

      const transport = new HttpTransport({
        authorization: 'token',
        apiUrl: 'http://localhost:4000/cubejs-api/v1'
      });

      const request = transport.request('load', {
        query: { measures: ['Orders.count'] },
        signal
      });

      // Start the request but don't wait for it to complete
      const requestPromise = request.subscribe((result) => result);

      // Wait for fetch to be called
      await Promise.resolve();

      // Ensure fetch was called with the signal
      expect(mockedFetch).toHaveBeenCalledTimes(1);
      expect(mockedFetch.mock.calls[0]?.[1]?.signal).toBe(signal);

      // Abort the request
      controller.abort();

      // Resolve the fetch Promise, simulating request completion
      resolveFetch!({
        json: () => Promise.resolve({ data: 'aborted data' }),
        ok: true,
        status: 200
      });

      // Wait for the request Promise to complete
      await requestPromise;
    }, 10000); // Set 10-second timeout
  });

  describe('requestStream fetch timeout', () => {
    const streamResponse = () => ({
      ok: true,
      status: 200,
      body: new ReadableStream<Uint8Array>({
        start(controller) {
          controller.enqueue(new TextEncoder().encode('{"data":[["a"]]}\n'));
          controller.close();
        },
      }),
    }) as Response;

    beforeEach(() => {
      vi.useFakeTimers();
      mockedFetch.mockImplementation(() => Promise.resolve(streamResponse()));
    });

    afterEach(() => {
      vi.useRealTimers();
    });

    test('clears the timer once the stream is read to the end', async () => {
      const transport = new HttpTransport({ authorization: 'token', apiUrl });
      const { stream } = transport.requestStream('cubesql', { method: 'POST', fetchTimeout: 6000 });

      const chunks: Uint8Array[] = [];
      for await (const chunk of await stream()) {
        chunks.push(chunk);
      }

      expect(chunks).toHaveLength(1);
      // A pending timer keeps a Node.js process alive until it fires.
      expect(vi.getTimerCount()).toBe(0);
    });

    test('clears the timer when the request fails', async () => {
      mockedFetch.mockImplementationOnce(() => Promise.resolve({ ok: false, status: 500, statusText: 'Error' } as Response));
      const transport = new HttpTransport({ authorization: 'token', apiUrl });
      const { stream } = transport.requestStream('cubesql', { method: 'POST', fetchTimeout: 6000 });

      await expect(stream()).rejects.toThrow('HTTP 500');
      expect(vi.getTimerCount()).toBe(0);
    });

    test('clears the timer on unsubscribe', async () => {
      const transport = new HttpTransport({ authorization: 'token', apiUrl });
      const { unsubscribe } = transport.requestStream('cubesql', { method: 'POST', fetchTimeout: 6000 });

      await unsubscribe?.();
      expect(vi.getTimerCount()).toBe(0);
    });

    test('aborts the request when the reader stops early', async () => {
      const transport = new HttpTransport({ authorization: 'token', apiUrl });
      const { stream } = transport.requestStream('cubesql', { method: 'POST', fetchTimeout: 6000 });

      // eslint-disable-next-line no-unreachable-loop
      for await (const _chunk of await stream()) {
        break;
      }

      expect(mockedFetch.mock.calls[0]?.[1]?.signal?.aborted).toBe(true);
      expect(vi.getTimerCount()).toBe(0);
    });

    test.each([
      ['without a timeout', {}],
      ['with a caller signal', { signal: new AbortController().signal }],
    ])('cancels the response body when the reader stops early, %s', async (_name, options) => {
      const cancel = vi.fn();
      mockedFetch.mockImplementationOnce(() => Promise.resolve({
        ok: true,
        status: 200,
        // The server still has rows to send: the body never closes by itself.
        body: new ReadableStream<Uint8Array>({
          pull(controller) {
            controller.enqueue(new TextEncoder().encode('{"data":[["a"]]}\n'));
          },
          cancel,
        }),
      } as Response));
      const transport = new HttpTransport({ authorization: 'token', apiUrl });
      const { stream } = transport.requestStream('cubesql', { method: 'POST', ...options });

      // eslint-disable-next-line no-unreachable-loop
      for await (const _chunk of await stream()) {
        break;
      }

      expect(cancel).toHaveBeenCalledTimes(1);
    });

    test('cancels the unread body of a failed response', async () => {
      const cancel = vi.fn();
      mockedFetch.mockImplementationOnce(() => Promise.resolve({
        ok: false,
        status: 500,
        statusText: 'Error',
        body: new ReadableStream<Uint8Array>({ cancel }),
      } as Response));
      const transport = new HttpTransport({ authorization: 'token', apiUrl });
      const { stream } = transport.requestStream('cubesql', { method: 'POST' });

      await expect(stream()).rejects.toThrow('HTTP 500');
      expect(cancel).toHaveBeenCalledTimes(1);
    });

    test('aborts the request when it fails', async () => {
      mockedFetch.mockImplementationOnce(() => Promise.resolve({ ok: false, status: 500, statusText: 'Error' } as Response));
      const transport = new HttpTransport({ authorization: 'token', apiUrl });
      const { stream } = transport.requestStream('cubesql', { method: 'POST', fetchTimeout: 6000 });

      await expect(stream()).rejects.toThrow('HTTP 500');
      expect(mockedFetch.mock.calls[0]?.[1]?.signal?.aborted).toBe(true);
    });

    test('still aborts a request that outlives the timeout', async () => {
      mockedFetch.mockImplementationOnce(() => new Promise(() => undefined));
      const transport = new HttpTransport({ authorization: 'token', apiUrl });
      const { stream } = transport.requestStream('cubesql', { method: 'POST', fetchTimeout: 6000 });

      stream();
      await vi.advanceTimersByTimeAsync(6000);

      expect(mockedFetch.mock.calls[0]?.[1]?.signal?.aborted).toBe(true);
    });
  });
});
