// @vitest-environment node
import { afterEach, beforeEach, describe, expect, test, vi } from 'vitest';
import HttpTransport from '../src/HttpTransport.js';
import { CubeApi } from '../src/index.js';

const apiUrl = 'http://localhost:4000/cubejs-api/v1';

// Like native fetch: never answers, and rejects with the signal's reason once it aborts.
const hangingFetch = vi.fn((_url: RequestInfo | URL, init?: RequestInit) => new Promise<Response>((_resolve, reject) => {
  const signal = init?.signal;
  if (!signal) {
    return;
  }
  if (signal.aborted) {
    reject(signal.reason);
    return;
  }
  signal.addEventListener('abort', () => reject(signal.reason), { once: true });
}));

// An AbortSignal look-alike, as polyfills such as abort-controller provide
class PolyfilledAbortController {
  public readonly signal = Object.assign(new EventTarget(), { aborted: false, reason: undefined as unknown }) as unknown as AbortSignal;

  public abort(reason?: unknown) {
    Object.assign(this.signal, { aborted: true, reason });
    this.signal.dispatchEvent(new Event('abort'));
  }
}

const fetchSignal = () => hangingFetch.mock.calls[0]?.[1]?.signal as AbortSignal;

// Resolves with the promise's outcome, or with 'pending' if it hasn't settled within `ms`.
const settled = (promise: Promise<unknown>, ms = 1000) => Promise.race([
  promise.then(() => 'resolved', () => 'rejected'),
  new Promise((resolve) => { setTimeout(() => resolve('pending'), ms); }),
]);

const load = (transport: HttpTransport, params: Record<string, unknown> = {}) => transport
  .request('load', { query: { measures: ['Orders.count'] }, ...params })
  .subscribe((result) => result);

beforeEach(() => {
  hangingFetch.mockClear();
  vi.stubGlobal('fetch', hangingFetch);
});

afterEach(() => {
  vi.unstubAllGlobals();
});

describe.each([
  ['with AbortSignal.any', true],
  ['without AbortSignal.any', false],
] as const)('HttpTransport signals %s', (_, hasAny) => {
  const originalAny = AbortSignal.any;

  beforeEach(() => {
    if (!hasAny) {
      Object.assign(AbortSignal, { any: undefined });
    }
  });

  afterEach(() => {
    AbortSignal.any = originalAny;
  });

  describe('request', () => {
    type Sources = { signal?: boolean; fetchTimeout?: number };
    test.each<[string, Sources, Sources]>([
      ['the client fetchTimeout to a request with its own signal', { fetchTimeout: 20 }, { signal: true }],
      ['the client fetchTimeout when the client has a signal', { fetchTimeout: 20, signal: true }, {}],
      ['the request fetchTimeout to a request with its own signal', {}, { signal: true, fetchTimeout: 20 }],
    ])('applies %s', async (_name, client, own) => {
      const signal = (sources: Sources) => (sources.signal ? new AbortController().signal : undefined);
      const transport = new HttpTransport({ apiUrl, fetchTimeout: client.fetchTimeout, signal: signal(client) });

      expect(await settled(load(transport, { fetchTimeout: own.fetchTimeout, signal: signal(own) }))).toBe('resolved');
      expect(fetchSignal().reason?.name).toBe('TimeoutError');
    });

    test.each([
      ['client signal', AbortController],
      ['polyfilled client signal', PolyfilledAbortController],
    ])('cancels a request with its own signal when the %s aborts', async (_name, Controller) => {
      const client = new Controller();
      const transport = new HttpTransport({ apiUrl, signal: client.signal });
      const result = load(transport, { signal: new AbortController().signal });

      client.abort('client gone');

      expect(await settled(result)).toBe('resolved');
      expect(fetchSignal().reason).toBe('client gone');
    });

    test('cancels a request when its own signal aborts while the client has a signal and a timeout', async () => {
      const own = new AbortController();
      const transport = new HttpTransport({ apiUrl, signal: new AbortController().signal, fetchTimeout: 60_000 });
      const result = load(transport, { signal: own.signal });

      own.abort();

      expect(await result).toEqual({ error: 'aborted' });
      expect(fetchSignal().reason?.name).toBe('AbortError');
    });

    test('fails at once when one of the signals has already aborted', async () => {
      const client = new AbortController();
      client.abort('already gone');
      const transport = new HttpTransport({ apiUrl, signal: client.signal, fetchTimeout: 60_000 });

      expect(await settled(load(transport, { signal: new AbortController().signal }))).toBe('resolved');
      expect(fetchSignal().reason).toBe('already gone');
    });

    test('passes a single signal to fetch as is', async () => {
      const own = new AbortController();
      const transport = new HttpTransport({ apiUrl });
      const result = load(transport, { signal: own.signal });

      expect(fetchSignal()).toBe(own.signal);
      own.abort();
      await result;
    });
  });

  describe('requestStream', () => {
    const stream = (transport: HttpTransport, signal?: AbortSignal, fetchTimeout?: number) => transport
      .requestStream('cubesql', { signal, fetchTimeout, params: { query: 'SELECT 1' } })
      .stream();

    test('applies fetchTimeout to a stream with its own signal', async () => {
      const transport = new HttpTransport({ apiUrl });

      expect(await settled(stream(transport, new AbortController().signal, 20))).toBe('rejected');
      expect(fetchSignal().reason?.name).toBe('AbortError');
    });

    test('clears the stream timeout on unsubscribe', async () => {
      vi.useFakeTimers();
      try {
        const response = new HttpTransport({ apiUrl, fetchTimeout: 60_000 })
          .requestStream('cubesql', { signal: new AbortController().signal, params: { query: 'SELECT 1' } });
        expect(vi.getTimerCount()).toBe(1);

        await response.unsubscribe?.();

        expect(vi.getTimerCount()).toBe(0);
      } finally {
        vi.useRealTimers();
      }
    });

    test('cancels a stream with its own signal when the client signal aborts', async () => {
      const client = new AbortController();
      const transport = new HttpTransport({ apiUrl, signal: client.signal });
      const result = stream(transport, new AbortController().signal);

      client.abort();

      expect(await settled(result)).toBe('rejected');
    });
  });

  test.skipIf(hasAny)('stops listening to every signal once one aborts', async () => {
    const client = new AbortController();
    const own = new AbortController();
    const clientRemove = vi.spyOn(client.signal, 'removeEventListener');
    const ownRemove = vi.spyOn(own.signal, 'removeEventListener');
    const transport = new HttpTransport({ apiUrl, signal: client.signal });
    const result = load(transport, { signal: own.signal });

    own.abort();
    await result;

    expect(clientRemove).toHaveBeenCalledWith('abort', expect.any(Function));
    expect(ownRemove).toHaveBeenCalledWith('abort', expect.any(Function));
  });

  test('cubeSql applies its timeout to a query with a signal', async () => {
    const cubeApi = new CubeApi('token', { apiUrl });

    expect(await settled(cubeApi.cubeSql('SELECT 1', { signal: new AbortController().signal, timeout: 20 }))).toBe('rejected');
    expect(fetchSignal().reason?.name).toBe('TimeoutError');
  });
});
