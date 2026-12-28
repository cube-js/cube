import { EventEmitter } from 'events';

import { PrestoDriver } from '../../src/PrestoDriver';

/**
 * Regression test for custom headers being dropped on `nextUri` poll requests.
 *
 * The upstream `presto-client` only applies custom headers to the initial
 * `POST /v1/statement` request. The `nextUri` GET polls were issued with empty
 * headers, so proxy/gateway auth headers were lost after the first request and
 * the query failed with "User authentication failed".
 *
 * Rather than standing up a real Presto/Trino server, we mock the HTTP
 * transport that `presto-client` uses (`follow-redirects/http`) and let the
 * real client + driver logic run on top of it. The mock records the headers it
 * sees on every request, so we can assert the custom headers reach the
 * `nextUri` poll — not just the initial POST.
 */

type RecordedRequest = {
  protocol: string;
  method: string;
  host: string;
  port: string | number;
  path: string;
  headers: Record<string, string>;
};

const mockRecorded: RecordedRequest[] = [];

// The number of upcoming POST requests to answer with 503, which `presto-client` retries.
let mockPostFailures = 0;

// Drives a single fake HTTP round-trip the way `presto-client` expects:
// `request(options, onResponse)` returns a writable request emitter; once it is
// `end()`ed we invoke `onResponse(res)` and stream a JSON body back.
const mockHttpRequest = jest.fn((protocol: string, opts: any, onResponse: (res: any) => void) => {
  mockRecorded.push({
    protocol,
    method: opts.method,
    host: opts.host,
    port: opts.port,
    path: opts.path,
    headers: { ...opts.headers },
  });

  const failing = opts.method === 'POST' && mockPostFailures > 0;
  if (failing) {
    mockPostFailures -= 1;
  }

  const res: any = new EventEmitter();
  res.statusCode = failing ? 503 : 200;
  res.setEncoding = () => res;

  const req: any = new EventEmitter();
  req.write = () => true;
  req.destroy = () => req;
  req.end = () => {
    process.nextTick(() => {
      onResponse(res);

      const body = opts.method === 'POST'
        ? JSON.stringify({
          id: 'q1',
          infoUri: 'http://coordinator.local:8080/v1/query/q1',
          // Point the poll at a different host to also assert that the
          // upstream nextUri host-following behaviour is preserved.
          nextUri: 'http://worker.internal:8081/v1/statement/q1/1',
          stats: { state: 'QUEUED' },
        })
        : JSON.stringify({
          id: 'q1',
          infoUri: 'http://coordinator.local:8080/v1/query/q1',
          stats: { state: 'FINISHED' },
          columns: [{ name: 'one', type: 'integer' }],
          data: [[1]],
        });

      res.emit('data', failing ? '' : body);
      res.emit('end');
    });
  };

  return req;
});

jest.mock('follow-redirects/http', () => ({
  Agent: class {},
  request: (opts: any, onResponse: any) => mockHttpRequest('http:', opts, onResponse),
}));

jest.mock('follow-redirects/https', () => ({
  Agent: class {},
  request: (opts: any, onResponse: any) => mockHttpRequest('https:', opts, onResponse),
}));

describe('PrestoDriver custom headers', () => {
  beforeEach(() => {
    mockRecorded.length = 0;
    mockPostFailures = 0;
    mockHttpRequest.mockClear();
  });

  it('sends custom headers on every request, including nextUri polls', async () => {
    const driver = new PrestoDriver({
      host: 'coordinator.local',
      port: '8080',
      catalog: 'test',
      schema: 'default',
      dataSource: 'default',
      // Poll fast so the test doesn't wait on the default 800ms interval.
      checkInterval: 1,
      headers: {
        'X-Custom-Header': 'custom-value',
        'Proxy-Authorization': 'Basic dGVzdA==',
      },
    } as any);

    const rows = await driver.query('SELECT 1', []);
    expect(rows).toEqual([{ one: 1 }]);

    const post = mockRecorded.find((r) => r.method === 'POST');
    const poll = mockRecorded.find((r) => r.method === 'GET');

    expect(post).toBeDefined();
    expect(poll).toBeDefined();

    // The initial POST goes to the configured coordinator with the headers.
    expect(post!.host).toBe('coordinator.local');
    expect(post!.headers['X-Custom-Header']).toBe('custom-value');
    expect(post!.headers['Proxy-Authorization']).toBe('Basic dGVzdA==');

    // The nextUri poll must follow the nextUri host *and* carry the custom
    // headers — the header drop is what regressed.
    expect(poll!.host).toBe('worker.internal');
    expect(poll!.port).toBe('8081');
    expect(poll!.headers['X-Custom-Header']).toBe('custom-value');
    expect(poll!.headers['Proxy-Authorization']).toBe('Basic dGVzdA==');
  });

  describe('requestId trace token', () => {
    const createDriver = (config: Record<string, unknown> = {}) => new PrestoDriver({
      host: 'coordinator.local',
      port: '8080',
      catalog: 'test',
      schema: 'default',
      dataSource: 'default',
      checkInterval: 1,
      ...config,
    } as any);

    it('tags the initial POST of query() with the request UUID', async () => {
      const driver = createDriver({ headers: { 'X-Custom-Header': 'custom-value' } });

      await driver.query('SELECT 1', [], { requestId: 'abc-123-span-2' });

      const post = mockRecorded.find((r) => r.method === 'POST');
      const poll = mockRecorded.find((r) => r.method === 'GET');

      expect(post!.headers['X-Presto-Trace-Token']).toBe('abc-123');
      expect(post!.headers['X-Custom-Header']).toBe('custom-value');
      expect(poll!.headers['X-Presto-Trace-Token']).toBeUndefined();
      expect(poll!.headers['X-Custom-Header']).toBe('custom-value');
    });

    it('tags the initial POST of stream()', async () => {
      const driver = createDriver();

      const { rowStream } = await driver.stream('SELECT 1', [], { highWaterMark: 1, requestId: 'stream-req-span-1' });

      for await (const _row of rowStream) {
        // drain
      }

      const post = mockRecorded.find((r) => r.method === 'POST');
      expect(post!.headers['X-Presto-Trace-Token']).toBe('stream-req');
    });

    it('uses the Trino header name for the trino engine', async () => {
      const driver = createDriver({ engine: 'trino' });

      await driver.query('SELECT 1', [], { requestId: 'trino-req' });

      const post = mockRecorded.find((r) => r.method === 'POST');
      expect(post!.headers['X-Trino-Trace-Token']).toBe('trino-req');
      expect(post!.headers['X-Presto-Trace-Token']).toBeUndefined();
    });

    it('skips the trace token for an invalid requestId and still runs the query', async () => {
      const driver = createDriver();

      for (const requestId of ['bad\u0001id', 'refresh-Ж', 'a'.repeat(129)]) {
        mockRecorded.length = 0;
        const rows = await driver.query('SELECT 1', [], { requestId });
        expect(rows).toEqual([{ one: 1 }]);

        const post = mockRecorded.find((r) => r.method === 'POST');
        expect(post!.headers['X-Presto-Trace-Token']).toBeUndefined();
      }
    });

    it('tags downloadQueryResults() without streamImport', async () => {
      const driver = createDriver();

      await driver.downloadQueryResults('SELECT 1', [], { highWaterMark: 1, requestId: 'download-req-span-1' });

      const post = mockRecorded.find((r) => r.method === 'POST');
      expect(post!.headers['X-Presto-Trace-Token']).toBe('download-req');
    });

    it('tags every statement of an export bucket unload', async () => {
      class TestPrestoDriver extends PrestoDriver {
        protected override async extractUnloadedFilesFromS3(): Promise<string[]> {
          return [];
        }
      }

      const driver = new TestPrestoDriver({
        host: 'coordinator.local',
        port: '8080',
        catalog: 'test',
        schema: 'default',
        dataSource: 'default',
        checkInterval: 1,
        bucketType: 's3',
        exportBucket: 'bucket',
      } as any);

      await driver.unload('stb.orders', {
        maxFileSize: 64,
        query: { sql: 'SELECT 1 AS one', params: [] },
        requestId: 'unload-req-span-1',
      });

      const posts = mockRecorded.filter((r) => r.method === 'POST');
      // column type probe, CREATE TABLE ... AS, DROP TABLE
      expect(posts).toHaveLength(3);

      for (const post of posts) {
        expect(post.headers['X-Presto-Trace-Token']).toBe('unload-req');
      }
    });

    it('sends no trace token without a requestId', async () => {
      const driver = createDriver();

      await driver.query('SELECT 1', []);

      const post = mockRecorded.find((r) => r.method === 'POST');
      expect(post!.headers['X-Presto-Trace-Token']).toBeUndefined();
      expect(post!.headers['X-Trino-Trace-Token']).toBeUndefined();
    });
  });

  describe('precedence over the client\'s own headers', () => {
    const createDriver = (engine: 'presto' | 'trino', config: Record<string, unknown> = {}) => new PrestoDriver({
      host: 'coordinator.local',
      port: '8080',
      catalog: 'test',
      schema: 'default',
      user: 'cube',
      timezone: 'UTC',
      queryTimeout: 600,
      dataSource: 'default',
      checkInterval: 1,
      engine,
      ...config,
    } as any);

    const overrides = (prefix: string) => ({
      [`${prefix}-User`]: 'alice',
      [`${prefix}-Source`]: 'my-app',
      [`${prefix}-Catalog`]: 'other_catalog',
      [`${prefix}-Schema`]: 'other_schema',
      [`${prefix}-Time-Zone`]: 'America/New_York',
      [`${prefix}-Session`]: 'query_priority=2',
      [`${prefix}-Trace-Token`]: 'custom-trace',
      'User-Agent': 'my-agent/1.0',
      Authorization: 'Bearer custom-token',
    });

    for (const [engine, prefix] of [['presto', 'X-Presto'], ['trino', 'X-Trino']] as const) {
      it(`sends custom ${prefix}-* headers instead of the client's on every request`, async () => {
        const headers = overrides(prefix);
        const driver = createDriver(engine, { headers, basic_auth: { user: 'cube', password: 'secret' } });

        const { rowStream } = await driver.stream('SELECT 1', [], { highWaterMark: 1, requestId: 'req-span-1' });

        for await (const _row of rowStream) {
          // drain
        }

        const post = mockRecorded.find((r) => r.method === 'POST');
        const poll = mockRecorded.find((r) => r.method === 'GET');

        const { [`${prefix}-Session`]: _session, ...replaced } = headers;
        expect(post!.headers).toMatchObject(replaced);
        // The custom session properties join the query timeout instead of dropping it.
        expect(post!.headers[`${prefix}-Session`]).toBe('query_max_run_time=600s,query_priority=2');

        for (const name of [`${prefix}-User`, `${prefix}-Source`, 'User-Agent', 'Authorization']) {
          expect(poll!.headers[name]).toBe(headers[name]);
        }
      });

      it(`matches ${prefix}-* header names without regard to case`, async () => {
        const driver = createDriver(engine, {
          headers: {
            [`${prefix.toLowerCase()}-source`]: 'my-app',
            [`${prefix.toLowerCase()}-catalog`]: 'other_catalog',
            'user-agent': 'my-agent/1.0',
          },
        });

        await driver.query('SELECT 1', []);

        for (const request of mockRecorded) {
          const names = Object.keys(request.headers).map((name) => name.toLowerCase());
          expect(names).toEqual([...new Set(names)]);
        }

        const post = mockRecorded.find((r) => r.method === 'POST');
        const poll = mockRecorded.find((r) => r.method === 'GET');

        const header = (request: RecordedRequest, name: string) => Object.entries(request.headers)
          .find(([key]) => key.toLowerCase() === name.toLowerCase())?.[1];

        expect(header(post!, `${prefix}-Source`)).toBe('my-app');
        expect(header(post!, `${prefix}-Catalog`)).toBe('other_catalog');
        expect(header(post!, 'User-Agent')).toBe('my-agent/1.0');
        expect(header(poll!, `${prefix}-Source`)).toBe('my-app');
        expect(header(poll!, 'User-Agent')).toBe('my-agent/1.0');
      });
    }

    it.each([
      ['query_priority=2', 'query_max_run_time=600s,query_priority=2'],
      ['query_max_run_time=5s, query_priority=2', 'query_max_run_time=5s,query_priority=2'],
    ])('merges a lowercase custom session header %s with the query timeout', async (custom, expected) => {
      const driver = createDriver('trino', { headers: { 'x-trino-session': custom } });

      const { rowStream } = await driver.stream('SELECT 1', [], { highWaterMark: 1 });

      for await (const _row of rowStream) {
        // drain
      }

      const post = mockRecorded.find((r) => r.method === 'POST');
      expect(post!.headers['x-trino-session']).toBe(expected);
      expect(post!.headers['X-Trino-Session']).toBeUndefined();
    });

    it('sends the same headers when it retries a POST answered with 503', async () => {
      const driver = createDriver('trino', { headers: { 'x-trino-session': 'query_priority=2', 'X-Trino-Source': 'my-app' } });
      mockPostFailures = 1;

      const { rowStream } = await driver.stream('SELECT 1', [], { highWaterMark: 1 });

      for await (const _row of rowStream) {
        // drain
      }

      const posts = mockRecorded.filter((r) => r.method === 'POST');
      expect(posts).toHaveLength(2);
      expect(posts[1].headers).toStrictEqual(posts[0].headers);
      expect(posts[1].headers['x-trino-session']).toBe('query_max_run_time=600s,query_priority=2');
      expect(posts[1].headers['X-Trino-Source']).toBe('my-app');
    });

    it('sends the client\'s value for a custom header without a value', async () => {
      const driver = createDriver('trino', {
        headers: {
          'x-trino-user': undefined,
          'X-Trino-Source': null,
          'X-Trino-Client-Info': undefined,
          'X-Trino-Client-Tags': 'demo',
        },
      });

      await driver.query('SELECT 1', []);

      const post = mockRecorded.find((r) => r.method === 'POST');
      // `toStrictEqual`, not `toEqual`, which would ignore keys with an `undefined` value.
      expect(post!.headers).toStrictEqual({
        'X-Trino-User': 'cube',
        'X-Trino-Source': 'nodejs-client',
        'X-Trino-Catalog': 'test',
        'X-Trino-Schema': 'default',
        'X-Trino-Time-Zone': 'UTC',
        'X-Trino-Client-Tags': 'demo',
        'User-Agent': expect.stringMatching(/^presto-client-node/),
      });
    });

    it('sends the custom headers on the node list request of testConnection()', async () => {
      const driver = createDriver('presto', { headers: { 'X-Presto-Source': 'my-app', 'X-Presto-User': 'alice' } });

      await driver.testConnection();

      const nodes = mockRecorded.find((r) => r.path === '/v1/node');
      expect(nodes!.headers['X-Presto-Source']).toBe('my-app');
      expect(nodes!.headers['X-Presto-User']).toBe('alice');
    });

    it('keeps the client\'s headers that no custom header replaces', async () => {
      const driver = createDriver('trino', {
        headers: { 'X-Trino-Client-Tags': 'demo' },
        basic_auth: { user: 'cube', password: 'secret' },
      });

      await driver.query('SELECT 1', [], { requestId: 'req-span-1' });

      const post = mockRecorded.find((r) => r.method === 'POST');
      expect(post!.headers).toMatchObject({
        'X-Trino-Client-Tags': 'demo',
        'X-Trino-User': 'cube',
        'X-Trino-Source': 'nodejs-client',
        'X-Trino-Catalog': 'test',
        'X-Trino-Schema': 'default',
        'X-Trino-Time-Zone': 'UTC',
        'X-Trino-Trace-Token': 'req',
        Authorization: `Basic ${Buffer.from('cube:secret').toString('base64')}`,
      });
      expect(post!.headers['User-Agent']).toMatch(/^presto-client-node/);
    });

    it('uses the source option when no custom header sets it', async () => {
      const driver = createDriver('trino', { source: 'from-option' });

      await driver.query('SELECT 1', []);

      const post = mockRecorded.find((r) => r.method === 'POST');
      expect(post!.headers['X-Trino-Source']).toBe('from-option');
    });
  });
});
