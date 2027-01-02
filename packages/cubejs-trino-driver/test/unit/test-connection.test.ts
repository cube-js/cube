import http, { IncomingMessage, ServerResponse } from 'http';
import { AddressInfo } from 'net';

import { TrinoDriver, TrinoDriverConfiguration } from '../../src/TrinoDriver';

jest.mock('@cubejs-backend/schema-compiler', () => ({
  TrinoQuery: class { },
}));

const VALID_AUTH = `Basic ${Buffer.from('alice:secret').toString('base64')}`;
const QUERY_INFO_PATH = /^\/v1\/query\/\d{8}_\d{6}_\d{5}_\w{5}$/;

type Handler = (req: IncomingMessage, res: ServerResponse) => void;

// Answers like a coordinator with password authentication
const coordinator = ({ supportsHead }: { supportsHead: boolean }): Handler => (req, res) => {
  const authenticated = req.headers.authorization === VALID_AUTH;
  const authStatus = authenticated ? 200 : 401;

  if (req.url === '/v1/info') {
    res.writeHead(200).end('{"starting":false}');
  } else if (req.method === 'HEAD' && req.url === '/v1/statement') {
    res.writeHead(supportsHead ? authStatus : 405).end();
  } else if (req.method === 'GET' && QUERY_INFO_PATH.test(req.url!)) {
    res.writeHead(authenticated ? 410 : 401).end(authenticated ? 'Gone' : 'Access Denied: Invalid credentials');
  } else {
    res.writeHead(500).end('unexpected request');
  }
};

describe('TrinoDriver testConnection()', () => {
  let server: http.Server;
  let handler: Handler;
  let requests: { method?: string, url?: string, headers: http.IncomingHttpHeaders }[];

  beforeAll(async () => {
    server = http.createServer((req, res) => {
      requests.push({ method: req.method, url: req.url, headers: req.headers });
      handler(req, res);
    });
    await new Promise<void>((resolve) => {
      server.listen(0, '127.0.0.1', resolve);
    });
  });

  beforeEach(() => {
    requests = [];
  });

  afterAll(async () => {
    await new Promise((resolve) => {
      server.close(resolve);
    });
  });

  const testConnection = (config: TrinoDriverConfiguration = {}) => new TrinoDriver({
    host: '127.0.0.1',
    port: String((server.address() as AddressInfo).port),
    user: 'alice',
    useSelectTestConnection: false,
    ...config,
  }).testConnection();

  const valid = { basic_auth: { user: 'alice', password: 'secret' } };
  const rejected: [string, TrinoDriverConfiguration][] = [
    ['a wrong password', { basic_auth: { user: 'alice', password: 'wrong' } }],
    ['a wrong token', { custom_auth: 'Bearer wrong' }],
    ['no credentials', {}],
  ];

  describe.each([
    { supportsHead: true, expected: ['HEAD /v1/statement'] },
    {
      supportsHead: false,
      expected: ['HEAD /v1/statement', expect.stringMatching(/^GET \/v1\/query\//), 'GET /v1/info'],
    },
  ])('when the coordinator supports HEAD /v1/statement: $supportsHead', ({ supportsHead, expected }) => {
    beforeEach(() => {
      handler = coordinator({ supportsHead });
    });

    it('passes with valid credentials and runs no query', async () => {
      await testConnection(valid);

      expect(requests.map(({ method, url }) => `${method} ${url}`)).toEqual(expected);
    });

    it.each(rejected)('fails with %s and gives the reason', async (_name, config) => {
      await expect(testConnection(config))
        .rejects.toThrow('Connection test failed: 401 Unauthorized - Access Denied: Invalid credentials');
    });
  });

  describe('when a proxy answers for the coordinator', () => {
    const answer = (statuses: { head: number, query: number, info: number }): Handler => (req, res) => {
      const get = req.url === '/v1/info' ? statuses.info : statuses.query;
      res.writeHead(req.method === 'HEAD' ? statuses.head : get).end();
    };

    it.each([
      { head: 403, query: 410, info: 200 },
      { head: 404, query: 404, info: 200 },
      { head: 405, query: 403, info: 200 },
      { head: 501, query: 502, info: 200 },
    ])('passes with %j, because nothing rejects the credentials', async (statuses) => {
      handler = answer(statuses);

      await expect(testConnection(valid)).resolves.toBeUndefined();
    });

    it.each([
      { head: 401, query: 404, info: 200, status: 401 },
      { head: 403, query: 403, info: 403, status: 403 },
      { head: 404, query: 404, info: 404, status: 404 },
      { head: 503, query: 503, info: 503, status: 503 },
    ])('fails with %j', async ({ status, ...statuses }) => {
      handler = answer(statuses);

      await expect(testConnection(valid)).rejects.toThrow(`Connection test failed: ${status}`);
    });
  });

  it('fails when the coordinator is unreachable', async () => {
    handler = (req) => {
      req.socket.destroy();
    };

    await expect(testConnection(valid)).rejects.toThrow(/^Connection test failed: (socket hang up|.*ECONNRESET)/);
  });

  it('fails when the response breaks off', async () => {
    handler = (req, res) => {
      if (req.method === 'HEAD') {
        res.writeHead(405).end();
      } else {
        res.writeHead(200, { 'Content-Length': 100 });
        res.write('{"starting"', () => res.destroy());
      }
    };

    await expect(testConnection(valid)).rejects.toThrow('Connection test failed: the response broke off');
  });

  it('names the error when every address of the host refuses the connection', async () => {
    const driver = new TrinoDriver({ host: 'localhost', port: '1', useSelectTestConnection: false });

    await expect(driver.testConnection()).rejects.toThrow(/^Connection test failed: .*ECONNREFUSED/);
  });

  it('sends the user and custom headers on every request', async () => {
    handler = coordinator({ supportsHead: false });

    await testConnection({
      ...valid,
      // See https://trino.io/docs/current/develop/client-protocol.html for
      // the upstream list of `X-Trino-*` headers accepted by the coordinator.
      headers: {
        'X-Trino-Routing-Group': 'etl',
        'X-Trino-Client-Tags': 'user=alice@example.com',
        'X-Mozart-User-Token': 'abc.def.ghi',
      },
    });

    expect(requests).toHaveLength(3);

    for (const { headers } of requests) {
      expect(headers).toMatchObject({
        authorization: VALID_AUTH,
        'x-trino-user': 'alice',
        'x-trino-routing-group': 'etl',
        'x-trino-client-tags': 'user=alice@example.com',
        'x-mozart-user-token': 'abc.def.ghi',
      });
    }
  });

  it('sends the CUBEJS_DB_PRESTO_HEADERS headers on every request', async () => {
    process.env.CUBEJS_DB_PRESTO_HEADERS = '{"X-Trino-Client-Tags": "team=analytics,app=cube"}';
    handler = coordinator({ supportsHead: false });

    try {
      await testConnection(valid);
    } finally {
      delete process.env.CUBEJS_DB_PRESTO_HEADERS;
    }

    expect(requests.map(({ headers }) => headers['x-trino-client-tags'])).toEqual(Array(3).fill('team=analytics,app=cube'));
  });
});
