import { TrinoDriver } from '../../src';

const mockFetch: jest.Mock = jest.fn();
const mockExecute: jest.Mock = jest.fn();

jest.mock('node-fetch', () => ({
  __esModule: true,
  default: (...args: any[]) => mockFetch(...args),
}));

jest.mock('@cubejs-backend/schema-compiler', () => ({
  TrinoQuery: class { },
}));

jest.mock('presto-client', () => ({
  Client: jest.fn().mockImplementation(() => ({
    execute: (...args: any[]) => mockExecute(...args),
    nodes: jest.fn(),
  })),
}));

describe('TrinoDriver headers', () => {
  beforeEach(() => {
    mockFetch.mockReset();
    mockFetch.mockResolvedValue({
      ok: true,
      status: 200,
      statusText: 'OK',
      text: async () => '',
    });
    mockExecute.mockReset();
    // Default: synthesize a successful query result with no rows.
    mockExecute.mockImplementation((opts: any) => {
      opts.success?.();
    });
  });

  it('forwards configured custom headers on testConnection()', async () => {
    const driver = new TrinoDriver({
      host: 'trino.local',
      port: '8080',
      // See https://trino.io/docs/current/develop/client-protocol.html for
      // the upstream list of `X-Trino-*` headers accepted by the coordinator.
      headers: {
        'X-Trino-Source': 'cube',
        'X-Trino-Routing-Group': 'etl',
        'X-Trino-Client-Tags': 'user=alice@example.com',
        'X-Mozart-User-Token': 'abc.def.ghi',
      },
    });

    await driver.testConnection();

    expect(mockFetch).toHaveBeenCalledTimes(1);
    const [url, options] = mockFetch.mock.calls[0];
    expect(url).toBe('http://trino.local:8080/v1/info');
    expect(options.method).toBe('GET');
    expect(options.headers).toMatchObject({
      'X-Trino-Source': 'cube',
      'X-Trino-Routing-Group': 'etl',
      'X-Trino-Client-Tags': 'user=alice@example.com',
      'X-Mozart-User-Token': 'abc.def.ghi',
    });
  });

  it.each(['Authorization', 'authorization'])('sends a custom %s header on testConnection() instead of the computed one', async (name) => {
    const driver = new TrinoDriver({
      host: 'trino.local',
      port: '8080',
      basic_auth: { user: 'cube', password: 'secret' },
      headers: { [name]: 'Bearer custom-token' },
    });

    await driver.testConnection();

    const [, options] = mockFetch.mock.calls[0];
    expect(options.headers).toEqual({ [name]: 'Bearer custom-token' });
  });

  it('sends the computed Authorization header on testConnection() without a custom one', async () => {
    const driver = new TrinoDriver({
      host: 'trino.local',
      port: '8080',
      basic_auth: { user: 'cube', password: 'secret' },
      headers: { 'X-Trino-Routing-Group': 'etl' },
    });

    await driver.testConnection();

    const [, options] = mockFetch.mock.calls[0];
    expect(options.headers).toEqual({
      Authorization: `Basic ${Buffer.from('cube:secret').toString('base64')}`,
      'X-Trino-Routing-Group': 'etl',
    });
  });

  it('forwards configured custom headers when useSelectTestConnection is enabled', async () => {
    const driver = new TrinoDriver({
      host: 'trino.local',
      port: '8080',
      useSelectTestConnection: true,
      headers: {
        'X-Trino-Source': 'cube',
        'X-Trino-Routing-Group': 'etl',
      },
    });

    await driver.testConnection();

    expect(mockFetch).not.toHaveBeenCalled();
    expect(mockExecute).toHaveBeenCalledTimes(1);
    const [executeOpts] = mockExecute.mock.calls[0];
    expect(executeOpts.query).toBe('SELECT 1');
    expect(executeOpts.headers).toEqual({
      'X-Trino-Source': 'cube',
      'X-Trino-Routing-Group': 'etl',
    });
  });

  it('adds X-Trino-Trace-Token from requestId on query()', async () => {
    const driver = new TrinoDriver({
      host: 'trino.local',
      port: '8080',
      headers: { 'X-Trino-Source': 'cube' },
    });

    await driver.query('SELECT 1', [], { requestId: 'req-42-span-3' });

    const [executeOpts] = mockExecute.mock.calls[0];
    expect(executeOpts.headers).toEqual({
      'X-Trino-Source': 'cube',
      'X-Trino-Trace-Token': 'req-42',
    });
  });

  it('pins the session time zone to UTC on query()', async () => {
    const driver = new TrinoDriver({ host: 'trino.local', port: '8080' });

    await driver.query('SELECT 1', []);

    const [executeOpts] = mockExecute.mock.calls[0];
    expect(executeOpts.timezone).toBe('UTC');
  });

  it('pins the session time zone to UTC on stream()', async () => {
    mockExecute.mockImplementation((opts: any) => {
      opts.columns?.(null, []);
    });
    const driver = new TrinoDriver({ host: 'trino.local', port: '8080' });

    await driver.stream('SELECT 1', [], { highWaterMark: 16 });

    const [executeOpts] = mockExecute.mock.calls[0];
    expect(executeOpts.timezone).toBe('UTC');
  });

  it('allows overriding the session time zone', async () => {
    const driver = new TrinoDriver({ host: 'trino.local', port: '8080', timezone: 'America/New_York' });

    await driver.query('SELECT 1', []);

    const [executeOpts] = mockExecute.mock.calls[0];
    expect(executeOpts.timezone).toBe('America/New_York');
  });
});
