import { TrinoDriver } from '../../src';

const mockRequest: jest.Mock = jest.fn();
const mockExecute: jest.Mock = jest.fn();

jest.mock('@cubejs-backend/schema-compiler', () => ({
  TrinoQuery: class { },
}));

jest.mock('presto-client', () => ({
  Client: jest.fn().mockImplementation(() => ({
    execute: (...args: any[]) => mockExecute(...args),
    request: (...args: any[]) => mockRequest(...args),
  })),
}));

describe('TrinoDriver headers', () => {
  beforeEach(() => {
    mockRequest.mockReset();
    mockExecute.mockReset();
    // Default: synthesize a successful query result with no rows.
    mockExecute.mockImplementation((opts: any) => {
      opts.success?.();
    });
  });

  it('sends the CUBEJS_DB_PRESTO_HEADERS headers on query()', async () => {
    process.env.CUBEJS_DB_PRESTO_HEADERS = '{"X-Trino-Client-Tags": "team=analytics,app=cube"}';

    try {
      await new TrinoDriver({ host: 'trino.local', port: '8080' }).query('SELECT 1', []);
    } finally {
      delete process.env.CUBEJS_DB_PRESTO_HEADERS;
    }

    expect(mockExecute.mock.calls[0][0].headers).toEqual({ 'X-Trino-Client-Tags': 'team=analytics,app=cube' });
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

    expect(mockRequest).not.toHaveBeenCalled();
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
