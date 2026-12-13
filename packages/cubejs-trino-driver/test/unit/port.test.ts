import { TrinoDriver } from '../../src';

const mockFetch: jest.Mock = jest.fn();

jest.mock('node-fetch', () => ({
  __esModule: true,
  default: (...args: any[]) => mockFetch(...args),
}));

jest.mock('@cubejs-backend/schema-compiler', () => ({
  TrinoQuery: class { },
}));

jest.mock('presto-client', () => ({
  Client: jest.fn().mockImplementation(() => ({
    execute: jest.fn(),
    nodes: jest.fn(),
  })),
}));

describe('TrinoDriver port', () => {
  const originalPort = process.env.CUBEJS_DB_PORT;

  beforeEach(() => {
    delete process.env.CUBEJS_DB_PORT;
    mockFetch.mockReset();
    mockFetch.mockResolvedValue({
      ok: true,
      status: 200,
      statusText: 'OK',
      text: async () => '',
    });
  });

  afterAll(() => {
    if (originalPort === undefined) {
      delete process.env.CUBEJS_DB_PORT;
    } else {
      process.env.CUBEJS_DB_PORT = originalPort;
    }
  });

  it('falls back to port 8080 on testConnection() when no port is set', async () => {
    const driver = new TrinoDriver({ host: 'trino.local' });

    await driver.testConnection();

    expect(mockFetch).toHaveBeenCalledTimes(1);
    expect(mockFetch.mock.calls[0][0]).toBe('http://trino.local:8080/v1/info');
  });

  it('falls back to port 8080 over HTTPS when no port is set', async () => {
    const driver = new TrinoDriver({ host: 'trino.local', ssl: {} });

    await driver.testConnection();

    expect(mockFetch.mock.calls[0][0]).toBe('https://trino.local:8080/v1/info');
  });

  it('uses the port from CUBEJS_DB_PORT on testConnection()', async () => {
    process.env.CUBEJS_DB_PORT = '9090';
    const driver = new TrinoDriver({ host: 'trino.local' });

    await driver.testConnection();

    expect(mockFetch.mock.calls[0][0]).toBe('http://trino.local:9090/v1/info');
  });
});
