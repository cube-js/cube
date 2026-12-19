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

describe('TrinoDriver host and port fallbacks', () => {
  // Mutated in place: the driver's env reader holds a reference to the original `process.env`.
  const isolatedVars = ['CUBEJS_DB_HOST', 'CUBEJS_DB_PORT', 'CUBEJS_DB_SSL', 'CUBEJS_DB_USE_SELECT_TEST_CONNECTION'];
  const savedEnv = Object.fromEntries(isolatedVars.map((name) => [name, process.env[name]]));

  beforeEach(() => {
    isolatedVars.forEach((name) => delete process.env[name]);

    mockFetch.mockReset();
    mockFetch.mockResolvedValue({
      ok: true,
      status: 200,
      statusText: 'OK',
      text: async () => '',
    });
  });

  afterAll(() => {
    Object.entries(savedEnv).forEach(([name, value]) => {
      if (value === undefined) {
        delete process.env[name];
      } else {
        process.env[name] = value;
      }
    });
  });

  async function testConnectionUrl(driver: TrinoDriver): Promise<string> {
    await driver.testConnection();
    expect(mockFetch).toHaveBeenCalledTimes(1);
    return mockFetch.mock.calls[0][0];
  }

  it('falls back to port 8080 when no port is set', async () => {
    const url = await testConnectionUrl(new TrinoDriver({ host: 'trino.local' }));
    expect(url).toBe('http://trino.local:8080/v1/info');
  });

  it('falls back to port 8080 over HTTPS when no port is set', async () => {
    const url = await testConnectionUrl(new TrinoDriver({ host: 'trino.local', ssl: {} }));
    expect(url).toBe('https://trino.local:8080/v1/info');
  });

  it('falls back to localhost when no host is set', async () => {
    const url = await testConnectionUrl(new TrinoDriver({ port: '9090' }));
    expect(url).toBe('http://localhost:9090/v1/info');
  });

  it('uses the port from CUBEJS_DB_PORT', async () => {
    process.env.CUBEJS_DB_PORT = '9090';
    const url = await testConnectionUrl(new TrinoDriver({ host: 'trino.local' }));
    expect(url).toBe('http://trino.local:9090/v1/info');
  });
});
