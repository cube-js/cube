import { setupLogger } from '@cubejs-backend/native';
import { ApiGateway, SQLServer } from '../src';

// Only the logger hook is native here; the auth decision under test is plain Node
jest.mock('@cubejs-backend/native', () => ({
  ...jest.requireActual('@cubejs-backend/native'),
  setupLogger: jest.fn(),
}));

class SQLServerExposed extends SQLServer {
  public defaultCheckSqlAuth() {
    return this.createDefaultCheckSqlAuthFn({});
  }
}

const apiGateway = <ApiGateway><unknown>{ log: () => undefined };

describe('SQLServer default SQL auth and dev mode', () => {
  afterEach(() => {
    delete process.env.CUBEJS_DEV_MODE;
    jest.mocked(setupLogger).mockClear();
  });

  test('accepts any password only in dev mode', async () => {
    process.env.CUBEJS_DEV_MODE = 'true';

    const auth = new SQLServerExposed(apiGateway, {}).defaultCheckSqlAuth();
    const result = await auth({}, 'anyone', null);

    expect(result.skipPasswordCheck).toBe(true);
  });

  test('requires a password when devServer: false overrides CUBEJS_DEV_MODE=true', async () => {
    process.env.CUBEJS_DEV_MODE = 'true';

    const auth = new SQLServerExposed(apiGateway, { devServer: false }).defaultCheckSqlAuth();
    const result = await auth({}, 'cube', null);

    expect(result.skipPasswordCheck).toBe(false);
    expect(typeof result.password).toBe('string');
    await expect(auth({}, 'anyone', null)).rejects.toThrow('Incorrect user name');
  });

  test('requires a password under devServer: true when CUBEJS_DEV_MODE is unset', async () => {
    const auth = new SQLServerExposed(apiGateway, { devServer: true }).defaultCheckSqlAuth();
    const result = await auth({}, 'cube', null);

    expect(result.skipPasswordCheck).toBe(false);
    expect(typeof result.password).toBe('string');
  });

  test('requires a password and redacts SQL logs when CUBEJS_DEV_MODE=false overrides devServer: true', async () => {
    process.env.CUBEJS_DEV_MODE = 'false';

    const auth = new SQLServerExposed(apiGateway, { devServer: true }).defaultCheckSqlAuth();
    const result = await auth({}, 'cube', null);

    expect(result.skipPasswordCheck).toBe(false);
    expect(setupLogger).toHaveBeenCalledWith(expect.any(Function), 'warn', true);
  });
});
