import { SqlDialect } from '../codegen';
import { CubeStoreDriver } from '../src/CubeStoreDriver';
import { answeredBy, MockCubeStoreServer } from './mock-cubestore-server';

jest.mock('@cubejs-backend/native', () => ({
  parseCubestoreResultMessage: jest.fn(),
}));

describe('CubeStoreDriver dialect', () => {
  let server: MockCubeStoreServer;
  let driver: CubeStoreDriver;

  const start = async (version: string) => {
    server = await MockCubeStoreServer.start(version);
    driver = new CubeStoreDriver({ url: server.url });
  };

  afterEach(async () => {
    await driver.release();
    await server.stop();
  });

  it('sends the flag and escapes values the Postgres way', async () => {
    await start('1.8.48');

    // The mock answers with an error, which still proves the query was sent.
    await expect(driver.query('SELECT "a" FROM t WHERE b = ?', ['x\\\'y'], { dialect: SqlDialect.Postgres }))
      .rejects.toThrow(answeredBy(0));

    expect(server.received).toMatchObject([
      { query: 'SELECT "a" FROM t WHERE b = \'x\\\'\'y\'', dialect: SqlDialect.Postgres },
    ]);
  });

  it('keeps the legacy dialect without the flag', async () => {
    await start('1.8.48');

    await expect(driver.query('SELECT `a` FROM t WHERE b = ?', ['x\\y'])).rejects.toThrow(answeredBy(0));

    expect(server.received).toMatchObject([
      { query: 'SELECT `a` FROM t WHERE b = \'x\\\\y\'', dialect: SqlDialect.Legacy },
    ]);
  });

  it('refuses to send Postgres SQL to a Cube Store that would ignore the flag', async () => {
    await start('1.8.47');

    await expect(driver.query('SELECT 1', [], { dialect: SqlDialect.Postgres }))
      .rejects.toThrow('Cube Store 1.8.47 does not support the Postgres dialect');

    expect(server.received).toEqual([]);
  });
});
