import { SqlDialect } from '../codegen';
import { CubeStoreDriver } from '../src/CubeStoreDriver';
import { answeredBy, buildErrorMessage, MockCubeStoreServer } from './mock-cubestore-server';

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

  it('is Postgres for a data source, over the connection of pre-aggregations', async () => {
    await start('1.8.48');
    const source = driver.asDataSource();

    expect(source.asDataSource()).toBe(source);
    expect([source, driver].map(d => [d.quoteIdentifier('a'), d.param(0)])).toEqual([['"a"', '$1'], ['`a`', '?']]);

    await expect(source.query('SELECT "a" FROM t WHERE b = $1', ['x'])).rejects.toThrow(answeredBy(0));
    await expect(driver.query('SELECT `a` FROM t WHERE b = ?', ['x'])).rejects.toThrow(answeredBy(0));
    await expect(source.getPrefixTablesQuery('s', ['a', 'b'])).rejects.toThrow(answeredBy(0));

    expect(server.received).toMatchObject([
      { query: 'SELECT "a" FROM t WHERE b = $1', dialect: SqlDialect.Postgres, connectionIndex: 0 },
      { query: 'SELECT `a` FROM t WHERE b = \'x\'', dialect: SqlDialect.Legacy, connectionIndex: 0 },
      { query: expect.stringMatching(/table_schema = \$1 AND .*CONCAT\(\$2, '%'\) OR .*CONCAT\(\$3, '%'\)/) },
    ]);
  });

  it('refuses to send Postgres SQL to a Cube Store that would ignore the flag', async () => {
    await start('1.8.47');

    await expect(driver.query('SELECT 1', [], { dialect: SqlDialect.Postgres }))
      .rejects.toThrow('Cube Store 1.8.47 does not support the Postgres dialect');

    expect(server.received).toEqual([]);
  });

  it('does not re-send Postgres SQL to an older Cube Store after a reconnect', async () => {
    await start('1.8.48');
    server.handler = (message, connection) => {
      if (connection.index === 0) {
        server.version = '1.8.47';
        connection.ws.terminate();
      } else {
        connection.ws.send(buildErrorMessage(message.messageId, answeredBy(connection.index)));
      }
    };

    const postgres = driver.query('SELECT 1', [], { dialect: SqlDialect.Postgres });
    const legacy = driver.query('SELECT 2', []);

    await Promise.all([
      expect(postgres).rejects.toThrow('Cube Store 1.8.47 does not support the Postgres dialect'),
      expect(legacy).rejects.toThrow(answeredBy(1)),
    ]);
    expect(server.received.filter(m => m.connectionIndex === 1).map(m => m.query)).toEqual(['SELECT 2']);
  });
});
