import fs from 'fs';
import path from 'path';

import type { DriverInterface } from '@cubejs-backend/base-driver';

import { SqlDialect } from '../codegen';
import { CubeStoreDriver } from '../src/CubeStoreDriver';
import { answeredBy, buildErrorMessage, buildResultMessage, MockCubeStoreServer } from './mock-cubestore-server';

jest.mock('@cubejs-backend/native', () => ({
  parseCubestoreResultMessage: jest.fn(async () => []),
}));

describe('CubeStoreDriver.createTableFromQuery', () => {
  const FEATURES = 'something_else, create_table_as';

  let server: MockCubeStoreServer;
  let driver: CubeStoreDriver;

  const start = async (features?: string) => {
    server = await MockCubeStoreServer.start('1.8.48');
    server.features = features;
    server.handler = (message, connection) => connection.ws.send(buildResultMessage(message.messageId));
    driver = new CubeStoreDriver({ url: server.url });
  };

  const sentQueries = () => server.received.map(message => message.query);

  afterEach(async () => {
    await driver.release();
    await server.stop();
  });

  it('creates the table with one statement', async () => {
    await start(FEATURES);

    expect(await driver.createTableFromQuery(driver, 'pre.orders', 'SELECT * FROM t WHERE a = ?', ['x'], { requestId: '1' }))
      .toBe(true);
    expect(sentQueries()).toEqual([
      'CREATE TABLE "pre"."orders" AS (SELECT * FROM t WHERE a = \'x\'\n)',
    ]);
  });

  it('keeps indexes, aggregations and the end of the build range', async () => {
    await start(FEATURES);

    await driver.createTableFromQuery(driver, 'pre.orders', 'SELECT 1', [], { buildRangeEnd: '2024-01-31T23:59:59.999' }, {
      aggregationsColumns: ['sum(`amount`)', 'merge(`rates`)'],
      createTableIndexes: [
        { indexName: 'by_code', type: 'regular', columns: ['`code`'] },
        { indexName: 'totals', type: 'aggregate', columns: ['`paid`'] },
      ],
    });
    expect(sentQueries()).toEqual([
      'CREATE TABLE "pre"."orders" WITH (build_range_end = \'2024-01-31T23:59:59.999\') AS (SELECT 1\n) '
        + 'AGGREGATIONS (sum("amount"), merge("rates")) INDEX by_code ("code") AGGREGATE INDEX totals ("paid")',
    ]);
  });

  it.each([
    ['a line comment', 'SELECT 1 -- all', 'SELECT 1 -- all'],
    ['a semicolon', 'SELECT 1 ;\n', 'SELECT 1'],
  ])('takes a query that ends in %s', async (_name, sql, sent) => {
    await start(FEATURES);

    await driver.createTableFromQuery(driver, 'pre.orders', sql, [], {}, {
      createTableIndexes: [{ indexName: 'by_code', type: 'regular', columns: ['`code`'] }],
    });
    expect(sentQueries()).toEqual([
      `CREATE TABLE "pre"."orders" AS (${sent}\n) INDEX by_code ("code")`,
    ]);
  });

  it('works from another driver of the same Cube Store', async () => {
    await start(FEATURES);

    expect(await driver.createTableFromQuery(new CubeStoreDriver({ url: server.url }), 'pre.orders', 'SELECT 1', [])).toBe(true);
  });

  it('sends the query of a data source in its dialect, with its parameters', async () => {
    await start(FEATURES);

    await driver.createTableFromQuery(driver.asDataSource(), 'Pre.orders', 'SELECT * FROM t WHERE a = $1', ['x']);
    expect(server.received).toMatchObject([{
      query: 'CREATE TABLE "Pre"."orders" AS (SELECT * FROM t WHERE a = $1\n)', dialect: SqlDialect.Postgres
    }]);
  });

  it('finds the tables of a data source in the schema that the Postgres dialect creates', async () => {
    await start(FEATURES);

    await driver.getTablesQuery('Pre');
    await driver.asDataSource().getTablesQuery('Pre');
    expect(server.received.map(m => m.query)).toEqual([
      expect.stringContaining('table_schema = \'Pre\''), expect.stringContaining('table_schema = \'pre\'')
    ]);
  });

  it('needs both the dialect and the statement for a pre-aggregation in the data source', async () => {
    await start(FEATURES);
    server.version = '1.8.47';
    await expect(driver.asDataSource().loadPreAggregationIntoTable('pre.orders', 'CREATE TABLE pre.orders AS SELECT 1', [], {}))
      .rejects.toThrow('does not support the Postgres dialect');

    await driver.release();
    await server.stop();
    await start();
    await expect(driver.asDataSource().loadPreAggregationIntoTable('pre.orders', 'CREATE TABLE pre.orders AS SELECT 1', [], {}))
      .rejects.toThrow('does not support CREATE TABLE ... AS SELECT');
    expect(sentQueries()).toEqual([]);
  });

  it('does nothing if the source is something else', async () => {
    await start(FEATURES);

    const anotherStore = new CubeStoreDriver({ url: 'ws://127.0.0.1:1' });
    const anotherDatabase = {} as DriverInterface;

    expect(await driver.createTableFromQuery(anotherStore, 'pre.orders', 'SELECT 1', [])).toBe(false);
    expect(await driver.createTableFromQuery(anotherDatabase, 'pre.orders', 'SELECT 1', [])).toBe(false);
    expect(sentQueries()).toEqual([]);
  });

  it.each([undefined, 'something_else'])('does nothing if Cube Store lists the features %s', async (features) => {
    await start(features);

    expect(await driver.createTableFromQuery(driver, 'pre.orders', 'SELECT 1', [])).toBe(false);
    expect(sentQueries()).toEqual([]);
  });

  it('builds a pre-aggregation in the data source only if Cube Store keeps its rows', async () => {
    const sql = 'CREATE TABLE pre.orders AS SELECT 1';

    await start(FEATURES);
    await driver.loadPreAggregationIntoTable('pre.orders', sql, [], { requestId: '1' });
    expect(sentQueries()).toEqual([sql]);

    await driver.release();
    await server.stop();
    await start();
    await expect(driver.loadPreAggregationIntoTable('pre.orders', sql, [], { requestId: '1' }))
      .rejects.toThrow('Cube Store 1.8.48 does not support CREATE TABLE ... AS SELECT');
    expect(sentQueries()).toEqual([]);
  });

  it('names the table in an error', async () => {
    await start(FEATURES);
    server.handler = (message, connection) => {
      connection.ws.send(buildErrorMessage(message.messageId, answeredBy(connection.index)));
    };

    await expect(driver.createTableFromQuery(driver, 'pre.orders', 'SELECT 1', []))
      .rejects.toThrow(`Error during create table pre.orders: ${answeredBy(0)}`);
  });

  it('leaves the rows to be downloaded if the deployment may not use the engine', async () => {
    // The text of the server, because the driver relies on it. Tests run from `dist/test`.
    const service = fs.readFileSync(path.resolve(__dirname, '../../../../rust/cubestore/cubestore/src/iceberg/mod.rs'), 'utf8');
    const [, error] = service.match(/const DISABLED_MESSAGE: &str = "([^"]+)"/)!;

    await start(FEATURES);
    server.handler = (message, connection) => {
      connection.ws.send(buildErrorMessage(message.messageId, error));
    };

    expect(await driver.createTableFromQuery(driver, 'pre.orders', 'SELECT 1', [])).toBe(false);
  });

  // That one would create an empty table
  it('does not re-send the statement to an older Cube Store after a reconnect', async () => {
    await start(FEATURES);
    server.handler = (_message, connection) => {
      server.features = undefined;
      connection.ws.terminate();
    };

    await expect(driver.createTableFromQuery(driver, 'pre.orders', 'SELECT 1', []))
      .rejects.toThrow('Cube Store 1.8.48 does not support CREATE TABLE ... AS SELECT');
    expect(server.received.map(message => message.connectionIndex)).toEqual([0]);
  });

  it('drops a table that another cleanup may have dropped', async () => {
    await start(FEATURES);

    await driver.dropTable('pre.orders');
    expect(sentQueries()).toEqual(['DROP TABLE IF EXISTS pre.orders']);
  });
});
