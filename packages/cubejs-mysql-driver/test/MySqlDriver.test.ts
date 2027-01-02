import { MaybeCancelablePromise, pausePromise } from '@cubejs-backend/shared';
import { MysqlDBRunner } from '@cubejs-backend/testing-shared';

import { StartedTestContainer } from 'testcontainers';
import { createDriver, TestMySqlDriver } from './mysql.db.runner';

import { MySqlDriver } from '../src';

const streamToArray = require('stream-to-array');

describe('MySqlDriver', () => {
  let container: StartedTestContainer;
  let mySqlDriver: TestMySqlDriver;

  jest.setTimeout(2 * 60 * 1000);

  beforeAll(async () => {
    container = await MysqlDBRunner.startContainer({});
    mySqlDriver = createDriver(container);
    mySqlDriver.setLogger((msg: any, event: any) => console.log(`${msg}: ${JSON.stringify(event)}`));

    await mySqlDriver.createSchemaIfNotExists('test');
    await mySqlDriver.query('DROP SCHEMA test', []);
    await mySqlDriver.createSchemaIfNotExists('test');
  });

  afterAll(async () => {
    await mySqlDriver.release();

    if (container) {
      await container.stop();
    }
  });

  test('truncated wrong value', async () => {
    await mySqlDriver.uploadTable('test.wrong_value', [{ name: 'value', type: 'string' }], {
      rows: [{ value: 'Tekirdağ' }]
    });
    expect(JSON.parse(JSON.stringify(await mySqlDriver.query('select * from test.wrong_value', []))))
      .toStrictEqual([{ value: 'Tekirdağ' }]);
    expect(JSON.parse(JSON.stringify((await mySqlDriver.downloadQueryResults('select * from test.wrong_value', [], { highWaterMark: 1000 })).rows)))
      .toStrictEqual([{ value: 'Tekirdağ' }]);
  });

  test('mysql to generic type', async () => {
    await mySqlDriver.query('CREATE TABLE test.var_types (some_big bigint(9), some_medium mediumint(9), some_small smallint(3), med_text mediumtext, long_text longtext)', []);
    await mySqlDriver.query('INSERT INTO test.var_types (some_big, some_medium, some_small) VALUES (123, 345, 4)', []);
    expect(JSON.parse(JSON.stringify((await mySqlDriver.downloadQueryResults('select * from test.var_types', [], { highWaterMark: 1000 })).types)))
      .toStrictEqual([
        { name: 'some_big', type: 'int' },
        { name: 'some_medium', type: 'int' },
        { name: 'some_small', type: 'int' },
        { name: 'med_text', type: 'text' },
        { name: 'long_text', type: 'text' },
      ]);
  });

  test('boolean field', async () => {
    await mySqlDriver.uploadTable('test.boolean', [{ name: 'b_value', type: 'boolean' }], {
      rows: [
        { b_value: true },
        { b_value: true },
        { b_value: 'true' },
        { b_value: false },
        { b_value: 'false' },
        { b_value: null }
      ]
    });
    expect(JSON.parse(JSON.stringify(await mySqlDriver.query('select * from test.boolean where b_value = ?', [true]))))
      .toStrictEqual([{ b_value: 1 }, { b_value: 1 }, { b_value: 1 }]);
    expect(JSON.parse(JSON.stringify(await mySqlDriver.query('select * from test.boolean where b_value = ?', [false]))))
      .toStrictEqual([{ b_value: 0 }, { b_value: 0 }]);
  });

  test('stream', async () => {
    await mySqlDriver.uploadTable(
      'test.streaming_test',
      [
        { name: 'id', type: 'bigint' },
        { name: 'created', type: 'date' },
        { name: 'price', type: 'decimal' }
      ],
      {
        rows: [
          { id: 1, created: '2020-01-01', price: '100' },
          { id: 2, created: '2020-01-02', price: '200' },
          { id: 3, created: '2020-01-03', price: '300' }
        ]
      }
    );

    const tableData = await mySqlDriver.stream('select * from test.streaming_test', [], {
      highWaterMark: 1000,
    });

    try {
      expect(await tableData.types).toEqual([
        {
          name: 'id',
          type: 'int'
        },
        {
          name: 'created',
          type: 'date'
        },
        {
          name: 'price',
          type: 'decimal'
        },
      ]);
      expect(await streamToArray(tableData.rowStream)).toEqual([
        { id: 1, created: '2020-01-01', price: '100.0000000000' },
        { id: 2, created: '2020-01-02', price: '200.0000000000' },
        { id: 3, created: '2020-01-03', price: '300.0000000000' }
      ]);
    } finally {
      await tableData.release();
    }
  });

  test('table name check', async () => {
    const tblName = 'really-really-really-looooooooooooooooooooooooooooooooooooooooooooooooooooong-table-name';

    try {
      await mySqlDriver.createTable(tblName, [{ name: 'id', type: 'bigint' }]);

      throw new Error('createTable must throw an exception');
    } catch (e: any) {
      expect(e.message).toEqual(
        'MySQL can not work with table names longer than 64 symbols. ' +
        `Consider using the 'sqlAlias' attribute in your cube definition for ${tblName}.`
      );
    }
  });

  describe('cancel', () => {
    const runningQueries = async (marker: string): Promise<number> => (await mySqlDriver.query(
      'SELECT id FROM information_schema.processlist WHERE info LIKE ? AND id != connection_id()',
      [`%${marker}%`]
    )).length;

    const waitForRunning = async (marker: string, count: number) => {
      const deadline = Date.now() + 10 * 1000;

      while (await runningQueries(marker) !== count) {
        if (Date.now() > deadline) {
          throw new Error(`Expected ${count} running queries with ${marker}`);
        }
        await pausePromise(50);
      }
    };

    test.each([
      ['query', (sql: string) => mySqlDriver.query(sql, [])],
      ['downloadQueryResults', (sql: string) => mySqlDriver.downloadQueryResults(sql, [], { highWaterMark: 1000 })],
    ])('%s stops the query in MySQL', async (name, run) => {
      const marker = `cancel_${name}`;
      const promise: MaybeCancelablePromise<unknown> = run(`SELECT sleep(20) AS ${marker}`);
      const result = expect(promise).rejects.toThrow('Query cancelled');

      await waitForRunning(marker, 1);
      await promise.cancel!();
      await result;
      await waitForRunning(marker, 0);
    });

    test('with a full pool, which then drops the killed connection', async () => {
      const driver = createDriver(container, 'mysql', { maxPoolSize: 1 });

      try {
        const promise: MaybeCancelablePromise<unknown> = driver.query('SELECT sleep(20) AS cancel_full_pool', []);
        const result = expect(promise).rejects.toThrow('Query cancelled');

        await waitForRunning('cancel_full_pool', 1);
        const cancelledAt = Date.now();
        await promise.cancel!();
        await result;

        // Well before the query would finish, or the wait for a free connection would time out
        expect(Date.now() - cancelledAt).toBeLessThan(5000);
        await waitForRunning('cancel_full_pool', 0);
        expect(driver.poolSize).toBe(0);
        expect(await driver.query('SELECT 1 AS one', [])).toEqual([{ one: 1 }]);
      } finally {
        await driver.release();
      }
    });

    test('sends no KILL to another server, and can be tried again', async () => {
      const otherContainer = await MysqlDBRunner.startContainer({});
      const driver = createDriver(container);

      try {
        const promise: MaybeCancelablePromise<unknown> = driver.query('SELECT sleep(20) AS cancel_other_server', []);
        const result = expect(promise).rejects.toThrow('Query cancelled');

        await waitForRunning('cancel_other_server', 1);
        driver.connectTo(otherContainer);
        await expect(promise.cancel!()).rejects.toThrow('Can\'t stop the query');
        expect(await runningQueries('cancel_other_server')).toBe(1);

        driver.connectTo(container);
        await promise.cancel!();
        await result;
        await waitForRunning('cancel_other_server', 0);
      } finally {
        await driver.release();
        await otherContainer.stop();
      }
    });

    test('sends no KILL to a connection that runs another query', async () => {
      const driver = createDriver(container);

      try {
        const other = mySqlDriver.query('SELECT sleep(2) AS cancel_somebody_else', []);
        await waitForRunning('cancel_somebody_else', 1);
        const [{ id }] = await mySqlDriver.query(
          'SELECT id AS id FROM information_schema.processlist WHERE info LIKE ? AND id != connection_id()',
          ['%cancel_somebody_else%']
        );

        await expect(driver.killQuery(id, 'SELECT sleep(20) AS cancel_mine')).rejects.toThrow('Can\'t stop the query');
        expect(await other).toEqual([{ cancel_somebody_else: 0 }]);
      } finally {
        await driver.release();
      }
    });

    test.each([
      ['quotes', 'it\'s "ö" \\ ?'],
      ['long', 'x'.repeat(70000)],
      ['long_ö', 'ö'.repeat(40000)],
      ['long_ö_shifted', `x${'ö'.repeat(40000)}`],
      // MySQL 5.6 doesn't show enough of these, see the next test
      ...(process.env.TEST_MYSQL_VERSION === '5.6' ? [] : [
        ['emoji', '😀 ok'],
        ['long_emoji', `x${'😀'.repeat(20000)}`],
      ]),
    ])('a statement that the process list can show differently: %s', async (name, value) => {
      const marker = `cancel_shown_${name}`;
      const promise: MaybeCancelablePromise<unknown> = mySqlDriver.query(
        `\n  SELECT sleep(20) AS ${marker}, ? AS text, ? AS number;\n`,
        [value, 1.5]
      );
      const result = expect(promise).rejects.toThrow('Query cancelled');

      await waitForRunning(marker, 1);
      await promise.cancel!();
      await result;
      await waitForRunning(marker, 0);
    });

    (process.env.TEST_MYSQL_VERSION === '5.6' ? test : test.skip)('sends no KILL if the statement is cut at an emoji', async () => {
      const promise: MaybeCancelablePromise<unknown> = mySqlDriver.query('SELECT sleep(2) AS cancel_cut, ? AS text', ['😀']);
      const result = expect(promise).rejects.toThrow('Query cancelled');

      await waitForRunning('cancel_cut', 1);
      await expect(promise.cancel!()).rejects.toThrow('Can\'t stop the query');
      await result;
    });

    test('sends no KILL if a long statement differs', async () => {
      const text = (last: string) => `SELECT sleep(2) AS cancel_long_other, '${last}${'x'.repeat(70000)}'`;
      const other = mySqlDriver.query(text('a'), []);
      await waitForRunning('cancel_long_other', 1);
      const [{ id }] = await mySqlDriver.query(
        'SELECT id AS id FROM information_schema.processlist WHERE info LIKE ? AND id != connection_id()',
        ['%cancel_long_other%']
      );

      await expect(mySqlDriver.killQuery(id, text('b'))).rejects.toThrow('Can\'t stop the query');
      await other;
    });

    test('a custom driver can still call and override withConnection', async () => {
      class CustomMySqlDriver extends TestMySqlDriver {
        protected override withConnection<T>(fn: (conn: any) => Promise<T>) {
          return super.withConnection<T>(async (conn) => {
            await conn.execute('SET @custom = 42');
            return fn(conn);
          });
        }

        public customValue() {
          return this.withConnection((conn) => conn.execute('SELECT @custom AS value'));
        }
      }
      const driver = createDriver(container, 'mysql', {}, CustomMySqlDriver) as CustomMySqlDriver;

      try {
        expect(await driver.query('SELECT @custom AS value', [])).toEqual([{ value: 42 }]);
        expect((await driver.downloadQueryResults('SELECT @custom AS value', [], { highWaterMark: 1000 })).rows).toEqual([{ value: 42 }]);
        expect(await driver.customValue()).toEqual([{ value: 42 }]);
      } finally {
        await driver.release();
      }
    });

    test('before the query has a connection', async () => {
      const promise: MaybeCancelablePromise<unknown> = mySqlDriver.query('SELECT sleep(20) AS cancel_early', []);
      const result = expect(promise).rejects.toThrow('Query cancelled');

      await promise.cancel!();
      await result;
      expect(await runningQueries('cancel_early')).toBe(0);
    });

    test('a finished query leaves the next query on its connection alone', async () => {
      const driver = createDriver(container, 'mysql', { maxPoolSize: 1 });

      try {
        const finished: MaybeCancelablePromise<unknown> = driver.query('SELECT 1 AS one', []);
        await finished;

        const next = driver.query('SELECT sleep(1) AS cancel_next', []);
        await waitForRunning('cancel_next', 1);
        await finished.cancel!();

        expect(await next).toEqual([{ cancel_next: 0 }]);
      } finally {
        await driver.release();
      }
    });
  });

  describe('primary and foreign keys', () => {
    let fkDriver: MySqlDriver;

    beforeAll(async () => {
      await mySqlDriver.query('DROP SCHEMA IF EXISTS fk_test', []);
      await mySqlDriver.createSchemaIfNotExists('fk_test');
      await mySqlDriver.query('CREATE TABLE fk_test.customers (id INT PRIMARY KEY, name VARCHAR(255))', []);
      await mySqlDriver.query(
        'CREATE TABLE fk_test.orders (id INT PRIMARY KEY, customer_id INT, ' +
        'CONSTRAINT orders_customer_fk FOREIGN KEY (customer_id) REFERENCES fk_test.customers (id))',
        []
      );

      // tablesSchema() is scoped to the configured database
      fkDriver = createDriver(container, 'fk_test');
    });

    afterAll(async () => {
      await fkDriver.release();
    });

    test('tablesSchemaV2 points foreign keys at the referenced table', async () => {
      expect(await fkDriver.tablesSchemaV2()).toEqual({
        fk_test: {
          customers: [
            { name: 'id', type: 'int', attributes: ['primaryKey'] },
            { name: 'name', type: 'varchar', attributes: [] },
          ],
          orders: [
            { name: 'customer_id', type: 'int', attributes: [], foreign_keys: [{ target_table: 'customers', target_column: 'id' }] },
            { name: 'id', type: 'int', attributes: ['primaryKey'] },
          ],
        },
      });
    });

    test('getColumnsForSpecificTables applies the table filter to keys', async () => {
      const columns = await mySqlDriver.getColumnsForSpecificTables([
        { schema_name: 'fk_test', table_name: 'customers' },
        { schema_name: 'fk_test', table_name: 'orders' },
      ]);

      expect(columns.map(({ schema_name, table_name, column_name, attributes, foreign_keys }) => ({
        schema_name, table_name, column_name, attributes, foreign_keys,
      })).sort((a, b) => `${a.table_name}.${a.column_name}`.localeCompare(`${b.table_name}.${b.column_name}`))).toEqual([
        { schema_name: 'fk_test', table_name: 'customers', column_name: 'id', attributes: ['primaryKey'], foreign_keys: [] },
        { schema_name: 'fk_test', table_name: 'customers', column_name: 'name', attributes: undefined, foreign_keys: [] },
        {
          schema_name: 'fk_test',
          table_name: 'orders',
          column_name: 'customer_id',
          attributes: undefined,
          foreign_keys: [{ target_table: 'customers', target_column: 'id' }],
        },
        { schema_name: 'fk_test', table_name: 'orders', column_name: 'id', attributes: ['primaryKey'], foreign_keys: [] },
      ]);
    });
  });
  // https://github.com/cube-js/cube/issues/12168
  test('does not pass Cube-internal options to mysql2', async () => {
    const consoleError = jest.spyOn(console, 'error').mockImplementation(() => undefined);
    const driver = new MySqlDriver({
      host: container.getHost(),
      user: 'root',
      password: process.env.TEST_DB_PASSWORD || 'Test1test',
      port: container.getMappedPort(3306),
      database: 'mysql',
      // What server core adds to the driver config
      maxPoolSize: 2,
      testConnectionTimeout: 1000,
      dataSource: 'default',
      preAggregations: false,
    } as any);

    try {
      await driver.query('SELECT 1', []);

      const invalidOptions = consoleError.mock.calls
        .map(([message]) => String(message))
        .filter((message) => message.includes('Ignoring invalid configuration option'));
      expect(invalidOptions).toEqual([]);
    } finally {
      consoleError.mockRestore();
      await driver.release();
    }
  });
});
