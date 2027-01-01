// eslint-disable-next-line import/no-extraneous-dependencies
import { afterAll, beforeAll, jest, expect } from '@jest/globals';
import { Client as PgClient, types as pgTypes } from 'pg';
import { PostgresDBRunner } from '@cubejs-backend/testing-shared';
import jwt from 'jsonwebtoken';
import type { StartedTestContainer } from 'testcontainers';

import fetch from 'node-fetch';
import { BirdBox, getBirdbox } from '../src';
import {
  DEFAULT_CONFIG,
  JEST_AFTER_ALL_DEFAULT_TIMEOUT,
  JEST_BEFORE_ALL_DEFAULT_TIMEOUT,
  stopIfStarted,
} from './smoke-tests';

describe('SQL API', () => {
  jest.setTimeout(60 * 5 * 1000);

  let connection: PgClient;
  let birdbox: BirdBox;
  let db: StartedTestContainer;

  // TODO: Random port?
  const pgPort = 5656;
  let connectionId = 0;

  async function createPostgresClient(user: string, password: string) {
    connectionId++;
    const currentConnId = connectionId;

    console.debug(`[pg] new connection ${currentConnId}`);

    const conn = new PgClient({
      database: 'db',
      port: pgPort,
      host: '127.0.0.1',
      user,
      password,
      ssl: false,
    });
    conn.on('error', (err) => {
      console.log(err);
    });
    conn.on('end', () => {
      console.debug(`[pg] end ${currentConnId}`);
    });

    await conn.connect();

    return conn;
  }

  beforeAll(async () => {
    db = await PostgresDBRunner.startContainer({});
    birdbox = await getBirdbox(
      'postgres',
      {
        ...DEFAULT_CONFIG,
        //
        CUBESQL_LOG_LEVEL: 'trace',
        //
        CUBEJS_DB_TYPE: 'postgres',
        CUBEJS_DB_HOST: db.getHost(),
        CUBEJS_DB_PORT: `${db.getMappedPort(5432)}`,
        CUBEJS_DB_NAME: 'test',
        CUBEJS_DB_USER: 'test',
        CUBEJS_DB_PASS: 'test',
        //
        CUBEJS_PG_SQL_PORT: `${pgPort}`,
        CUBESQL_SQL_PUSH_DOWN: 'true',
        CUBESQL_STREAM_MODE: 'true',
      },
      {
        schemaDir: 'postgresql/schema',
        cubejsConfig: 'postgresql/single/sqlapi.js',
      }
    );
    connection = await createPostgresClient('admin', 'admin_password');
  }, JEST_BEFORE_ALL_DEFAULT_TIMEOUT);

  afterAll(async () => {
    await stopIfStarted('connection', connection && (() => connection.end()));
    await stopIfStarted('birdbox', birdbox);
    await stopIfStarted('db', db);
  }, JEST_AFTER_ALL_DEFAULT_TIMEOUT);

  describe('Cube SQL over HTTP', () => {
    const token = jwt.sign(
      {
        user: 'admin',
      },
      DEFAULT_CONFIG.CUBEJS_API_SECRET,
      {
        expiresIn: '1h',
      }
    );

    it('streams data', async () => {
      const ROWS_LIMIT = 40;
      const response = await fetch(`${birdbox.configuration.apiUrl}/cubesql`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: token,
        },
        body: JSON.stringify({
          query: `SELECT orderDate FROM ECommerce LIMIT ${ROWS_LIMIT};`,
        }),
      });

      const reader = response.body;
      let isFirstChunk = true;

      let data = '';
      const execute = () => new Promise<void>((resolve, reject) => {
        const onData = jest.fn((chunk: Buffer) => {
          if (isFirstChunk) {
            isFirstChunk = false;
            expect(JSON.parse(chunk.toString()).schema).toEqual([
              {
                name: 'orderDate',
                column_type: 'Timestamp',
              },
            ]);
          } else {
            data += chunk.toString('utf-8');
          }
        });
        reader.on('data', onData);

        const onError = jest.fn(() => reject(new Error('Stream error')));
        reader.on('error', onError);

        const onEnd = jest.fn(() => {
          resolve();
        });

        reader.on('end', onEnd);
      });

      await execute();
      const rows = data
        .split('\n')
        .filter((it) => it.trim())
        .map((it) => JSON.parse(it).data.length)
        .reduce((a, b) => a + b, 0);

      expect(rows).toBe(ROWS_LIMIT);
    });

    it('streams schema and empty data with LIMIT 0', async () => {
      const response = await fetch(`${birdbox.configuration.apiUrl}/cubesql`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: token,
        },
        body: JSON.stringify({
          query: 'SELECT orderDate FROM ECommerce LIMIT 0;',
        }),
      });

      const reader = response.body;
      let isFirstChunk = true;
      let schemaReceived = false;
      let emptyDataReceived = false;

      let data = '';
      const execute = () => new Promise<void>((resolve, reject) => {
        const onData = jest.fn((chunk: Buffer) => {
          const chunkStr = chunk.toString('utf-8');

          if (isFirstChunk) {
            isFirstChunk = false;
            const json = JSON.parse(chunkStr);
            expect(json.schema).toEqual([
              {
                name: 'orderDate',
                column_type: 'Timestamp',
              },
            ]);
            schemaReceived = true;
          } else {
            data += chunkStr;
            const json = JSON.parse(chunkStr);
            if (json.data && Array.isArray(json.data) && json.data.length === 0) {
              emptyDataReceived = true;
            }
          }
        });
        reader.on('data', onData);

        const onError = jest.fn(() => reject(new Error('Stream error')));
        reader.on('error', onError);

        const onEnd = jest.fn(() => {
          resolve();
        });

        reader.on('end', onEnd);
      });

      await execute();

      // Verify schema was sent first
      expect(schemaReceived).toBe(true);

      // Verify empty data was sent
      expect(emptyDataReceived).toBe(true);

      // Verify no actual rows were returned
      const dataLines = data.split('\n').filter((it) => it.trim());
      if (dataLines.length > 0) {
        const rows = dataLines
          .map((it) => JSON.parse(it).data?.length || 0)
          .reduce((a, b) => a + b, 0);
        expect(rows).toBe(0);
      }
    });

    it('includes format in schema columns', async () => {
      const response = await fetch(`${birdbox.configuration.apiUrl}/cubesql`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: token,
        },
        body: JSON.stringify({
          query: 'SELECT DATE_TRUNC(\'year\', createdAt) AS createdAt, totalAmount, numberTotal, status FROM Orders LIMIT 1',
        }),
      });

      const text = await response.text();
      const { schema } = JSON.parse(text.split('\n')[0]);

      expect(schema).toEqual([
        { name: 'createdAt', column_type: 'Timestamp', format: { type: 'custom-time', value: '%Y-%m-%d' } },
        { name: 'totalAmount', column_type: 'Double', format: 'currency', currency: 'USD' },
        { name: 'numberTotal', column_type: 'Double', format: { type: 'custom-numeric', value: '$,.2f' } },
        { name: 'status', column_type: 'String' },
      ]);
    });

    describe('sql4sql', () => {
      async function generateSql(query: string, disablePostPprocessing: boolean = false) {
        const response = await fetch(`${birdbox.configuration.apiUrl}/sql`, {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            Authorization: token,
          },
          body: JSON.stringify({
            query,
            format: 'sql',
            disable_post_processing: disablePostPprocessing,
          }),
        });
        const { status, statusText, headers } = response;
        const body = await response.json();

        // To stabilize responses
        delete body.requestId;
        headers.delete('date');
        headers.delete('etag');

        return {
          status,
          statusText,
          headers,
          body,
        };
      }

      it('regular query', async () => {
        expect(await generateSql('SELECT SUM(totalAmount) AS total FROM Orders;')).toMatchSnapshot();
      });

      it('regular query with missing column', async () => {
        expect(await generateSql('SELECT SUM(foobar) AS total FROM Orders;')).toMatchSnapshot();
      });

      it('regular query with parameters', async () => {
        expect(await generateSql('SELECT SUM(totalAmount) AS total FROM Orders WHERE status = \'foo\';')).toMatchSnapshot();
      });

      it('strictly post-processing', async () => {
        expect(await generateSql('SELECT version();')).toMatchSnapshot();
      });

      it('strictly post-processing with disabled post-processing', async () => {
        expect(await generateSql('SELECT version();', true)).toMatchSnapshot();
      });

      it('double aggregation post-processing', async () => {
        expect(await generateSql(`
          SELECT AVG(total)
          FROM (
            SELECT
              status,
              SUM(totalAmount) AS total
            FROM Orders
            GROUP BY 1
          ) t
        `)).toMatchSnapshot();
      });

      it('double aggregation post-processing with disabled post-processing', async () => {
        expect(await generateSql(`
          SELECT AVG(total)
          FROM (
            SELECT
              status,
              SUM(totalAmount) AS total
            FROM Orders
            GROUP BY 1
          ) t
        `, true)).toMatchSnapshot();
      });

      it('wrapper', async () => {
        expect(await generateSql(`
          SELECT
            SUM(totalAmount) AS total
          FROM Orders
          WHERE LOWER(status) = UPPER(status)
        `)).toMatchSnapshot();
      });

      it('wrapper with parameters', async () => {
        expect(await generateSql(`
          SELECT
            SUM(totalAmount) AS total
          FROM Orders
          WHERE LOWER(status) = 'foo'
        `)).toMatchSnapshot();
      });

      it('set variable', async () => {
        expect(await generateSql(`
          SET MyVariable = 'Foo'
        `)).toMatchSnapshot();
      });
    });

    describe('Query convert API', () => {
      async function generateSql(query: string) {
        const response = await fetch(`${birdbox.configuration.apiUrl}/convert-query`, {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            Authorization: token,
          },
          body: JSON.stringify({
            input: 'sql',
            output: 'rest',
            query,
          }),
        });
        const { status, statusText } = response;
        const body = await response.json();

        // To stabilize responses
        delete body.requestId;

        return {
          status,
          statusText,
          body,
        };
      }

      it('regular query', async () => {
        expect(await generateSql('SELECT SUM(totalAmount) AS total FROM Orders;')).toMatchSnapshot();
      });

      it('regular query with filter', async () => {
        expect(await generateSql('SELECT SUM(totalAmount) AS total FROM Orders WHERE status = \'foo\';')).toMatchSnapshot();
      });

      it('regular query with time dimension filter', async () => {
        expect(await generateSql(`
          SELECT status
          FROM Orders
          WHERE createdAt > CAST('2024-01-01' AS DATE) and createdAt < CAST('2026-01-01' AS DATE)
        `)).toMatchSnapshot();
      });

      it('wrapper with parameters', async () => {
        expect(await generateSql(`
          SELECT
            SUM(totalAmount) AS total
          FROM Orders
          WHERE LOWER(status) = 'foo'
        `)).toMatchSnapshot();
      });
    });
  });

  describe('Postgres (Auth)', () => {
    test('Success Admin', async () => {
      const conn = await createPostgresClient('admin', 'admin_password');

      try {
        const res = await conn.query(
          'SELECT "user", "uid" FROM SecurityContextTest'
        );
        expect(res.rows).toEqual([
          {
            user: 'admin',
            uid: '1',
          },
        ]);
      } finally {
        await conn.end();
      }
    });

    test('Error Admin Password', async () => {
      try {
        await createPostgresClient('admin', 'wrong_password');

        throw new Error('Code must thrown auth error, something wrong...');
      } catch (e: any) {
        expect(e.message).toContain(
          'password authentication failed for user "admin"'
        );
      }
    });

    test('Security Context (Admin -> Moderator) - allowed superuser', async () => {
      const conn = await createPostgresClient('admin', 'admin_password');

      try {
        const res = await conn.query(
          'SELECT "user", "uid" FROM SecurityContextTest WHERE __user = \'moderator\''
        );
        expect(res.rows).toEqual([
          {
            user: 'moderator',
            uid: '2',
          },
        ]);
      } finally {
        await conn.end();
      }
    });

    test('Security Context (Moderator -> Usr1) - allowed sqlCanChangeUser', async () => {
      const conn = await createPostgresClient(
        'moderator',
        'moderator_password'
      );

      try {
        const res = await conn.query(
          'SELECT "user", "uid" FROM SecurityContextTest WHERE __user = \'usr1\''
        );
        expect(res.rows).toEqual([
          {
            user: 'usr1',
            uid: '3',
          },
        ]);
      } finally {
        await conn.end();
      }
    });

    test('Security Context (Moderator -> Usr2) - not allowed', async () => {
      const conn = await createPostgresClient(
        'moderator',
        'moderator_password'
      );

      try {
        await conn.query(
          'SELECT "user", "uid" FROM SecurityContextTest WHERE __user = \'usr2\''
        );

        throw new Error('Code must thrown auth error, something wrong...');
      } catch (e: any) {
        expect(e.message).toContain(
          'You cannot change security context via __user from moderator to usr2, because it\'s not allowed'
        );
      } finally {
        await conn.end();
      }
    });

    test('Security Context (Usr1 -> Moderator) - not allowed', async () => {
      const conn = await createPostgresClient('usr1', 'user1_password');

      try {
        await conn.query(
          'SELECT "user", "uid" FROM SecurityContextTest WHERE __user = \'moderator\''
        );

        throw new Error('Code must thrown auth error, something wrong...');
      } catch (e: any) {
        expect(e.message).toContain(
          'You cannot change security context via __user from usr1 to moderator, because it\'s not allowed'
        );
      } finally {
        await conn.end();
      }
    });
  });

  describe('Postgres (Data)', () => {
    test('SELECT COUNT(*) as cn, "status" FROM Orders GROUP BY 2 ORDER BY cn DESC', async () => {
      const res = await connection.query(
        'SELECT COUNT(*) as cn, "status" FROM Orders GROUP BY 2 ORDER BY cn DESC'
      );
      expect(res.rows).toMatchSnapshot('sql_orders');
    });

    // https://github.com/cube-js/cube/issues/15022
    // JDBC setShort / setInt / setFloat / setDouble / setBigDecimal declare these types at Parse
    describe('bind parameters of a declared numeric type', () => {
      const encodeBinary = (oid: number, value: number): Buffer => {
        const buf = Buffer.alloc({ 20: 8, 21: 2, 23: 4, 700: 4, 701: 8 }[oid] ?? 10);
        switch (oid) {
          case 20: buf.writeBigInt64BE(BigInt(value)); break;
          case 21: buf.writeInt16BE(value); break;
          case 23: buf.writeInt32BE(value); break;
          case 700: buf.writeFloatBE(value); break;
          case 701: buf.writeDoubleBE(value); break;
          // numeric 2: ndigits = 1, weight = 0, sign = +, dscale = 0, digits = [2]
          default: [1, 0, 0, 0, value].forEach((v, i) => buf.writeInt16BE(v, i * 2));
        }
        return buf;
      };

      const cases: [string, number][] = [
        ['int8', 20],
        ['int2', 21],
        ['int4', 23],
        ['float4', 700],
        ['float8', 701],
        ['numeric', 1700],
      ];

      const rows: [string, string, number][] = cases.flatMap(
        ([name, oid]) => ['text', 'binary'].map((format): [string, string, number] => [name, format, oid])
      );

      rows.forEach(([name, format, oid]) => {
        test(`${name} in ${format} format`, async () => {
          // pg passes `types` as the parameter OIDs of Parse; it also reads the type parsers from it
          const types: any = [oid];
          types.getTypeParser = pgTypes.getTypeParser;

          const res = await connection.query({
            text: 'SELECT COUNT(*) AS cn FROM Orders WHERE id > $1',
            values: [format === 'text' ? '2' : encodeBinary(oid, 2)],
            types,
          });
          expect(res.rows).toEqual([{ cn: '3' }]);
        });
      });
    });

    test('powerbi min max push down', async () => {
      const res = await connection.query(`
        select
    max("rows"."createdAt") as "a0",
    min("rows"."createdAt") as "a1"
  from
    (
      select
        "createdAt"
      from
        "public"."Orders" "$Table"
    ) "rows"
    `);
      expect(res.rows).toMatchSnapshot('powerbi_min_max_push_down');
    });

    test('current_timestamp subquery filter push down', async () => {
      // CURRENT_TIMESTAMP-based bounds wrapped in scalar subqueries force
      // SQL push down and require the functions/UTCTIMESTAMP template.
      // All fixture rows are in the past, so the result is stable over time.
      const res = await connection.query(`
        SELECT COUNT(*) as cn
        FROM "public"."Orders" "orders"
        WHERE ("orders"."createdAt" < ((SELECT DATE_TRUNC('year', DATE_TRUNC('day', CURRENT_TIMESTAMP)))))
      `);
      expect(res.rows).toMatchSnapshot('current_timestamp_push_down');
    });

    test('no limit for non matching count push down', async () => {
      const res = await connection.query(`
      select
        max("rows"."createdAt") as "a0",
        min("rows"."createdAt") as "a1",
        count(*) as "a2"
      from
        "public"."BigOrders" "rows"
    `);
      expect(res.rows).toMatchSnapshot(
        'no limit for non matching count push down'
      );
    });

    test('metabase max number', async () => {
      const res = await connection.query(`
  SELECT
    "source"."id" AS "id",
    "source"."status" AS "status",
    "source"."pivot-grouping" AS "pivot-grouping",
    MAX("source"."numberTotal") AS "numberTotal"
  FROM
    (
      SELECT
        "public"."Orders"."numberTotal" AS "numberTotal",
        "public"."Orders"."id" AS "id",
        "public"."Orders"."status" AS "status",
        ABS(0) AS "pivot-grouping"
      FROM
        "public"."Orders"
      WHERE
        "public"."Orders"."status" = 'new'
    ) AS "source"
  GROUP BY
    "source"."id",
    "source"."status",
    "source"."pivot-grouping"
  ORDER BY
    "source"."id" DESC,
    "source"."status" ASC,
    "source"."pivot-grouping" ASC
    `);
      expect(res.rows).toMatchSnapshot('metabase max number');
    });

    test('power bi multi stage measure wrap', async () => {
      const res = await connection.query(`
  select
    "_"."createdAt",
    "_"."a0",
    "_"."a1"
  from
    (
      select
        "rows"."createdAt" as "createdAt",
        sum(cast("rows"."amountRankView" as decimal)) as "a0",
        max("rows"."amountRankDate") as "a1"
      from
        (
          select
            "_"."status",
            "_"."createdAt",
            "_"."amountRankView",
            "_"."amountRankDate"
          from
            "public"."Orders" "_"
          where
            "_"."status" = 'shipped'
        ) "rows"
      group by
        "createdAt"
    ) "_"
  where
    not "_"."a0" is null or
    not "_"."a1" is null
  limit
    1000001
    `);
      expect(res.rows).toMatchSnapshot('power bi post aggregate measure wrap');
    });

    test('percentage of total sum', async () => {
      const res = await connection.query(`
  select
    sum("OrdersView"."statusPercentageOfTotal") as "m0"
  from
    "OrdersView" as "OrdersView"
    `);
      expect(res.rows).toMatchSnapshot('percentage of total sum');
    });

    test('date/string measures in view', async () => {
      const queryCtor = (column: string) => `SELECT "${column}" AS val FROM "OrdersView" ORDER BY "id" LIMIT 10`;

      const resStr = await connection.query(queryCtor('countAndTotalAmount'));
      expect(resStr.rows).toMatchSnapshot('string case');

      const resDate = await connection.query(queryCtor('createdAtMaxProxy'));
      expect(resDate.rows).toMatchSnapshot('date case');
    });

    test('zero limited dimension aggregated queries', async () => {
      const query = 'SELECT MAX(createdAt) FROM Orders LIMIT 0';
      const res = await connection.query(query);
      expect(res.rows).toEqual([]);
    });

    test('zero limited dimension aggregated queries through wrapper', async () => {
      // Attempts to trigger query generation from SQL templates, not from Cube
      const query = 'SELECT MIN(t.maxval) FROM (SELECT MAX(createdAt) as maxval FROM Orders LIMIT 10) t LIMIT 0';
      const res = await connection.query(query);
      expect(res.rows).toEqual([]);
    });

    test('select dimension agg where false', async () => {
      const query =
        'SELECT MAX("createdAt") AS "max" FROM "BigOrders" WHERE 1 = 0';
      const res = await connection.query(query);
      expect(res.rows).toEqual([{ max: null }]);
    });

    test('select __user and literal grouped', async () => {
      const query = `
        SELECT
          status AS my_status,
          date_trunc('month', createdAt) AS my_created_at,
          __user AS my_user,
          1 AS my_literal,
          -- Columns without aliases should also work
          id,
          date_trunc('day', createdAt),
          __cubeJoinField,
          2
        FROM
          Orders
        GROUP BY 1,2,3,4,5,6,7,8
        ORDER BY 1,2,3,4,5,6,7,8
      `;

      const res = await connection.query(query);
      expect(res.rows).toMatchSnapshot('select __user and literal');
    });

    test('select __user and literal grouped under wrapper', async () => {
      const query = `
        WITH
-- This subquery should be represented as CubeScan(ungrouped=false) inside CubeScanWrapper
cube_scan_subq AS (
  SELECT
    status AS my_status,
    date_trunc('month', createdAt) AS my_created_at,
    __user AS my_user,
    1 AS my_literal,
    -- Columns without aliases should also work
    id,
    date_trunc('day', createdAt),
    __cubeJoinField,
    2
  FROM Orders
  GROUP BY 1,2,3,4,5,6,7,8
),
filter_subq AS (
  SELECT
    status status_filter
  FROM Orders
  GROUP BY
    status_filter
)
        SELECT
          -- Should use SELECT * here to reference columns without aliases.
          -- But it's broken ATM in DF, initial plan contains \`Projection: ... #__subquery-0.logs_content_filter\` on top, but it should not be there
          -- TODO fix it
          my_created_at,
          my_status,
          my_user,
          my_literal
        FROM cube_scan_subq
        WHERE
          -- This subquery filter should trigger wrapping of whole query
          my_status IN (
            SELECT
              status_filter
            FROM filter_subq
          )
        GROUP BY 1,2,3,4
        ORDER BY 1,2,3,4
        ;
        `;

      const res = await connection.query(query);
      expect(res.rows).toMatchSnapshot('select __user and literal in wrapper');
    });

    test('join with grouped query', async () => {
      const query = `
        SELECT
          "Orders".status AS status,
          COUNT(*) AS count
        FROM
          "Orders"
          INNER JOIN
          (
            SELECT
              status,
              SUM(totalAmount)
            FROM
              "Orders"
            GROUP BY 1
            ORDER BY 2 DESC
            LIMIT 2
          ) top_orders
        ON
          "Orders".status = top_orders.status
        GROUP BY 1
        ORDER BY 1
        `;

      const res = await connection.query(query);
      // Expect only top statuses 2 by total amount: processed and shipped
      expect(res.rows).toMatchSnapshot('join grouped');
    });

    test('join with filtered grouped query', async () => {
      const query = `
        SELECT
          "Orders".status AS status,
          COUNT(*) AS count
        FROM
          "Orders"
          INNER JOIN
          (
            SELECT
              status,
              SUM(totalAmount)
            FROM
              "Orders"
            WHERE
              status NOT IN ('shipped')
            GROUP BY 1
            ORDER BY 2 DESC
            LIMIT 2
          ) top_orders
        ON
          "Orders".status = top_orders.status
        GROUP BY 1
        `;

      const res = await connection.query(query);
      // Expect only top statuses 2 by total amount, with shipped filtered out: processed and new
      expect(res.rows).toMatchSnapshot('join grouped with filter');
    });

    test('join with grouped query on coalesce', async () => {
      const query = `
        SELECT
          "Orders".status AS status,
          COUNT(*) AS count
        FROM
          "Orders"
          INNER JOIN
          (
            SELECT
              status,
              SUM(totalAmount)
            FROM
              "Orders"
            GROUP BY 1
            ORDER BY 2 DESC
            LIMIT 2
          ) top_orders
        ON
          (COALESCE("Orders".status, '') = COALESCE(top_orders.status, '')) AND
          (("Orders".status IS NOT NULL) = (top_orders.status IS NOT NULL))
        GROUP BY 1
        ORDER BY 1
        `;

      const res = await connection.query(query);
      // Expect only top statuses 2 by total amount: processed and shipped
      expect(res.rows).toMatchSnapshot('join grouped on coalesce');
    });

    test('join with grouped query and empty members', async () => {
      const query = `
        SELECT
          top_orders.status
        FROM
          "Orders"
          INNER JOIN
          (
            SELECT
              status,
              SUM(totalAmount)
            FROM
              "Orders"
            GROUP BY 1
            ORDER BY 2 DESC
            LIMIT 2
          ) top_orders
        ON
          "Orders".status = top_orders.status
        GROUP BY 1
        ORDER BY 1
        `;

      const res = await connection.query(query);
      // Expect only top statuses 2 by total amount: processed and shipped
      expect(res.rows).toMatchSnapshot('join grouped empty members');
    });

    // The sub-query is served from a rollup in the source database, which has to be
    // built and swapped in although the outer query doesn't read it
    test('join with grouped query over a source database rollup', async () => {
      const query = `
        SELECT
          o.status AS order_status,
          s.status AS known_status
        FROM
          "SubQueryRollupOrders" o
          INNER JOIN
          (
            SELECT status
            FROM "SubQueryRollupStatuses"
            GROUP BY 1
          ) s
        ON
          o.status = s.status
        GROUP BY 1, 2
        ORDER BY 1
        `;

      const res = await connection.query(query);
      expect(res.rows).toEqual([
        { order_status: 'new', known_status: 'new' },
        { order_status: 'shipped', known_status: 'shipped' },
      ]);

      const dbConnection = new PgClient({
        host: db.getHost(),
        port: db.getMappedPort(5432),
        database: 'test',
        user: 'test',
        password: 'test',
      });
      await dbConnection.connect();

      try {
        const tables = await dbConnection.query(
          "SELECT table_name FROM information_schema.tables WHERE table_name LIKE 'sub_query_rollup_statuses_by_status%'"
        );
        expect(tables.rows.length).toBeGreaterThan(0);
      } finally {
        await dbConnection.end();
      }
    });

    test('where segment is false', async () => {
      const query =
        'SELECT value AS val, * FROM "SegmentTest" WHERE segment_eq_1 IS FALSE ORDER BY value;';
      const res = await connection.query(query);
      expect(res.rows.map((x) => x.val)).toEqual([789, 987]);
    });

    test('select null in subquery with streaming', async () => {
      const query = `
      SELECT * FROM (
        SELECT NULL AS "usr",
        value AS val
        FROM "SegmentTest" WHERE segment_eq_1 IS FALSE
        ORDER BY value
      ) "y";`;
      const res = await connection.query(query);
      expect(res.rows).toMatchSnapshot();
    });

    // A streamed query reads the data source rather than the Cube Store rollup, which can't stream
    const weeklySessions = async (limit: string) => {
      const res = await connection.query(`
        SELECT DATE_TRUNC('week', event_date) AS week, MEASURE(sessions) AS sessions
        FROM "StreamPreAggTest"
        WHERE event_date >= '2026-09-01' AND event_date < '2026-10-01'
        GROUP BY 1
        ORDER BY 1${limit}`);
      return res.rows.map((r) => Number(r.sessions));
    };

    for (const [name, limit] of [
      ['without LIMIT', ''],
      ['with LIMIT above the non-streaming row limit', ' LIMIT 50001'],
      ['with LIMIT at the non-streaming row limit', ' LIMIT 50000'],
    ]) {
      test(`query over a Cube Store pre-aggregation in stream mode ${name}`, async () => {
        expect(await weeklySessions(limit)).toEqual([10, 20, 30]);
      });
    }

    test('tableau bi fiscal year query', async () => {
      const query = `
      SELECT
        CAST("orders"."status" AS TEXT) AS "status",
        CAST(TRUNC(EXTRACT(YEAR FROM ("orders"."createdAt" + 11 * INTERVAL '1 MONTH'))) AS INT) AS "yr:created_at:ok"
      FROM
        "public"."Orders" AS "orders"
      GROUP BY 1, 2 ORDER BY status`;

      const res = await connection.query(query);
      expect(res.rows).toMatchSnapshot('result');
    });

    test('query with intervals', async () => {
      const query = `
      SELECT
        "orders"."createdAt" AS "timestamp",
        "orders"."createdAt" + 11 * INTERVAL '1 YEAR' AS "c0",
        "orders"."createdAt" + 11 * INTERVAL '2 MONTH' AS "c1",
        "orders"."createdAt" + 11 * INTERVAL '321 DAYS' AS "c2",
        "orders"."createdAt" + 11 * INTERVAL '43210 SECONDS' AS "c3",
        "orders"."createdAt" + 11 * INTERVAL '1 MON 12345 MS' + 10 * INTERVAL '1 MON 12345 MS' AS "c4"
      FROM
        "public"."Orders" AS "orders" ORDER BY createdAt`;

      const res = await connection.query(query);
      expect(res.rows).toMatchSnapshot('timestamps');
    });

    test('query with intervals (SQL PUSH DOWN)', async () => {
      const query = `
      SELECT
        CONCAT(DATE(createdAt), ' :') AS d,
        "orders"."createdAt" + 11 * INTERVAL '1 YEAR' AS "c0",
        "orders"."createdAt" + 11 * INTERVAL '2 MONTH' AS "c1",
        "orders"."createdAt" + 11 * INTERVAL '321 DAYS' AS "c2",
        "orders"."createdAt" + 11 * INTERVAL '43210 SECONDS' AS "c3",
        "orders"."createdAt" + 11 * INTERVAL '32 DAYS 20 HOURS' AS "c4",
        "orders"."createdAt" + 11 * INTERVAL '1 MON 12345 MS' + 10 * INTERVAL '1 MON 12345 MS' AS "c5",
        "orders"."createdAt" + 11 * INTERVAL '12345 MS' AS "c6",
        "orders"."createdAt" + 11 * INTERVAL '2 DAY 12345 MS' AS "c7",
        "orders"."createdAt" + 11 * INTERVAL '3 MON 2 DAY 12345 MS' AS "c8"
      FROM
        "public"."Orders" AS "orders" ORDER BY createdAt`;

      const res = await connection.query(query);
      expect(res.rows).toMatchSnapshot('timestamps');
    });

    test('query views with deep joins', async () => {
      const query = `
      SELECT
        CAST(
          DATE_TRUNC(
            'MONTH',
            CAST(
              CAST("OrdersItemsPrefixView"."Orders_createdAt" AS DATE) AS TIMESTAMP
            )
          ) AS DATE
        ) AS "Calculation_1055547778125863",
        SUM("OrdersItemsPrefixView"."Orders_arpu") AS "Orders_arpu",
        SUM("OrdersItemsPrefixView"."Orders_refundRate") AS "Orders_refundRate",
        SUM("OrdersItemsPrefixView"."Orders_netCollectionCompleted") AS "Orders_netCollectionCompleted"
      FROM
        OrdersItemsPrefixView
      WHERE
        OrdersItemsPrefixView.Orders_createdAt >= '2024-01-01T00:00:00.000'
        AND OrdersItemsPrefixView.Orders_createdAt <= '2024-12-31T23:59:59.999'
        AND (OrdersItemsPrefixView.Orders_status IN ('shipped', 'processed'))
        AND (OrdersItemsPrefixView.OrderItems_type IN ('Electronics', 'Home'))
      GROUP BY 1
      `;

      const res = await connection.query(query);
      expect(res.rows).toMatchSnapshot('query-view-deep-joins');
    });

    test('wrapper with duplicated members', async () => {
      const query = `
        SELECT
          "foo",
          "bar",
          CASE
            WHEN "bar" = 'new'
            THEN 1
            ELSE 0
            END
            AS "bar_expr"
        FROM (
          SELECT
            "rows"."foo" AS "foo",
            "rows"."bar" AS "bar"
          FROM (
            SELECT
              "status" AS "foo",
              "status" AS "bar"
            FROM Orders
          ) "rows"
          GROUP BY
            "foo",
            "bar"
        ) "_"
        ORDER BY
          "bar_expr"
          LIMIT 1
        ;
      `;

      const res = await connection.query(query);
      expect(res.rows).toMatchSnapshot('wrapper-duplicated-members');
    });

    test('measure with replaced aggregation', async () => {
      const query = `
        SELECT
          MIN(totalAmount) AS min_amount
        FROM
          Orders
      `;

      const res = await connection.query(query);
      expect(res.rows).toMatchSnapshot('measure-with-replaced-aggregation');
    });

    test('measure with replaced aggregation and original measure', async () => {
      const query = `
        SELECT
          SUM(totalAmount) AS sum_amount,
          MIN(totalAmount) AS min_amount
        FROM
          Orders
      `;

      const res = await connection.query(query);
      expect(res.rows).toMatchSnapshot('measure-with-replaced-aggregation-and-original-measure');
    });

    test('measure with ad-hoc filter', async () => {
      const query = `
      SELECT
        SUM(
          CASE status = 'new'
          WHEN TRUE
          THEN totalAmount
          ELSE NULL
          END
        ) AS new_amount
      FROM
        Orders
      `;

      const res = await connection.query(query);
      expect(res.rows).toMatchSnapshot('measure-with-ad-hoc-filters');
    });

    test('measure with ad-hoc filter and original measure', async () => {
      const query = `
      SELECT
        SUM(totalAmount) AS total_amount,
        SUM(
          CASE status = 'new'
          WHEN TRUE
          THEN totalAmount
          ELSE NULL
          END
        ) AS new_amount
      FROM
        Orders
      `;

      const res = await connection.query(query);
      expect(res.rows).toMatchSnapshot('measure-with-ad-hoc-filters-and-original-measure');
    });

    test('measure in view with ad-hoc filter', async () => {
      const query = `
      SELECT
        SUM(CASE
          WHEN status = 'processed' THEN totalAmount
        END) AS new_amount,
        AVG(CASE
          WHEN status = 'processed' THEN avgAmount
        END) AS new_avg_amount,
        MIN(CASE
          WHEN status = 'processed' THEN minAmount
        END) AS new_min_amount,
        MAX(CASE
          WHEN status = 'processed' THEN maxAmount
        END) AS new_max_amount,
        COUNT(DISTINCT CASE
          WHEN status = 'shipped' THEN orderCount
        END) AS new_count_distinct

        /* Works but testing Postgres does not include "hll_hash_any" function
        APPROX_DISTINCT(CASE
          WHEN status = 'shipped' THEN approxOrderCount
        END) AS new_approx_distinct
        */
      FROM
        OrdersView
      `;

      const res = await connection.query(query);
      expect(res.rows).toMatchSnapshot('measure-in-view-with-ad-hoc-filters');
    });

    /// Query references `updatedAt` in three places: in outer projection, in grouping key and in window
    /// Incoming query is consistent: all three references same column
    /// This tests that generated SQL for pushdown remains consistent:
    /// whatever is present in grouping key should be present in window expression
    /// Interesting part here is that the window refers to two different TD, one with granularity
    /// and one without; it is computed over the grouped query, so both have to match its columns
    test('member expression with granularity and raw time dimensions', async () => {
      const query = `
        SELECT
          DATE_TRUNC('qtr', createdAt) AS quarter,
          updatedAt,
          SUM(CASE
                WHEN sum(totalAmount) IS NOT NULL THEN sum(totalAmount)
                ELSE 0
          END) OVER (
            PARTITION BY DATE_TRUNC('qtr', createdAt)
            ORDER BY updatedAt
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
          ) AS total
        FROM Orders
        GROUP BY
          1, 2
      `;

      const res = await connection.query(query);
      expect(res.rows).toMatchSnapshot();
    });
  });

  describe('Query cancellation by request ID', () => {
    test('cancel a running query via REST API', async () => {
      const requestId = 'cancel-test-request-id-12345';
      const token = jwt.sign({ user: 'admin' }, DEFAULT_CONFIG.CUBEJS_API_SECRET, { expiresIn: '1h' });

      // Connect directly to the underlying Postgres to check pg_stat_activity
      const pgConn = new PgClient({
        host: db.getHost(),
        port: db.getMappedPort(5432),
        database: 'test',
        user: 'test',
        password: 'test',
        ssl: false,
      });
      await pgConn.connect();

      try {
        // Start a slow query (pg_sleep(30) in the SlowQuery cube SQL)
        // via the REST SQL API. Use AbortController so we can close the
        // connection to trigger the Rust-side close detection.
        const abortController = new AbortController();
        const queryPromise = fetch(`${birdbox.configuration.apiUrl}/cubesql`, {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            Authorization: token,
            'x-request-id': requestId,
          },
          body: JSON.stringify({
            query: 'SELECT count FROM SlowQuery',
          }),
          signal: abortController.signal,
        }).then(r => r.text()).catch(e => e);

        // Wait for pg_sleep to appear in pg_stat_activity
        let sleepRunning = false;

        for (let i = 0; i < 20; i++) {
          await new Promise(resolve => setTimeout(resolve, 500));
          const { rows } = await pgConn.query(
            "SELECT count(*) as cnt FROM pg_stat_activity WHERE query LIKE '%pg_sleep%' AND state = 'active' AND pid != pg_backend_pid()"
          );
          if (parseInt(rows[0].cnt, 10) > 0) {
            sleepRunning = true;
            break;
          }
        }
        expect(sleepRunning).toBe(true);

        // Close the HTTP connection — this triggers the Rust-side
        // OnCloseHandler which drops the execute future via tokio::select!
        abortController.abort();
        await queryPromise;

        // Cancel the query in the queue by request ID
        const cancelRes = await fetch(`${birdbox.configuration.apiUrl}/running-query/${requestId}`, {
          method: 'DELETE',
          headers: { Authorization: token },
        });
        expect(cancelRes.status).toBe(200);

        await new Promise(resolve => setTimeout(resolve, 2000));

        // A second cancel should return empty — the query is gone from the queue
        const cancelRes2 = await fetch(`${birdbox.configuration.apiUrl}/running-query/${requestId}`, {
          method: 'DELETE',
          headers: { Authorization: token },
        });
        const cancelBody2 = await cancelRes2.json() as any;
        expect(cancelBody2.result).toEqual([]);
      } finally {
        // pg_terminate_backend for any lingering pg_sleep queries
        await pgConn.query(
          "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE query LIKE '%pg_sleep%' AND state = 'active' AND pid != pg_backend_pid()"
        );
        await pgConn.end();
      }
    });
  });
});
