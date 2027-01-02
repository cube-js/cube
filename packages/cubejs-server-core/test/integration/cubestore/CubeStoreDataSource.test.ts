// Cubes on top of Cube Store tables, with pre-aggregations kept in the same Cube Store. Runs
// against the Cube Store at CUBEJS_CUBESTORE_HOST and CUBEJS_CUBESTORE_PORT, 127.0.0.1:3030 by default.
import { createServer, Server } from 'http';
import { AddressInfo } from 'net';
import express from 'express';
import { CubeStoreDriver } from '@cubejs-backend/cubestore-driver';
import { CubejsServerCore } from '../../../src';

class TestServerCore extends CubejsServerCore {
  public apiGateway() {
    return super.apiGateway();
  }
}

const modelOf = (schema: string) => `
cubes:
  - name: customers
    sql_table: ${schema}.customers
    dimensions:
      - { name: id, sql: id, type: number, primary_key: true }
      - { name: city, sql: city, type: string }
      - { name: zip_code, sql: "COALESCE(\\"zipCode\\", 'none')::text", type: string }

  - name: orders
    sql_table: ${schema}.orders
    joins:
      - { name: customers, sql: "{CUBE}.customer_id = {customers.id}", relationship: many_to_one }
    segments:
      - { name: paid_only, sql: "{CUBE}.paid = true" }
    dimensions:
      - { name: id, sql: id, type: number, primary_key: true }
      - { name: status, sql: status, type: string }
      - { name: code, sql: code, type: string }
      - { name: amount_value, sql: amount, type: number }
      - { name: paid, sql: paid, type: boolean }
      - name: created_at
        sql: created_at
        type: time
        granularities:
          - { name: fiscal_quarter, interval: 1 quarter, origin: "2024-02-01" }
    measures:
      - { name: count, type: count }
      - { name: amount, sql: amount, type: sum }
      - { name: amount_share, sql: "{amount} / 300000000", type: number }
      - { name: rates, sql: rate, type: count_distinct_approx }
      - { name: rolling_rates, sql: rate, type: count_distinct_approx, rolling_window: { trailing: 1 quarter } }
      - { name: rolling_amount, sql: amount, type: sum, rolling_window: { trailing: 1 quarter } }
      - name: rolling_amount_2020
        sql: "{rolling_amount}"
        type: number
        multi_stage: true
        filter:
          include:
            - { member: orders.created_at, operator: inDateRange, values: ["2020-01-01", "2020-12-31"] }
      - name: prev_month_amount
        sql: "{amount}"
        type: number
        multi_stage: true
        time_shift:
          - { time_dimension: created_at, interval: 1 month, type: prior }

  - name: events
    sql_table: ${schema}.events
    dimensions:
      - { name: id, sql: id, type: number, primary_key: true }
      - { name: payload, sql: payload, type: string }

  - name: orders_rollup
    extends: orders
    pre_aggregations:
      - name: main
        measures: [count, amount, rates]
        dimensions: [code, paid]
        segments: [paid_only]
        time_dimension: created_at
        granularity: day
        partition_granularity: month

  - name: orders_indexed
    extends: orders
    pre_aggregations:
      - name: main
        measures: [count, amount, rates]
        dimensions: [code, paid]
        time_dimension: created_at
        granularity: day
        partition_granularity: month
        refresh_key: { every: 1 hour, incremental: true, update_window: 1 day }
        indexes:
          - { name: by_code, columns: [code, paid] }
          - { name: totals, columns: [paid], type: aggregate }

  - name: orders_original
    extends: orders
    pre_aggregations:
      - { name: base, type: original_sql }
      - { name: main, measures: [count, rates], dimensions: [code], use_original_sql_pre_aggregations: true }
`;

describe.each([
  { source: 'own tables', prefix: 'own', isIceberg: false },
  { source: 'Iceberg tables', prefix: 'iceberg', isIceberg: true },
])('Cube Store data source with $source', ({ prefix, isIceberg }) => {
  jest.setTimeout(60 * 1000);

  const suffix = `${prefix}_${process.pid}_${Date.now()}`;
  const SCHEMA = `source_${suffix}`;
  const createTable = isIceberg ? 'CREATE EXTERNAL TABLE' : 'CREATE TABLE';
  // Joins of Iceberg tables need no indexes
  const index = (sql: string) => (isIceberg ? '' : `INDEX ${sql}`);

  let cubeStore: CubeStoreDriver;
  let core: TestServerCore;
  let http: Server;
  let apiUrl: string;

  beforeAll(async () => {
    cubeStore = new CubeStoreDriver({});

    for (const statement of [
      `CREATE SCHEMA ${SCHEMA}`,
      `${createTable} ${SCHEMA}.customers (id int, city varchar, \`zipCode\` varchar) ${index('by_id (id)')}`,
      `${createTable} ${SCHEMA}.orders (
        id int, customer_id int, status varchar, code varchar, amount decimal(18, 4), rate double, paid boolean, created_at timestamp
      ) ${index('by_customer (customer_id)')}`,
      `INSERT INTO ${SCHEMA}.customers (id, city, \`zipCode\`) VALUES (1, 'Berlin', '10115'), (2, 'Paris', '75001'), (3, 'Berlin', NULL)`,
      `INSERT INTO ${SCHEMA}.orders (id, customer_id, status, code, amount, rate, paid, created_at) VALUES
        (1, 1, 'new', '0012', 10.5, 0.5, true, '2024-01-01T03:00:00.000Z'),
        (2, 1, 'done', '0012', 20.25, 1.5, false, '2024-01-15T12:00:00.000Z'),
        (3, 2, 'done', '7', 5.1, 2.5, true, '2024-02-01T07:30:00.000Z'),
        (4, 2, 'new', '0100', 7, 3.5, true, '2024-03-10T09:30:00.000Z'),
        (5, 3, 'done', '0100', 100, 4.5, false, '2024-03-10T10:30:00.000Z'),
        (6, 3, 'cancelled', '0100', 1, 4.5, true, '2024-07-01T06:30:00.000Z')`,
    ]) {
      await cubeStore.query(statement, []);
    }

    core = new TestServerCore({
      apiSecret: 'secret',
      checkAuth: async (req) => { req.securityContext = {}; },
      devServer: false,
      telemetry: false,
      scheduledRefreshTimer: false,
      driverFactory: () => ({ type: 'cubestore' }),
      externalDbType: 'cubestore',
      externalDriverFactory: () => new CubeStoreDriver({}),
      cacheAndQueueDriver: 'memory',
      // The Postgres dialect of the source has it in lowercase, pre-aggregations as it is
      preAggregationsSchema: `Pre_aggs_${suffix}`,
      orchestratorOptions: { preAggregationsOptions: { externalRefresh: false } },
      repositoryFactory: () => ({
        localPath: () => '',
        dataSchemaFiles: async () => [{ fileName: 'orders.yml', content: modelOf(SCHEMA) }],
      }),
    });

    const app = express();
    app.use(express.json());
    await core.initApp(app);
    await core.initSQLServer().init({});
    http = createServer(app);
    await new Promise<void>(resolve => { http.listen(0, '127.0.0.1', resolve); });
    apiUrl = `http://127.0.0.1:${(http.address() as AddressInfo).port}/cubejs-api/v1`;
  });

  afterAll(async () => {
    if (http) {
      await new Promise(resolve => { http.close(resolve); });
    }
    await core?.releaseConnections();
    await cubeStore?.release();
  });

  const post = (path: string, body: Record<string, unknown>) => fetch(`${apiUrl}/${path}`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  });

  const load = async (query: Record<string, unknown>) => {
    for (;;) {
      const result: any = await (await post('load', { query: { timezone: 'UTC', ...query } })).json();

      if (result.error !== 'Continue wait') {
        expect(result.error).toBeUndefined();
        return { rows: result.data, preAggregations: Object.keys(result.usedPreAggregations || {}) };
      }
    }
  };

  const run = async (query: string) => {
    const response = await post('cubesql', { query });
    // The first line is the schema, unless the query failed
    const [schema, ...chunks] = (await response.text()).trim().split('\n').map(line => JSON.parse(line));
    expect(schema).toHaveProperty('schema');
    return chunks.flatMap(chunk => chunk.data);
  };

  const byMonth = (member: string, granularity = 'month') => ({
    measures: [member],
    timeDimensions: [{ dimension: 'orders.created_at', granularity, dateRange: ['2024-01-01', '2024-04-30'] }],
  });

  test('joins, segments and approximate distinct counts', async () => {
    const { rows } = await load({
      measures: ['orders.count', 'orders.amount', 'orders.rates'],
      dimensions: ['customers.city'],
      segments: ['orders.paid_only'],
      order: { 'customers.city': 'asc' },
    });

    expect(rows).toEqual([
      { 'customers.city': 'Berlin', 'orders.count': '2', 'orders.amount': '11.5', 'orders.rates': '2' },
      { 'customers.city': 'Paris', 'orders.count': '2', 'orders.amount': '12.1', 'orders.rates': '2' },
    ]);
  });

  test('SQL of the data model and filters are in the Postgres dialect', async () => {
    const zipCodes = async (operator: string, value: string) => (await load({
      dimensions: ['customers.zip_code'],
      filters: [{ member: 'customers.zip_code', operator, values: [value] }],
      order: { 'customers.zip_code': 'asc' },
    })).rows.map((r: any) => r['customers.zip_code']);

    expect(await zipCodes('contains', 'O')).toEqual(['none']);
    expect(await zipCodes('notEquals', 'none')).toEqual(['10115', '75001']);
    expect(await zipCodes('notEquals', 'it\'s \\ $1 ?')).toEqual(['10115', '75001', 'none']);
  });

  test('ratios of decimals have the digits that Postgres gives them', async () => {
    const { rows } = await load({
      measures: ['orders.amount_share'],
      dimensions: ['orders.status'],
      filters: [{ member: 'orders.amount_share', operator: 'gt', values: ['0.00000001'] }],
      order: { 'orders.amount_share': 'desc' },
    });

    expect(rows).toEqual([
      { 'orders.status': 'done', 'orders.amount_share': '0.000000417833333333333333' },
      { 'orders.status': 'new', 'orders.amount_share': '0.000000058333333333333333' },
    ]);
  });

  test('time zones follow daylight saving time', async () => {
    const { rows } = await load({
      ...byMonth('orders.count', 'hour'),
      timezone: 'America/Los_Angeles',
    });

    expect(rows.map((r: any) => r['orders.created_at.hour'])).toEqual([
      // The first order is still in 2023 there
      '2024-01-15T04:00:00.000',
      '2024-01-31T23:00:00.000',
      '2024-03-10T01:00:00.000',
      '2024-03-10T03:00:00.000',
    ]);
  });

  test('custom granularity in quarters', async () => {
    const { rows } = await load(byMonth('orders.count', 'fiscal_quarter'));

    expect(rows.map((r: any) => [r['orders.created_at.fiscal_quarter'], r['orders.count']])).toEqual([
      ['2023-11-01T00:00:00.000', '2'],
      ['2024-02-01T00:00:00.000', '3'],
    ]);
  });

  test('rolling window over a generated time series', async () => {
    const { rows } = await load(byMonth('orders.rolling_amount'));

    expect(rows.map((r: any) => [r['orders.created_at.month'], r['orders.rolling_amount']])).toEqual([
      ['2024-01-01T00:00:00.000', '30.75'],
      ['2024-02-01T00:00:00.000', '35.85'],
      ['2024-03-01T00:00:00.000', '142.85'],
      ['2024-04-01T00:00:00.000', '112.1'],
    ]);
  });

  test('rolling window over a single period', async () => {
    const { rows } = await load(byMonth('orders.rolling_amount', 'year'));

    expect(rows.map((r: any) => [r['orders.created_at.year'], r['orders.rolling_amount']])).toEqual([
      ['2024-01-01T00:00:00.000', null],
    ]);
  });

  test('rolling window over an empty time range', async () => {
    const { rows } = await load({ ...byMonth('orders.count'), measures: ['orders.count', 'orders.rolling_amount_2020'] });

    expect(rows.map((r: any) => [r['orders.count'], r['orders.rolling_amount_2020']])).toEqual([['2', null], ['1', null], ['2', null]]);
  });

  test('rolling window over the time range of the data', async () => {
    const { rows } = await load({
      measures: ['orders.rolling_amount'],
      timeDimensions: [{ dimension: 'orders.created_at', granularity: 'month' }],
    });

    expect(rows.map((r: any) => [r['orders.created_at.month'], r['orders.rolling_amount']])).toEqual([
      ['2024-01-01T00:00:00.000', '30.75'],
      ['2024-02-01T00:00:00.000', '35.85'],
      ['2024-03-01T00:00:00.000', '142.85'],
      ['2024-04-01T00:00:00.000', '112.1'],
      ['2024-05-01T00:00:00.000', '107'],
      ['2024-06-01T00:00:00.000', null],
      ['2024-07-01T00:00:00.000', '1'],
    ]);
  });

  test('rolling window by quarter', async () => {
    const { rows } = await load({
      measures: ['orders.rolling_amount'],
      timeDimensions: [{ dimension: 'orders.created_at', granularity: 'quarter', dateRange: ['2024-01-01', '2024-09-30'] }],
    });

    expect(rows.map((r: any) => [r['orders.created_at.quarter'], r['orders.rolling_amount']])).toEqual([
      ['2024-01-01T00:00:00.000', '142.85'],
      ['2024-04-01T00:00:00.000', null],
      ['2024-07-01T00:00:00.000', '1'],
    ]);
  });

  test('rolling window of approximate distinct counts', async () => {
    const { rows } = await load(byMonth('orders.rolling_rates'));

    expect(rows.map((r: any) => [r['orders.created_at.month'], r['orders.rolling_rates']])).toEqual([
      ['2024-01-01T00:00:00.000', '2'],
      ['2024-02-01T00:00:00.000', '3'],
      ['2024-03-01T00:00:00.000', '5'],
      ['2024-04-01T00:00:00.000', '3'],
    ]);
  });

  test('time shift', async () => {
    const { rows } = await load(byMonth('orders.prev_month_amount'));

    expect(rows.map((r: any) => [r['orders.created_at.month'], r['orders.prev_month_amount']])).toEqual([
      ['2024-02-01T00:00:00.000', '30.75'],
      ['2024-03-01T00:00:00.000', '5.1'],
      ['2024-04-01T00:00:00.000', '107'],
    ]);
  });

  test('pre-aggregation is built from Cube Store with the types of its columns', async () => {
    const { rows, preAggregations } = await load({
      measures: ['orders_rollup.count', 'orders_rollup.amount'],
      dimensions: ['orders_rollup.code', 'orders_rollup.paid'],
      timeDimensions: [{ dimension: 'orders_rollup.created_at', dateRange: ['2024-01-01', '2024-04-30'] }],
      order: { 'orders_rollup.code': 'asc', 'orders_rollup.paid': 'asc' },
    });

    expect(preAggregations).toEqual([expect.stringContaining('orders_rollup_main')]);
    // A code read as a number would lose its zeros. April has no rows, so its types can't come from values
    expect(rows).toEqual([
      { 'orders_rollup.code': '0012', 'orders_rollup.paid': false, 'orders_rollup.count': '1', 'orders_rollup.amount': '20.25' },
      { 'orders_rollup.code': '0012', 'orders_rollup.paid': true, 'orders_rollup.count': '1', 'orders_rollup.amount': '10.5' },
      { 'orders_rollup.code': '0100', 'orders_rollup.paid': false, 'orders_rollup.count': '1', 'orders_rollup.amount': '100' },
      { 'orders_rollup.code': '0100', 'orders_rollup.paid': true, 'orders_rollup.count': '1', 'orders_rollup.amount': '7' },
      { 'orders_rollup.code': '7', 'orders_rollup.paid': true, 'orders_rollup.count': '1', 'orders_rollup.amount': '5.1' },
    ]);
  });

  test('approximate distinct counts are merged from a pre-aggregation', async () => {
    const { rows, preAggregations } = await load({
      measures: ['orders_rollup.rates'],
      timeDimensions: [{ dimension: 'orders_rollup.created_at', dateRange: ['2024-01-01', '2024-07-31'] }],
    });

    expect(preAggregations).toEqual([expect.stringContaining('orders_rollup_main')]);
    // The rate of the last order is also in another partition
    expect(rows).toEqual([{ 'orders_rollup.rates': '5' }]);
  });

  test('pre-aggregation with indexes is built inside Cube Store', async () => {
    const query = jest.spyOn(CubeStoreDriver.prototype, 'query');
    const download = jest.spyOn(CubeStoreDriver.prototype, 'downloadQueryResults');
    const upload = jest.spyOn(CubeStoreDriver.prototype, 'uploadTableWithIndexes');

    try {
      const { rows, preAggregations } = await load({
        measures: ['orders_indexed.count', 'orders_indexed.amount', 'orders_indexed.rates'],
        dimensions: ['orders_indexed.paid'],
        timeDimensions: [{ dimension: 'orders_indexed.created_at', dateRange: ['2024-01-01', '2024-04-30'] }],
        order: { 'orders_indexed.paid': 'asc' },
      });

      expect(preAggregations).toEqual([expect.stringContaining('orders_indexed_main')]);
      expect(rows).toEqual([
        { 'orders_indexed.paid': false, 'orders_indexed.count': '2', 'orders_indexed.amount': '120.25', 'orders_indexed.rates': '2' },
        { 'orders_indexed.paid': true, 'orders_indexed.count': '3', 'orders_indexed.amount': '22.6', 'orders_indexed.rates': '3' },
      ]);

      const builds = query.mock.calls.map(([sql]) => sql).filter(sql => sql.startsWith('CREATE TABLE'));
      // One for each month, also for the one without rows
      expect(builds).toHaveLength(4);

      for (const build of builds) {
        expect(build).toMatch(/^CREATE TABLE \S+orders_indexed_main\S+ WITH \(build_range_end = '2024-[^']+'\) AS \(/);
        expect(build).toMatch(/\) AGGREGATIONS \(.+\) .*AGGREGATE INDEX orders_indexed_main_totals\S+ \(\S+paid\S\)/);
        expect(build).toMatch(/\) INDEX orders_indexed_main_by_code\S+ \(\S+code\S,\S+paid\S\)/);
      }
      expect(download).not.toHaveBeenCalled();
      expect(upload).not.toHaveBeenCalled();
    } finally {
      jest.restoreAllMocks();
    }

    const indexes = await cubeStore.query(`
      SELECT DISTINCT i.index_type AS type FROM system.indexes i JOIN system.tables t ON i.table_id = t.id
      WHERE t.table_name LIKE 'orders_indexed_main%' ORDER BY 1
    `, []);
    expect([...indexes]).toHaveLength(2);
  });

  test('pre-aggregation is built from an original_sql one', async () => {
    const { rows, preAggregations } = await load({
      measures: ['orders_original.count', 'orders_original.rates'],
      dimensions: ['orders_original.code'],
      order: { 'orders_original.code': 'asc' },
    });

    expect(preAggregations).toEqual([
      expect.stringContaining('orders_original_base'), expect.stringContaining('orders_original_main')
    ]);
    expect(rows).toEqual([
      { 'orders_original.code': '0012', 'orders_original.count': '2', 'orders_original.rates': '2' },
      { 'orders_original.code': '0100', 'orders_original.count': '3', 'orders_original.rates': '2' },
      { 'orders_original.code': '7', 'orders_original.count': '1', 'orders_original.rates': '1' },
    ]);
  });

  test('SQL API functions over a pre-aggregation', async () => {
    const query = jest.spyOn(CubeStoreDriver.prototype, 'query');
    // Queries of the pre-aggregation, without the ones that build it
    const queries = () => query.mock.calls.map(([sql]) => sql).filter(sql => /FROM[^]*orders_rollup_main/.test(sql) && /^\s*SELECT/.test(sql));

    try {
      expect(await run(`
        SELECT sign, STRING_AGG(code, ',') AS codes
        FROM (SELECT code, SIGN(MEASURE(amount)) AS sign FROM orders_rollup GROUP BY 1) signs
        WHERE code = '0012' GROUP BY 1
      `)).toEqual([['1', '0012']]);
      expect(queries()).toEqual([expect.stringMatching(/STRING_AGG[^]*SIGNUM/)]);

      query.mockClear();
      expect(await run(`
        SELECT code, SIGN(amount) AS sign
        FROM (
          SELECT DATE_TRUNC('day', created_at) AS day, code, SUM(amount) AS amount FROM orders_rollup
          WHERE created_at >= '2024-01-01' AND created_at < '2024-03-01' GROUP BY 1, 2
        ) days
        WHERE DATE(day) = DATE('2024-02-01')
      `)).toEqual([['7', '1']]);
      expect(queries()).toEqual([expect.stringMatching(/SIGNUM[^]*DATE_TRUNC\('day', "days"."day"\)/)]);

      // Not pushed down, because Cube Store has no Postgres patterns. The SQL API formats the result of the pre-aggregation
      query.mockClear();
      expect(await run(`
        SELECT TO_CHAR(month, 'YYYY-MM') AS month, SUM(amount) AS amount
        FROM (
          SELECT DATE_TRUNC('month', created_at) AS month, SUM(amount) AS amount FROM orders_rollup
          WHERE created_at >= '2024-01-01' AND created_at < '2024-03-01' GROUP BY 1
        ) months
        GROUP BY 1 ORDER BY 1
      `)).toEqual([['2024-01', '30.75'], ['2024-02', '5.1']]);
      expect(queries()).toEqual([expect.not.stringContaining('YYYY')]);

      // The pre-aggregation is a table of Cube Store itself, also if the source tables are Iceberg tables
      await expect(run(`
        SELECT code, SUM(amount) AS amount
        FROM (SELECT code, paid, SUM(amount) AS amount FROM orders_rollup GROUP BY 1, 2) by_paid
        GROUP BY ROLLUP(code)
      `)).rejects.toThrow(/Iceberg tables only/);
    } finally {
      query.mockRestore();
    }
  });

  test('large results are streamed in parts', async () => {
    const rowCount = 6000;
    const batch = 1000;
    const maxMessageSize = process.env.CUBEJS_CUBESTORE_MAX_MESSAGE_SIZE;
    await cubeStore.query(`${createTable} ${SCHEMA}.events (id int, payload varchar)`, []);

    for (let first = 0; first < rowCount; first += batch) {
      const rows = Array.from({ length: batch }, (_, i) => `(${first + i}, '${`${first + i}-`.padEnd(1000, 'x')}')`);
      await cubeStore.query(`INSERT INTO ${SCHEMA}.events (id, payload) VALUES ${rows.join(', ')}`, []);
    }

    // The whole result is twice as large, so it can only arrive in parts
    process.env.CUBEJS_CUBESTORE_MAX_MESSAGE_SIZE = `${3 * 1024 * 1024}`;
    // Streams with its first call, before it knows the version of Cube Store
    const smallMessages = new CubeStoreDriver({});

    try {
      const { rowStream } = await smallMessages.stream(
        `SELECT id, payload FROM ${SCHEMA}.events ORDER BY id`, [], { highWaterMark: 100 }
      );
      const ids: number[] = [];

      for await (const row of rowStream as any) {
        if (!ids.length) {
          // Cube Store waits for the reader
          await new Promise(resolve => { setTimeout(resolve, 1000); });
        }
        expect(row.payload).toHaveLength(1000);
        ids.push(Number(row.id));
      }

      expect(ids).toEqual(Array.from({ length: rowCount }, (_, i) => i));

      await expect(smallMessages.query(`SELECT id, payload FROM ${SCHEMA}.events`, []))
        .rejects.toThrow(/exceeds the maximum message size/);
    } finally {
      if (maxMessageSize === undefined) {
        delete process.env.CUBEJS_CUBESTORE_MAX_MESSAGE_SIZE;
      } else {
        process.env.CUBEJS_CUBESTORE_MAX_MESSAGE_SIZE = maxMessageSize;
      }
      await smallMessages.release();
    }

    const result = await core.apiGateway().stream(
      { securityContext: {}, requestId: `stream-${suffix}` } as any,
      { measures: [], dimensions: ['events.id', 'events.payload'], timezone: 'UTC' }
    );
    const ids = new Set<number>();

    for await (const row of result!.stream as any) {
      ids.add(Number(row['events.id']));
    }

    expect(ids.size).toBe(rowCount);
  });

  test('SQL API functions', async () => {
    expect(await run(`
      SELECT
        created_at::date AS day,
        created_at::date::text AS day_text,
        DATE(created_at)::text AS date_text,
        (created_at::date BETWEEN created_at::date AND CURRENT_DATE)::text AS is_past,
        DATEDIFF(month, created_at, TIMESTAMP '2025-02-01') AS months,
        DATEDIFF(day, created_at, TIMESTAMP '2024-12-31') AS days,
        DATEDIFF(qtr, created_at, TIMESTAMP '2025-02-01') AS quarters,
        DATEDIFF('hrs', created_at, TIMESTAMP '2024-07-01 09:00:00') AS hours,
        DATEDIFF('millisecond', created_at, TIMESTAMP '2024-07-01 06:30:01.5') AS milliseconds,
        created_at + INTERVAL '1 month' AS next_month,
        EXTRACT(year FROM created_at) AS year,
        SIGN(amount_value) AS sign,
        GREATEST(amount_value, 50) AS at_least,
        COALESCE(created_at, NOW()) AS created_or_now
      FROM orders WHERE LOWER(status) = 'cancelled'
    `)).toEqual([[
      expect.stringContaining('2024-07-01'), '2024-07-01', '2024-07-01', 'true', '7', '183', '2', '3', '1500', expect.stringContaining('2024-08-01T06:30:00'), '2024', '1', '50', expect.stringContaining('2024-07-01T06:30:00'),
    ]]);
    expect(await run(`
      SELECT
        id_and_code,
        COALESCE(LEAST(created_at, TIMESTAMP '2024-06-01'), created_at) AS capped,
        CASE WHEN created_at + INTERVAL '1 day' > TIMESTAMP '2024-07-01' THEN 'late' ELSE 'early' END AS part
      FROM (SELECT CONCAT(status, '-', code) AS id_and_code, created_at FROM orders) o
      ORDER BY 1 DESC LIMIT 2
    `)).toEqual([
      ['new-0100', expect.stringContaining('2024-03-10T09:30:00'), 'early'],
      ['new-0012', expect.stringContaining('2024-01-01T03:00:00'), 'early'],
    ]);
    expect(await run('SELECT STRING_AGG(DISTINCT code, \',\') AS codes FROM orders WHERE LOWER(status) = \'new\' AND amount_value < 10'))
      .toEqual([['0100']]);
    expect(await run('SELECT APPROX_DISTINCT(amount_value) AS amounts FROM orders WHERE created_at < CURRENT_DATE'))
      .toEqual([['6']]);
    expect(await run('SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY amount_value) AS median FROM orders WHERE amount_value < 25'))
      .toEqual([['7']]);
    const totals = run(`
      SELECT code, SUM(amount) AS amount
      FROM (SELECT code, status, SUM(amount) AS amount FROM orders GROUP BY 1, 2) by_status
      GROUP BY ROLLUP(code)
    `);

    if (isIceberg) {
      expect((await totals).sort()).toEqual([['0012', '30.75'], ['0100', '108'], ['7', '5.1'], [null, '143.85']].sort());
    } else {
      await expect(totals).rejects.toThrow(/Iceberg tables only/);
    }
    await expect(run("SELECT DATEDIFF('dayz', created_at, CURRENT_DATE) AS days FROM orders WHERE amount_value < 10"))
      .rejects.toThrow(/dayz/);
  });
});
