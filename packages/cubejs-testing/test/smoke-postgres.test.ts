import fetch from 'node-fetch';
import { StartedTestContainer } from 'testcontainers';
// eslint-disable-next-line import/no-extraneous-dependencies
import { afterAll, beforeAll, expect, jest } from '@jest/globals';
import cubejs, { CubeApi, LoadMethodOptions, Query } from '@cubejs-client/core';
import WebSocketTransport from '@cubejs-client/ws-transport';
import { pausePromise } from '@cubejs-backend/shared';
import { PostgresDBRunner } from '@cubejs-backend/testing-shared';
import { BirdBox, getBirdbox } from '../src';
import {
  DEFAULT_API_TOKEN,
  DEFAULT_CONFIG,
  DEFAULT_SYSTEM_TOKEN,
  JEST_AFTER_ALL_DEFAULT_TIMEOUT,
  JEST_BEFORE_ALL_DEFAULT_TIMEOUT,
  stopIfStarted,
} from './smoke-tests';

describe('postgres pa', () => {
  jest.setTimeout(60 * 5 * 1000);
  let db: StartedTestContainer;
  let birdbox: BirdBox;
  let client: CubeApi;

  beforeAll(async () => {
    db = await PostgresDBRunner.startContainer({});
    birdbox = await getBirdbox(
      'postgres',
      {
        ...DEFAULT_CONFIG,
        CUBEJS_DB_HOST: db.getHost(),
        CUBEJS_DB_PORT: `${db.getMappedPort(5432)}`,
        CUBEJS_DB_NAME: 'test',
        CUBEJS_DB_USER: 'test',
        CUBEJS_DB_PASS: 'test',
        CUBEJS_ROLLUP_ONLY: 'true',
        CUBEJS_REFRESH_WORKER: 'false',
        CUBEJS_DEFAULT_API_SCOPES: 'graphql,meta,data,sql,jobs',
      },
      {
        schemaDir: 'smoke/schema',
        cubejsConfig: 'smoke/cube.js',
      },
    );
    client = cubejs(async () => DEFAULT_API_TOKEN, {
      apiUrl: birdbox.configuration.apiUrl,
    });
  }, JEST_BEFORE_ALL_DEFAULT_TIMEOUT);

  afterAll(async () => {
    await stopIfStarted('birdbox', birdbox);
    await stopIfStarted('db', db);
  }, JEST_AFTER_ALL_DEFAULT_TIMEOUT);

  test('basic pa', async () => {
    const query: Query = {
      measures: ['OrdersPA.count'],
      dimensions: ['OrdersPA.status'],
      order: {
        'OrdersPA.status': 'asc',
      },
    };
    const result = await client.load(query, {});
    expect(result.rawData()).toEqual([
      {
        'OrdersPA.count': '2',
        'OrdersPA.status': 'new',
      },
      {
        'OrdersPA.count': '2',
        'OrdersPA.status': 'processed',
      },
      {
        'OrdersPA.count': '1',
        'OrdersPA.status': 'shipped',
      },
    ]);
  });

  test('partitioned pre-aggregation includes a row in the last millisecond of a partition once', async () => {
    const result = await client.load({
      measures: ['OrdersPAPartitionBounds.totalAmount'],
      timeDimensions: [{
        dimension: 'OrdersPAPartitionBounds.createdAt',
        granularity: 'day',
        dateRange: ['2024-03-01', '2024-04-30'],
      }],
    });
    expect(result.rawData().map(row => [
      row['OrdersPAPartitionBounds.createdAt.day'],
      row['OrdersPAPartitionBounds.totalAmount'],
    ])).toEqual([
      ['2024-03-10T00:00:00.000', '5'],
      ['2024-03-31T00:00:00.000', '100'],
      ['2024-04-01T00:00:00.000', '20'],
      ['2024-04-15T00:00:00.000', '30'],
    ]);
  });

  test('query pre-aggregation with granularity-based index', async () => {
    const query: Query = {
      measures: ['OrdersPAIndexGranularity.count', 'OrdersPAIndexGranularity.totalAmount'],
      dimensions: ['OrdersPAIndexGranularity.status'],
      timeDimensions: [{
        dimension: 'OrdersPAIndexGranularity.createdAt',
        granularity: 'day',
        dateRange: ['2024-01-01', '2024-01-03'],
      }],
      order: {
        'OrdersPAIndexGranularity.createdAt': 'asc',
        'OrdersPAIndexGranularity.status': 'asc',
      },
    };
    const result = await client.load(query);
    expect(result.rawData()).toEqual([
      {
        'OrdersPAIndexGranularity.count': '2',
        'OrdersPAIndexGranularity.createdAt': '2024-01-01T00:00:00.000',
        'OrdersPAIndexGranularity.createdAt.day': '2024-01-01T00:00:00.000',
        'OrdersPAIndexGranularity.status': 'new',
        'OrdersPAIndexGranularity.totalAmount': '300',
      },
      {
        'OrdersPAIndexGranularity.count': '2',
        'OrdersPAIndexGranularity.createdAt': '2024-01-02T00:00:00.000',
        'OrdersPAIndexGranularity.createdAt.day': '2024-01-02T00:00:00.000',
        'OrdersPAIndexGranularity.status': 'processed',
        'OrdersPAIndexGranularity.totalAmount': '800',
      },
      {
        'OrdersPAIndexGranularity.count': '1',
        'OrdersPAIndexGranularity.createdAt': '2024-01-03T00:00:00.000',
        'OrdersPAIndexGranularity.createdAt.day': '2024-01-03T00:00:00.000',
        'OrdersPAIndexGranularity.status': 'shipped',
        'OrdersPAIndexGranularity.totalAmount': '600',
      },
    ]);
  });

  test('pre-aggregation index with granularity has correct SQL', async () => {
    const id = 'OrdersPAIndexGranularity.ordersByDay';

    const partitionsResponse = await (await fetch(`${birdbox.configuration.systemUrl}/pre-aggregations/partitions`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Authorization: DEFAULT_SYSTEM_TOKEN },
      body: JSON.stringify({
        query: {
          preAggregations: [{ id }]
        }
      }),
    })).json();

    const partitions = partitionsResponse.preAggregationPartitions;
    expect(partitions.length).toEqual(1);
    expect(partitions[0].partitions.length).toBeGreaterThan(0);

    const partition = partitions[0].partitions[0];
    expect(partition.indexesSql.length).toEqual(2);

    const [timeIndexSql] = partition.indexesSql[0].sql;
    expect(timeIndexSql).toContain('orders_p_a_index_granularity__created_at_day');
    expect(timeIndexSql).not.toContain('orders_p_a_index_granularity__created_at__day');

    const [timeAndStatusIndexSql] = partition.indexesSql[1].sql;
    expect(timeAndStatusIndexSql).toContain('orders_p_a_index_granularity__created_at_day');
    expect(timeAndStatusIndexSql).toContain('orders_p_a_index_granularity__status');
  });

  test('refreshes a rollup over cubes that join each other', async () => {
    const id = 'PaymentsPA.byDay';

    const { preAggregationPartitions } = await (await fetch(`${birdbox.configuration.systemUrl}/pre-aggregations/partitions`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Authorization: DEFAULT_SYSTEM_TOKEN },
      body: JSON.stringify({
        query: {
          preAggregations: [{ id }]
        }
      }),
    })).json();

    expect(preAggregationPartitions).toHaveLength(1);
    // A rollup its own refresh query doesn't match is reported as `Unused pre-aggregation`
    expect(preAggregationPartitions[0].errors).toEqual([]);
    expect(preAggregationPartitions[0].partitions.map((p: { tableName: string }) => p.tableName)).toEqual([
      expect.stringMatching(/payments_p_a_by_day20240101$/),
      expect.stringMatching(/payments_p_a_by_day20240201$/),
    ]);

    const result = await client.load({
      measures: ['PaymentsPAView.totalAmount'],
      dimensions: ['PaymentsPAView.name'],
      order: { 'PaymentsPAView.name': 'asc' },
    });
    expect(result.rawData()).toEqual([
      { 'PaymentsPAView.name': 'acme', 'PaymentsPAView.totalAmount': '300' },
      { 'PaymentsPAView.name': 'globex', 'PaymentsPAView.totalAmount': '300' },
    ]);
    expect(Object.keys(result.serialize().loadResponse.results[0].usedPreAggregations || {})).toEqual([
      expect.stringMatching(/payments_p_a_by_day/),
    ]);
  });

  test('pre-aggregations that differ only in refreshKey.sql are refreshed by their own keys', async () => {
    const { preAggregationPartitions } = await (await fetch(`${birdbox.configuration.systemUrl}/pre-aggregations/partitions`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Authorization: DEFAULT_SYSTEM_TOKEN },
      body: JSON.stringify({
        query: {
          preAggregations: [
            { id: 'OrdersPARefreshKeySql.first' },
            { id: 'OrdersPARefreshKeySql.second' },
          ]
        }
      }),
    })).json();

    expect(preAggregationPartitions.map(
      ({ preAggregation, invalidateKeyQueries }: any) => [preAggregation.id, invalidateKeyQueries.map(([sql]: [string]) => sql)]
    )).toEqual([
      ['OrdersPARefreshKeySql.first', ['SELECT 111 AS k']],
      ['OrdersPARefreshKeySql.second', ['SELECT 222 AS k']],
    ]);
  });

  test('preview', async () => {
    const id = 'OrdersPA.ordersByStatus';

    const partitions = await (await fetch(`${birdbox.configuration.systemUrl}/pre-aggregations/partitions`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Authorization: DEFAULT_SYSTEM_TOKEN },
      body: JSON.stringify({
        query: {
          preAggregations: [
            {
              id
            }
          ]
        }
      }),
    })).json();
    const partition = partitions.preAggregationPartitions[0].partitions[0];
    const { timezone } = partition;
    const versionEntry = partition.versionEntries[0];
    expect(versionEntry.build_range_end).not.toBeDefined();

    const preview = await (await fetch(`${birdbox.configuration.systemUrl}/pre-aggregations/preview`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Authorization: DEFAULT_SYSTEM_TOKEN },
      body: JSON.stringify({
        query: {
          preAggregationId: id,
          timezone,
          versionEntry,
        }
      }),
    })).json();
    expect(preview.preview).toBeDefined();
  });
  test('jobs API dry run reports partition statuses without building', async () => {
    const selector = {
      contexts: [{ securityContext: {} }],
      timezones: ['UTC'],
      preAggregations: ['OrdersPA.byIdForJobs'],
    };
    const jobs = async (body: Record<string, unknown>): Promise<any> => {
      for (;;) {
        const response = await fetch(`${birdbox.configuration.apiUrl}/pre-aggregations/jobs`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json', Authorization: DEFAULT_API_TOKEN },
          body: JSON.stringify(body),
        });
        const result = await response.json();

        if (result?.error !== 'Continue wait') {
          expect(response.status).toEqual(200);
          return result;
        }
      }
    };
    const dryRun = () => jobs({ action: 'post', selector: { ...selector, dryRun: true } });
    const buildUnforced = async () => {
      const tokens: string[] = await jobs({ action: 'post', selector: { ...selector, force: false } });
      expect(tokens).toHaveLength(1);

      for (;;) {
        const [job] = await jobs({ action: 'get', tokens });
        if (job.status === 'done') {
          return job.table;
        }
        expect(['scheduled', 'processing', 'missing_partition']).toContain(job.status);
        await new Promise(resolve => setTimeout(resolve, 500));
      }
    };

    const [before] = await dryRun();
    expect(before).toEqual({
      table: expect.stringContaining('orders_p_a_by_id_for_jobs'),
      status: 'missing_partition',
      selector: {
        cubes: ['OrdersPA'],
        preAggregations: ['OrdersPA.byIdForJobs'],
        contexts: [{ securityContext: {} }],
        timezones: ['UTC'],
        dataSources: ['default'],
      },
    });
    // Polling a dry run builds nothing
    expect((await dryRun()).map(({ status }: { status: string }) => status)).toEqual(['missing_partition']);

    const built = await buildUnforced();

    const [after] = await dryRun();
    expect(after.status).toEqual('done');
    expect(after.table).toEqual(built);

    // An unforced job for an up-to-date partition reports it without a rebuild
    expect(await buildUnforced()).toEqual(built);
  });
});

describe('postgres over WebSocket', () => {
  jest.setTimeout(60 * 5 * 1000);
  let db: StartedTestContainer;
  let birdbox: BirdBox;
  let transport: WebSocketTransport;
  let client: CubeApi;

  beforeAll(async () => {
    db = await PostgresDBRunner.startContainer({});
    birdbox = await getBirdbox(
      'postgres',
      {
        ...DEFAULT_CONFIG,
        CUBEJS_DB_HOST: db.getHost(),
        CUBEJS_DB_PORT: `${db.getMappedPort(5432)}`,
        CUBEJS_DB_NAME: 'test',
        CUBEJS_DB_USER: 'test',
        CUBEJS_DB_PASS: 'test',
        CUBEJS_WEB_SOCKETS: 'true',
      },
      {
        schemaDir: 'websocket/schema',
        cubejsConfig: 'websocket/cube.js',
      },
    );
    const { apiUrl, wsUrl } = birdbox.configuration;
    transport = new WebSocketTransport({
      apiUrl: wsUrl,
      authorization: DEFAULT_API_TOKEN,
    });
    client = new CubeApi({ apiUrl, transport });
  }, JEST_BEFORE_ALL_DEFAULT_TIMEOUT);

  afterAll(async () => {
    await stopIfStarted('transport', transport && (() => transport.close()));
    await stopIfStarted('birdbox', birdbox);
    await stopIfStarted('db', db);
  }, JEST_AFTER_ALL_DEFAULT_TIMEOUT);

  test('load() of a query slower than Continue wait returns before the next heartbeat', async () => {
    const started = Date.now();
    let continueWaits = 0;

    const result = await client.load({ measures: ['SlowOrders.count'] }, {
      progressCallback: () => {
        continueWaits++;
      },
    });

    expect(result.rawData()).toEqual([{ 'SlowOrders.count': '1' }]);
    expect(continueWaits).toBeGreaterThan(0);
    // The heartbeat is 60 seconds, the query takes about 4
    expect(Date.now() - started).toBeLessThan(30 * 1000);
  });

  test('load() with a signal returns its result, and an abort rejects it', async () => {
    const result = await client.load({ measures: ['SlowOrders.count'] }, { signal: new AbortController().signal });
    expect(result.rawData()).toEqual([{ 'SlowOrders.count': '1' }]);

    const controller = new AbortController();
    await expect(client.load({ dimensions: ['SlowOrders.id'] }, {
      signal: controller.signal,
      progressCallback: () => controller.abort(),
    })).rejects.toThrow('aborted');
  });

  const withSubscription = async (
    query: Query,
    options: LoadMethodOptions,
    check: (results: any[]) => Promise<void>,
  ) => {
    const results: any[] = [];
    const subscription = client.subscribe(query, options, (error, resultSet) => {
      results.push(error ?? resultSet.rawData()[0]);
    });
    try {
      await check(results);
    } finally {
      await subscription.unsubscribe();
    }
  };

  const waitForResults = async (results: any[], count: number) => {
    const deadline = Date.now() + 60 * 1000;
    while (results.length < count && Date.now() < deadline) {
      await pausePromise(250);
    }
    expect(results.length).toBeGreaterThanOrEqual(count);
  };

  test('subscribe() with no-cache runs the query on every refresh, and by default reads the cache', async () => {
    const query = { dimensions: ['RandomValue.value'] };

    await withSubscription(query, {}, async (results) => {
      await waitForResults(results, 1);
      // Long enough for two more refreshes, one runs every 5 seconds
      await pausePromise(12 * 1000);
      expect(results).toHaveLength(1);
    });

    await withSubscription(query, { cache: 'no-cache' }, async (results) => {
      await waitForResults(results, 3);
      expect(new Set(results.map((row) => row['RandomValue.value'])).size).toBe(results.length);
    });
  });

  test('subscribe() with no-cache sends an unchanged result of a slow query once', async () => {
    await withSubscription({ measures: ['SlowOrders.count'] }, { cache: 'no-cache' }, async (results) => {
      await waitForResults(results, 1);
      // The query takes about 4 seconds and a refresh runs every 5
      await pausePromise(25 * 1000);
      expect(results).toEqual([{ 'SlowOrders.count': '1' }]);
    });
  });
});
