import fetch from 'node-fetch';
import { StartedTestContainer } from 'testcontainers';
// eslint-disable-next-line import/no-extraneous-dependencies
import { afterAll, beforeAll, expect, jest } from '@jest/globals';
import cubejs, { CubeApi, Query, ResultSet } from '@cubejs-client/core';
import { PostgresDBRunner } from '@cubejs-backend/testing-shared';
import { BirdBox, getBirdbox } from '../src';
import {
  DEFAULT_API_TOKEN,
  DEFAULT_CONFIG,
  JEST_AFTER_ALL_DEFAULT_TIMEOUT,
  JEST_BEFORE_ALL_DEFAULT_TIMEOUT,
  stopIfStarted,
} from './smoke-tests';

const CubeStoreDriver = require('@cubejs-backend/cubestore-driver');
const PostgresDriver = require('@cubejs-backend/postgres-driver');

const SOURCE_SCHEMA = 'src_pre_aggregations';
const CUBE_STORE_SCHEMA = 'cs_pre_aggregations';

describe('Cube Store pre-aggregations schema', () => {
  jest.setTimeout(60 * 5 * 1000);
  let db: StartedTestContainer;
  let birdbox: BirdBox;
  let client: CubeApi;
  let postgres: any;
  let cubestore: any;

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
        CUBEJS_PRE_AGGREGATIONS_SCHEMA: SOURCE_SCHEMA,
        CUBEJS_CUBESTORE_PRE_AGGREGATIONS_SCHEMA: CUBE_STORE_SCHEMA,
        CUBEJS_DEFAULT_API_SCOPES: 'graphql,meta,data,sql,jobs',
      },
      {
        schemaDir: 'cubestore-schema/schema',
        cubejsConfig: 'cubestore-schema/cube.js',
      },
    );
    client = cubejs(async () => DEFAULT_API_TOKEN, {
      apiUrl: birdbox.configuration.apiUrl,
    });
    postgres = new PostgresDriver({
      host: db.getHost(),
      port: db.getMappedPort(5432),
      database: 'test',
      user: 'test',
      password: 'test',
    });
    // @ts-ignore the ctor is the module, its type is inside it
    cubestore = new CubeStoreDriver({
      host: '127.0.0.1',
      user: undefined,
      password: undefined,
      port: 3030,
    });
  }, JEST_BEFORE_ALL_DEFAULT_TIMEOUT);

  afterAll(async () => {
    await stopIfStarted('birdbox', birdbox);
    await stopIfStarted('postgres', postgres && (() => postgres.release()));
    await stopIfStarted('cubestore', cubestore && (() => cubestore.release()));
    await stopIfStarted('db', db);
  }, JEST_AFTER_ALL_DEFAULT_TIMEOUT);

  const sourceTables = async (): Promise<string[]> => {
    const rows: { table_schema: string, table_name: string }[] = await postgres.query(
      'SELECT table_schema, table_name FROM information_schema.tables WHERE table_schema IN ($1, $2)',
      [SOURCE_SCHEMA, CUBE_STORE_SCHEMA],
    );
    return rows.map(r => `${r.table_schema}.${r.table_name}`);
  };

  const usedTables = (result: ResultSet): string[] => Object.keys(
    result.serialize().loadResponse.results[0].usedPreAggregations || {}
  );

  const cubeStoreTables = async (schema: string): Promise<string[]> => {
    const rows: { table_name: string }[] = await cubestore.getTablesQuery(schema);
    return rows.map(r => `${schema}.${r.table_name}`);
  };

  test('external rollup is served from the Cube Store schema', async () => {
    const query: Query = {
      measures: ['Orders.count', 'Orders.totalAmount'],
      dimensions: ['Orders.status'],
      order: { 'Orders.status': 'asc' },
    };
    const result = await client.load(query);
    expect(result.rawData()).toEqual([
      { 'Orders.count': '2', 'Orders.status': 'new', 'Orders.totalAmount': '300' },
      { 'Orders.count': '2', 'Orders.status': 'processed', 'Orders.totalAmount': '800' },
      { 'Orders.count': '1', 'Orders.status': 'shipped', 'Orders.totalAmount': '600' },
    ]);
    expect(usedTables(result)).toEqual([
      expect.stringMatching(new RegExp(`^${CUBE_STORE_SCHEMA}\\.orders_by_status`)),
    ]);
  });

  test('external rollup with sqlAlias is served from the Cube Store schema', async () => {
    const result = await client.load({
      measures: ['Orders.totalAmount'],
      dimensions: ['Orders.id'],
      order: { 'Orders.id': 'asc' },
    });
    expect(result.rawData().map(r => r['Orders.totalAmount'])).toEqual(['100', '200', '300', '500', '600']);
    expect(usedTables(result)).toEqual([
      expect.stringMatching(new RegExp(`^${CUBE_STORE_SCHEMA}\\.orders_by_id_al`)),
    ]);
  });

  test('rollup kept in the data source uses its schema', async () => {
    const result = await client.load({
      measures: ['OrdersInSource.count'],
      dimensions: ['OrdersInSource.status'],
      order: { 'OrdersInSource.status': 'asc' },
    });
    expect(result.rawData().map(r => r['OrdersInSource.count'])).toEqual(['2', '2', '1']);
    expect(usedTables(result)).toEqual([
      expect.stringMatching(new RegExp(`^${SOURCE_SCHEMA}\\.orders_in_source_count_in_source`)),
    ]);
  });

  test('a job finds the partition it built in the Cube Store schema', async () => {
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

    const tokens: string[] = await jobs({
      action: 'post',
      selector: {
        contexts: [{ securityContext: {} }],
        timezones: ['UTC'],
        preAggregations: ['Orders.byIdForJobs'],
      },
    });
    expect(tokens).toHaveLength(1);

    // A job looking for its table in the wrong schema never reports `done`
    const deadline = Date.now() + 60 * 1000;
    let job: { status: string, table: string };

    for (;;) {
      [job] = await jobs({ action: 'get', tokens });
      if (job.status === 'done' || Date.now() > deadline) {
        break;
      }
      expect(['scheduled', 'processing', 'missing_partition']).toContain(job.status);
      await new Promise(resolve => setTimeout(resolve, 500));
    }

    expect(job.status).toEqual('done');
    expect(job.table).toMatch(new RegExp(`^${CUBE_STORE_SCHEMA}\\.orders_by_id_for_jobs_`));
    expect(await cubeStoreTables(CUBE_STORE_SCHEMA)).toContain(job.table);
  });

  test('tables land in their own schemas, and temp tables are dropped', async () => {
    const inCubeStore = await cubeStoreTables(CUBE_STORE_SCHEMA);
    expect(inCubeStore.some(t => t.startsWith(`${CUBE_STORE_SCHEMA}.orders_by_status_`))).toBe(true);
    expect(inCubeStore.some(t => t.startsWith(`${CUBE_STORE_SCHEMA}.orders_by_id_al_`))).toBe(true);
    expect(await cubeStoreTables(SOURCE_SCHEMA)).toEqual([]);

    // Only the rollup kept in the data source is left there: the temp tables the
    // external ones were unloaded from are built in the source schema and dropped
    const inSource = await sourceTables();
    expect(inSource.length).toBeGreaterThan(0);

    for (const table of inSource) {
      expect(table).toMatch(new RegExp(`^${SOURCE_SCHEMA}\\.orders_in_source_count_in_source_`));
    }
  });
});
