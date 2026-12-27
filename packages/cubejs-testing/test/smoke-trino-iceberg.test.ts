import path from 'path';
import cubejs, { CubeApi, Query } from '@cubejs-client/core';
// eslint-disable-next-line import/no-extraneous-dependencies
import { afterAll, beforeAll, expect, jest } from '@jest/globals';
import { TrinoDBRunner } from '@cubejs-backend/testing-shared';
import { StartedTestContainer } from 'testcontainers';
import { BirdBox, getBirdbox } from '../src';
import {
  DEFAULT_API_TOKEN,
  DEFAULT_CONFIG,
  JEST_AFTER_ALL_DEFAULT_TIMEOUT,
  JEST_BEFORE_ALL_DEFAULT_TIMEOUT,
  stopIfStarted,
} from './smoke-tests';

/**
 * A refresh group whose watermark is the last load an ETL recorded. Its cube reads the Iceberg
 * table as of that load, so the rows of a load that's still running stay out of every query until
 * the load is recorded and the group is rebuilt for it.
 */
describe('trino iceberg: refresh group watermark', () => {
  jest.setTimeout(60 * 5 * 1000);
  let db: StartedTestContainer;
  let birdbox: BirdBox;
  let client: CubeApi;

  const trino = async (sql: string) => {
    const { exitCode, output } = await db.exec(['trino', '--execute', sql]);
    if (exitCode !== 0) {
      throw new Error(`${sql} failed: ${output}`);
    }
    return output;
  };

  const totalsQuery: Query = { measures: ['orders.count', 'orders.amount'] };
  // Not served by the rollup
  const idsQuery: Query = { measures: ['orders.count'], dimensions: ['orders.id'], order: { 'orders.id': 'asc' } };

  const totals = async () => {
    const response = await client.load(totalsQuery);
    // @ts-ignore
    const { usedPreAggregations } = response.loadResponse.results[0];
    return { usedPreAggregations: Object.keys(usedPreAggregations || {}), data: response.rawData() };
  };
  const ids = async () => (await client.load(idsQuery)).rawData().map(row => row['orders.id']);

  const waitFor = async <T>(read: () => Promise<T>, expected: unknown): Promise<T> => {
    let last: T | undefined;

    for (let i = 0; i < 120; i++) {
      try {
        last = await read();
        if (JSON.stringify(last) === JSON.stringify(expected)) {
          return last;
        }
      } catch {
        // Builds on demand: "Continue wait" until the rollup is ready
      }
      await new Promise(resolve => setTimeout(resolve, 1000));
    }
    throw new Error(`Expected ${JSON.stringify(expected)}, last read ${JSON.stringify(last)}`);
  };

  beforeAll(async () => {
    db = await TrinoDBRunner.startContainer({
      version: '470',
      volumes: [{
        source: path.join(process.cwd(), 'birdbox-fixtures', 'trino-iceberg', 'iceberg.properties'),
        target: '/etc/trino/catalog/iceberg.properties',
        bindMode: 'ro',
      }],
    });

    await trino('CREATE SCHEMA iceberg.etl');
    await trino('CREATE TABLE iceberg.etl.orders (id integer, amount integer)');
    await trino('CREATE TABLE iceberg.etl.loads (loaded_at timestamp(6) with time zone)');
    // The first load, recorded once its rows are written
    await trino('INSERT INTO iceberg.etl.orders VALUES (1, 10), (2, 20)');
    await trino('INSERT INTO iceberg.etl.loads SELECT current_timestamp(6)');
    // A load that's still running
    await trino('INSERT INTO iceberg.etl.orders VALUES (3, 30)');

    birdbox = await getBirdbox(
      'trino',
      {
        CUBEJS_DB_TYPE: 'trino',

        CUBEJS_DB_HOST: db.getHost(),
        CUBEJS_DB_PORT: `${db.getMappedPort(8080)}`,
        CUBEJS_DB_PRESTO_CATALOG: 'iceberg',
        CUBEJS_DB_USER: 'test',

        ...DEFAULT_CONFIG,
        // The refresh worker records the tables the group serves
        CUBEJS_REFRESH_WORKER: 'true',
        CUBEJS_SCHEDULED_REFRESH_DEFAULT: 'true',
        CUBEJS_SCHEDULED_REFRESH_TIMER: '1',
      },
      {
        schemaDir: 'trino-iceberg/schema',
      }
    );
    client = cubejs(async () => DEFAULT_API_TOKEN, {
      apiUrl: birdbox.configuration.apiUrl,
    });
  }, JEST_BEFORE_ALL_DEFAULT_TIMEOUT);

  afterAll(async () => {
    await stopIfStarted('birdbox', birdbox);
    await stopIfStarted('db', db);
  }, JEST_AFTER_ALL_DEFAULT_TIMEOUT);

  test('reads the table as of the last recorded load', async () => {
    const { usedPreAggregations } = await waitFor(
      async () => (await totals()).data,
      [{ 'orders.count': '2', 'orders.amount': '30' }],
    ).then(totals);
    expect(usedPreAggregations).toEqual(['dev_pre_aggregations.orders_totals']);

    // A query the rollup doesn't serve reads the same load
    expect(await ids()).toEqual(['1', '2']);
  });

  test('reads the next load once it is recorded and the group is rebuilt for it', async () => {
    await trino('INSERT INTO iceberg.etl.loads SELECT current_timestamp(6)');

    await waitFor(async () => (await totals()).data, [{ 'orders.count': '3', 'orders.amount': '60' }]);
    expect(await ids()).toEqual(['1', '2', '3']);
  });
});
