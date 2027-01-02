import cubejs, { CubeApi } from '@cubejs-client/core';
// eslint-disable-next-line import/no-extraneous-dependencies
import { afterAll, beforeAll, expect, jest } from '@jest/globals';
import { ClickhouseDBRunner } from '@cubejs-backend/testing-shared';
import { StartedTestContainer } from 'testcontainers';
import { BirdBox, getBirdbox } from '../src';
import {
  DEFAULT_API_TOKEN,
  DEFAULT_CONFIG,
  JEST_AFTER_ALL_DEFAULT_TIMEOUT,
  JEST_BEFORE_ALL_DEFAULT_TIMEOUT,
  stopIfStarted,
} from './smoke-tests';

describe('clickhouse', () => {
  jest.setTimeout(60 * 5 * 1000);
  let db: StartedTestContainer;
  let birdbox: BirdBox;
  let client: CubeApi;

  beforeAll(async () => {
    db = await ClickhouseDBRunner.startContainer({});
    birdbox = await getBirdbox(
      'clickhouse',
      {
        CUBEJS_DB_TYPE: 'clickhouse',

        CUBEJS_DB_HOST: db.getHost(),
        CUBEJS_DB_PORT: `${db.getMappedPort(8123)}`,
        CUBEJS_DB_USER: 'default',
        CUBEJS_DB_PASS: '',

        ...DEFAULT_CONFIG,
      },
      {
        schemaDir: 'clickhouse/schema',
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

  // Its timestamps keep microseconds, and the last two rows of March are in its last millisecond
  test('partitioned pre-aggregation includes the rows in the last millisecond of a partition', async () => {
    const response = await client.load({
      measures: ['OrdersPAPartitionBounds.totalAmount'],
      timeDimensions: [{
        dimension: 'OrdersPAPartitionBounds.createdAt',
        granularity: 'day',
        dateRange: ['2024-03-01', '2024-04-30'],
      }],
      timezone: 'UTC',
    });
    expect(Object.keys(response.serialize().loadResponse.results[0].usedPreAggregations || {})).toEqual([
      'dev_pre_aggregations.orders_p_a_partition_bounds_orders_by_day',
    ]);
    expect(response.rawData().map(row => [
      row['OrdersPAPartitionBounds.createdAt.day'],
      row['OrdersPAPartitionBounds.totalAmount'],
    ])).toEqual([
      ['2024-03-10T00:00:00.000', '5'],
      ['2024-03-31T00:00:00.000', '1100'],
      ['2024-04-01T00:00:00.000', '20'],
      ['2024-04-15T00:00:00.000', '30'],
    ]);
  });
});
