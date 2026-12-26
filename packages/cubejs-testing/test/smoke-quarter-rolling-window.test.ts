import { StartedTestContainer } from 'testcontainers';
// eslint-disable-next-line import/no-extraneous-dependencies
import { afterAll, beforeAll, expect, jest } from '@jest/globals';
import cubejs, { CubeApi } from '@cubejs-client/core';
import { getEnv } from '@cubejs-backend/shared';
import { PostgresDBRunner } from '@cubejs-backend/testing-shared';
import { BirdBox, getBirdbox } from '../src';
import {
  DEFAULT_API_TOKEN,
  DEFAULT_CONFIG,
  JEST_AFTER_ALL_DEFAULT_TIMEOUT,
  JEST_BEFORE_ALL_DEFAULT_TIMEOUT,
  stopIfStarted,
} from './smoke-tests';

// Cube Store has no quarter interval unit, so the SQL that Cube sends there must not use one.
// Only Tesseract converts it.
(getEnv('nativeSqlPlanner') ? describe : describe.skip)('quarter rolling windows in Cube Store', () => {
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
      },
      {
        schemaDir: 'quarter-rolling-window/schema',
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

  const expectWindowsFromRollup = async (cube: string) => {
    const result = await client.load({
      measures: [`${cube}.trailing_1q`, `${cube}.trailing_2q`, `${cube}.previous_quarter`],
      timeDimensions: [{
        dimension: `${cube}.created_at`,
        granularity: 'quarter',
        dateRange: ['2024-01-01', '2024-12-31'],
      }],
    });

    const { usedPreAggregations, external } = result.serialize().loadResponse.results[0] as any;
    expect(external).toBe(true);
    // The plan reads the rollup once per window, each with its own `__usage_N` suffix
    expect([...new Set(Object.keys(usedPreAggregations).map(t => t.replace(/__usage_\d+$/, '')))]).toEqual([
      `dev_pre_aggregations.${cube}_main`,
    ]);
    expect(result.rawData().map(row => [
      row[`${cube}.created_at.quarter`],
      Number(row[`${cube}.trailing_1q`]),
      Number(row[`${cube}.trailing_2q`]),
      Number(row[`${cube}.previous_quarter`]),
    ])).toEqual([
      ['2024-01-01T00:00:00.000', 91, 183, 92],
      ['2024-04-01T00:00:00.000', 91, 182, 91],
      ['2024-07-01T00:00:00.000', 92, 183, 91],
      ['2024-10-01T00:00:00.000', 92, 184, 92],
    ]);
  };

  test('a quarter rollup serves the windows', () => expectWindowsFromRollup('orders_by_quarter'));

  test('a month rollup serves the windows', () => expectWindowsFromRollup('orders_by_month'));
});
