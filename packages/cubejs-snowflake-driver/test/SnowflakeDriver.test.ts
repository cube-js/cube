import { describe, expect, test } from 'vitest';
import { CancelablePromise, streamToArray } from '@cubejs-backend/shared';

import { SnowflakeDriver } from '../src';

const LONG_RUNNING_QUERY = 'SELECT SYSTEM$WAIT(30)';

const createDriver = () => {
  // Labels the statements in Snowflake QUERY_HISTORY, so test load can be told apart in usage stats.
  const driver = new SnowflakeDriver({
    queryTag: { tenant: 'cube-ci-oss', deployment: 'snowflake-driver' },
  });
  // Cancel failures (e.g. Snowflake dropping an abort) are only logged, never thrown.
  driver.setLogger((msg, params) => console.warn(msg, params));

  return driver;
};

// These tests keep a SYSTEM$WAIT running for a while, which bills Snowflake cloud services,
// so CI runs them only for master and lts/* builds, not for every pull request push.
const testRunningStatementCancel = test.runIf(
  !process.env.CI || /^(master|lts\/.+)$/.test(process.env.GITHUB_REF_NAME || ''),
);

const pause = (ms: number) => new Promise((resolve) => { setTimeout(resolve, ms); });

// The query can reject before Snowflake acknowledges the abort, which is what cancel() waits for.
// Expect the rejection first, otherwise it is unhandled in between and fails the whole run.
const cancelAndExpectRejection = async (promise: CancelablePromise<unknown>) => {
  const rejection = expect(promise).rejects.toThrow(/cancelled/i);
  await promise.cancel();
  await rejection;
};

const QUERY_TO_TEST_HYDRATION = `
  SELECT
    CAST(1265.88 AS NUMBER(10,2))                  AS "n",
    CAST('2026-04-28 13:07:42.123' AS TIMESTAMP_NTZ)         AS "ts_ntz",
    CAST('2026-04-28 13:07:42.123 +0000' AS TIMESTAMP_TZ)    AS "ts_tz",
    -- A non-UTC offset must hydrate to the UTC instant, not the wall clock:
    -- 13:07:42.123 -07:00 == 20:07:42.123 UTC.
    CAST('2026-04-28 13:07:42.123 -0700' AS TIMESTAMP_TZ)    AS "ts_tz_offset",
    CAST('2026-04-28 13:07:42.123 -0700' AS TIMESTAMP_LTZ)   AS "ts_ltz",
    CAST('2026-04-28' AS DATE)                               AS "d"
  UNION ALL
  SELECT
    CAST(0.10 AS NUMBER(10,2)),
    CAST('2000-02-29 00:00:00.007' AS TIMESTAMP_NTZ),
    CAST('2000-02-29 00:00:00.007 +0000' AS TIMESTAMP_TZ),
    CAST('2000-02-29 00:00:00.007 -0700' AS TIMESTAMP_TZ),
    CAST('2000-02-29 00:00:00.007 -0700' AS TIMESTAMP_LTZ),
    CAST('2000-02-29' AS DATE);
`;

function assertHydrationResults(rows: any[]) {
  expect(rows).toEqual([
    {
      n: '1265.88',
      ts_ntz: '2026-04-28T13:07:42.123',
      ts_tz: '2026-04-28T13:07:42.123',
      ts_tz_offset: '2026-04-28T20:07:42.123',
      ts_ltz: '2026-04-28T20:07:42.123',
      d: '2026-04-28T00:00:00.000',
    },
    {
      n: '0.10',
      ts_ntz: '2000-02-29T00:00:00.007',
      ts_tz: '2000-02-29T00:00:00.007',
      ts_tz_offset: '2000-02-29T07:00:00.007',
      ts_ltz: '2000-02-29T07:00:00.007',
      d: '2000-02-29T00:00:00.000',
    },
  ]);
}

describe('SnowflakeDriver', () => {
  test('query', async () => {
    const driver = createDriver();

    try {
      const rows = await driver.query<any[]>(QUERY_TO_TEST_HYDRATION, []);
      assertHydrationResults(rows);
    } finally {
      await driver.release();
    }
  }, 2 * 60 * 1000);

  test('stream', async () => {
    const driver = createDriver();

    try {
      const tableData = await driver.stream(QUERY_TO_TEST_HYDRATION, [], { highWaterMark: 100 });

      try {
        // Every TIMESTAMP variant must reach Cube Store as the generic `timestamp`;
        // TIMESTAMP_TZ/LTZ used to fall through as their raw Snowflake type name.
        expect(tableData.types).toEqual([
          { name: 'n', type: 'decimal' },
          { name: 'ts_ntz', type: 'timestamp' },
          { name: 'ts_tz', type: 'timestamp' },
          { name: 'ts_tz_offset', type: 'timestamp' },
          { name: 'ts_ltz', type: 'timestamp' },
          { name: 'd', type: 'date' },
        ]);

        const rows = await streamToArray(tableData.rowStream as any);
        assertHydrationResults(rows as any[]);
      } finally {
        await tableData.release?.();
      }
    } finally {
      await driver.release();
    }
  }, 2 * 60 * 1000);

  test('query() exposes cancel synchronously', async () => {
    const driver = createDriver();

    try {
      // QueryCache reads `resultPromise.cancel` on the very next line after
      // calling the driver, so it must be there without awaiting anything.
      // Declaring the method `async` would silently drop it.
      const promise = driver.query(LONG_RUNNING_QUERY, []);
      expect(typeof promise.cancel).toBe('function');

      await cancelAndExpectRejection(promise);
    } finally {
      await driver.release();
    }
  }, 2 * 60 * 1000);

  testRunningStatementCancel('query() cancel aborts a running statement', async () => {
    const driver = createDriver();

    try {
      // Connect up front, so the statement reaches Snowflake within the pause below.
      await driver.query('SELECT 1', []);

      const promise = driver.query(LONG_RUNNING_QUERY, []);
      // Snowflake drops an abort (000605) that arrives before it registered the statement.
      await pause(1000);

      const startedAt = Date.now();
      await cancelAndExpectRejection(promise);

      // The query would otherwise hold the warehouse for 30s.
      expect(Date.now() - startedAt).toBeLessThan(10 * 1000);

      // Cancelling one statement must not poison the shared connection.
      expect(await driver.query('SELECT 1 AS "one"', [])).toHaveLength(1);
    } finally {
      await driver.release();
    }
  }, 2 * 60 * 1000);

  test('query() cancel before the connection is established', async () => {
    const driver = createDriver();

    try {
      // No await in between: the driver is still connecting, so no statement
      // exists yet and there is nothing to abort - it must simply never issue one.
      const promise = driver.query(LONG_RUNNING_QUERY, []);
      await cancelAndExpectRejection(promise);
    } finally {
      await driver.release();
    }
  }, 2 * 60 * 1000);

  testRunningStatementCancel('stream() cancel aborts a running statement', async () => {
    const driver = createDriver();

    try {
      // Connect up front, so the statement reaches Snowflake within the pause below.
      await driver.query('SELECT 1', []);

      const promise = driver.stream(LONG_RUNNING_QUERY, [], { highWaterMark: 100 });
      expect(typeof promise.cancel).toBe('function');

      await pause(1000);
      await cancelAndExpectRejection(promise);
    } finally {
      await driver.release();
    }
  }, 2 * 60 * 1000);

  testRunningStatementCancel('downloadQueryResults() cancel aborts a running statement (memory)', async () => {
    const driver = createDriver();

    try {
      // Connect up front, so the statement reaches Snowflake within the pause below.
      await driver.query('SELECT 1', []);

      const promise = driver.downloadQueryResults(LONG_RUNNING_QUERY, [], { highWaterMark: 100 });
      expect(typeof promise.cancel).toBe('function');

      await pause(1000);
      await cancelAndExpectRejection(promise);
    } finally {
      await driver.release();
    }
  }, 2 * 60 * 1000);

  testRunningStatementCancel('downloadQueryResults() cancel aborts a running statement (stream)', async () => {
    const driver = createDriver();

    try {
      // Connect up front, so the statement reaches Snowflake within the pause below.
      await driver.query('SELECT 1', []);

      const promise = driver.downloadQueryResults(
        LONG_RUNNING_QUERY,
        [],
        { highWaterMark: 100, streamImport: true },
      );
      expect(typeof promise.cancel).toBe('function');

      await pause(1000);
      await cancelAndExpectRejection(promise);
    } finally {
      await driver.release();
    }
  }, 2 * 60 * 1000);

  test('downloadQueryResults() returns memory data when not streaming', async () => {
    const driver = createDriver();

    try {
      const tableData = <any> await driver.downloadQueryResults(
        QUERY_TO_TEST_HYDRATION,
        [],
        { highWaterMark: 100 },
      );
      assertHydrationResults(tableData.rows);
    } finally {
      await driver.release();
    }
  }, 2 * 60 * 1000);

  test('stream() release() after normal completion does not abort', async () => {
    const driver = createDriver();

    try {
      const tableData = await driver.stream(QUERY_TO_TEST_HYDRATION, [], { highWaterMark: 100 });
      const rows = await streamToArray(tableData.rowStream as any);
      assertHydrationResults(rows as any[]);

      // release() also fires on the normal-completion path (QueryCache calls it
      // from rowStream 'end'), so it must be a no-op rather than a stray abort.
      await tableData.release?.();
      await tableData.release?.();

      expect(await driver.query('SELECT 1 AS "one"', [])).toHaveLength(1);
    } finally {
      await driver.release();
    }
  }, 2 * 60 * 1000);
});
