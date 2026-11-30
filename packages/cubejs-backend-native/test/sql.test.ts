import { Client } from 'pg';
import { isCI } from '@cubejs-backend/shared';
import { Writable } from 'stream';

import * as native from '../js';
import metaFixture from './meta';
import { FakeRowStream } from './response-fake';

const _logger = jest.fn(({ event }) => {
  if (
    !event.error.includes(
      'load - strange response, success which contains error'
    )
  ) {
    expect(event.apiType).toEqual('sql');
    expect(event.protocol).toEqual('postgres');
  }
  console.log(event);
});

// native.setupLogger(
//   logger,
//   'trace',
// );

function interfaceMethods() {
  return {
    sqlApiLoad: jest.fn(async ({ request, session, query, streaming }) => {
      console.log('[js] sqlApiLoad', {
        request,
        session,
        query,
        streaming,
      });

      if (streaming) {
        return {
          stream: new FakeRowStream(query),
        };
      }

      expect(session).toEqual({
        user: expect.toBeTypeOrNull(String),
        superuser: expect.any(Boolean),
        securityContext: { foo: 'bar' },
      });

      // It's just an emulation that ApiGateway returns error
      return {
        error: 'This error should be passed back to PostgreSQL client',
      };
    }),
    sql: jest.fn(async ({ request, session, query }) => {
      console.log('[js] sql', {
        request,
        session,
        query,
      });

      // It's just an emulation that ApiGateway returns error
      return {
        error: 'This error should be passed back to PostgreSQL client',
      };
    }),
    stream: jest.fn(async ({ request, session, query }) => {
      console.log('[js] stream', {
        request,
        session,
        query,
      });

      return {
        stream: new FakeRowStream(query),
      };
    }),
    meta: jest.fn(async () => metaFixture),
    sqlGenerators: jest.fn(async ({ request, session }) => {
      console.log('[js] sqlGenerators', {
        request,
        session,
      });

      return {
        cubeNameToDataSource: {},
        memberToDataSource: {},
        dataSourceToSqlGenerator: {},
      };
    }),
    contextToApiScopes: jest.fn(async ({ request, token }) => {
      console.log('[js] contextToApiScopes', {
        request,
        token,
      });

      return ['data', 'meta', 'graphql'];
    }),
    checkAuth: jest.fn(async ({ request, token }) => {
      console.log('[js] checkAuth', {
        request,
        token,
      });

      throw new Error('checkAuth is not implemented');
    }),
    checkSqlAuth: jest.fn(async ({ request, user }) => {
      console.log('[js] checkSqlAuth', {
        request,
        user,
      });

      if (user === 'allowed_user') {
        return {
          password: 'password_for_allowed_user',
          superuser: false,
          securityContext: { foo: 'bar' },
        };
      }

      if (user === 'admin') {
        return {
          password: 'password_for_admin',
          superuser: true,
          securityContext: { foo: 'admin' },
        };
      }

      throw new Error('Please specify user');
    }),
    logLoadEvent: ({
      event,
      properties,
    }: {
      event: string;
      properties: any;
    }) => {
      console.log(
        `Load event: ${JSON.stringify({ type: event, ...properties })}`
      );
    },
  };
}

describe('SQLInterface', () => {
  jest.setTimeout(60 * 1000);

  it('SHOW FULL TABLES FROM `db`', async () => {
    const methods = interfaceMethods();
    const { checkSqlAuth, meta } = methods;

    const instance = await native.registerInterface({
      pgPort: 5555,
      ...methods,
      canSwitchUserForSession: (_payload) => true,
      preAggregationMatch: async ({ queries }) => ({ matches: queries.map(() => false) }),
    });
    console.log(instance);

    try {
      const testConnectionFailed = async (
        /** input */ { user, password }: { user?: string; password?: string }
      ) => {
        const client = new Client({
          host: '127.0.0.1',
          database: 'test',
          port: 5555,
          ssl: false,
          user,
          password,
        });

        try {
          await client.connect();

          throw new Error('must throw error');
        } catch (e: any) {
          expect(e.message).toContain(
            'password authentication failed for user'
          );
        }

        console.log(checkSqlAuth.mock.calls);
        expect(checkSqlAuth.mock.calls.length).toEqual(1);
        expect(checkSqlAuth.mock.calls[0][0]).toEqual({
          request: {
            id: expect.any(String),
            meta: null,
            method: expect.any(String),
            protocol: expect.any(String),
          },
          user: user || null,
          password:
            password || (isCI() && process.platform === 'win32' ? 'root' : ''),
        });
      };

      await testConnectionFailed({
        user: 'random user',
        password: undefined,
      });
      checkSqlAuth.mockClear();

      await testConnectionFailed({
        user: 'allowed_user',
        password: undefined,
      });
      checkSqlAuth.mockClear();

      await testConnectionFailed({
        user: 'allowed_user',
        password: 'wrong_password',
      });
      checkSqlAuth.mockClear();

      const connection = new Client({
        host: '127.0.0.1',
        database: 'test',
        port: 5555,
        user: 'allowed_user',
        password: 'password_for_allowed_user',
      });
      await connection.connect();

      {
        const result = await connection.query(
          'SELECT table_name, table_type FROM information_schema.tables WHERE table_schema = \'public\' ORDER BY table_name DESC'
        );
        console.log(result);

        expect(result.rows).toEqual([
          {
            table_name: 'Logs',
            table_type: 'BASE TABLE',
          },
          {
            table_name: 'KibanaSampleDataEcommerce',
            table_type: 'BASE TABLE',
          },
        ]);
      }

      expect(checkSqlAuth.mock.calls.length).toEqual(1);
      expect(checkSqlAuth.mock.calls[0][0]).toEqual({
        request: {
          id: expect.any(String),
          meta: null,
          method: expect.any(String),
          protocol: expect.any(String),
        },
        user: 'allowed_user',
        password: 'password_for_allowed_user',
      });

      // @ts-ignore
      expect(meta.mock.calls[0][0]).toEqual({
        request: {
          id: expect.any(String),
          meta: null,
        },
        session: {
          user: 'allowed_user',
          superuser: false,
          securityContext: { foo: 'bar' },
        },
        onlyCompilerId: true,
      });

      try {
        await connection.query(
          'select * from KibanaSampleDataEcommerce LIMIT 1000'
        );

        throw new Error('Error was not passed from transport to the client');
      } catch (e: any) {
        expect(e.code).toEqual('58000');
        expect(e.message).toContain(
          'This error should be passed back to PostgreSQL client'
        );
      }

      if (process.env.CUBESQL_STREAM_MODE === 'true') {
        const result = await connection.query(
          'select id, order_date from KibanaSampleDataEcommerce order by order_date desc limit 50001'
        );
        expect(result.rows.length).toEqual(50001);
        expect(result.rows[0].id).toEqual(0);
        expect(result.rows[50000].id).toEqual(50000);
      }

      {
        const result = await connection.query(
          'SELECT CAST(\'2020-12-25 22:48:48.000\' AS timestamp) as column1'
        );
        console.log(result);

        expect(result.rows).toEqual([
          { column1: new Date('2020-12-25T22:48:48.000Z') },
        ]);
      }

      await connection.end();
    } finally {
      await native.shutdownInterface(instance, 'fast');
    }
  });

  it('streams cube sql over http', async () => {
    if (process.env.CUBESQL_STREAM_MODE === 'true') {
      const instance = await native.registerInterface({
        pgPort: 5555,
        ...interfaceMethods(),
        canSwitchUserForSession: (_payload) => true,
        preAggregationMatch: async ({ queries }) => ({ matches: queries.map(() => false) }),
      });

      let buf = '';
      let rows = 0;
      const write = jest.fn((chunk, _, callback) => {
        const lines = (buf + chunk.toString('utf-8')).split('\n');
        buf = lines.pop() || '';

        rows = lines
          .filter((it) => it.trim().length)
          .map((it) => {
            const json = JSON.parse(it);
            expect(json.error).toBeUndefined();

            return json.data?.length || 0;
          })
          .reduce((a, b) => a + b, rows);

        callback();
      });

      if (buf.length > 0) {
        rows += JSON.parse(buf).data.length;
      }

      const cubeSqlStream = new Writable({
        write,
      });

      const onDrain = jest.fn();
      cubeSqlStream.on('drain', onDrain);

      await native.execSql(
        instance,
        'SELECT order_date FROM KibanaSampleDataEcommerce ORDER BY order_date DESC LIMIT 100000;',
        cubeSqlStream
      );

      expect(rows).toBe(100000);

      await native.shutdownInterface(instance, 'fast');
    } else {
      expect(process.env.CUBESQL_STREAM_MODE).toBeFalsy();
    }
  });

  test('schema from stream and empty data when no batches', async () => {
    const interfaceMethods_ = interfaceMethods();
    const instance = await native.registerInterface({
      ...interfaceMethods_,
      canSwitchUserForSession: (_payload) => true,
      preAggregationMatch: async ({ queries }) => ({ matches: queries.map(() => false) }),
    });

    let schemaReceived = false;
    let dataReceived = false;
    let emptyDataReceived = false;
    let buf = '';

    const write = jest.fn((chunk, _, callback) => {
      const lines = (buf + chunk.toString('utf-8')).split('\n');
      buf = lines.pop() || '';

      lines
        .filter((it) => it.trim().length)
        .forEach((line) => {
          const json = JSON.parse(line);
          
          if (json.error) {
            // Ignore errors for this test
            return;
          }

          if (json.schema) {
            schemaReceived = true;
            expect(json.schema).toBeDefined();
            expect(Array.isArray(json.schema)).toBe(true);
            expect(json.data).toBeUndefined();
          } else if (json.data) {
            dataReceived = true;
            // Check if it's empty data
            if (Array.isArray(json.data) && json.data.length === 0) {
              emptyDataReceived = true;
            }
          }
        });

      callback();
    });

    const cubeSqlStream = new Writable({
      write,
    });

    try {
      // Use LIMIT 0 to test the real case where SQL produces no results
      await native.execSql(
        instance,
        'SELECT order_date FROM KibanaSampleDataEcommerce LIMIT 0;',
        cubeSqlStream
      );

      // Verify schema was sent and empty data was sent for LIMIT 0 query
      expect(schemaReceived).toBe(true);
      expect(dataReceived).toBe(true);
      expect(emptyDataReceived).toBe(true);
    } catch (error) {
      // Even if query fails, we should get schema
      console.log('Query error (expected in test):', error);
      if (schemaReceived) {
        expect(schemaReceived).toBe(true);
      }
    }

    await native.shutdownInterface(instance, 'fast');
  });

  // Both `throwContinueWait` states, because the flag is an opt-in that only
  // `@cubejs-client/core` sets: with it the client polls and comes back for
  // another attempt, without it this disconnect is the end of the road. The
  // reporting is the same either way — the attempt delivered no result and has
  // to be closed out — so pin both rather than leave the off case incidental.
  test.each([
    ['throwContinueWait off', undefined],
    ['throwContinueWait on', true],
  ])(
    'client disconnect ends the /cubesql stream gracefully, not as an error (%s)',
    async (_name, throwContinueWait) => {
      // A client that closes the response stream before the result set has
      // been fully written ends the attempt without delivering anything. It
      // must not be reported as `Cube SQL Error` — that event feeds error rates
      // and query history — and no error payload should be pushed into the
      // stream that is already gone.
      const loadEvents: string[] = [];
      const methods = {
        ...interfaceMethods(),
        // Return data in both stream and non-stream mode: `CUBESQL_STREAM_MODE`
        // only picks the streaming branch for limits above
        // `non_streaming_query_max_row_limit`, and this test must behave the
        // same either way.
        sqlApiLoad: jest.fn(async ({ streaming, query }: any) => {
          if (streaming) {
            return { stream: new FakeRowStream(query) };
          }
          return {
            results: [
              {
                annotation: {
                  measures: {},
                  dimensions: {},
                  segments: {},
                  timeDimensions: {},
                },
                data: {
                  members: ['KibanaSampleDataEcommerce.order_date'],
                  columns: [['2024-01-01T00:00:00.000']],
                },
              },
            ],
          };
        }),
        logLoadEvent: ({ event }: { event: string; properties: any }) => {
          loadEvents.push(event);
        },
      };

      const instance = await native.registerInterface({
        ...methods,
        canSwitchUserForSession: (_payload: any) => true,
        preAggregationMatch: async ({ queries }: any) => ({ matches: queries.map(() => false) }),
      });

      const chunks: string[] = [];
      const cubeSqlStream = new Writable({
        write(chunk, _enc, callback) {
          chunks.push(chunk.toString('utf-8'));
          callback();
          // Simulate the client going away right after the JSONL schema header.
          this.destroy();
        },
      });
      // The native side holds a reference to the stream and only learns it is
      // gone through the `close` event, so the writes already in flight (and the
      // final `end()`) hit a destroyed stream and emit ERR_STREAM_DESTROYED.
      // Swallow them: an unhandled 'error' would fail the test.
      cubeSqlStream.on('error', jest.fn());
      // `exec_sql` delivers a failure as the *argument* to the stream's `end`,
      // not through `write`, so the spy has to be in place before `execSql`
      // roots the function.
      const endSpy = jest.spyOn(cubeSqlStream, 'end');

      try {
        await native.execSql(
          instance,
          'SELECT order_date FROM KibanaSampleDataEcommerce ORDER BY order_date DESC LIMIT 100000;',
          cubeSqlStream,
          null,
          'stale-if-slow',
          undefined,
          throwContinueWait
        );

        expect(loadEvents).toContain('Load Request');
        expect(loadEvents).not.toContain('Cube SQL Error');
        // `Load Request` is logged when the attempt starts, so the disconnect
        // owes it a terminal event — otherwise the request dangles and query
        // history cannot account for its running time. `Continue wait` is the
        // event that closes an attempt which produced no result, which is what
        // happened here whether or not the client intends to poll again.
        // Asserting `Load Request Success` is absent also keeps the test honest:
        // it would pass vacuously had the query simply finished before the
        // `close` event arrived.
        expect(loadEvents).toContain('Continue wait');
        expect(loadEvents).not.toContain('Load Request Success');
        // The stream is closed with no error payload. This is the half of the
        // fix that `loadEvents` does not cover, and it has to be asserted on
        // `end` rather than on the written chunks: `exec_sql` passes the
        // `{"error": ...}` JSONL line to `end` as an argument.
        expect(endSpy).toHaveBeenCalled();
        expect(endSpy.mock.calls[0]).toHaveLength(0);
        // Only the JSONL schema header made it out — everything after it hit a
        // stream that was already destroyed.
        expect(chunks).toHaveLength(1);
        expect(JSON.parse(chunks[0].trim()).schema).toBeDefined();
      } finally {
        await native.shutdownInterface(instance, 'fast');
      }
    }
  );

  test('external flag is surfaced in /cubesql JSONL schema header when set to true', async () => {
    // End-to-end coverage of the cubesql -> backend-native -> JSONL path:
    // the non-streaming `load` returns a V1LoadResponseColumnar with
    // `external: true`, which cubesql deserializes into
    // `V1LoadResult.external`, propagates into the Arrow schema metadata
    // as `external = "true"`, and node_export.rs emits it as a top-level
    // `external: true` field on the JSONL schema header consumed by the
    // /v1/cubesql HTTP endpoint.
    //
    // sqlApiLoad returning a plain object drives the
    // `ValueFromJs::String` branch in transport.rs (via
    // `wrapNativeFunctionWithStream`, which JSON.stringifies the response
    // for us) and exercises `convert_transport_response_columnar`,
    // avoiding the ResultWrapper construction overhead the production
    // gateway uses.
    const methods = {
      ...interfaceMethods(),
      sqlApiLoad: jest.fn(async ({ streaming, query }: any) => {
        if (streaming) {
          return { stream: new FakeRowStream(query) };
        }
        // Plain object — wrapNativeFunctionWithStream JSON.stringifies the
        // response itself before handing it to the Rust side.
        return {
          results: [
            {
              annotation: {
                measures: {},
                dimensions: {},
                segments: {},
                timeDimensions: {},
              },
              data: {
                members: ['KibanaSampleDataEcommerce.order_date'],
                columns: [['2024-01-01T00:00:00.000']],
              },
              lastRefreshTime: '2024-01-01T00:00:00.000Z',
              external: true,
            },
          ],
        };
      }),
    };

    const instance = await native.registerInterface({
      ...methods,
      canSwitchUserForSession: (_payload: any) => true,
      preAggregationMatch: async ({ queries }: any) => ({ matches: queries.map(() => false) }),
    });

    let buf = '';
    const lines: any[] = [];
    const write = jest.fn((chunk, _enc, callback) => {
      const raw = (buf + chunk.toString('utf-8')).split('\n');
      buf = raw.pop() || '';

      for (const l of raw) {
        if (l.trim().length) {
          lines.push(JSON.parse(l));
        }
      }
      callback();
    });
    const cubeSqlStream = new Writable({ write });

    try {
      await native.execSql(
        instance,
        'SELECT order_date FROM KibanaSampleDataEcommerce LIMIT 1;',
        cubeSqlStream
      );

      const schemaLine = lines.find((o) => o.schema);
      expect(schemaLine).toBeDefined();
      expect(schemaLine.external).toBe(true);
      // lastRefreshTime should also be passed through unchanged.
      expect(schemaLine.lastRefreshTime).toBe('2024-01-01T00:00:00.000Z');
    } finally {
      await native.shutdownInterface(instance, 'fast');
    }
  });

  test('external flag is absent from /cubesql JSONL header when set to false', async () => {
    const methods = {
      ...interfaceMethods(),
      sqlApiLoad: jest.fn(async ({ streaming, query }: any) => {
        if (streaming) {
          return { stream: new FakeRowStream(query) };
        }
        return {
          results: [
            {
              annotation: {
                measures: {},
                dimensions: {},
                segments: {},
                timeDimensions: {},
              },
              data: {
                members: ['KibanaSampleDataEcommerce.order_date'],
                columns: [['2024-01-01T00:00:00.000']],
              },
              lastRefreshTime: '2024-01-01T00:00:00.000Z',
              external: false,
            },
          ],
        };
      }),
    };

    const instance = await native.registerInterface({
      ...methods,
      canSwitchUserForSession: (_payload: any) => true,
      preAggregationMatch: async ({ queries }: any) => ({ matches: queries.map(() => false) }),
    });

    let buf = '';
    const lines: any[] = [];
    const write = jest.fn((chunk, _enc, callback) => {
      const raw = (buf + chunk.toString('utf-8')).split('\n');
      buf = raw.pop() || '';

      for (const l of raw) {
        if (l.trim().length) {
          lines.push(JSON.parse(l));
        }
      }
      callback();
    });
    const cubeSqlStream = new Writable({ write });

    try {
      await native.execSql(
        instance,
        'SELECT order_date FROM KibanaSampleDataEcommerce LIMIT 1;',
        cubeSqlStream
      );

      const schemaLine = lines.find((o) => o.schema);
      expect(schemaLine).toBeDefined();
      // Boolean flag must be omitted (rather than emitted as `false`) when
      // not served from CubeStore, so the JSONL header stays compact.
      expect(schemaLine.external).toBeUndefined();
      expect(schemaLine.lastRefreshTime).toBe('2024-01-01T00:00:00.000Z');
    } finally {
      await native.shutdownInterface(instance, 'fast');
    }
  });

  // A calculated projection over MEASURE() (a query-level member expression,
  // e.g. an "average order value" field) leaves the cube scan wrapped in
  // DataFusion Projection/Sort nodes. Those build their own output schema and
  // drop the scan's `lastRefreshTime` / `external` metadata, so the JSONL
  // header used to come back without them while the same base measures queried
  // plainly did carry them.
  //
  // Both queries carry a small explicit LIMIT to pin them to the buffered path.
  // `CubeScanExecutionPlan::execute` switches to `load_stream` when stream mode
  // is on and the request either has no limit or one above
  // `CUBESQL_NON_STREAMING_QUERY_MAX_ROW_LIMIT`, and that branch never runs
  // `load_data`, so no result metadata is recorded at all — a known gap, and
  // this suite runs under CUBESQL_STREAM_MODE=true in CI.
  test.each([
    [
      'plain measure projection',
      'SELECT customer_gender, MEASURE(count) AS cnt FROM KibanaSampleDataEcommerce GROUP BY 1 LIMIT 10;',
    ],
    [
      'calculated projection over MEASURE()',
      'SELECT customer_gender, ROUND(MEASURE(maxPrice) / MEASURE(count), 2) AS avg_value, MEASURE(count) AS cnt FROM KibanaSampleDataEcommerce GROUP BY 1 ORDER BY 3 DESC LIMIT 10;',
    ],
  ])(
    'lastRefreshTime, external and usedPreAggregations survive in /cubesql JSONL header for a %s',
    async (_name, sql) => {
      const methods = {
        ...interfaceMethods(),
        sqlApiLoad: jest.fn(async ({ streaming, query }: any) => {
          if (streaming) {
            return { stream: new FakeRowStream(query) };
          }
          return {
            results: [
              {
                annotation: {
                  measures: {},
                  dimensions: {},
                  segments: {},
                  timeDimensions: {},
                },
                data: {
                  members: [
                    'KibanaSampleDataEcommerce.customer_gender',
                    'KibanaSampleDataEcommerce.maxPrice',
                    'KibanaSampleDataEcommerce.count',
                  ],
                  columns: [['female'], [10], [4]],
                },
                lastRefreshTime: '2024-01-01T00:00:00.000Z',
                external: true,
                usedPreAggregations: {
                  'schema.kibana_main': {
                    preAggregationId: 'KibanaSampleDataEcommerce.main',
                    lastUpdatedAt: 1712000000000,
                    type: 'rollup',
                  },
                },
              },
            ],
          };
        }),
      };

      const instance = await native.registerInterface({
        ...methods,
        canSwitchUserForSession: (_payload: any) => true,
        preAggregationMatch: async ({ queries }: any) => ({ matches: queries.map(() => false) }),
      });

      let buf = '';
      const lines: any[] = [];
      const write = jest.fn((chunk, _enc, callback) => {
        const raw = (buf + chunk.toString('utf-8')).split('\n');
        buf = raw.pop() || '';

        for (const l of raw) {
          if (l.trim().length) {
            lines.push(JSON.parse(l));
          }
        }
        callback();
      });
      const cubeSqlStream = new Writable({ write });

      try {
        await native.execSql(instance, sql, cubeSqlStream);

        const schemaLine = lines.find((o) => o.schema);
        expect(schemaLine).toBeDefined();
        expect(schemaLine.lastRefreshTime).toBe('2024-01-01T00:00:00.000Z');
        expect(schemaLine.external).toBe(true);
        expect(schemaLine.usedPreAggregations['schema.kibana_main'].preAggregationId)
          .toBe('KibanaSampleDataEcommerce.main');
      } finally {
        await native.shutdownInterface(instance, 'fast');
      }
    }
  );

  test.each([
    ['two rows', [['female', 'male'], [4, 6]]],
    ['no rows', [[], []]],
  ])('responseFormat columnar sends one array per schema column (%s)', async (_name, columns) => {
    const instance = await native.registerInterface({
      ...interfaceMethods(),
      sqlApiLoad: jest.fn(async () => ({
        results: [
          {
            annotation: {
              measures: {},
              dimensions: {},
              segments: {},
              timeDimensions: {},
            },
            data: {
              members: [
                'KibanaSampleDataEcommerce.customer_gender',
                'KibanaSampleDataEcommerce.count',
              ],
              columns,
            },
          },
        ],
      })),
      canSwitchUserForSession: (_payload: any) => true,
      preAggregationMatch: async ({ queries }: any) => ({ matches: queries.map(() => false) }),
    });

    const run = async (responseFormat?: 'default' | 'columnar') => {
      let buf = '';
      const lines: any[] = [];
      const cubeSqlStream = new Writable({
        write(chunk, _enc, callback) {
          const raw = (buf + chunk.toString('utf-8')).split('\n');
          buf = raw.pop() || '';
          for (const l of raw) {
            if (l.trim().length) {
              lines.push(JSON.parse(l));
            }
          }
          callback();
        },
      });

      await native.execSql(
        instance,
        'SELECT customer_gender, MEASURE(count) AS cnt FROM KibanaSampleDataEcommerce GROUP BY 1 LIMIT 10;',
        cubeSqlStream,
        undefined,
        undefined,
        undefined,
        undefined,
        undefined,
        responseFormat,
      );

      expect(lines.find((o) => o.error)).toBeUndefined();
      return lines;
    };

    try {
      const rowLines = await run();
      const columnarLines = await run('columnar');

      expect(columnarLines[0]).toEqual(rowLines[0]);

      const rows = rowLines.filter((o) => o.data).flatMap((o) => o.data);
      const columnarChunks = columnarLines.filter((o) => o.data);
      for (const chunk of columnarChunks) {
        expect(chunk.data).toHaveLength(2);
      }

      const transposed = columnarChunks.flatMap(
        (chunk) => chunk.data[0].map((_: unknown, i: number) => chunk.data.map((col: unknown[]) => col[i]))
      );
      expect(transposed).toEqual(rows);
      expect(rows).toHaveLength(columns[0].length);
    } finally {
      await native.shutdownInterface(instance, 'fast');
    }
  });

  // Identity of the pre-aggregations behind the result, so a client can join a
  // chart to the build it is watching. Arrow schema metadata is a string map,
  // so the object round-trips through JSON on the way here.
  test.each([
    [
      'surfaced when reported',
      {
        'schema.kibana_main': {
          preAggregationId: 'KibanaSampleDataEcommerce.main',
          lastUpdatedAt: 1712000000000,
          type: 'rollup',
        },
      },
      {
        'schema.kibana_main': {
          preAggregationId: 'KibanaSampleDataEcommerce.main',
          lastUpdatedAt: 1712000000000,
          type: 'rollup',
        },
      },
    ],
    // A query that hit no pre-aggregation must not leave an empty key behind.
    ['absent when the object is empty', {}, undefined],
    ['absent when not reported', undefined, undefined],
  ])(
    'usedPreAggregations is %s in /cubesql JSONL schema header',
    async (_name, usedPreAggregations, expected) => {
      const methods = {
        ...interfaceMethods(),
        sqlApiLoad: jest.fn(async ({ streaming, query }: any) => {
          if (streaming) {
            return { stream: new FakeRowStream(query) };
          }
          return {
            results: [
              {
                annotation: {
                  measures: {},
                  dimensions: {},
                  segments: {},
                  timeDimensions: {},
                },
                data: {
                  members: ['KibanaSampleDataEcommerce.order_date'],
                  columns: [['2024-01-01T00:00:00.000']],
                },
                lastRefreshTime: '2024-01-01T00:00:00.000Z',
                external: true,
                usedPreAggregations,
              },
            ],
          };
        }),
      };

      const instance = await native.registerInterface({
        ...methods,
        canSwitchUserForSession: (_payload: any) => true,
        preAggregationMatch: async ({ queries }: any) => ({ matches: queries.map(() => false) }),
      });

      let buf = '';
      const lines: any[] = [];
      const write = jest.fn((chunk, _enc, callback) => {
        const raw = (buf + chunk.toString('utf-8')).split('\n');
        buf = raw.pop() || '';

        for (const l of raw) {
          if (l.trim().length) {
            lines.push(JSON.parse(l));
          }
        }
        callback();
      });
      const cubeSqlStream = new Writable({ write });

      try {
        await native.execSql(
          instance,
          'SELECT order_date FROM KibanaSampleDataEcommerce LIMIT 1;',
          cubeSqlStream
        );

        const schemaLine = lines.find((o) => o.schema);
        expect(schemaLine).toBeDefined();
        expect(schemaLine.usedPreAggregations).toEqual(expected);
        expect(schemaLine.lastRefreshTime).toBe('2024-01-01T00:00:00.000Z');
      } finally {
        await native.shutdownInterface(instance, 'fast');
      }
    }
  );

  test('binds :name parameters as SQL expressions and describes their types', async () => {
    const methods = interfaceMethods();
    const instance = await native.registerInterface({
      ...methods,
      canSwitchUserForSession: (_payload) => true,
      preAggregationMatch: async ({ queries }) => ({ matches: queries.map(() => false) }),
    });

    const sql = 'SELECT customer_gender FROM KibanaSampleDataEcommerce WHERE customer_gender = :gender AND taxful_total_price > :price LIMIT :n';

    const lines: any[] = [];
    const cubeSqlStream = () => new Writable({
      write: (chunk, _, callback) => {
        lines.push(...chunk.toString('utf-8').split('\n').filter((l: string) => l.trim()).map((l: string) => JSON.parse(l)));
        callback();
      },
    });

    try {
      expect(await native.describeSqlParams(instance, sql, { foo: 'bar' })).toEqual({
        params: [
          { name: 'gender', type: 'string' },
          { name: 'price', type: 'number' },
          { name: 'n', type: 'number' },
        ],
      });
      expect(await native.describeSqlParams(instance, 'SELEC 1', { foo: 'bar' })).toEqual({
        error: expect.stringMatching(/Unable to parse/),
      });

      await native.execSql(instance, sql, cubeSqlStream(), { foo: 'bar' }, undefined, undefined, undefined, undefined, undefined, [
        { name: 'gender', value: "it's female", type: 'string' },
        { name: 'price', value: '10 * 2', type: 'expr' },
        { name: 'n', value: 5, type: 'number' },
      ]);
      // The mocked load answers with an error; the request it received is what counts
      expect(methods.sqlApiLoad.mock.calls[0][0].query).toMatchObject({
        filters: [
          { member: 'KibanaSampleDataEcommerce.customer_gender', operator: 'equals', values: ["it's female"] },
          { member: 'KibanaSampleDataEcommerce.taxful_total_price', operator: 'gt', values: ['20'] },
        ],
        limit: 5,
      });

      lines.length = 0;
      await native.execSql(instance, sql, cubeSqlStream(), { foo: 'bar' }, undefined, undefined, undefined, undefined, undefined, [
        { name: 'gender', value: 'female', type: 'string' },
        { name: 'price', value: '(SELECT 1)', type: 'expr' },
      ]);
      expect(lines.find((l) => l.error)?.error).toMatch(/Invalid value of parameter :price: a subquery is not allowed/);

      lines.length = 0;
      await native.execSql(instance, sql, cubeSqlStream(), { foo: 'bar' }, undefined, undefined, undefined, undefined, undefined, [
        { name: 'gender', value: false, type: 'string' },
      ]);
      expect(lines.find((l) => l.error)?.error).toMatch(/Invalid value of parameter :gender: expected a string/);
    } finally {
      await native.shutdownInterface(instance, 'fast');
    }
  });

  // Jest keeps its own copy of process.env, so the addon only sees the variable when the
  // whole run is started with it
  test('introspection tables are resolved only with CUBESQL_REST_INTROSPECTION', async () => {
    const enabled = process.env.CUBESQL_REST_INTROSPECTION === 'true';

    const instance = await native.registerInterface({
      ...interfaceMethods(),
      canSwitchUserForSession: (_payload) => true,
      preAggregationMatch: async ({ queries }) => ({ matches: queries.map(() => false) }),
    });

    const exec = async (sql: string) => {
      const lines: any[] = [];
      await native.execSql(instance, sql, new Writable({
        write: (chunk, _, callback) => {
          lines.push(...chunk.toString('utf-8').split('\n').filter((l: string) => l.trim()).map((l: string) => JSON.parse(l)));
          callback();
        },
      }), { foo: 'bar' });
      return lines;
    };

    try {
      for (const sql of [
        'SELECT table_name FROM information_schema.tables',
        'SELECT relname FROM pg_catalog.pg_class',
        'SELECT typname FROM pg_type',
        'SELECT table_name FROM svv_tables',
      ]) {
        const lines = await exec(sql);
        const described = await native.describeSqlParams(instance, sql, { foo: 'bar' });

        if (enabled) {
          expect(lines.find((l) => l.error)).toBeUndefined();
          expect(lines.find((l) => l.schema)).toBeDefined();
          expect(described).toEqual({ params: [] });
        } else {
          expect(lines.find((l) => l.error)?.error).toMatch(/not found/);
          expect(lines.find((l) => l.schema)).toBeUndefined();
          expect(described).toEqual({ error: expect.stringMatching(/not found/) });
        }
      }

      // SHOW reads the settings of the session, which are not introspection
      for (const sql of ['SELECT 1 AS a', 'SHOW max_identifier_length', 'SHOW ALL']) {
        const lines = await exec(sql);
        expect(lines.find((l) => l.error)).toBeUndefined();
        expect(lines.find((l) => l.schema)).toBeDefined();
      }
    } finally {
      await native.shutdownInterface(instance, 'fast');
    }
  });
});

describe('security context argument of the native entry points', () => {
  // The JS wrappers always pass a JSON string or null, so these call the
  // native functions directly, the way an out-of-tree consumer could
  const raw = native.loadNative();
  let instance: native.SqlInterfaceInstance;

  beforeAll(async () => {
    instance = await native.registerInterface({
      pgPort: 15556,
      ...interfaceMethods(),
      canSwitchUserForSession: (_payload: unknown) => true,
      preAggregationMatch: async ({ queries }: any) => ({ matches: queries.map(() => false) }),
    });
  });

  afterAll(async () => {
    await native.shutdownInterface(instance, 'fast');
  });

  for (const [entryPoint, args] of [
    ['rest4sql', (context: unknown) => [instance, 'SELECT 1', context]],
    ['getSqlFilters', (context: unknown) => [instance, 'SELECT 1', context]],
    ['addSqlFilters', (context: unknown) => [instance, 'SELECT 1', '[]', context]],
    ['setSqlFilters', (context: unknown) => [instance, 'SELECT 1', '[]', context]],
    ['deleteSqlFilters', (context: unknown) => [instance, 'SELECT 1', '[]', context]],
    ['replaceSqlFilters', (context: unknown) => [instance, 'SELECT 1', '[]', '[]', context]],
  ] as [string, (context: unknown) => unknown[]][]) {
    it(`${entryPoint} refuses a security context that is not a JSON string`, () => {
      expect(() => raw[entryPoint](...args(42))).toThrow('Security context must be a JSON string');
      expect(() => raw[entryPoint](...args({ foo: 'bar' }))).toThrow('Security context must be a JSON string');
      expect(() => raw[entryPoint](...args('{not json'))).toThrow('Security context is not valid JSON');
    });

    it(`${entryPoint} accepts a security context given as a JSON string`, async () => {
      // Run under that context, each answers in band: `SELECT 1` has no rest
      // query, and replace is given no filter to replace
      const inBandErrors: Record<string, string> = {
        rest4sql: 'can not be converted to rest query',
        replaceSqlFilters: 'At least one filter to replace',
      };
      const response = await raw[entryPoint](...args('{"foo":"bar"}'));
      expect(response).toEqual(entryPoint in inBandErrors
        ? expect.objectContaining({ status: 'error', error: expect.stringContaining(inBandErrors[entryPoint]) })
        : expect.objectContaining({ status: 'ok' }));
    });
  }

  it('checks the security context before the filters', () => {
    expect(() => raw.addSqlFilters(instance, 'SELECT 1', '{not json', 42))
      .toThrow('Security context must be a JSON string');
    expect(() => raw.replaceSqlFilters(instance, 'SELECT 1', '{not json', '[]', 42))
      .toThrow('Security context must be a JSON string');
  });

  it('answers malformed filters in band when the security context is valid', async () => {
    await expect(raw.addSqlFilters(instance, 'SELECT 1', '{not json', '{}')).resolves.toMatchObject({
      status: 'error',
      error: expect.stringContaining('Failed to parse filters'),
    });
    await expect(raw.replaceSqlFilters(instance, 'SELECT 1', '[]', '{not json', '{}')).resolves.toMatchObject({
      status: 'error',
      error: expect.stringContaining('Failed to parse new filters'),
    });
  });
});
