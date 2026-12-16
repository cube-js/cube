import { testLogger } from '@cubejs-backend/shared';
import { ApiGateway } from '../src';
import { compilerApi, AdapterApiMock, DataSourceStorageMock } from './mocks';

const LAST_REFRESH_TIME = new Date('2024-01-01T00:00:00.000Z');

// Shape the orchestrator reports: identity plus the refresh key values, which
// must not reach a regular client.
const USED_PRE_AGGREGATIONS = {
  'schema.orders_main20240101': {
    preAggregationId: 'Orders.main',
    targetTableName: 'schema.orders_main20240101_abc_def_1712',
    lastUpdatedAt: 1712000000000,
    type: 'rollup',
    refreshKeyValues: [[{ max_updated_at: '2024-01-01T00:00:00.000Z' }]],
  },
};

class FreshnessAdapterApiMock extends AdapterApiMock {
  public lastRefreshTime: Date | undefined;

  public usedPreAggregations: Record<string, any> | undefined;

  public executedQueries: any[] = [];

  public constructor(lastRefreshTime?: Date, usedPreAggregations?: Record<string, any>) {
    super();
    this.lastRefreshTime = lastRefreshTime;
    this.usedPreAggregations = usedPreAggregations;
  }

  public async executeQuery(query: any) {
    this.executedQueries.push(query);
    return {
      data: [{ foo__bar: 42 }],
      lastRefreshTime: this.lastRefreshTime,
      // The orchestrator echoes the flag of the query it ran
      external: Boolean(query.external),
      usedPreAggregations: this.usedPreAggregations,
    };
  }
}

function createGateway(adapterApi: any, compilerApiFactory: any = compilerApi) {
  return new ApiGateway('secret', compilerApiFactory, async () => adapterApi, testLogger, {
    standalone: true,
    dataSourceStorage: new DataSourceStorageMock(),
    basePath: '/cubejs-api',
    refreshScheduler: {},
  });
}

async function sqlApiLoad(
  adapterApi: any,
  sqlQuery?: [string, any[]],
  signedWithPlaygroundAuthSecret = false,
  request: Record<string, any> = {},
  compilerApiFactory: any = compilerApi,
) {
  const apiGateway = createGateway(adapterApi, compilerApiFactory);

  let response: any;

  await apiGateway.sqlApiLoad({
    query: { measures: ['Foo.bar'] },
    sqlQuery,
    streaming: false,
    ...request,
    memberExpressions: true,
    context: {
      requestId: 'sql-api-load-test',
      securityContext: {},
      signedWithPlaygroundAuthSecret,
    } as any,
    res: (r: any) => {
      response = r;
    },
    apiType: 'sql',
  } as any);

  return response;
}

describe('sqlApiLoad freshness metadata', () => {
  // cubesql hands pre-generated SQL back to the gateway for any query it pushes
  // down (`sqlQuery` set). That branch used to build its result object without
  // `lastRefreshTime`, so the SQL API reported the result's age as unknown even
  // though the underlying query-cache entry had the timestamp.
  test('pushed-down sqlQuery result carries lastRefreshTime', async () => {
    const response = await sqlApiLoad(
      new FreshnessAdapterApiMock(LAST_REFRESH_TIME),
      ['SELECT * FROM test', []]
    );

    expect(response.results).toHaveLength(1);
    expect(response.results[0].lastRefreshTime).toBe(
      LAST_REFRESH_TIME.toISOString()
    );
    expect(response.results[0].external).toBe(false);
  });

  // No cache entry and no pre-aggregation: the orchestrator returns no
  // timestamp at all, so the gateway must not invent one. `JSON.stringify`
  // then drops the `undefined` and the Rust side decodes the missing key into
  // `None` (`V1LoadResult.last_refresh_time: Option<String>`).
  test('pushed-down sqlQuery result omits lastRefreshTime when absent', async () => {
    const response = await sqlApiLoad(
      new FreshnessAdapterApiMock(undefined),
      ['SELECT * FROM test', []]
    );

    expect(response.results).toHaveLength(1);
    expect(response.results[0].lastRefreshTime).toBeUndefined();
  });

  // Pre-aggregation identity lets a client join a chart's result to the build
  // it is waiting on. It has to travel with the pushed-down result too, since
  // that is the branch every cubesql query takes.
  test('pushed-down sqlQuery result carries usedPreAggregations', async () => {
    const response = await sqlApiLoad(
      new FreshnessAdapterApiMock(LAST_REFRESH_TIME, USED_PRE_AGGREGATIONS),
      ['SELECT * FROM test', []]
    );

    expect(response.results[0].usedPreAggregations).toEqual({
      'schema.orders_main20240101': {
        preAggregationId: 'Orders.main',
        lastUpdatedAt: 1712000000000,
        type: 'rollup',
      },
    });
  });

  // Refresh key values are rows of the refresh key queries, and a
  // `refreshKey.sql` is often not filtered by the security context the cube
  // itself applies. `targetTableName` names the physical table of one build,
  // hashes included. Both stay dev-mode only.
  test('usedPreAggregations omits refreshKeyValues and targetTableName', async () => {
    const response = await sqlApiLoad(
      new FreshnessAdapterApiMock(LAST_REFRESH_TIME, USED_PRE_AGGREGATIONS),
      ['SELECT * FROM test', []]
    );

    const usage = response.results[0].usedPreAggregations['schema.orders_main20240101'];
    expect(usage.refreshKeyValues).toBeUndefined();
    expect(usage.targetTableName).toBeUndefined();
  });

  // A query that hit no pre-aggregation reports nothing rather than `{}`.
  test('usedPreAggregations is absent when no pre-aggregation was used', async () => {
    const response = await sqlApiLoad(
      new FreshnessAdapterApiMock(LAST_REFRESH_TIME, {}),
      ['SELECT * FROM test', []]
    );

    expect(response.results[0].usedPreAggregations).toBeUndefined();
  });

  // Playground and dev mode get the object unredacted, but the same
  // nothing-to-report normalization: a client checking for the key must not see
  // it appear only because the deployment runs in dev mode.
  test('usedPreAggregations is absent under playground auth when empty', async () => {
    const response = await sqlApiLoad(
      new FreshnessAdapterApiMock(LAST_REFRESH_TIME, {}),
      undefined,
      true,
    );

    const result = response.getResults()[0].getRootResultObject()[0];

    expect(result.usedPreAggregations).toBeUndefined();
  });

  test('usedPreAggregations keeps the full object under playground auth', async () => {
    const response = await sqlApiLoad(
      new FreshnessAdapterApiMock(LAST_REFRESH_TIME, USED_PRE_AGGREGATIONS),
      undefined,
      true,
    );

    const result = response.getResults()[0].getRootResultObject()[0];

    expect(result.usedPreAggregations['schema.orders_main20240101'])
      .toEqual(USED_PRE_AGGREGATIONS['schema.orders_main20240101']);
  });

  // Deliberate asymmetry with the branch above: the pushed-down result keeps
  // the redacted projection even under Playground auth, because that branch
  // serves the SQL API and carries no dev-only fields at all.
  test('pushed-down sqlQuery result stays redacted under playground auth', async () => {
    const response = await sqlApiLoad(
      new FreshnessAdapterApiMock(LAST_REFRESH_TIME, USED_PRE_AGGREGATIONS),
      ['SELECT * FROM test', []],
      true,
    );

    const usage = response.results[0].usedPreAggregations['schema.orders_main20240101'];
    expect(usage.targetTableName).toBeUndefined();
    expect(usage.refreshKeyValues).toBeUndefined();
  });

  // The non-pushdown branch goes through `prepareResultTransformData`, which is
  // also what the REST `/load` response is built from.
  test('regular query result carries usedPreAggregations', async () => {
    const response = await sqlApiLoad(
      new FreshnessAdapterApiMock(LAST_REFRESH_TIME, USED_PRE_AGGREGATIONS)
    );

    const result = response.getResults()[0].getRootResultObject()[0];

    expect(result.usedPreAggregations['schema.orders_main20240101'].preAggregationId)
      .toBe('Orders.main');
    expect(result.usedPreAggregations['schema.orders_main20240101'].refreshKeyValues)
      .toBeUndefined();
    expect(result.usedPreAggregations['schema.orders_main20240101'].targetTableName)
      .toBeUndefined();
  });
});

describe('sqlApiLoad over Cube Store pre-aggregations', () => {
  const PRE_AGGREGATION = {
    tableName: 'dev_pre_aggregations.orders_main',
    external: true,
  };

  // cubesql rendered the pushed-down SQL for Cube Store over the rollups it was
  // told about, so the query has to run there with those rollups built and
  // their table names swapped in
  test('external sqlQuery runs on Cube Store with its pre-aggregations', async () => {
    const adapterApi = new FreshnessAdapterApiMock();
    const response = await sqlApiLoad(
      adapterApi,
      ['SELECT * FROM dev_pre_aggregations.orders_main', []],
      false,
      { external: true, preAggregations: [PRE_AGGREGATION, PRE_AGGREGATION] },
    );

    expect(adapterApi.executedQueries).toHaveLength(1);
    const [executed] = adapterApi.executedQueries;
    expect(executed.query).toBe('SELECT * FROM dev_pre_aggregations.orders_main');
    expect(executed.external).toBe(true);
    // Merged by table: the same rollup reported twice is built once
    expect(executed.preAggregations).toEqual([PRE_AGGREGATION]);

    expect(response.results[0].external).toBe(true);
  });

  test('sqlQuery without external runs on the data source', async () => {
    const adapterApi = new FreshnessAdapterApiMock();
    await sqlApiLoad(adapterApi, ['SELECT 1', []]);

    const [executed] = adapterApi.executedQueries;
    expect(executed.external).toBeFalsy();
    expect(executed.preAggregations).toEqual([]);
  });
});

describe('sqlApiLoad in stream mode', () => {
  class StreamAdapterApiMock extends FreshnessAdapterApiMock {
    public streamedQueries: any[] = [];

    public async streamQuery(query: any) {
      this.streamedQueries.push(query);
      return { pipe: () => undefined };
    }
  }

  async function load(streaming: boolean, sqlQuery?: [string, any[]]) {
    const getSql = jest.fn(async (query: any) => ({
      sql: ['SELECT * FROM test', []],
      external: !query.disableExternalPreAggregations,
      aliasNameToMember: { foo__bar: 'Foo.bar' },
      order: [],
      dataSource: 'default',
    }));
    const adapterApi = new StreamAdapterApiMock();
    const apiGateway = new ApiGateway('secret', jest.fn().mockImplementation(async () => ({
      ...(await compilerApi()),
      getSql,
    })), async () => adapterApi, testLogger, {
      standalone: true,
      dataSourceStorage: new DataSourceStorageMock(),
      basePath: '/cubejs-api',
      refreshScheduler: {},
    });

    await apiGateway.sqlApiLoad({
      query: { measures: ['Foo.bar'] },
      sqlQuery,
      streaming,
      memberExpressions: true,
      context: { requestId: 'sql-api-stream-test', securityContext: {} } as any,
      res: () => undefined,
      apiType: 'sql',
    } as any);

    return { disabled: getSql.mock.calls[0][0].disableExternalPreAggregations, adapterApi };
  }

  test('streamed query reads the data source', async () => {
    for (const sqlQuery of [undefined, ['SELECT 1', []] as [string, any[]]]) {
      const { disabled, adapterApi } = await load(true, sqlQuery);

      expect(disabled).toBe(true);
      expect(adapterApi.streamedQueries).toHaveLength(1);
      expect(adapterApi.streamedQueries[0].external).toBe(false);
    }
  });

  test('non-streamed query still reads Cube Store pre-aggregations', async () => {
    const { disabled, adapterApi } = await load(false);

    expect(disabled).toBe(false);
    expect(adapterApi.streamedQueries).toHaveLength(0);
    expect(adapterApi.executedQueries[0].external).toBe(true);
  });
});

describe('sqlApiLoad over source database pre-aggregations', () => {
  const OUTER_PRE_AGGREGATION = {
    tableName: 'dev_pre_aggregations.orders_main',
    external: false,
    matchedTimeDimensionDateRange: ['2024-01-01T00:00:00.000', '2024-01-31T23:59:59.999'],
  };

  const SUB_QUERY_PRE_AGGREGATION = {
    tableName: 'dev_pre_aggregations.logs_main',
    external: false,
  };

  function compilerApiWithOuterRollup(outerPreAggregation: Record<string, any> = OUTER_PRE_AGGREGATION) {
    return jest.fn().mockImplementation(async (...args: any[]) => {
      const api = await (compilerApi as any)(...args);
      return {
        ...api,
        async getSql(...sqlArgs: any[]) {
          return {
            ...(await api.getSql(...sqlArgs)),
            preAggregations: [outerPreAggregation],
          };
        },
      };
    });
  }

  async function sqlApiLoadWithOuterRollup(
    adapterApi: any,
    request: Record<string, any>,
    outerPreAggregation: Record<string, any> = OUTER_PRE_AGGREGATION,
  ) {
    await sqlApiLoad(
      adapterApi,
      ['SELECT * FROM dev_pre_aggregations.orders_main JOIN dev_pre_aggregations.logs_main', []],
      false,
      request,
      compilerApiWithOuterRollup(outerPreAggregation),
    );
    return adapterApi.executedQueries[0];
  }

  // A sub-query join reads a rollup the outer cube query doesn't describe: unless it
  // comes along, it is neither built nor swapped for its versioned table
  test('sqlQuery on the data source loads the rollups of its sub-queries', async () => {
    const executed = await sqlApiLoadWithOuterRollup(
      new FreshnessAdapterApiMock(),
      { preAggregations: [SUB_QUERY_PRE_AGGREGATION, OUTER_PRE_AGGREGATION] },
    );

    expect(executed.external).toBeFalsy();
    // cubesql echoes the outer rollup too: the same description keeps its date range
    expect(executed.preAggregations).toEqual([OUTER_PRE_AGGREGATION, SUB_QUERY_PRE_AGGREGATION]);
  });

  test('sqlQuery on the data source keeps its own rollups without sub-queries', async () => {
    const executed = await sqlApiLoadWithOuterRollup(new FreshnessAdapterApiMock(), {});

    expect(executed.external).toBeFalsy();
    expect(executed.preAggregations).toEqual([OUTER_PRE_AGGREGATION]);
    expect(executed.sourceFallbackError).toBeUndefined();
  });

  // The orchestrator can't run SQL built over cube queries on the data source: outside the build
  // range of a rollup that falls back it fails the query with this reason, rather than miss rows
  test('sqlQuery over a rollup that falls back to the source can\'t run on the source', async () => {
    const executed = await sqlApiLoadWithOuterRollup(
      new FreshnessAdapterApiMock(),
      { preAggregations: [{ ...SUB_QUERY_PRE_AGGREGATION, fallbackToSourceOutsideBuildRange: true }] },
    );

    expect(executed.sourceFallbackQuery).toBeUndefined();
    expect(executed.sourceFallbackError).toBe('the SQL API can\'t run pushed-down SQL on the data source');
  });

  // Scans of a rollup are merged as the schema compiler merges usages: checked against the build
  // range as one read when every scan may fall back, and read whatever is built otherwise
  const FALLBACK_ROLLUP = { ...OUTER_PRE_AGGREGATION, fallbackToSourceOutsideBuildRange: true };

  async function mergedRollup(outer: Record<string, any>, ...scans: Record<string, any>[]) {
    const executed = await sqlApiLoadWithOuterRollup(new FreshnessAdapterApiMock(), { preAggregations: scans }, outer);
    expect(executed.preAggregations).toHaveLength(1);
    return executed.preAggregations[0];
  }

  test('sqlQuery over two dated scans of a rollup that falls back keeps the range both read', async () => {
    const merged = await mergedRollup(
      FALLBACK_ROLLUP,
      { ...FALLBACK_ROLLUP, matchedTimeDimensionDateRange: ['2023-06-01T00:00:00.000', '2023-06-30T23:59:59.999'] },
    );

    expect(merged).toEqual({
      ...FALLBACK_ROLLUP,
      matchedTimeDimensionDateRange: ['2023-06-01T00:00:00.000', '2024-01-31T23:59:59.999'],
    });
  });

  test('sqlQuery over a dated and an undated scan of a rollup that falls back may read outside it', async () => {
    const merged = await mergedRollup(FALLBACK_ROLLUP, { ...FALLBACK_ROLLUP, matchedTimeDimensionDateRange: undefined });

    expect(merged.matchedTimeDimensionDateRange).toBeUndefined();
    expect(merged.dateRangeUnresolved).toBe(true);
    expect(merged.fallbackToSourceOutsideBuildRange).toBe(true);
  });

  test('sqlQuery over a scan without a resolved range of a rollup that falls back may read outside it', async () => {
    const merged = await mergedRollup(
      FALLBACK_ROLLUP,
      { ...FALLBACK_ROLLUP, matchedTimeDimensionDateRange: undefined, dateRangeUnresolved: true },
    );

    expect(merged.matchedTimeDimensionDateRange).toBeUndefined();
    expect(merged.dateRangeUnresolved).toBe(true);
  });

  test('sqlQuery over two undated scans of a rollup that falls back reads what is built', async () => {
    const undated = { ...FALLBACK_ROLLUP, matchedTimeDimensionDateRange: undefined };
    const merged = await mergedRollup(undated, { ...undated, usageMapping: { other: {} } });

    expect(merged.matchedTimeDimensionDateRange).toBeUndefined();
    expect(merged.dateRangeUnresolved).toBeUndefined();
    expect(merged.fallbackToSourceOutsideBuildRange).toBe(true);
  });

  // A rollup join or lambda leg reads the rollup without the flag, in either order
  test('sqlQuery over a scan of a rollup that falls back and one that may not doesn\'t fall back', async () => {
    for (const [outer, scan] of [[FALLBACK_ROLLUP, OUTER_PRE_AGGREGATION], [OUTER_PRE_AGGREGATION, FALLBACK_ROLLUP]]) {
      const merged = await mergedRollup(
        outer,
        { ...scan, matchedTimeDimensionDateRange: ['2023-06-01T00:00:00.000', '2023-06-30T23:59:59.999'] },
      );

      expect(merged.fallbackToSourceOutsideBuildRange).toBeUndefined();
      expect(merged.dateRangeUnresolved).toBeUndefined();
      expect(merged.matchedTimeDimensionDateRange).toBeUndefined();
    }
  });
});

describe('sqlApiLoad watermarks', () => {
  // The pushed-down SQL can be built over cube queries of several refresh groups,
  // and its WATERMARKS params read each group's watermark
  test('sqlQuery carries the watermarks of every cube query it is built over', async () => {
    const watermarks = [
      { 'orders.etl': ['SELECT max(loaded_at) FROM loads', []] },
      { 'returns.etl': ['SELECT max(loaded_at) FROM returns_loads', []] },
    ];
    let call = 0;
    const compilerApiWithWatermarks = jest.fn().mockImplementation(async (...args: any[]) => {
      const api = await (compilerApi as any)(...args);
      return {
        ...api,
        async getSql(...sqlArgs: any[]) {
          const index = call++;
          return {
            ...(await api.getSql(...sqlArgs)),
            watermarks: watermarks[index],
            watermarkScope: { timezone: 'UTC', preAggregationsSchema: 'stb_pre_aggregations' },
          };
        },
      };
    });
    const adapterApi = new FreshnessAdapterApiMock();

    await sqlApiLoad(
      adapterApi,
      ['SELECT * FROM orders JOIN returns', []],
      false,
      { query: [0, 1].map(() => ({ measures: ['Foo.bar'], timeDimensions: [{ dimension: 'Foo.time', granularity: 'day' }] })) },
      compilerApiWithWatermarks,
    );

    expect(adapterApi.executedQueries[0].watermarks).toEqual({ ...watermarks[0], ...watermarks[1] });
    // ...and the scope of the snapshots their watermarks are read from
    expect(adapterApi.executedQueries[0].watermarkScope).toEqual({ timezone: 'UTC', preAggregationsSchema: 'stb_pre_aggregations' });
  });

  test('sqlQuery with a watermark param no cube query renders is refused', async () => {
    const adapterApi = new FreshnessAdapterApiMock();

    const response = await sqlApiLoad(adapterApi, ['SELECT ?', ['__cube_watermark__:payroll.load']]);

    expect(adapterApi.executedQueries).toHaveLength(0);
    expect(JSON.stringify(response)).toContain('The SQL query holds a watermark param no cube query renders');
  });

  // cubesql renders a pushed-down subquery with its own SQL generation and hands its watermarks over with the load
  test('sqlQuery with a watermark param only a subquery renders runs with that watermark', async () => {
    const adapterApi = new FreshnessAdapterApiMock();
    const subqueryWatermarks = { 'orders.etl': ['SELECT max(loaded_at) FROM loads', []] };
    const watermarkScope = { timezone: 'UTC', preAggregationsSchema: 'stb_pre_aggregations' };

    await sqlApiLoad(
      adapterApi,
      ['SELECT ?', ['__cube_watermark__:orders.etl']],
      false,
      { watermarks: subqueryWatermarks, watermarkScope },
    );

    expect(adapterApi.executedQueries).toHaveLength(1);
    expect(adapterApi.executedQueries[0].watermarks).toEqual(subqueryWatermarks);
    // ...read from the record of the snapshots the subquery's rollups are served from
    expect(adapterApi.executedQueries[0].watermarkScope).toEqual(watermarkScope);
  });

  test('sqlQuery with a watermark param of a group other than the subqueries render is refused', async () => {
    const adapterApi = new FreshnessAdapterApiMock();

    const response = await sqlApiLoad(
      adapterApi,
      ['SELECT ?', ['__cube_watermark__:payroll.load']],
      false,
      { watermarks: { 'orders.etl': ['SELECT max(loaded_at) FROM loads', []] } },
    );

    expect(adapterApi.executedQueries).toHaveLength(0);
    expect(JSON.stringify(response)).toContain('The SQL query holds a watermark param no cube query renders');
  });
});

describe('preAggregationMatch', () => {
  // cubesql asks which cube queries a Cube Store rollup would serve before it plans
  // SQL over them; the answer is `external` of a match-only compile of each query
  async function preAggregationMatch(getSql: (query: any, options: any) => Promise<any>, queries: any[]) {
    const matchCompilerApi = jest.fn().mockImplementation(async () => ({
      ...(await compilerApi()),
      getSql,
    }));
    const apiGateway = new ApiGateway('secret', matchCompilerApi, async () => new AdapterApiMock(), testLogger, {
      standalone: true,
      dataSourceStorage: new DataSourceStorageMock(),
      basePath: '/cubejs-api',
      refreshScheduler: {},
    });

    let response: any;
    await apiGateway.preAggregationMatch({
      queries,
      context: {
        requestId: 'pre-aggregation-match-test',
        securityContext: {},
      } as any,
      res: (r: any) => {
        response = r;
      },
    });

    return response;
  }

  test('answers per query from a match-only compile with externals allowed', async () => {
    const getSql = jest.fn(async (query: any, options: any) => ({
      external: query.measures.includes('Foo.bar'),
      sql: options?.preAggregationsOnly ? null : ['SELECT 1', []],
      preAggregations: [],
      dataSource: 'default',
      order: [],
    }));

    const response = await preAggregationMatch(getSql, [
      { measures: ['Foo.bar'] },
      { measures: ['Foo.baz'] },
    ]);

    expect(response).toEqual({ matches: [true, false] });
    expect(getSql).toHaveBeenCalledTimes(2);

    for (const [query, options] of getSql.mock.calls) {
      expect(query.disableExternalPreAggregations).toBe(false);
      expect(options).toEqual({ preAggregationsOnly: true });
    }
  });

  // The pushed-down SQL can't swap in the query without rollups outside the build range
  test('a rollup that falls back to the source outside its build range serves no pushed-down SQL', async () => {
    const getSql = jest.fn(async (query: any) => ({
      external: true,
      sql: null,
      preAggregations: [{
        tableName: 'foo_rollup',
        fallbackToSourceOutsideBuildRange: query.measures.includes('Foo.bar'),
      }],
      dataSource: 'default',
      order: [],
    }));

    const response = await preAggregationMatch(getSql, [
      { measures: ['Foo.bar'] },
      { measures: ['Foo.baz'] },
    ]);

    expect(response).toEqual({ matches: [false, true] });
  });
});
