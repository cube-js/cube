import { CubejsServerCore } from '../../src';

const cores: CubejsServerCore[] = [];

const logger = jest.fn();

function createServerCore(options: Record<string, unknown> = {}) {
  const core = new CubejsServerCore(<any>{
    apiSecret: 'secret',
    logger,
    driverFactory: () => <any>({ type: 'postgres' }),
    repositoryFactory: () => ({
      localPath: () => __dirname,
      dataSchemaFiles: async () => [{
        fileName: 'orders.js',
        content: 'cube(\'orders\', { sql_table: \'orders\', measures: { count: { type: \'count\' } } });',
      }],
    }),
    ...options,
  });

  cores.push(core);

  return core;
}

const contextOf = (requestId: string, securityContext: unknown = null) => (
  { requestId, authInfo: null, securityContext } as any
);

const startedCompiles = () => logger.mock.calls
  .filter(([message]) => message === 'Compiling schema' || message === 'Recompiling schema');

describe('CubejsServerCore.getCompilerApi', () => {
  afterEach(async () => {
    await Promise.all(cores.splice(0).map((core) => core.shutdown()));
    logger.mockClear();
  });

  it('compiles the model once for parallel first requests', async () => {
    const core = createServerCore();

    const apis = await Promise.all(Array.from({ length: 5 }, async (_, i) => {
      const api = await core.getCompilerApi(contextOf(`request-${i}`));
      await api.getCompilers({ requestId: `request-${i}` });
      return api;
    }));

    expect(new Set(apis).size).toBe(1);
    expect(startedCompiles()).toHaveLength(1);
  });

  it('shares the instance when the schema name takes longer for some requests', async () => {
    const core = createServerCore({
      preAggregationsSchema: async ({ securityContext }: any) => {
        await new Promise(resolve => { setTimeout(resolve, securityContext.delay); });
        return 'pre_aggregations';
      },
    });

    const apis = await Promise.all([20, 0, 10].map(
      (delay) => core.getCompilerApi(contextOf(`request-${delay}`, { delay }))
    ));

    expect(new Set(apis).size).toBe(1);
  });

  it('keeps an instance per app', async () => {
    const core = createServerCore({
      contextToAppId: ({ securityContext }: any) => `APP_${securityContext.tenant}`,
    });

    const apis = await Promise.all(['a', 'b', 'a', 'b'].map(
      (tenant, i) => core.getCompilerApi(contextOf(`request-${i}`, { tenant }))
    ));

    expect(apis[2]).toBe(apis[0]);
    expect(apis[3]).toBe(apis[1]);
    expect(apis[1]).not.toBe(apis[0]);
  });
});
