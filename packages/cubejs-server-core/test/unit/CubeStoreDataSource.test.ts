import { CubeStoreDriver, SqlDialect } from '@cubejs-backend/cubestore-driver';
import { CubejsServerCore } from '../../src';

/** The Postgres dialect over the connection of `external` */
const expectSharedConnection = (source: any, external: any) => {
  expect(source.connection).toBe(external.connection);
  expect(source.dialect).toEqual(SqlDialect.Postgres);
  expect(external.dialect).toEqual(SqlDialect.Legacy);
};

class TestCore extends CubejsServerCore {
  public dataSourceDriver: any;

  public externalDriver: any;

  protected createOrchestratorApi(getDriver: any, options: any) {
    this.dataSourceDriver = getDriver;
    this.externalDriver = options.externalDriverFactory;
    return super.createOrchestratorApi(getDriver, options);
  }
}

describe('Cube Store data source connection', () => {
  const cores: TestCore[] = [];
  let env: NodeJS.ProcessEnv;
  let testConnection: jest.SpyInstance;
  let release: jest.SpyInstance;

  const createCore = async (options: Record<string, unknown> = {}) => {
    const core = new TestCore(<any>{
      apiSecret: 'secret',
      scheduledRefreshTimer: false,
      driverFactory: () => ({ type: 'cubestore' }),
      externalDbType: 'cubestore',
      externalDriverFactory: () => new CubeStoreDriver({ host: 'pre-aggregations' }),
      cacheAndQueueDriver: 'memory',
      ...options,
    });
    cores.push(core);
    await core.getOrchestratorApi(<any>{ requestId: 'test', securityContext: {} });
    return core;
  };

  beforeEach(() => {
    env = { ...process.env };
    testConnection = jest.spyOn(CubeStoreDriver.prototype, 'testConnection').mockResolvedValue(undefined);
    release = jest.spyOn(CubeStoreDriver.prototype, 'release').mockResolvedValue(undefined);
  });

  afterEach(async () => {
    // `getEnv` holds on to the object, so it can't be replaced
    for (const key of Object.keys(process.env).filter(name => !(name in env))) {
      delete process.env[key];
    }
    Object.assign(process.env, env);
    await Promise.all(cores.splice(0).map(core => core.releaseConnections()));
    jest.restoreAllMocks();
  });

  test('is the one of pre-aggregations by default', async () => {
    const core = await createCore();
    const [source, sourceForPreAggregations, external] = await Promise.all([
      core.dataSourceDriver('default'),
      core.dataSourceDriver('default', true),
      core.externalDriver(),
    ]);

    expectSharedConnection(source, external);
    expectSharedConnection(sourceForPreAggregations, external);
    expect(testConnection).toHaveBeenCalledTimes(1);
  });

  test('passes initSql on to the connection of pre-aggregations', async () => {
    const core = await createCore({ driverFactory: () => ({ type: 'cubestore', initSql: 'SELECT 1' }) });
    const [source, external] = await Promise.all([core.dataSourceDriver('default'), core.externalDriver()]);

    expectSharedConnection(source, external);
    expect(source.initSql).toEqual('SELECT 1');
    expect(external.initSql).toBeUndefined();
  });

  test('is the one of pre-aggregations for the schema of the Playground', async () => {
    const context = <any>{ requestId: 'test', securityContext: {}, dataSource: 'default' };

    expect(await (await createCore()).getDriver(context)).toMatchObject({ baseUrl: 'ws://pre-aggregations:3030' });

    const ownHost = await createCore({ driverFactory: () => ({ type: 'cubestore', host: 'lake' }) });
    expect(await ownHost.getDriver(context)).toMatchObject({ baseUrl: 'ws://lake:3030' });
  });

  test('is its own when driverFactory sets a host', async () => {
    const core = await createCore({ driverFactory: () => ({ type: 'cubestore', host: 'lake', port: 3031 }) });
    const source = await core.dataSourceDriver('default');

    expect(source).not.toBe(await core.externalDriver());
    expect(source.baseUrl).toEqual('ws://lake:3031');
  });

  test('uses the Postgres dialect with a driver that driverFactory creates', async () => {
    const core = await createCore({ driverFactory: () => new CubeStoreDriver({ host: 'lake' }) });

    expect(await core.dataSourceDriver('default')).toMatchObject({ baseUrl: 'ws://lake:3030', dialect: SqlDialect.Postgres });
  });

  test('is its own when only a port is set', async () => {
    const byFactory = await createCore({ driverFactory: () => ({ type: 'cubestore', port: 3031 }) });
    expect((await byFactory.dataSourceDriver('default')).baseUrl).toEqual('ws://127.0.0.1:3031');

    process.env.CUBEJS_DB_TYPE = 'cubestore';
    process.env.CUBEJS_DB_PORT = '3032';
    expect((await (await createCore()).dataSourceDriver('default')).baseUrl).toEqual('ws://127.0.0.1:3032');
  });

  test('is its own when env variables of the data source set a host', async () => {
    process.env.CUBEJS_DATASOURCES = 'default,lake';
    process.env.CUBEJS_DS_LAKE_DB_TYPE = 'cubestore';
    process.env.CUBEJS_DS_LAKE_DB_HOST = 'lake';
    const core = await createCore();
    const external = await core.externalDriver();

    expect((await core.dataSourceDriver('lake')).baseUrl).toEqual('ws://lake:3030');
    expectSharedConnection(await core.dataSourceDriver('default'), external);
  });

  test('ignores a host in env variables whose type is not Cube Store', async () => {
    process.env.CUBEJS_DB_HOST = 'postgres';

    for (const type of ['postgres', undefined]) {
      if (type) {
        process.env.CUBEJS_DB_TYPE = type;
      } else {
        delete process.env.CUBEJS_DB_TYPE;
      }
      const core = await createCore();
      expectSharedConnection(await core.dataSourceDriver('default'), await core.externalDriver());
    }
  });

  test('is its own when pre-aggregations are not in Cube Store', async () => {
    const core = await createCore({ externalDbType: 'postgres' });

    expect(await core.dataSourceDriver('default')).not.toBe(await core.externalDriver());
  });

  test('is retried after a failure, and released once', async () => {
    testConnection.mockRejectedValueOnce(new Error('Not ready'));
    const core = await createCore();

    await expect(core.dataSourceDriver('default')).rejects.toThrow('Not ready');
    expect(release).toHaveBeenCalledTimes(1);
    expectSharedConnection(await core.dataSourceDriver('default'), await core.externalDriver());
  });
});
