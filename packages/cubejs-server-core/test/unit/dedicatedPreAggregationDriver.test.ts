import type { BaseDriver, DriverFactoryByDataSource } from '@cubejs-backend/query-orchestrator';

import { CubejsServerCore } from '../../src';
import { OrchestratorApi, OrchestratorApiOptions } from '../../src/core/OrchestratorApi';
import type { DriverContext } from '../../src/core/types';

class TestServerCore extends CubejsServerCore {
  public driverByDataSource: DriverFactoryByDataSource | undefined;

  public readonly driverContexts: DriverContext[] = [];

  protected createOrchestratorApi(getDriver: DriverFactoryByDataSource, options: OrchestratorApiOptions): OrchestratorApi {
    this.driverByDataSource = getDriver;

    return super.createOrchestratorApi(getDriver, options);
  }

  public async resolveDriver(context: DriverContext): Promise<BaseDriver> {
    this.driverContexts.push(context);

    return <any>{
      testConnection: async (): Promise<void> => undefined,
      release: async (): Promise<void> => undefined,
    };
  }
}

const context = {
  requestId: 'request',
  authInfo: null,
  securityContext: null,
} as any;

describe('Dedicated pre-aggregation driver', () => {
  const cores: TestServerCore[] = [];

  // Change process.env in place: getEnv keeps a reference to the original object.
  const originalCubeEnv = Object.fromEntries(
    Object.entries(process.env).filter(([key]) => key.startsWith('CUBEJS_'))
  );

  function resetCubeEnv(env: NodeJS.ProcessEnv = {}) {
    Object.keys(process.env)
      .filter((key) => key.startsWith('CUBEJS_'))
      .forEach((key) => delete process.env[key]);
    Object.assign(process.env, env);
  }

  async function getDrivers(env: Record<string, string>) {
    resetCubeEnv({ CUBEJS_DB_TYPE: 'postgres', ...env });

    // No driverFactory option: a custom driverFactory always takes precedence over the env vars.
    const core = new TestServerCore(<any>{ apiSecret: 'secret' });
    cores.push(core);

    await core.getOrchestratorApi(context);

    const queryDriver = await core.driverByDataSource!('default', false);
    const preAggregationsDriver = await core.driverByDataSource!('default', true);

    return {
      queryDriver,
      preAggregationsDriver,
      resolvedFor: core.driverContexts.map(c => c.preAggregations),
    };
  }

  afterEach(async () => {
    await Promise.all(cores.splice(0).map(core => core.releaseConnections()));

    resetCubeEnv(originalCubeEnv);
  });

  test('builds share the query connection when no PRE_AGGREGATIONS var is set', async () => {
    const { queryDriver, preAggregationsDriver, resolvedFor } = await getDrivers({});

    expect(preAggregationsDriver).toBe(queryDriver);
    expect(resolvedFor).toEqual([false]);
  });

  test('CUBEJS_PRE_AGGREGATIONS_ORCHESTRATOR_ID_FROM_ROUTER does not open a dedicated connection', async () => {
    const { queryDriver, preAggregationsDriver, resolvedFor } = await getDrivers({
      CUBEJS_PRE_AGGREGATIONS_ORCHESTRATOR_ID_FROM_ROUTER: 'true',
    });

    expect(preAggregationsDriver).toBe(queryDriver);
    expect(resolvedFor).toEqual([false]);
  });

  test('a PRE_AGGREGATIONS connection var opens a dedicated connection', async () => {
    const { queryDriver, preAggregationsDriver, resolvedFor } = await getDrivers({
      CUBEJS_PRE_AGGREGATIONS_ORCHESTRATOR_ID_FROM_ROUTER: 'true',
      CUBEJS_PRE_AGGREGATIONS_DB_HOST: 'preagg-host',
    });

    expect(preAggregationsDriver).not.toBe(queryDriver);
    expect(resolvedFor).toEqual([false, true]);
  });
});
