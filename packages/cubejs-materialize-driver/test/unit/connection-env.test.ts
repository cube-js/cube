import type { PgClient, PgClientConfig } from '@cubejs-backend/postgres-driver';

import { MaterializeDriver } from '../../src';

function fakeClient() {
  const queries: string[] = [];
  const client = {
    query: async (sql: string) => {
      queries.push(sql);
      return { rows: [], rowCount: 0 };
    },
    end: async () => undefined,
  } as unknown as PgClient;

  return { client, queries };
}

class TestMaterializeDriver extends MaterializeDriver {
  public poolConfig: PgClientConfig | undefined;

  protected override async createConnection(poolConfig: PgClientConfig): Promise<PgClient> {
    this.poolConfig = poolConfig;
    return fakeClient().client;
  }

  public override async prepareConnection(conn: PgClient) {
    return super.prepareConnection(conn);
  }
}

// What a connection of this driver gets: the pool's `ssl` value and the
// statements it runs before a query.
async function connect(options: ConstructorParameters<typeof MaterializeDriver>[0] = {}) {
  const driver = new TestMaterializeDriver(options);

  try {
    await driver.testConnection();
    const { client, queries } = fakeClient();
    await driver.prepareConnection(client);

    return {
      ssl: driver.poolConfig?.ssl,
      cluster: queries.filter((q) => q.startsWith('SET CLUSTER')),
    };
  } finally {
    await driver.release();
  }
}

describe('MaterializeDriver connection environment variables', () => {
  // env-var keeps a reference to process.env, so edit it in place rather than replacing it
  const originalEnv = { ...process.env };

  function resetEnv(to: NodeJS.ProcessEnv = {}) {
    for (const key of Object.keys(process.env)) {
      if (key.startsWith('CUBEJS_')) {
        delete process.env[key];
      }
    }

    for (const [key, value] of Object.entries(to)) {
      if (key.startsWith('CUBEJS_')) {
        process.env[key] = value;
      }
    }
  }

  beforeEach(() => resetEnv());

  afterAll(() => resetEnv(originalEnv));

  describe('single data source', () => {
    test('connects over SSL and keeps the default cluster when nothing is set', async () => {
      expect(await connect()).toEqual({ ssl: true, cluster: [] });
    });

    test('reads CUBEJS_DB_SSL and CUBEJS_DB_MATERIALIZE_CLUSTER', async () => {
      process.env.CUBEJS_DB_SSL = 'false';
      process.env.CUBEJS_DB_MATERIALIZE_CLUSTER = 'analytics';

      expect(await connect()).toEqual({ ssl: false, cluster: ['SET CLUSTER TO analytics'] });
    });

    test('verifies the certificate when CUBEJS_DB_SSL is true', async () => {
      process.env.CUBEJS_DB_SSL = 'true';

      expect(await connect()).toEqual({ ssl: { rejectUnauthorized: true }, cluster: [] });
    });

    test('keeps an explicit ssl option when CUBEJS_DB_SSL is unset', async () => {
      expect(await connect({ ssl: false })).toEqual({ ssl: false, cluster: [] });
    });

    test('the cluster option wins over CUBEJS_DB_MATERIALIZE_CLUSTER', async () => {
      process.env.CUBEJS_DB_MATERIALIZE_CLUSTER = 'analytics';

      expect(await connect({ cluster: 'reporting' })).toEqual({ ssl: true, cluster: ['SET CLUSTER TO reporting'] });
    });
  });

  describe('multiple data sources', () => {
    beforeEach(() => {
      process.env.CUBEJS_DATASOURCES = 'default,mz';
      // The default data source's values, which a named source must not take
      process.env.CUBEJS_DB_SSL = 'true';
      process.env.CUBEJS_DB_MATERIALIZE_CLUSTER = 'default_cluster';
    });

    test('a named data source reads its prefixed variables', async () => {
      process.env.CUBEJS_DS_MZ_DB_SSL = 'false';
      process.env.CUBEJS_DS_MZ_DB_MATERIALIZE_CLUSTER = 'analytics';

      expect(await connect({ dataSource: 'mz' })).toEqual({ ssl: false, cluster: ['SET CLUSTER TO analytics'] });
    });

    test('a named data source verifies the certificate when its SSL variable is true', async () => {
      process.env.CUBEJS_DB_SSL = 'false';
      process.env.CUBEJS_DS_MZ_DB_SSL = 'true';

      expect(await connect({ dataSource: 'mz' })).toEqual({
        ssl: { rejectUnauthorized: true },
        cluster: [],
      });
    });

    test('a named data source with nothing set uses the Materialize defaults', async () => {
      process.env.CUBEJS_DB_SSL = 'false';

      expect(await connect({ dataSource: 'mz' })).toEqual({ ssl: true, cluster: [] });
    });

    test('the default data source keeps reading the unprefixed variables', async () => {
      process.env.CUBEJS_DS_MZ_DB_SSL = 'false';
      process.env.CUBEJS_DS_MZ_DB_MATERIALIZE_CLUSTER = 'analytics';

      expect(await connect({ dataSource: 'default' })).toEqual({
        ssl: { rejectUnauthorized: true },
        cluster: ['SET CLUSTER TO default_cluster'],
      });
    });

    test('a dedicated pre-aggregation connection reads the PRE_AGGREGATIONS variables', async () => {
      process.env.CUBEJS_DS_MZ_DB_SSL = 'true';
      process.env.CUBEJS_DS_MZ_DB_MATERIALIZE_CLUSTER = 'analytics';
      process.env.CUBEJS_DS_MZ_PRE_AGGREGATIONS_DB_SSL = 'false';
      process.env.CUBEJS_DS_MZ_PRE_AGGREGATIONS_DB_MATERIALIZE_CLUSTER = 'preaggs';

      expect(await connect({ dataSource: 'mz', preAggregations: true })).toEqual({
        ssl: false,
        cluster: ['SET CLUSTER TO preaggs'],
      });
    });
  });
});
