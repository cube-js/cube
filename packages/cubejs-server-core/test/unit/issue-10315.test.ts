import type { BaseDriver } from '@cubejs-backend/query-orchestrator';
import type { DriverContext, ServerCoreInitializedOptions } from '../../src/core/types';
import { CubejsServerCore } from '../../src/core/server';

// https://github.com/cube-js/cube/issues/10315
// With a driverFactory that returns driver instances, the db type (and hence
// the SQL dialect) of every data source is taken from the global
// CUBEJS_DB_TYPE. A non-default Postgres data source next to a default MySQL
// one gets MySQL SQL (backticks, CONVERT_TZ, DATE_FORMAT), even when the
// decorated CUBEJS_DS_POSTGRES_DB_TYPE=postgres is set.
class CubejsServerCoreExposed extends CubejsServerCore {
  public declare options: ServerCoreInitializedOptions;

  public startScheduledRefreshTimer(): null {
    return null;
  }
}

// Stand-ins for MySqlDriver / PostgresDriver instances: isDriver() recognises
// any class with an ancestor named `BaseDriver`.
class FakeBase {
  public async testConnection(): Promise<void> {
    return undefined;
  }
}
Object.defineProperty(FakeBase, 'name', { value: 'BaseDriver' });

class FakeDriver extends FakeBase {
  public constructor(public readonly kind: string) {
    super();
  }
}

describe('Issue 10315: per data source db type with driver instances', () => {
  const env = { ...process.env };

  afterEach(() => {
    process.env = { ...env };
  });

  test('decorated CUBEJS_DS_<NAME>_DB_TYPE is honoured for a non-default data source', async () => {
    process.env.CUBEJS_DB_TYPE = 'mysql';
    process.env.CUBEJS_DATASOURCES = 'default,postgres';
    process.env.CUBEJS_DS_POSTGRES_DB_TYPE = 'postgres';

    const core = new CubejsServerCoreExposed({
      apiSecret: 'secret',
      telemetry: false,
      logger: () => undefined,
      driverFactory: ({ dataSource }) => new FakeDriver(dataSource) as unknown as BaseDriver,
    });

    expect(await core.options.dbType({ dataSource: 'default' } as DriverContext)).toEqual('mysql');
    expect(await core.options.dbType({ dataSource: 'postgres' } as DriverContext)).toEqual('postgres');
  });
});
