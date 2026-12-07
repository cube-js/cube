/* globals describe, test, expect, afterEach */

// https://github.com/cube-js/cube/issues/10315
// When driverFactory returns driver instances in a multi-data-source setup, the dbType
// (and therefore the SQL dialect) of every data source falls back to the global
// CUBEJS_DB_TYPE. The decorated CUBEJS_DS_<NAME>_DB_TYPE variable is ignored, so a
// Postgres data source gets MySQL SQL when the default data source is MySQL.

import { BaseDriver } from '@cubejs-backend/query-orchestrator';
import type { DriverContext } from '../../src/core/types';
import { CubejsServerCore } from '../../src/core/server';

class MockDriver extends BaseDriver {
  public async testConnection() {
    // nothing
  }

  public async release() {
    // nothing
  }

  public async query<R = unknown>(): Promise<R[]> {
    return [];
  }
}

describe('Issue #10315: dbType of driver instances in multi-data-source setup', () => {
  afterEach(() => {
    delete process.env.CUBEJS_DB_TYPE;
    delete process.env.CUBEJS_DATASOURCES;
    delete process.env.CUBEJS_DS_POSTGRES_DB_TYPE;
  });

  test('honours the decorated CUBEJS_DS_<NAME>_DB_TYPE for a non-default data source', async () => {
    process.env.CUBEJS_DB_TYPE = 'mysql';
    process.env.CUBEJS_DATASOURCES = 'default,postgres';
    process.env.CUBEJS_DS_POSTGRES_DB_TYPE = 'postgres';

    const core = new CubejsServerCore({
      apiSecret: 'testApiSecretToSuppressWarning',
      telemetry: false,
      logger: () => undefined,
      driverFactory: () => new MockDriver(),
    });

    const { dbType } = (core as any).options;

    expect(await dbType({ dataSource: 'default' } as DriverContext)).toEqual('mysql');
    // Fails on v1.8.37: returns 'mysql' (the global CUBEJS_DB_TYPE)
    expect(await dbType({ dataSource: 'postgres' } as DriverContext)).toEqual('postgres');
  });
});
