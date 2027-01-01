import { StartedTestContainer } from 'testcontainers';

import { MySqlDriver, MySqlDriverConfiguration } from '../src/MySqlDriver';

export class TestMySqlDriver extends MySqlDriver {
  public get poolSize(): number {
    return this.pool.size;
  }
}

export const createDriver = (
  c: StartedTestContainer,
  database: string = 'mysql',
  config: MySqlDriverConfiguration & { maxPoolSize?: number } = {}
) => new TestMySqlDriver({
  host: c.getHost(),
  user: 'root',
  password: process.env.TEST_DB_PASSWORD || 'Test1test',
  port: c.getMappedPort(3306),
  database,
  ...config,
});
