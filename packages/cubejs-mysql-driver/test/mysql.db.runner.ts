import { StartedTestContainer } from 'testcontainers';

import { MySqlDriver, MySqlDriverConfiguration } from '../src/MySqlDriver';

export class TestMySqlDriver extends MySqlDriver {
  public get poolSize(): number {
    return this.pool.size;
  }

  /**
   * Sends new connections to another server, as a load-balanced endpoint can.
   */
  public connectTo(c: StartedTestContainer) {
    Object.assign(this.config, { host: c.getHost(), port: c.getMappedPort(3306) });
  }
}

/**
 * Connects to a database that can't tell its hostname.
 */
export class NoHostnameMySqlDriver extends TestMySqlDriver {
  protected override serverHostnameQuery(): string {
    return 'SELECT * FROM performance_schema.no_such_table';
  }
}

export const createDriver = (
  c: StartedTestContainer,
  database: string = 'mysql',
  config: MySqlDriverConfiguration & { maxPoolSize?: number } = {},
  DriverClass: typeof TestMySqlDriver = TestMySqlDriver
) => new DriverClass({
  host: c.getHost(),
  user: 'root',
  password: process.env.TEST_DB_PASSWORD || 'Test1test',
  port: c.getMappedPort(3306),
  database,
  ...config,
});
