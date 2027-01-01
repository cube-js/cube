import { StartedTestContainer } from 'testcontainers';

import { MySqlDriver, MySqlDriverConfiguration } from '../src/MySqlDriver';

export const createDriver = (
  c: StartedTestContainer,
  database: string = 'mysql',
  config: MySqlDriverConfiguration & { maxPoolSize?: number } = {}
) => new MySqlDriver({
  host: c.getHost(),
  user: 'root',
  password: process.env.TEST_DB_PASSWORD || 'Test1test',
  port: c.getMappedPort(3306),
  database,
  ...config,
});
