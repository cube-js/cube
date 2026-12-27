import { PostgresDBRunner } from '@cubejs-backend/testing-shared';
import { StartedTestContainer } from 'testcontainers';
import { PostgresDriver, PgClient, PgClientConfig } from '../src';

// https://github.com/cube-js/cube/issues/14697
class CountingPostgresDriver extends PostgresDriver {
  public attempts = 0;

  protected async createConnection(poolConfig: PgClientConfig, poolName: string): Promise<PgClient> {
    this.attempts++;
    return super.createConnection(poolConfig, poolName);
  }
}

describe('PostgresDriver: refused login', () => {
  let container: StartedTestContainer;

  jest.setTimeout(2 * 60 * 1000);

  beforeAll(async () => {
    container = await PostgresDBRunner.startContainer({ volumes: [] });
  });

  afterAll(async () => {
    await container.stop();
  });

  test('backs off between failed logins and reports the reason', async () => {
    const driver = new CountingPostgresDriver({
      host: container.getHost(),
      port: container.getMappedPort(5432),
      user: 'no_such_role',
      password: 'x',
      database: 'test',
      acquireTimeoutMillis: 5000,
    });

    let error: any;

    try {
      await driver.query('SELECT 1', []);
    } catch (e) {
      error = e;
    }

    await driver.release();

    expect(error).toBeDefined();
    // The timeout must say why no connection could be created
    expect(error.message).toMatch(/no_such_role/);
    // A single query must not hammer the database with logins: with an exponential
    // back-off (0.1s doubling up to 5s) there are about 7 attempts in 5 seconds.
    expect(driver.attempts).toBeLessThan(20);
  });
});
