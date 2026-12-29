import fetch from 'node-fetch';
import { execSync } from 'child_process';
import { GenericContainer, StartedTestContainer } from 'testcontainers';
import { pausePromise } from '@cubejs-backend/shared';
import { DbRunnerAbstract, DBRunnerContainerOptions } from './db-runner.abstract';
import { startContainerWithRetry } from './start-with-retry';

const ECOM_DUMP_URL = 'https://cube.dev/downloads/ecom-dump-d3-example.sql';
const DOWNLOAD_ATTEMPTS = 3;
const DOWNLOAD_RETRY_DELAY = 1000;
const DOWNLOAD_TIMEOUT = 30 * 1000;

async function downloadWithRetry(url: string): Promise<string> {
  for (let attempt = 1; ; attempt++) {
    try {
      const res = await fetch(url, { timeout: DOWNLOAD_TIMEOUT });
      if (!res.ok) {
        throw new Error(`HTTP ${res.status} ${res.statusText}`);
      }

      return await res.text();
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      if (attempt >= DOWNLOAD_ATTEMPTS) {
        throw new Error(`Can't download ${url} after ${attempt} attempts: ${message}`);
      }

      const backoff = DOWNLOAD_RETRY_DELAY * (2 ** (attempt - 1));
      console.warn(`Download of ${url} failed (attempt ${attempt}/${DOWNLOAD_ATTEMPTS}), retrying in ${backoff}ms: ${message}`);

      await pausePromise(backoff);
    }
  }
}

export class PostgresDBRunner extends DbRunnerAbstract {
  protected static ecomDump: string | undefined;

  public static startContainer(options: DBRunnerContainerOptions) {
    const version = process.env.TEST_PGSQL_VERSION || options.version || '12.22';

    const container = new GenericContainer(`postgres:${version}`)
      .withEnvironment({
        POSTGRES_USER: 'test',
        POSTGRES_DB: 'test',
        POSTGRES_PASSWORD: 'test',
      })
      .withExposedPorts(5432)
      // .withHealthCheck({
      //   test: 'pg_isready -U root -d model_test',
      //   interval: 2 * 1000,
      //   timeout: 500,
      //   retries: 3
      // })
      // .withWaitStrategy(Wait.forHealthCheck())
      // Postgresql do fast shutdown on start for db applying
      .withStartupTimeout(10 * 1000);

    if (options.volumes) {
      const binds = options.volumes.map(v => ({ source: v.source, target: v.target, mode: v.bindMode }));
      container.withBindMounts(binds);
    }

    return startContainerWithRetry(container);
  }

  public static async loadEcom(db: StartedTestContainer) {
    // Suites that start several databases load the same dump into each of them
    PostgresDBRunner.ecomDump ??= await downloadWithRetry(ECOM_DUMP_URL);
    const ecom = PostgresDBRunner.ecomDump;
    const url = `postgresql://test:test@${db.getHost()}:${db.getMappedPort(5432)}/test`;

    // The port opens before PostgreSQL finishes its first start, which restarts the server:
    // wait until it answers, or the dump hits "the database system is starting up"
    for (let attempt = 1; ; attempt++) {
      try {
        execSync(`psql ${url} -c 'SELECT 1'`, { stdio: 'ignore' });
        break;
      } catch (e) {
        if (attempt >= 30) {
          throw e;
        }
        await new Promise((resolve) => setTimeout(resolve, 500));
      }
    }
    execSync(`psql ${url}`, { input: ecom });
  }
}
