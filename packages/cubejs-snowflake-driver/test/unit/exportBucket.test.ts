import { Readable } from 'stream';
import {
  afterEach, beforeEach, describe, expect, test, vi
} from 'vitest';
import type { Connection, StatementOption } from 'snowflake-sdk';

import { SnowflakeDriver } from '../../src/SnowflakeDriver';

type GoogleStorageClientConfig = { credentials: any };

// Records the SQL sent to Snowflake and the GCS reads instead of talking to either.
class TestSnowflakeDriver extends SnowflakeDriver {
  public statements: string[] = [];

  public exportBucket() {
    return this.config.exportBucket;
  }

  public gcsReads: { gcsConfig: GoogleStorageClientConfig, bucketName: string, tableName: string }[] = [];

  protected override async getConnection(): Promise<Connection> {
    return <Connection>(<unknown>{
      execute: (options: StatementOption) => {
        this.statements.push(options.sqlText);
        const stmt = { getColumns: () => [], streamRows: () => Readable.from([]) };
        const rows = options.sqlText.includes('COPY INTO') ? [{ rows_unloaded: '1' }] : [];
        options.complete?.(<any>undefined, <any>stmt, rows);
        return stmt;
      },
    });
  }

  protected override async extractFilesFromGCS(
    gcsConfig: GoogleStorageClientConfig,
    bucketName: string,
    tableName: string
  ): Promise<string[]> {
    this.gcsReads.push({ gcsConfig, bucketName, tableName });
    return ['https://storage.googleapis.com/signed'];
  }
}

const GCS_ENV = {
  CUBEJS_DB_EXPORT_BUCKET_TYPE: 'gcs',
  CUBEJS_DB_EXPORT_BUCKET: 'gs://my-bucket/prefix',
  CUBEJS_DB_EXPORT_INTEGRATION: 'gcs_int',
};

describe('GCS export bucket', () => {
  // vi.stubEnv() mutates `process.env` in place, which the env reader requires.
  beforeEach(() => {
    Object.entries(GCS_ENV).forEach(([key, value]) => vi.stubEnv(key, value));
    vi.stubEnv('CUBEJS_DB_EXPORT_GCS_CREDENTIALS', undefined);
  });

  afterEach(() => {
    vi.unstubAllEnvs();
  });

  test('works without a service account key, reading with the default credentials', async () => {
    const driver = new TestSnowflakeDriver();
    const result = await driver.unload('schema.table', { maxFileSize: 64 });

    expect(driver.exportBucket()).not.toHaveProperty('credentials');
    const copy = driver.statements.find((sql) => sql.includes('COPY INTO'));
    expect(copy).toContain('COPY INTO \'gcs://my-bucket/prefix/schema.table/\'');
    expect(copy).toContain('STORAGE_INTEGRATION = gcs_int');
    expect(driver.gcsReads).toEqual([
      { gcsConfig: { credentials: undefined }, bucketName: 'my-bucket', tableName: 'prefix/schema.table' },
    ]);
    expect(result.csvFile).toEqual(['https://storage.googleapis.com/signed']);
  });

  test('reads with the service account key when it is set', async () => {
    vi.stubEnv('CUBEJS_DB_EXPORT_GCS_CREDENTIALS', Buffer.from('{"project_id":"p"}').toString('base64'));

    const driver = new TestSnowflakeDriver();
    await driver.unload('schema.table', { maxFileSize: 64 });

    expect(driver.gcsReads.map((r) => r.gcsConfig)).toEqual([{ credentials: { project_id: 'p' } }]);
  });

  test.each([
    ['CUBEJS_DB_EXPORT_INTEGRATION', 'integrationName'],
    ['CUBEJS_DB_EXPORT_BUCKET', 'bucketName'],
  ])('requires %s', (envVar, key) => {
    vi.stubEnv(envVar, undefined);

    expect(() => new TestSnowflakeDriver()).toThrow(
      `Unsupported configuration exportBucket, some configuration keys are empty: ${key}`
    );
  });
});
