import type { Job } from '@google-cloud/bigquery';
import type { Query } from '@google-cloud/bigquery/build/src/bigquery';
import type { File } from '@google-cloud/storage';

import { BigQueryDriver } from '../../src';

const SQL = 'SELECT status AS orders__status, SUM(amount) AS orders__amount FROM test.orders WHERE amount > ? GROUP BY 1';

class BigQueryDriverOpen extends BigQueryDriver {
  public readonly jobs: Query[] = [];

  public readonly listedPrefixes: string[] = [];

  public constructor(exportBucket?: string) {
    super({ projectId: 'project', exportBucket });

    jest.spyOn(this.bigquery, 'createQueryJob').mockImplementation((async (options: Query) => {
      this.jobs.push(options);
      const fields = [
        { name: 'orders__status', type: 'STRING' },
        { name: 'orders__amount', type: 'NUMERIC' },
      ];
      const job = { metadata: options.dryRun ? { statistics: { query: { schema: { fields } } } } : {} };
      return [job as unknown as Job, {}];
    }) as never);

    if (this.bucket) {
      jest.spyOn(this.bucket, 'getFiles').mockImplementation((async (query?: { prefix?: string }) => {
        this.listedPrefixes.push(query?.prefix ?? '');
        const file = { getSignedUrl: async () => [`https://storage.example/${query?.prefix}data-000000000000.csv.gz`] };
        return [[file as unknown as File]];
      }) as never);
    }
  }

  protected override async waitForJobResult(): Promise<true> {
    return true;
  }
}

describe('BigQueryDriver.unloadFromQuery', () => {
  it('exports the query into a folder of its own under the prefix, with a header', async () => {
    const driver = new BigQueryDriverOpen('export-bucket');

    const result = await driver.unloadFromQuery(SQL, [0], {
      maxFileSize: 64,
      prefix: 'prod_pre_aggregations.orders_main_abc',
      requestId: 'd94e2b1a-1c2d-4e5f-8a9b-0c1d2e3f4a5b-span-1',
    });

    const [dryRun, exportJob] = driver.jobs;
    expect(driver.jobs).toHaveLength(2);
    expect(dryRun).toMatchObject({ query: SQL, params: [0], dryRun: true });

    const uri = exportJob.query?.match(/uri = '([^']+)'/)?.[1];
    expect(uri).toMatch(/^gs:\/\/export-bucket\/prod_pre_aggregations\.orders_main_abc\/[0-9a-f-]{36}\/data-\*\.csv\.gz$/);
    expect(exportJob.query).toContain("format = 'CSV'");
    expect(exportJob.query).toContain("compression = 'GZIP'");
    expect(exportJob.query).toContain('header = true');
    expect(exportJob.query?.endsWith(`AS ${SQL}`)).toBe(true);
    expect(exportJob).toMatchObject({ params: [0], parameterMode: 'positional', useLegacySql: false });
    expect(exportJob.labels).toEqual({ cube_request_id: 'd94e2b1a-1c2d-4e5f-8a9b-0c1d2e3f4a5b' });

    // Lists only this export's folder, not files an earlier attempt left under the same prefix
    const folder = uri!.replace('gs://export-bucket/', '').replace('data-*.csv.gz', '');
    expect(driver.listedPrefixes).toEqual([folder]);

    expect(result.csvFile).toEqual([`https://storage.example/${folder}data-000000000000.csv.gz`]);
    expect(result.types).toEqual([
      { name: 'orders__status', type: 'text' },
      { name: 'orders__amount', type: 'decimal' },
    ]);
  });

  it('gives every export a new folder', async () => {
    const driver = new BigQueryDriverOpen('export-bucket');

    await driver.unloadFromQuery(SQL, [0], { maxFileSize: 64, prefix: 'schema.table' });
    await driver.unloadFromQuery(SQL, [0], { maxFileSize: 64, prefix: 'schema.table' });

    expect(driver.listedPrefixes).toHaveLength(2);
    expect(driver.listedPrefixes[0]).not.toEqual(driver.listedPrefixes[1]);
  });

  it('fails without an export bucket', async () => {
    const driver = new BigQueryDriverOpen();

    await expect(driver.unloadFromQuery(SQL, [0], { maxFileSize: 64 })).rejects.toThrow('Unload is not configured');
    expect(driver.jobs).toHaveLength(0);
  });
});
