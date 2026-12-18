import { PassThrough, Readable } from 'stream';
import type { BigQuery, Job, QueryRowsResponse } from '@google-cloud/bigquery';
import type { Query } from '@google-cloud/bigquery/build/src/bigquery';

import { BigQueryDriver } from '../../src';

type QueryStream = ReturnType<BigQuery['createQueryStream']>;

const STREAM = { streamImport: true, highWaterMark: 1000 };

const SQL = 'SELECT status AS orders__status, SUM(amount) AS orders__amount FROM test.orders WHERE amount > ? GROUP BY 1';

class BigQueryDriverOpen extends BigQueryDriver {
  public readonly jobs: Query[] = [];

  public readonly source = new PassThrough({ objectMode: true });

  public constructor(readOnly?: boolean) {
    super({ projectId: 'project', ...(readOnly === undefined ? {} : { readOnly }) });

    jest.spyOn(this.bigquery, 'createQueryJob').mockImplementation((async (options: Query) => {
      this.jobs.push(options);
      const fields = [
        { name: 'orders__status', type: 'STRING' },
        { name: 'orders__amount', type: 'NUMERIC' },
      ];
      return [{ metadata: { statistics: { query: { schema: { fields } } } } } as unknown as Job, {}];
    }) as never);
    jest.spyOn(this.bigquery, 'createQueryStream').mockReturnValue(this.source as unknown as QueryStream);
  }

  public get client(): BigQuery {
    return this.bigquery;
  }

  protected override async waitForJobResult(): Promise<QueryRowsResponse> {
    return [[{ orders__status: 'new', orders__amount: '1.5' }]] as unknown as QueryRowsResponse;
  }
}

describe('BigQueryDriver read-only mode', () => {
  afterEach(() => {
    delete process.env.CUBEJS_DB_BQ_READ_ONLY;
  });

  it('is on by default', () => {
    expect(new BigQueryDriverOpen().readOnly()).toBe(true);
  });

  it('turns off with CUBEJS_DB_BQ_READ_ONLY=false', () => {
    process.env.CUBEJS_DB_BQ_READ_ONLY = 'false';
    expect(new BigQueryDriverOpen().readOnly()).toBe(false);
  });

  it('takes the readOnly option over the environment', () => {
    process.env.CUBEJS_DB_BQ_READ_ONLY = 'false';
    expect(new BigQueryDriverOpen(true).readOnly()).toBe(true);

    process.env.CUBEJS_DB_BQ_READ_ONLY = 'true';
    expect(new BigQueryDriverOpen(false).readOnly()).toBe(false);
  });
});

describe('BigQueryDriver.downloadQueryResults', () => {
  it('streams the rows, with types from a dry run, when the target imports streams', async () => {
    const driver = new BigQueryDriverOpen();

    const result = await driver.downloadQueryResults(SQL, [0], STREAM);

    expect(driver.jobs).toHaveLength(1);
    expect(driver.jobs[0]).toMatchObject({ query: SQL, params: [0], dryRun: true });
    expect(result).toHaveProperty('rowStream');
    expect(result).not.toHaveProperty('rows');
    expect(result.types).toEqual([
      { name: 'orders__status', type: 'text' },
      { name: 'orders__amount', type: 'decimal' },
    ]);

    const rows: unknown[] = [];
    if ('rowStream' in result) {
      result.rowStream.on('data', (row) => rows.push(row));
      const ended = new Promise((resolve) => result.rowStream.on('end', resolve));
      driver.source.end({ orders__status: 'new', orders__amount: '1.5' });
      await ended;
    }
    expect(rows).toEqual([{ orders__status: 'new', orders__amount: '1.5' }]);
  });

  it('doesn\'t start the stream when the dry run fails', async () => {
    const driver = new BigQueryDriverOpen();
    jest.spyOn(driver.client, 'createQueryJob').mockRejectedValue(new Error('Unrecognized name: amount') as never);

    await expect(driver.downloadQueryResults(SQL, [0], STREAM)).rejects.toThrow('Unrecognized name: amount');
    expect(driver.client.createQueryStream).not.toHaveBeenCalled();
  });

  it('adds a hint when a streamed result is too large', async () => {
    const driver = new BigQueryDriverOpen();

    const result = await driver.downloadQueryResults(SQL, [0], STREAM);
    if (!('rowStream' in result)) {
      throw new Error('Expected a stream');
    }

    const failed = new Promise<Error>((resolve) => result.rowStream.on('error', resolve));
    driver.source.destroy(Object.assign(
      new Error('Response too large to return. Consider specifying a destination table in your job configuration.'),
      { errors: [{ reason: 'responseTooLarge' }] }
    ));

    const error = await failed;
    expect(error.message).toContain('Response too large to return');
    expect(error.message).toContain('Configure an export bucket for this data source');
    expect(error.message).toContain('turn read-only mode off for it');
  });

  it('passes other stream errors on as they are', async () => {
    const driver = new BigQueryDriverOpen();

    const result = await driver.downloadQueryResults(SQL, [0], STREAM);
    if (!('rowStream' in result)) {
      throw new Error('Expected a stream');
    }

    const failed = new Promise<Error>((resolve) => result.rowStream.on('error', resolve));
    driver.source.destroy(new Error('Quota exceeded'));

    expect((await failed).message).toBe('Quota exceeded');
  });

  it('stops the BigQuery stream when the consumer destroys the returned stream', async () => {
    const driver = new BigQueryDriverOpen();

    const result = await driver.downloadQueryResults(SQL, [0], STREAM);
    if (!('rowStream' in result)) {
      throw new Error('Expected a stream');
    }

    const closed = new Promise((resolve) => driver.source.on('close', resolve));
    (result.rowStream as Readable).destroy();
    await closed;

    expect(driver.source.destroyed).toBe(true);
  });

  it('adds a hint when an in-memory result is too large', async () => {
    class TooLargeDriver extends BigQueryDriverOpen {
      protected override async waitForJobResult(): Promise<QueryRowsResponse> {
        throw new Error('Response too large to return.');
      }
    }

    await expect(new TooLargeDriver().downloadQueryResults(SQL, [0], { highWaterMark: 1000 }))
      .rejects.toThrow(/Response too large to return\..*turn read-only mode off/);
  });

  it('loads the rows into memory when the target doesn\'t import streams', async () => {
    const driver = new BigQueryDriverOpen();

    const result = await driver.downloadQueryResults(SQL, [0], { highWaterMark: 1000 });

    expect(result).toMatchObject({ rows: [{ orders__status: 'new', orders__amount: '1.5' }] });
    expect(driver.jobs[0]).not.toHaveProperty('dryRun');
    expect(driver.client.createQueryStream).not.toHaveBeenCalled();
  });
});
