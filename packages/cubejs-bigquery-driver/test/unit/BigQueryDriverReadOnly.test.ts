import { PassThrough, Readable } from 'stream';
import type { BigQuery, Job, QueryRowsResponse } from '@google-cloud/bigquery';
import type { Query } from '@google-cloud/bigquery/build/src/bigquery';

import { BigQueryDriver } from '../../src';

const STREAM = { streamImport: true, highWaterMark: 1000 };

const SQL = 'SELECT status AS orders__status, SUM(amount) AS orders__amount FROM test.orders WHERE amount > ? GROUP BY 1';

const FIELDS = [
  { name: 'orders__status', type: 'STRING' },
  { name: 'orders__amount', type: 'NUMERIC' },
];

class BigQueryDriverOpen extends BigQueryDriver {
  public readonly jobs: Query[] = [];

  public readonly source = new PassThrough({ objectMode: true });

  public readonly job = {
    metadata: { statistics: { query: { schema: { fields: FIELDS } } } },
    getMetadata: jest.fn(async (): Promise<unknown[]> => [{ status: { state: 'RUNNING' } }]),
    cancel: jest.fn(async () => [{}]),
    getQueryResultsStream: jest.fn(() => this.source),
  };

  /**
   * @param realPolling poll the mocked job's status, as the driver does, instead of
   * returning rows at once. pollTimeout is in seconds.
   */
  public constructor(
    options: { readOnly?: boolean, pollTimeout?: number, pollMaxInterval?: number } = {},
    protected readonly realPolling = false,
  ) {
    super({ projectId: 'project', ...options });

    jest.spyOn(this.bigquery, 'createQueryJob').mockImplementation((async (query: Query) => {
      this.jobs.push(query);
      return [this.job as unknown as Job, {}];
    }) as never);
  }

  public get client(): BigQuery {
    return this.bigquery;
  }

  protected override async waitForJobResult(job: Job, options: unknown, withResults: boolean): Promise<QueryRowsResponse> {
    if (this.realPolling) {
      return super.waitForJobResult(job, options, withResults) as Promise<QueryRowsResponse>;
    }
    return [[{ orders__status: 'new', orders__amount: '1.5' }]] as unknown as QueryRowsResponse;
  }
}

describe('BigQueryDriver read-only mode', () => {
  afterEach(() => {
    delete process.env.CUBEJS_DB_BQ_READ_ONLY;
  });

  it('is off by default', () => {
    expect(new BigQueryDriverOpen().readOnly()).toBe(false);
  });

  it('turns on with CUBEJS_DB_BQ_READ_ONLY=true', () => {
    process.env.CUBEJS_DB_BQ_READ_ONLY = 'true';
    expect(new BigQueryDriverOpen().readOnly()).toBe(true);
  });

  it('takes the readOnly option over the environment', () => {
    process.env.CUBEJS_DB_BQ_READ_ONLY = 'false';
    expect(new BigQueryDriverOpen({ readOnly: true }).readOnly()).toBe(true);

    process.env.CUBEJS_DB_BQ_READ_ONLY = 'true';
    expect(new BigQueryDriverOpen({ readOnly: false }).readOnly()).toBe(false);
  });
});

describe('BigQueryDriver.downloadQueryResults', () => {
  async function streamOf(driver: BigQueryDriverOpen): Promise<Readable> {
    const result = await driver.downloadQueryResults(SQL, [0], STREAM);
    if (!('rowStream' in result)) {
      throw new Error('Expected a stream');
    }
    return result.rowStream as Readable;
  }

  it('runs the job, then streams its rows, with types from a dry run, when the target imports streams', async () => {
    const driver = new BigQueryDriverOpen();

    const result = await driver.downloadQueryResults(SQL, [0], STREAM);

    expect(driver.jobs).toHaveLength(2);
    expect(driver.jobs[0]).toMatchObject({ query: SQL, params: [0], dryRun: true });
    expect(driver.jobs[1]).toMatchObject({ query: SQL, params: [0] });
    expect(driver.jobs[1]).not.toHaveProperty('dryRun');
    expect(driver.job.getQueryResultsStream).toHaveBeenCalledWith({ wrapIntegers: true });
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

  it('cancels the job in BigQuery when it runs past the poll timeout', async () => {
    const driver = new BigQueryDriverOpen({ pollTimeout: 0.05, pollMaxInterval: 0.01 }, true);

    await expect(driver.downloadQueryResults(SQL, [0], STREAM)).rejects.toThrow('BigQuery job timeout reached 50ms');
    expect(driver.job.cancel).toHaveBeenCalled();
    expect(driver.job.getQueryResultsStream).not.toHaveBeenCalled();
  });

  it('doesn\'t run the job when the dry run fails', async () => {
    const driver = new BigQueryDriverOpen();
    jest.spyOn(driver.client, 'createQueryJob').mockRejectedValue(new Error('Unrecognized name: amount') as never);

    await expect(driver.downloadQueryResults(SQL, [0], STREAM)).rejects.toThrow('Unrecognized name: amount');
    expect(driver.client.createQueryJob).toHaveBeenCalledTimes(1);
  });

  it('adds a hint when the result is too large', async () => {
    const driver = new BigQueryDriverOpen({ pollTimeout: 0.05, pollMaxInterval: 0.01 }, true);
    driver.job.getMetadata.mockResolvedValue([{
      status: {
        state: 'DONE',
        errorResult: { reason: 'responseTooLarge', message: 'Response too large to return. Consider specifying a destination table in your job configuration.' },
      },
    }]);

    await expect(driver.downloadQueryResults(SQL, [0], STREAM))
      .rejects.toThrow(/Response too large to return\..*Configure an export bucket for this data source/);
    expect(driver.job.getQueryResultsStream).not.toHaveBeenCalled();
  });

  it('passes stream errors on as they are', async () => {
    const driver = new BigQueryDriverOpen();

    const rowStream = await streamOf(driver);
    const failed = new Promise<Error>((resolve) => rowStream.on('error', resolve));
    driver.source.destroy(new Error('Quota exceeded'));

    expect((await failed).message).toBe('Quota exceeded');
  });

  it('stops the results stream when the consumer destroys the returned stream', async () => {
    const driver = new BigQueryDriverOpen();

    const rowStream = await streamOf(driver);
    const closed = new Promise((resolve) => driver.source.on('close', resolve));
    rowStream.destroy();
    await closed;

    expect(driver.source.destroyed).toBe(true);
  });

  it('adds a hint when an in-memory result is too large', async () => {
    class TooLargeDriver extends BigQueryDriverOpen {
      protected override async waitForJobResult(): Promise<QueryRowsResponse> {
        const e = new Error('Response too large to return.');
        // Reading the stack fixes its text, as a library that logs the error would.
        expect(e.stack).toContain('Response too large to return.');
        throw e;
      }
    }

    const error: Error = await new TooLargeDriver().downloadQueryResults(SQL, [0], { highWaterMark: 1000 }).then(() => {
      throw new Error('expected a rejection');
    }, (e) => e);
    expect(error.message).toMatch(/Response too large to return\..*Configure an export bucket/);
    // The loader logs the stack, so the hint has to be there too.
    expect(error.stack).toContain('Configure an export bucket');
  });

  it('adds a hint when a table read back from BigQuery is too large', async () => {
    class TooLargeDriver extends BigQueryDriverOpen {
      protected override async waitForJobResult(): Promise<QueryRowsResponse> {
        throw new Error('Response too large to return.');
      }
    }

    await expect(new TooLargeDriver().downloadTable('schema.table', {}))
      .rejects.toThrow(/Response too large to return\..*Configure an export bucket/);
  });

  it('loads the rows into memory when the target doesn\'t import streams', async () => {
    const driver = new BigQueryDriverOpen();

    const result = await driver.downloadQueryResults(SQL, [0], { highWaterMark: 1000 });

    expect(result).toMatchObject({ rows: [{ orders__status: 'new', orders__amount: '1.5' }] });
    expect(driver.jobs).toHaveLength(1);
    expect(driver.jobs[0]).not.toHaveProperty('dryRun');
    expect(driver.job.getQueryResultsStream).not.toHaveBeenCalled();
  });
});
