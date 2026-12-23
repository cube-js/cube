/**
 * @copyright Cube Dev, Inc.
 * @license Apache-2.0
 * @fileoverview The `BigQueryDriver` and related types declaration.
 */

import {
  getEnv,
  assertDataSource,
  extractRequestUUID,
  pausePromise,
  Required,
} from '@cubejs-backend/shared';
import crypto from 'crypto';
import { pipeline } from 'stream';
import R from 'ramda';
import {
  BigQuery,
  BigQueryOptions,
  Dataset,
  Job,
  QueryRowsResponse,
} from '@google-cloud/bigquery';
import { Bucket, Storage } from '@google-cloud/storage';
import {
  BaseDriver,
  DatabaseStructure,
  DownloadQueryResultsOptions,
  DownloadQueryResultsResult,
  DownloadTableCSVData,
  DriverCapabilities,
  DriverInterface,
  ExternalDriverCompatibilities,
  QueryColumnsResult,
  QueryOptions,
  QuerySchemasResult,
  QueryTablesResult,
  StreamOptions,
  StreamTableData,
  TableCSVData,
  TableMemoryData,
  TableStructure,
  UnloadOptions,
} from '@cubejs-backend/base-driver';
import type { Query } from '@google-cloud/bigquery/build/src/bigquery';

import { HydrationStream, transformRow } from './HydrationStream';

import { version } from '../package.json';

interface BigQueryDriverOptions extends BigQueryOptions {
  readOnly?: boolean
  projectId?: string,
  keyFilename?: string,
  exportBucket?: string,
  location?: string,
  pollTimeout?: number,
  pollMaxInterval?: number,

  /**
   * The export bucket CSV file escape symbol.
   */
  exportBucketCsvEscapeSymbol?: string,
}

type BigQueryDriverOptionsInitialized =
  Required<BigQueryDriverOptions, 'pollTimeout' | 'pollMaxInterval'>;

// BigQuery type mappings for types not in the base DbTypeToGenericType
const BigQueryToGenericType: Record<string, string> = {
  bignumeric: 'decimal',
  bigdecimal: 'decimal',
  decimal: 'decimal'
};

/**
 * BigQuery driver.
 */
export class BigQueryDriver extends BaseDriver implements DriverInterface {
  /**
   * Returns default concurrency value.
   */
  public static getDefaultConcurrency(): number {
    return 10;
  }

  protected readonly options: BigQueryDriverOptionsInitialized;

  protected readonly bigquery: BigQuery;

  protected readonly storage: Storage | null = null;

  protected readonly bucket: Bucket | null = null;

  /**
   * Class constructor.
   */
  public constructor(
    config: BigQueryDriverOptions & {
      /**
       * Data source name.
       */
      dataSource?: string,

      /**
       * Whether this driver is used for pre-aggregations.
       */
      preAggregations?: boolean,

      /**
       * Max pool size value for the [cube]<-->[db] pool.
       */
      maxPoolSize?: number,

      /**
       * Time to wait for a response from a connection after validation
       * request before determining it as not valid. Default - 10000 ms.
       */
      testConnectionTimeout?: number,
    } = {}
  ) {
    super({
      testConnectionTimeout: config.testConnectionTimeout,
    });

    const dataSource =
      config.dataSource ||
      assertDataSource('default');
    const preAggregations = config.preAggregations || false;

    this.options = {
      scopes: [
        'https://www.googleapis.com/auth/bigquery',
        'https://www.googleapis.com/auth/drive',
      ],
      projectId: getEnv('bigqueryProjectId', { dataSource, preAggregations }),
      keyFilename: getEnv('bigqueryKeyFile', { dataSource, preAggregations }),
      credentials: getEnv('bigqueryCredentials', { dataSource, preAggregations })
        ? JSON.parse(
          Buffer.from(
            getEnv('bigqueryCredentials', { dataSource, preAggregations }),
            'base64',
          ).toString('utf8')
        )
        : undefined,
      exportBucket:
        getEnv('dbExportBucket', { dataSource, preAggregations }) ||
        getEnv('bigqueryExportBucket', { dataSource, preAggregations }),
      location: getEnv('bigqueryLocation', { dataSource, preAggregations }),
      ...config,
      readOnly: config.readOnly ?? getEnv('bigqueryReadOnly', { dataSource, preAggregations }),
      pollTimeout: (
        config.pollTimeout ||
        getEnv('dbPollTimeout', { dataSource, preAggregations }) ||
        getEnv('dbQueryTimeout', { dataSource, preAggregations })
      ) * 1000,
      pollMaxInterval: (
        config.pollMaxInterval ||
        getEnv('dbPollMaxInterval', { dataSource, preAggregations })
      ) * 1000,
      exportBucketCsvEscapeSymbol: getEnv('dbExportBucketCsvEscapeSymbol', { dataSource, preAggregations }),
      userAgent: `CubeDev_Cube/${version}`,
    };

    getEnv('dbExportBucketType', {
      dataSource,
      preAggregations,
      supported: ['gcp'],
    });

    this.bigquery = new BigQuery(this.options);
    if (this.options.exportBucket) {
      this.storage = new Storage(this.options);
      this.bucket = this.storage.bucket(this.options.exportBucket);
    }
  }

  /**
   * Returns the configurable driver options
   * Note: It returns the unprefixed option names.
   * In case of using multisources options need to be prefixed manually.
   */
  public static driverEnvVariables() {
    return [
      'CUBEJS_DB_BQ_PROJECT_ID',
      'CUBEJS_DB_BQ_KEY_FILE',
    ];
  }

  public async testConnection() {
    // From the BigQuery Docs:
    // You are not charged for list, get, patch, update and delete calls.
    // Examples include (but are not limited to): listing datasets, updating
    // a dataset's access control list, updating a table's description, or
    // listing user-defined functions in a dataset.
    // @see https://cloud.google.com/bigquery/pricing#free
    // One page of one dataset checks the credentials and the project just as well.
    // Listing them all pages through the whole project: on a large one that takes
    // tens of seconds, and /livez, which runs this test, outlasted its probes.
    await this.bigquery.getDatasets({ maxResults: 1, autoPaginate: false });
  }

  public readOnly() {
    return !!this.options.readOnly;
  }

  public async query<R = unknown>(query: string, values: unknown[], options?: QueryOptions): Promise<R[]> {
    const data = await this.runQueryJob({
      query,
      params: values,
      parameterMode: 'positional',
      useLegacySql: false,
      wrapIntegers: true,
    }, options);

    return <any>(
      data[0] && data[0].map(
        row => transformRow(row)
      )
    );
  }

  protected async loadTablesForDataset(dataset: Dataset) {
    try {
      const result = await dataset.query({
        query: `
        SELECT
          columns.column_name as ${this.quoteIdentifier('column_name')},
          columns.table_name as ${this.quoteIdentifier('table_name')},
          columns.table_schema as ${this.quoteIdentifier('table_schema')},
          columns.data_type as ${this.quoteIdentifier('data_type')}
        FROM INFORMATION_SCHEMA.COLUMNS
      `
      });

      if (result.length) {
        return R.reduce(
          this.informationColumnsSchemaReducer, {}, this.informationColumnsSchemaSorter(result[0])
        );
      }

      return {};
    } catch (e) {
      if ((<any>e).message.includes('Permission bigquery.tables.get denied on table')) {
        return {};
      }

      throw e;
    }
  }

  public async tablesSchema(): Promise<DatabaseStructure> {
    const dataSets = await this.bigquery.getDatasets();
    const dataSetsColumns = await Promise.all(
      dataSets[0].map((dataSet) => this.loadTablesForDataset(dataSet))
    );

    return dataSetsColumns.reduce((prev, current) => Object.assign(prev, current), {});
  }

  public override async getSchemas(): Promise<QuerySchemasResult[]> {
    const dataSets = await this.bigquery.getDatasets();
    return dataSets[0].filter((dataSet) => dataSet.id).map((dataSet) => ({
      schema_name: dataSet.id!,
    }));
  }

  public override async getTablesForSpecificSchemas(schemas: QuerySchemasResult[]): Promise<QueryTablesResult[]> {
    try {
      const allTablePromises = schemas.map(async schema => {
        const tables = await this.getTablesQuery(schema.schema_name);
        return tables
          .filter(table => table.table_name)
          .map(table => ({ schema_name: schema.schema_name, table_name: table.table_name! }));
      });

      const allTables = await Promise.all(allTablePromises);

      return allTables.flat();
    } catch (e) {
      console.error('Error fetching tables for schemas:', e);
      throw e;
    }
  }

  public override async getColumnsForSpecificTables(tables: QueryTablesResult[]): Promise<QueryColumnsResult[]> {
    try {
      const allColumnPromises = tables.map(async table => {
        const tableName = `${table.schema_name}.${table.table_name}`;
        const columns = await this.tableColumnTypes(tableName);
        return columns.map((column: any) => ({
          schema_name: table.schema_name,
          table_name: table.table_name,
          data_type: column.type,
          column_name: column.name,
        }));
      });

      const allColumns = await Promise.all(allColumnPromises);

      return allColumns.flat();
    } catch (e) {
      console.error('Error fetching columns for tables:', e);
      throw e;
    }
  }

  public async getTablesQuery(schemaName: string) {
    try {
      const dataSet = await this.bigquery.dataset(schemaName);
      if (!dataSet) {
        return [];
      }
      const [tables] = await this.bigquery.dataset(schemaName).getTables();
      return tables.map(t => ({ table_name: t.id }));
    } catch (e) {
      if ((<any>e).toString().indexOf('Not found')) {
        return [];
      }
      throw e;
    }
  }

  public async tableColumnTypes(table: string) {
    const [schema, name] = table.split('.');
    const [bigQueryTable] = await this.bigquery.dataset(schema).table(name).getMetadata();
    return this.toColumnTypes(bigQueryTable.schema.fields);
  }

  protected toColumnTypes(fields: { name: string, type: string }[]): TableStructure {
    return fields.map((c) => {
      // BigQuery NUMERIC is always (38, 9), BIGNUMERIC is (76, 38)
      // https://cloud.google.com/bigquery/docs/reference/standard-sql/data-types#decimal_types
      if (c.type === 'NUMERIC' || c.type === 'DECIMAL') {
        return { name: c.name, type: this.toGenericType(c.type, 38, 9) };
      }
      if (c.type === 'BIGNUMERIC' || c.type === 'BIGDECIMAL') {
        return { name: c.name, type: this.toGenericType(c.type, 76, 38) };
      }
      return { name: c.name, type: this.toGenericType(c.type) };
    });
  }

  /**
   * Column types of a query's result, from a dry run: BigQuery reads no data and bills nothing for it.
   */
  protected async dryRunColumnTypes(sql: string, params: unknown[]): Promise<TableStructure> {
    const [job] = await this.bigquery.createQueryJob({
      query: sql,
      params,
      parameterMode: 'positional',
      useLegacySql: false,
      dryRun: true,
    });

    const fields = job.metadata?.statistics?.query?.schema?.fields;
    if (!fields) {
      throw new Error('BigQuery dry run returned no result schema');
    }

    return this.toColumnTypes(fields);
  }

  public async createSchemaIfNotExists(schemaName: string): Promise<void> {
    await this.bigquery.dataset(schemaName).get({ autoCreate: true });
  }

  public async isUnloadSupported() {
    return this.bucket !== null;
  }

  public async stream(
    query: string,
    values: unknown[],
    options?: StreamOptions
  ): Promise<StreamTableData> {
    const labels = this.buildQueryLabels(options);
    const stream = await this.bigquery.createQueryStream({
      query,
      params: values,
      parameterMode: 'positional',
      useLegacySql: false,
      wrapIntegers: true,
      ...(labels ? { labels } : {}),
    });

    const rowStream = new HydrationStream();

    // Not pipe(): it doesn't forward source errors, so a mid-stream
    // BigQuery error crashed the process (#10875).
    pipeline(stream, rowStream, () => {
      // The error reaches consumers through rowStream's 'error' event
    });

    return {
      rowStream,
    };
  }

  /**
   * Read-only builds into Cube Store come here when there is no export bucket.
   * Stream the rows instead of loading them all into memory, and take the
   * column types from a dry run, which BigQuery doesn't bill.
   */
  public override async downloadQueryResults(
    query: string,
    values: unknown[],
    options: DownloadQueryResultsOptions
  ): Promise<DownloadQueryResultsResult> {
    if (!options.streamImport) {
      try {
        return await super.downloadQueryResults(query, values, options);
      } catch (e) {
        throw this.withResultTooLargeHint(e);
      }
    }

    const types = await this.dryRunColumnTypes(query, values);

    // Run the job under the poll timeout, which cancels it in BigQuery when it
    // runs too long, then stream its results.
    const labels = this.buildQueryLabels(options);
    const [job] = await this.bigquery.createQueryJob({
      query,
      params: values,
      parameterMode: 'positional',
      useLegacySql: false,
      ...(labels ? { labels } : {}),
    });

    try {
      await this.waitForJobResult(job, options, false);
    } catch (e) {
      throw this.withResultTooLargeHint(e);
    }

    const rowStream = new HydrationStream();
    // Not pipe(): pipeline() forwards source errors, and destroying rowStream stops the source.
    pipeline(job.getQueryResultsStream({ wrapIntegers: true }), rowStream, () => {
      // The error reaches consumers through rowStream's 'error' event
    });

    return { rowStream, types };
  }

  /**
   * Builds that write a BigQuery table read it back here when there is no export bucket.
   */
  public override async downloadTable(table: string, options: ExternalDriverCompatibilities): Promise<TableMemoryData> {
    try {
      return await super.downloadTable(table, options);
    } catch (e) {
      throw this.withResultTooLargeHint(e);
    }
  }

  /**
   * Without a destination table, BigQuery caps a query result at 10 GB compressed
   * and fails larger ones with `responseTooLarge`. Only the export bucket avoids the cap.
   */
  protected withResultTooLargeHint<T>(e: T): T {
    const err = e as { message?: string, errors?: { reason?: string }[] } | null;
    const tooLarge = err?.errors?.some((item) => item?.reason === 'responseTooLarge') ||
      /response too large/i.test(err?.message ?? '');
    if (!tooLarge || !(e instanceof Error)) {
      return e;
    }

    const original = e.message;
    e.message = `${original} Without an export bucket, Cube reads the pre-aggregation's result without a ` +
      'destination table, which BigQuery caps at 10 GB compressed. Configure an export bucket for this data ' +
      'source to build it. See "Response too large to return" in the Google BigQuery data source docs.';
    // If something read the stack already, it keeps the old message, and the loader logs the stack.
    if (typeof e.stack === 'string' && e.stack.includes(original)) {
      e.stack = e.stack.replace(original, () => e.message);
    }

    return e;
  }

  public async unload(table: string): Promise<TableCSVData> {
    if (!this.bucket) {
      throw new Error('Unload is not configured');
    }

    const destination = this.bucket.file(`${table}-*.csv.gz`);
    const [schema, tableName] = table.split('.');
    const bigQueryTable = this.bigquery.dataset(schema).table(tableName);
    const [job] = await bigQueryTable.createExtractJob(destination, { format: 'CSV', gzip: true });
    await this.waitForJobResult(job, { table }, false);
    // There is an implementation for extracting and signing urls from S3
    // @see BaseDriver->extractUnloadedFilesFromS3()
    // Please use that if you need. Here is a different flow
    // because bigquery requires storage/bucket object for other things,
    // and there is no need to initiate another one (created in extractUnloadedFilesFromS3()).
    return {
      exportBucketCsvEscapeSymbol: this.options.exportBucketCsvEscapeSymbol,
      csvFile: await this.signedUrls(`${table}-`),
    };
  }

  /**
   * Exports a query's result to the export bucket with `EXPORT DATA`, which writes no table:
   * read-only mode uses it, so building through the bucket needs no write access to BigQuery.
   */
  public async unloadFromQuery(sql: string, params: unknown[], options: UnloadOptions): Promise<DownloadTableCSVData> {
    if (!this.bucket) {
      throw new Error('Unload is not configured');
    }

    const types = await this.dryRunColumnTypes(sql, params);

    // A folder of its own per export: a retried build reuses its prefix, and listing it
    // must not pick up the files an earlier attempt left there
    const folder = `${options.prefix ?? 'unload'}/${crypto.randomUUID()}`;
    const uri = `gs://${this.bucket.name}/${folder}/data-*.csv.gz`;

    await this.runQueryJob({
      query: `EXPORT DATA OPTIONS (
        uri = '${uri}',
        format = 'CSV',
        compression = 'GZIP',
        header = true
      ) AS ${sql}`,
      params,
      parameterMode: 'positional',
      useLegacySql: false,
    }, { requestId: options.requestId }, false);

    return {
      exportBucketCsvEscapeSymbol: this.options.exportBucketCsvEscapeSymbol,
      csvFile: await this.signedUrls(`${folder}/`),
      types,
    };
  }

  protected async signedUrls(prefix: string): Promise<string[]> {
    const [files] = await this.bucket!.getFiles({ prefix });
    return Promise.all(files.map(async file => {
      const [url] = await file.getSignedUrl({
        action: 'read',
        expires: new Date(new Date().getTime() + 60 * 60 * 1000),
      });
      return url;
    }));
  }

  public async loadPreAggregationIntoTable(
    preAggregationTableName: string,
    loadSql: string,
    params: any,
    options: any
  ): Promise<any> {
    const [dataSet, tableName] = preAggregationTableName.split('.');

    const bigQueryQuery: Query = {
      query: loadSql,
      params,
      parameterMode: 'positional',
      destination: this.bigquery.dataset(dataSet).table(tableName),
      createDisposition: 'CREATE_IF_NEEDED',
      useLegacySql: false
    };

    return this.runQueryJob(bigQueryQuery, options, false);
  }

  protected async awaitForJobStatus(job: Job, options: any, withResults: boolean) {
    const [result] = await job.getMetadata();

    if (result.status && result.status.state === 'DONE') {
      if (result.status.errorResult) {
        throw new Error(
          result.status.errorResult.message ?
            result.status.errorResult.message :
            JSON.stringify(result.status.errorResult)
        );
      }
      this.reportQueryUsage(result.statistics, options);
    } else {
      return null;
    }

    return withResults ? job.getQueryResults({ wrapIntegers: true }) : true;
  }

  /**
   * @see https://cloud.google.com/bigquery/docs/labels-intro#requirements
   */
  protected buildQueryLabels(options?: QueryOptions): { [k: string]: string } | undefined {
    const requestId = options?.requestId;
    if (!requestId) {
      return undefined;
    }

    const queryUuid = extractRequestUUID(String(requestId));

    const value = queryUuid.toLowerCase().replace(/[^a-z0-9_-]/g, '_').slice(0, 63);
    if (!value) {
      return undefined;
    }

    return { cube_request_id: value };
  }

  protected async runQueryJob<T = QueryRowsResponse>(
    bigQueryQuery: Query,
    options: any,
    withResults: boolean = true
  ): Promise<T> {
    const labels = this.buildQueryLabels(options);
    const jobRequest: Query = labels
      ? { ...bigQueryQuery, labels: { ...bigQueryQuery.labels, ...labels } }
      : bigQueryQuery;
    const [job] = await this.bigquery.createQueryJob(jobRequest);

    return <any> this.waitForJobResult(job, options, withResults);
  }

  protected async waitForJobResult(job: Job, options: any, withResults: boolean) {
    const startedTime = Date.now();

    for (let i = 0; Date.now() - startedTime <= this.options.pollTimeout; i++) {
      const result = await this.awaitForJobStatus(job, options, withResults);
      if (result) {
        return result;
      }

      await pausePromise(
        Math.min(this.options.pollMaxInterval, 200 * i),
      );
    }

    await job.cancel();

    throw new Error(
      `BigQuery job timeout reached ${this.options.pollTimeout}ms`,
    );
  }

  public quoteIdentifier(identifier: string) {
    const nestedFields = identifier.split('.');
    return nestedFields.map(name => {
      if (name.match(/^[a-z0-9_]+$/)) {
        return name;
      }
      return `\`${identifier}\``;
    }).join('.');
  }

  public capabilities(): DriverCapabilities {
    return {
      incrementalSchemaLoading: true,
    };
  }

  protected override toGenericType(columnType: string, precision?: number | null, scale?: number | null): string {
    const mappedType = BigQueryToGenericType[columnType.toLowerCase()] || columnType;
    return super.toGenericType(mappedType, precision, scale);
  }
}
