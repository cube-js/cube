import { pipeline, Writable } from 'stream';
import { createGzip } from 'zlib';
import { createHash, randomUUID } from 'crypto';
import { createReadStream, createWriteStream } from 'fs';
import { resolve as resolvePath } from 'path';
import { unlink } from 'fs-extra';
import tempy from 'tempy';
import csvWriter from 'csv-write-stream';
import {
  BaseDriver,
  CreateTableIndex,
  DatabaseStructure,
  DownloadQueryResultsOptions,
  DownloadQueryResultsResult,
  DownloadTableCSVData,
  DownloadTableMemoryData,
  DriverCapabilities,
  DriverInterface,
  ExternalCreateTableOptions,
  IndexesSQL,
  InformationSchemaColumn,
  QueryColumnsResult,
  QueryOptions,
  QuerySchemasResult,
  QueryTablesResult,
  Row,
  StreamingSourceTableData,
  StreamOptions,
  StreamTableData,
  TableColumnQueryResult,
  TableStructure,
} from '@cubejs-backend/base-driver';
import { AsyncDebounce, escapeStringMySql, formatCubeStore, formatPostgres, getEnv, isVersionGte } from '@cubejs-backend/shared';
import fetch from 'node-fetch';

import { projectFiles, redactUrls, replaceProjectFiles, splitStatements, tableCreatedIfNotExists } from './initSql';
import { ConnectionConfig } from './types';
import { QueryParameter, ServerRequirement, WebSocketConnection, WebSocketQueryOptions } from './WebSocketConnection';
import { QueryResultFormat, SqlDialect } from '../codegen';

const CubeStoreCapabilityMinVersion = {
  queueExclusive: '1.6.22',
  queueExternalId: '1.6.26',
  queueAddAndRetrieve: '1.7.25',
  // QUEUE ADD of an existing item pushes its ORPHANED deadline forward
  queueTouch: '1.8.23',
  sendableParameters: '1.6.38',
  arrowFormat: '1.6.66',
  postgresDialect: '1.8.48',
} satisfies Record<string, string>;
type CubeStoreCapability = keyof typeof CubeStoreCapabilityMinVersion;

/** An older Cube Store ignores the flag and reads the query as `Legacy`. */
const POSTGRES_DIALECT = { feature: 'the Postgres dialect', minVersion: CubeStoreCapabilityMinVersion.postgresDialect };

/**
 * An older Cube Store creates an empty table from `CREATE TABLE ... AS SELECT`. Versions don't tell
 * which ones, as not all branches that releases are made from have it.
 */
const CREATE_TABLE_AS = { feature: 'CREATE TABLE ... AS SELECT', name: 'create_table_as' };

/**
 * The error of a Cube Store where this deployment may not use the engine that runs the statement.
 * The feature is listed there too, because the header belongs to the server. The text is
 * `DISABLED_MESSAGE` in `rust/cubestore/cubestore/src/iceberg/mod.rs`.
 */
const ENGINE_DISABLED_MESSAGE = 'Iceberg tables are not enabled for this deployment';

const GenericTypeToCubeStore: Record<string, string> = {
  string: 'varchar(255)',
  text: 'varchar(255)',
  uuid: 'varchar(64)',
  // Cube Store uses an old version of sql parser which doesn't support timestamp with custom precision, but
  // athena driver (I believe old version) allowed to use it
  'timestamp(3)': 'timestamp',
  // TODO comes from JDBC. We might consider decimal96 here
  bigdecimal: 'decimal'
};

/**
 * Unlike `flat()`, also takes the result of a query, which is iterable but isn't an array.
 */
const concatRows = <T>(results: Iterable<T>[]): T[] => results.flatMap(rows => [...rows]);

/**
 * SQL of a data model may end in semicolons or in a line comment, which must not take the
 * parenthesis with it.
 */
function asSubquery(sql: string) {
  let query = sql.trimEnd();
  while (query.endsWith(';')) {
    query = query.slice(0, -1).trimEnd();
  }
  return `(${query}\n)`;
}

const bytesColumnNames = (types: TableStructure) => types.filter(({ type }) => type === 'bytes').map(({ name }) => name);

/**
 * Bytes come as `0x0102`, but both inserts and CSV imports take them only as `01 02 `
 */
function formatBytesForImport(row: Record<string, unknown>, columns: string[]) {
  for (const name of columns) {
    const value = row[name];
    if (typeof value === 'string') {
      row[name] = value.replace(/^0x/, '').replace(/../g, '$& ');
    }
  }
}

/**
 * Columns keep up to 38 digits, and quotients in the Postgres dialect have more. Same rule as in
 * `CREATE TABLE ... AS SELECT` of Cube Store: digits after the point go first, down to 6.
 */
function storedDecimal(args: string): string {
  const [precision, scale] = args.split(',').map(Number);
  const whole = precision - scale;

  return precision <= 38
    ? `decimal(${precision}, ${scale})`
    : `decimal(38, ${Math.max(38 - whole, Math.min(scale, 6))})`;
}

/**
 * Generic type of a column by its Arrow type, as `arrow_typeof` spells it
 */
function arrowTypeToGenericType(arrowType: string): string {
  const [, name, args] = arrowType.match(/^(\w+)(?:\((.*)\))?$/) || [];

  switch (name) {
    case 'Int8':
    case 'Int16':
    case 'Int32':
    case 'Int64':
    case 'UInt8':
    case 'UInt16':
    case 'UInt32':
    case 'UInt64':
      return 'bigint';
    case 'Float16':
    case 'Float32':
    case 'Float64':
      return 'double';
    case 'Decimal32':
    case 'Decimal64':
    case 'Decimal128':
      return `decimal(${args})`;
    case 'Decimal256':
      return storedDecimal(args);
    case 'Boolean':
      return 'boolean';
    // Cube Store returns dates as timestamps
    case 'Date32':
    case 'Date64':
    case 'Timestamp':
      return 'timestamp';
    case 'Binary':
    case 'LargeBinary':
    case 'BinaryView':
      return 'bytes';
    default:
      return 'text';
  }
}

type Column = {
  type: string;
  name: string;
};

type CreateTableOptions = {
  streamOffset?: string;
  inputFormat?: string
  buildRangeEnd?: string
  uniqueKey?: string
  indexes?: string
  files?: string[]
  aggregations?: string
  selectStatement?: string
  sourceTable?: any
  sealAt?: string
  delimiter?: string
  disableQuoting?: boolean
};

/**
 * Set when Cube creates the driver for a data source, not for pre-aggregations
 */
type DataSourceOptions = {
  dataSource?: string,
  preAggregations?: boolean,
  maxPoolSize?: number,
  testConnectionTimeout?: number,
  /**
   * Statements that run before the first query of the data source, such as `CREATE TABLE IF NOT
   * EXISTS`. `LOCATION 'file://data/orders.csv'` loads a file of the project.
   */
  initSql?: string,
};

type CubeStoreQueryOptions = QueryOptions & {
  sendParameters?: boolean,
  responseFormat?: QueryResultFormat,
  /** Dialect `query` is written in, the one of the driver by default. `Postgres` needs a Cube Store that supports it. */
  dialect?: SqlDialect,
  requirement?: ServerRequirement,
  /** Runs the query without waiting for `initSql`. */
  skipInit?: boolean,
};

export class CubeStoreDriver extends BaseDriver implements DriverInterface {
  protected readonly config: any;

  protected readonly connection: WebSocketConnection;

  protected readonly baseUrl: string;

  /** Names of the Iceberg sources, once they were listed. */
  protected listedSources?: Set<string>;

  /** Dialect of queries that don't name one: `Postgres` for a data source, `Legacy` for pre-aggregations. */
  protected readonly dialect: SqlDialect;

  /** Only runs for a data source. */
  protected readonly initSql?: string;

  protected initialized?: Promise<void>;

  /**
   * Keeps uploads of `initSql` apart from those of other instances that load the same file at the
   * same time: each import deletes its upload.
   */
  protected readonly initUploadId: string = randomUUID();

  /**
   * Whether the env variables of a data source point it to a Cube Store of its own, other than
   * the one that keeps pre-aggregations. The type is checked, as `driverFactory` can return this
   * driver while the variables describe another database.
   */
  public static hasDataSourceConnection(dataSource: string, preAggregations?: boolean): boolean {
    const key = { dataSource, preAggregations };
    return getEnv('dbType', key) === 'cubestore' &&
      !!(getEnv('dbUrl', key) || getEnv('dbHost', key) || getEnv('dbPort', key));
  }

  public constructor(options?: Partial<ConnectionConfig> & DataSourceOptions) {
    super({ testConnectionTimeout: options?.testConnectionTimeout });

    const { initSql, ...connectionOptions } = options ?? {};
    const { dataSource, preAggregations } = connectionOptions;
    const config: Partial<ConnectionConfig> = connectionOptions;

    if (
      dataSource && !config.url && !config.host &&
      CubeStoreDriver.hasDataSourceConnection(dataSource, preAggregations)
    ) {
      config.url = getEnv('dbUrl', { dataSource, preAggregations });
      config.host = getEnv('dbHost', { dataSource, preAggregations });
      config.port = config.port || getEnv('dbPort', { dataSource, preAggregations });
      config.user = config.user || getEnv('dbUser', { dataSource, preAggregations });
      config.password = config.password || getEnv('dbPass', { dataSource, preAggregations });
    }

    this.config = {
      batchingRowSplitCount: getEnv('batchingRowSplitCount'),
      ...config,
      // We use ip here instead of localhost, because Node.js 18 resolve localhost to IPV6 by default
      // https://github.com/node-fetch/node-fetch/issues/1624
      host: config.host || getEnv('cubeStoreHost') || '127.0.0.1',
      port: config.port || getEnv('cubeStorePort') || '3030',
      user: config.user || getEnv('cubeStoreUser'),
      password: config.password || getEnv('cubeStorePass'),
    };
    this.baseUrl = (this.config.url || `ws://${this.config.host}:${this.config.port}/`).replace(/\/ws$/, '/').replace(/\/$/, '');
    this.connection = new WebSocketConnection(`${this.baseUrl}/ws`);
    this.dialect = dataSource ? SqlDialect.Postgres : SqlDialect.Legacy;
    this.initSql = initSql;
  }

  /**
   * This driver as the one of a data source, over the same connection. A view of it rather than a
   * new driver, so that it keeps what a subclass overrides.
   */
  public asDataSource({ initSql = this.initSql }: Pick<DataSourceOptions, 'initSql'> = {}): CubeStoreDriver {
    return this.dialect === SqlDialect.Postgres ? this : Object.create(this, {
      dialect: { value: SqlDialect.Postgres },
      initSql: { value: initSql },
      initialized: { value: undefined, writable: true },
      initUploadId: { value: randomUUID() },
    });
  }

  /**
   * Runs `initSql` once. After a failure, the next query tries again.
   */
  protected async initialize(): Promise<void> {
    if (!this.initSql || this.dialect !== SqlDialect.Postgres) {
      return;
    }
    this.initialized ??= this.runInitSql(this.initSql).catch(e => {
      this.initialized = undefined;
      throw e;
    });
    await this.initialized;
  }

  protected async runInitSql(initSql: string): Promise<void> {
    for (const [i, statement] of splitStatements(initSql).entries()) {
      try {
        await this.runInitStatement(statement);
      } catch (e: any) {
        // Whoever runs a query gets this error, and the statement may have credentials
        throw new Error(`Statement ${i + 1} of initSql failed: ${redactUrls(String(e.message ?? e), statement)}`);
      }
    }
  }

  protected async runInitStatement(statement: string): Promise<void> {
    const created = tableCreatedIfNotExists(statement);

    // Saves the upload of its files. A table is listed only once it has all rows.
    if (created) {
      const [existing] = await this.query(
        'SELECT table_name FROM information_schema.tables WHERE table_schema = $1 AND table_name = $2',
        [created.schema, created.table],
        { skipInit: true }
      );
      if (existing) {
        return;
      }
    }

    const uploads = new Map<string, string>();

    for (const path of projectFiles(statement)) {
      uploads.set(path, await this.initFileName(statement, path));
    }

    for (const [path, fileName] of uploads) {
      await this.uploadTempFile(fileName, resolvePath(path));
    }

    await this.query(
      replaceProjectFiles(statement, path => `temp://${uploads.get(path)}`),
      [],
      { skipInit: true }
    );
  }

  /**
   * The same for the same content in this instance, so that retries of a statement that fails
   * replace its upload: Cube Store deletes uploads only after an import.
   */
  protected async initFileName(statement: string, path: string): Promise<string> {
    const hash = createHash('sha256').update(JSON.stringify([this.initUploadId, statement, path]));

    try {
      for await (const chunk of createReadStream(resolvePath(path))) {
        hash.update(chunk);
      }
    } catch {
      throw new Error(`Can't read the file ${path}`);
    }

    // Cube Store tells compressed files by the name
    return `${hash.digest('hex')}.csv${path.endsWith('.gz') ? '.gz' : ''}`;
  }

  public async hasCapability(capability: CubeStoreCapability): Promise<boolean> {
    const minVersion = CubeStoreCapabilityMinVersion[capability];

    return isVersionGte(await this.connection.getCubeStoreVersion(), minVersion);
  }

  public async testConnection() {
    // Nothing could be queried or fixed in a deployment that isn't ready because of its `initSql`
    await this.query('SELECT 1', [], { skipInit: true });
  }

  public async query<R = any>(query: string, values?: any[], options?: CubeStoreQueryOptions): Promise<R[]> {
    return this.connection.query(...await this.connectionQuery(query, values, options));
  }

  /**
   * Rows have the same values as those of `query`. Cube Store holds the query back while nobody
   * reads the stream, and fails it if that takes longer than its query timeout.
   */
  public async stream(
    query: string,
    values: unknown[],
    { highWaterMark, requestId, forImport }: StreamOptions
  ): Promise<StreamTableData> {
    // Only Arrow results are sent in parts, and that format depends on the version of Cube Store.
    await this.connection.connect();
    const types = forImport ? await this.queryColumnTypes(query, values, { requestId }) : undefined;
    const bytesColumns = bytesColumnNames(types ?? []);
    const connectionQuery = await this.connectionQuery(query, values, { requestId });
    const rowStream = this.connection.queryStream(
      ...connectionQuery,
      highWaterMark,
      bytesColumns.length ? row => formatBytesForImport(row, bytesColumns) : undefined
    );
    return { rowStream, types };
  }

  protected async connectionQuery(
    query: string,
    values?: any[],
    options?: CubeStoreQueryOptions
  ): Promise<[string, QueryParameter[], WebSocketQueryOptions]> {
    const {
      inlineTables,
      dialect = this.dialect,
      // Cube numbers the parameters of a data source, and only Cube Store can bind those
      sendParameters = this.dialect === SqlDialect.Postgres,
      responseFormat,
      requirement,
      skipInit,
      ...queryTracingObj
    } = options ?? {};

    if (!skipInit) {
      await this.initialize();
    }

    if (!sendParameters) {
      const format = dialect === SqlDialect.Postgres ? formatPostgres : formatCubeStore;
      query = format(query, values || []);
    }

    const tracingObj = { ...queryTracingObj, instance: getEnv('instanceId') };

    return [query, sendParameters ? (values || []) : [], {
      inlineTables: inlineTables ?? [],
      queryTracingObj: tracingObj,
      responseFormat: responseFormat ?? (
        await this.hasCapability('arrowFormat') ? QueryResultFormat.Arrow : QueryResultFormat.Legacy
      ),
      dialect,
      requirements: [
        ...(requirement ? [requirement] : []),
        ...(dialect === SqlDialect.Postgres ? [POSTGRES_DIALECT] : []),
      ],
    }];
  }

  public async release() {
    return this.connection.close();
  }

  /**
   * Cubes over Cube Store build pre-aggregations straight from their queries, see
   * `createTableFromQuery`. A temporary table in the data source would only be a second copy.
   */
  public readOnly() {
    return true;
  }

  /**
   * Values come as strings, so types can't be told by them: `'01234'` is a string, not a number.
   */
  public async downloadQueryResults(query: string, values: unknown[], options: DownloadQueryResultsOptions): Promise<DownloadQueryResultsResult> {
    const queryOptions = { requestId: options?.requestId };
    const [rows, types] = await Promise.all([
      this.query<Row>(query, values, queryOptions),
      this.queryColumnTypes(query, values, queryOptions),
    ]);

    const bytesColumns = bytesColumnNames(types);

    if (bytesColumns.length) {
      for (const row of rows) {
        formatBytesForImport(row, bytesColumns);
      }
    }

    return { rows, types };
  }

  public async queryColumnTypes(sql: string, params: unknown[], options?: QueryOptions): Promise<TableStructure> {
    // The outer join returns a row of nulls, which has names and types of the columns, for a
    // query that `LIMIT 0` keeps from reading any data
    const describe = (select: string) => this.query<Record<string, string>>(
      `SELECT ${select} FROM (SELECT 1 AS one) AS o LEFT JOIN (SELECT * FROM ${asSubquery(sql)} AS q LIMIT 0) AS t ON o.one = 1`,
      params,
      options
    );

    const [emptyRow] = await describe('t.*');
    const names = Object.keys(emptyRow);
    const [types] = await describe(
      names.map((name, i) => `arrow_typeof(t.${this.quoteIdentifier(name)}) AS ${this.quoteIdentifier(`c${i}`)}`).join(', ')
    );

    return names.map((name, i) => ({ name, type: arrowTypeToGenericType(types[`c${i}`]) }));
  }

  public informationSchemaQuery() {
    return `
      SELECT columns.column_name as ${this.quoteIdentifier('column_name')},
             columns.table_name as ${this.quoteIdentifier('table_name')},
             columns.table_schema as ${this.quoteIdentifier('table_schema')},
             columns.data_type as ${this.quoteIdentifier('data_type')}
      FROM information_schema.columns as columns
      WHERE columns.table_schema NOT IN ('information_schema', 'system')`;
  }

  /**
   * Schemas of Iceberg tables are listed as `source.namespace`, where the namespace may have dots too.
   * So may a schema of Cube Store itself. The two can be told apart once the sources were listed.
   */
  public schemaNameParts(schema: string): string[] {
    const dot = schema.indexOf('.');
    const isOwn = dot === -1 || this.listedSources?.has(schema.slice(0, dot)) === false;
    return isOwn ? [schema] : [schema.slice(0, dot), schema.slice(dot + 1)];
  }

  protected async icebergSources(): Promise<string[]> {
    try {
      const sources = await this.query<{ name: string }>('SELECT name FROM system.sources WHERE type = \'iceberg\'', []);
      const names = sources.map(({ name }) => name);
      this.listedSources = new Set(names);
      return names;
    } catch (e: any) {
      // Cube Store of an older version
      if (e.message?.includes('system.sources was not found')) {
        this.listedSources = new Set();
        return [];
      }
      throw e;
    }
  }

  protected icebergInformationSchema(source: string) {
    return `${this.quoteIdentifier(source)}.information_schema`;
  }

  public override async tablesSchema(): Promise<DatabaseStructure> {
    const sources = await this.icebergSources();
    const [tables, ...icebergColumns] = await Promise.all([
      super.tablesSchema(),
      ...sources.map(source => this.query<InformationSchemaColumn>(
        `SELECT table_schema, table_name, column_name, data_type FROM ${this.icebergInformationSchema(source)}.columns`,
        []
      ).then(columns => columns.map(column => ({ ...column, table_schema: `${source}.${column.table_schema}` })))),
    ]);

    return this.informationColumnsSchemaSorter(concatRows(icebergColumns))
      .reduce<DatabaseStructure>(this.informationColumnsSchemaReducer, tables);
  }

  public override async getSchemas(): Promise<QuerySchemasResult[]> {
    const sources = await this.icebergSources();
    const schemas = await Promise.all([
      super.getSchemas(),
      ...sources.map(source => this.query<QuerySchemasResult>(
        `SELECT schema_name FROM ${this.icebergInformationSchema(source)}.schemata`,
        []
      ).then(namespaces => namespaces.map(namespace => ({ schema_name: `${source}.${namespace.schema_name}` })))),
    ]);

    return concatRows(schemas);
  }

  public override async getTablesForSpecificSchemas(schemas: QuerySchemasResult[]): Promise<QueryTablesResult[]> {
    const { own, bySource } = await this.splitBySource(schemas);
    const tables = await Promise.all([
      own.length ? super.getTablesForSpecificSchemas(own) : [],
      ...bySource.map(([source, namespaces]) => this.query<QueryTablesResult>(
        `SELECT table_schema AS schema_name, table_name FROM ${this.icebergInformationSchema(source)}.tables
        WHERE table_schema IN (${namespaces.map((_, i) => this.param(i)).join(', ')})`,
        namespaces.map(namespace => namespace.schema_name)
      ).then(rows => rows.map(row => ({ ...row, schema_name: `${source}.${row.schema_name}` })))),
    ]);

    return concatRows(tables);
  }

  public override async getColumnsForSpecificTables(tables: QueryTablesResult[]): Promise<QueryColumnsResult[]> {
    const { own, bySource } = await this.splitBySource(tables);
    const columns = await Promise.all([
      own.length ? super.getColumnsForSpecificTables(own) : [],
      ...bySource.map(([source, sourceTables]) => {
        const byNamespace = new Map<string, string[]>();

        for (const { schema_name: namespace, table_name: table } of sourceTables) {
          const names = byNamespace.get(namespace);

          if (names) {
            names.push(table);
          } else {
            byNamespace.set(namespace, [table]);
          }
        }
        const params: string[] = [];
        const param = (value: string) => this.param(params.push(value) - 1);
        const conditions = [...byNamespace]
          .map(([namespace, names]) => `(table_schema = ${param(namespace)} AND table_name IN (${names.map(param).join(', ')}))`);

        return this.query<QueryColumnsResult>(
          `SELECT table_schema AS schema_name, table_name, column_name, data_type
          FROM ${this.icebergInformationSchema(source)}.columns
          WHERE ${conditions.join(' OR ')}`,
          params
        ).then(rows => rows.map(row => ({ ...row, schema_name: `${source}.${row.schema_name}` })));
      }),
    ]);

    return concatRows(columns);
  }

  /**
   * Splits tables or schemas into those of Cube Store itself and those of each Iceberg source.
   */
  protected async splitBySource<T extends QuerySchemasResult>(items: T[]) {
    const sources = new Set(items.some(item => item.schema_name.includes('.')) ? await this.icebergSources() : []);
    const own: T[] = [];
    const bySource = new Map<string, T[]>();

    for (const item of items) {
      const [source, namespace] = this.schemaNameParts(item.schema_name);
      if (namespace !== undefined && sources.has(source)) {
        const sourceItems = bySource.get(source);
        const sourceItem = { ...item, schema_name: namespace };

        if (sourceItems) {
          sourceItems.push(sourceItem);
        } else {
          bySource.set(source, [sourceItem]);
        }
      } else {
        own.push(item);
      }
    }

    return { own, bySource: [...bySource] };
  }

  public createTableSqlWithOptions(tableName, columns, options: CreateTableOptions) {
    let sql = this.createTableSql(tableName, columns);
    const params: string[] = [];
    const withEntries: string[] = [];

    if (options.inputFormat) {
      withEntries.push(`input_format = '${options.inputFormat}'`);
    }
    if (options.delimiter) {
      withEntries.push(`delimiter = '${options.delimiter}'`);
    }
    if (options.disableQuoting) {
      withEntries.push('disable_quoting = true');
    }
    if (options.buildRangeEnd) {
      withEntries.push(`build_range_end = '${options.buildRangeEnd}'`);
    }
    if (options.sealAt) {
      withEntries.push(`seal_at = '${options.sealAt}'`);
    }
    if (options.selectStatement) {
      withEntries.push(`select_statement = ${escapeStringMySql(options.selectStatement)}`);
    }
    if (options.sourceTable) {
      withEntries.push(`source_table = ${escapeStringMySql(`CREATE TABLE ${options.sourceTable.tableName} (${options.sourceTable.types.map(t => `${t.name} ${this.fromGenericType(t.type)}`).join(', ')})`)}`);
    }
    if (options.streamOffset) {
      withEntries.push(`stream_offset = '${options.streamOffset}'`);
    }
    if (withEntries.length > 0) {
      sql = `${sql} WITH (${withEntries.join(', ')})`;
    }
    if (options.uniqueKey) {
      sql = `${sql} UNIQUE KEY (${options.uniqueKey})`;
    }
    if (options.aggregations) {
      sql = `${sql} ${options.aggregations}`;
    }
    if (options.indexes) {
      sql = `${sql} ${options.indexes}`;
    }
    if (options.files) {
      sql = `${sql} LOCATION ${options.files.map(() => '?').join(', ')}`;
      params.push(...options.files);
    }
    return sql;
  }

  public createTableWithOptions(tableName: string, columns: Column[], options: CreateTableOptions, queryTracingObj: any) {
    const sql = this.createTableSqlWithOptions(tableName, columns, options);
    const params: string[] = [];

    if (options.files) {
      params.push(...options.files);
    }

    return this.query(sql, params, queryTracingObj).catch(e => {
      e.message = `Error during create table ${tableName}: ${e.message}`;
      throw e;
    });
  }

  /**
   * Statements have the names of schemas without quotes, so the Postgres dialect creates them in
   * lowercase.
   */
  protected createdSchemaName(schemaName: string) {
    return this.dialect === SqlDialect.Postgres ? schemaName.toLowerCase() : schemaName;
  }

  public override async createSchemaIfNotExists(schemaName: string) {
    return super.createSchemaIfNotExists(this.createdSchemaName(schemaName));
  }

  public async getTablesQuery(schemaName: string) {
    return this.listTables(this.createdSchemaName(schemaName));
  }

  public async getPrefixTablesQuery(schemaName: string, tablePrefixes: string[]) {
    return this.listPrefixTables(this.createdSchemaName(schemaName), tablePrefixes);
  }

  /** Can run on the driver that `asDataSource` was called on, as the decorator binds the method. */
  @AsyncDebounce()
  protected async listTables(schemaName: string) {
    return this.query(
      `SELECT table_name, build_range_end FROM information_schema.tables WHERE table_schema = ${this.param(0)}`,
      [schemaName]
    );
  }

  /** Can run on the driver that `asDataSource` was called on, as the decorator binds the method. */
  @AsyncDebounce()
  protected async listPrefixTables(schemaName: string, tablePrefixes: string[]) {
    const prefixWhere = tablePrefixes.map((_, i) => `table_name LIKE CONCAT(${this.param(i + 1)}, '%')`).join(' OR ');
    return this.query(
      `SELECT table_name, build_range_end FROM information_schema.tables WHERE table_schema = ${this.param(0)} AND (${prefixWhere})`,
      [schemaName].concat(tablePrefixes)
    );
  }

  public async tableColumnTypes(table: string): Promise<TableStructure> {
    const [schema, name] = table.split('.');

    const columns = await this.query<TableColumnQueryResult>(
      `SELECT column_name as ${this.quoteIdentifier('column_name')},
             table_name as ${this.quoteIdentifier('table_name')},
             table_schema as ${this.quoteIdentifier('table_schema')},
             data_type as ${this.quoteIdentifier('data_type')}
      FROM information_schema.columns
      WHERE table_name = ${this.param(0)} AND table_schema = ${this.param(1)}`,
      [name, schema]
    );

    return columns.map(c => ({ name: c.column_name, type: this.toGenericType(c.data_type) }));
  }

  public quoteIdentifier(identifier: string): string {
    return this.dialect === SqlDialect.Postgres ? super.quoteIdentifier(identifier) : `\`${identifier}\``;
  }

  public param(paramIndex: number): string {
    return this.dialect === SqlDialect.Postgres ? `$${paramIndex + 1}` : super.param(paramIndex);
  }

  public fromGenericType(columnType: string): string {
    return GenericTypeToCubeStore[columnType] || super.fromGenericType(columnType);
  }

  public toColumnValue(value: any, genericType: any) {
    if (genericType === 'timestamp' && typeof value === 'string') {
      return value?.replace('Z', '');
    }
    if (genericType === 'boolean' && typeof value === 'string') {
      if (value.toLowerCase() === 'true') {
        return true;
      }
      if (value.toLowerCase() === 'false') {
        return false;
      }
    }
    return super.toColumnValue(value, genericType);
  }

  public async uploadTableWithIndexes(table: string, columns: Column[], tableData: any, indexesSql: IndexesSQL, uniqueKeyColumns: string[] | null, queryTracingObj?: any, externalOptions?: ExternalCreateTableOptions) {
    const { indexes, aggregations } = this.indexOptions(externalOptions);

    if (tableData.rowStream) {
      await this.importStream(columns, tableData, table, indexes, aggregations, queryTracingObj);
    } else if (tableData.csvFile) {
      await this.importCsvFile(tableData, table, columns, indexes, aggregations, queryTracingObj);
    } else if (tableData.streamingSource) {
      await this.importStreamingSource(columns, tableData, table, indexes, uniqueKeyColumns, queryTracingObj, externalOptions?.sealAt);
    } else if (tableData.rows) {
      await this.importRows(table, columns, indexes, aggregations, tableData, queryTracingObj);
    } else {
      throw new Error(`Unsupported table data passed to ${this.constructor}`);
    }
  }

  /**
   * Cube Store runs the query and keeps its rows, so they don't pass through Cube. The table can be
   * listed only once it has all of them.
   */
  public async createTableFromQuery(
    source: DriverInterface,
    table: string,
    sql: string,
    params: unknown[],
    queryTracingObj?: any,
    externalOptions?: ExternalCreateTableOptions
  ): Promise<boolean> {
    const isSameStore = source instanceof CubeStoreDriver && source.baseUrl === this.baseUrl;
    if (!isSameStore || !await this.connection.hasFeature(CREATE_TABLE_AS.name)) {
      return false;
    }

    // This driver runs the query, so the source doesn't get to do it
    await source.initialize();

    const { indexes, aggregations } = this.indexOptions(externalOptions);
    // The query is in the dialect of the data source, whose parameters may be numbered. All
    // dialects have double quotes.
    const { dialect } = source;
    const quoted = (clause: string) => clause.replace(/`/g, '"');
    const buildRangeEnd = queryTracingObj?.buildRangeEnd;
    // The parentheses keep the clauses after the query from being read as a part of it
    const createTableSql = [
      // Unquoted, the Postgres dialect turns uppercase letters into lowercase ones
      `CREATE TABLE ${table.split('.').map(name => `"${name}"`).join('.')}`,
      buildRangeEnd && `WITH (build_range_end = '${buildRangeEnd}')`,
      `AS ${asSubquery(sql)}`,
      quoted(aggregations),
      quoted(indexes),
    ].filter(Boolean).join(' ');

    try {
      await this.query(createTableSql, params, {
        ...queryTracingObj,
        dialect,
        sendParameters: dialect === SqlDialect.Postgres,
        requirement: CREATE_TABLE_AS,
      });
    } catch (e: any) {
      // Refused before the table is created, so the rows can be downloaded instead
      if (e.message?.includes(ENGINE_DISABLED_MESSAGE)) {
        return false;
      }
      e.message = `Error during create table ${table}: ${e.message}`;
      throw e;
    }

    return true;
  }

  /**
   * Pre-aggregations that stay in the data source, such as `original_sql` ones. The statement is a
   * `CREATE TABLE ... AS SELECT` too.
   */
  public async loadPreAggregationIntoTable(_preAggregationTableName: string, loadSql: string, params: any, options: any) {
    return this.query(loadSql, params, { ...options, requirement: CREATE_TABLE_AS });
  }

  /**
   * Orphaned tables of the data source and of external pre-aggregations are cleaned up under
   * different locks. Both can be in one schema here, so another cleanup may have dropped the table.
   */
  public dropTable(tableName: string, options?: QueryOptions) {
    return this.query(`DROP TABLE IF EXISTS ${tableName}`, [], options);
  }

  protected indexOptions(externalOptions?: ExternalCreateTableOptions) {
    const { createTableIndexes = [], aggregationsColumns = [] } = externalOptions ?? {};
    const hasAggregatingIndexes = createTableIndexes.some((index) => index.type === 'aggregate');

    return {
      indexes: createTableIndexes.map(this.createIndexString).join(' '),
      aggregations: hasAggregatingIndexes && aggregationsColumns.length ? `AGGREGATIONS (${aggregationsColumns.join(', ')})` : '',
    };
  }

  private createIndexString(index: CreateTableIndex) {
    const prefix = {
      regular: '',
      aggregate: 'AGGREGATE '
    }[index.type] || '';
    return `${prefix}INDEX ${index.indexName} (${index.columns.join(',')})`;
  }

  private async importRows(table: string, columns: Column[], indexesSql: any, aggregations: any, tableData: DownloadTableMemoryData, queryTracingObj?: any) {
    if (!columns || columns.length === 0) {
      throw new Error('Unable to import (as rows) in Cube Store: empty columns. Most probably, introspection has failed.');
    }

    await this.createTableWithOptions(table, columns, { indexes: indexesSql, aggregations, buildRangeEnd: queryTracingObj?.buildRangeEnd }, queryTracingObj);

    try {
      const batchSize = 2000; // TODO make dynamic?

      for (let j = 0; j < Math.ceil(tableData.rows.length / batchSize); j++) {
        const currentBatchSize = Math.min(tableData.rows.length - j * batchSize, batchSize);
        const indexArray = Array.from({ length: currentBatchSize }, (v, i) => i);
        const valueParamPlaceholders =
          indexArray.map(i => `(${columns.map((c, paramIndex) => this.param(paramIndex + i * columns.length)).join(', ')})`).join(', ');
        const params = indexArray.map(i => columns
          .map(c => this.toColumnValue(tableData.rows[i + j * batchSize][c.name], c.type)))
          .reduce((a, b) => a.concat(b), []);

        await this.query(
          `INSERT INTO ${table}
        (${columns.map(c => this.quoteIdentifier(c.name)).join(', ')})
        VALUES ${valueParamPlaceholders}`,
          params,
          queryTracingObj
        );
      }
    } catch (e) {
      await this.dropTable(table);
      throw e;
    }
  }

  private async importCsvFile(tableData: DownloadTableCSVData, table: string, columns: Column[], indexes: any, aggregations: any, queryTracingObj?: any) {
    if (!columns || columns.length === 0) {
      throw new Error('Unable to import (as csv) in Cube Store: empty columns. Most probably, introspection has failed.');
    }

    const files = Array.isArray(tableData.csvFile) ? tableData.csvFile : [tableData.csvFile];
    const options: CreateTableOptions = {
      buildRangeEnd: queryTracingObj?.buildRangeEnd,
      indexes,
      aggregations
    };
    if (files.length > 0) {
      options.inputFormat = tableData.csvNoHeader ? 'csv_no_header' : 'csv';
      if (tableData.csvDelimiter) {
        options.delimiter = tableData.csvDelimiter;
      }
      if (tableData.csvDisableQuoting) {
        options.disableQuoting = tableData.csvDisableQuoting;
      }
      options.files = files;
    }

    return this.createTableWithOptions(table, columns, options, queryTracingObj);
  }

  protected async uploadTempFile(fileName: string, path: string): Promise<void> {
    const res = await fetch(`${this.baseUrl.replace(/^ws/, 'http')}/upload-temp-file?name=${fileName}`, {
      method: 'POST',
      body: createReadStream(path),
    });

    if (res.status !== 200) {
      const error = await res.json();
      throw new Error(`Error during upload of ${fileName}: ${error.error}`);
    }
  }

  private async importStream(columns: Column[], tableData: StreamTableData, table: string, indexes: string, aggregations: string, queryTracingObj?: any) {
    if (!columns || columns.length === 0) {
      throw new Error('Unable to import (as stream) in Cube Store: empty columns. Most probably, introspection has failed.');
    }

    const tempFiles: string[] = [];

    try {
      const pipelinePromises: Promise<any>[] = [];
      const filePromises: Promise<string>[] = [];
      let currentFileStream: { stream: NodeJS.WritableStream, tempFile: string } | null = null;

      const options: CreateTableOptions = {
        buildRangeEnd: queryTracingObj?.buildRangeEnd,
        indexes,
        aggregations
      };

      let fileCounter = 0;

      const getFileStream = () => {
        if (!currentFileStream) {
          const writer = csvWriter({ headers: columns.map(c => c.name) });
          const tempFile = tempy.file();
          tempFiles.push(tempFile);
          const gzipStream = createGzip();
          pipelinePromises.push(new Promise((resolve, reject) => {
            pipeline(writer, gzipStream, createWriteStream(tempFile), (err) => {
              if (err) {
                reject(err);
              }

              const fileName = `${table}-${fileCounter++}.csv.gz`;
              filePromises.push(this.uploadTempFile(fileName, tempFile).then(() => fileName));

              resolve(null);
            });
            currentFileStream = { stream: writer, tempFile };
          }));
        }
        if (!currentFileStream) {
          throw new Error('Stream init error');
        }
        return currentFileStream;
      };

      let rowCount = 0;

      const endStream = (chunk, encoding, callback) => {
        const { stream } = getFileStream();
        currentFileStream = null;
        rowCount = 0;
        if (chunk) {
          stream.end(chunk, encoding, callback);
        } else {
          stream.end(callback);
        }
      };

      const { batchingRowSplitCount } = this.config;

      const outputStream = new Writable({
        write(chunk, encoding, callback) {
          rowCount++;
          if (rowCount >= batchingRowSplitCount) {
            endStream(chunk, encoding, callback);
          } else {
            getFileStream().stream.write(chunk, encoding, callback);
          }
        },
        final(callback: (error?: (Error | null)) => void) {
          endStream(null, null, callback);
        },
        objectMode: true
      });

      await new Promise(
        (resolve, reject) => pipeline(
          tableData.rowStream, outputStream, (err) => (err ? reject(err) : resolve(null))
        )
      );

      await Promise.all(pipelinePromises);

      const files = await Promise.all(filePromises);
      if (files.length > 0) {
        options.files = files.map(fileName => `temp://${fileName}`);
      }

      return this.createTableWithOptions(table, columns, options, queryTracingObj);
    } finally {
      await Promise.all(tempFiles.map(tempFile => unlink(tempFile)));
    }
  }

  private async importStreamingSource(columns: Column[], tableData: StreamingSourceTableData, table: string, indexes: string, uniqueKeyColumns: string[] | null, queryTracingObj?: any, sealAt?: string) {
    if (!uniqueKeyColumns) {
      throw new Error('Older version of orchestrator is being used with newer version of Cube Store driver. Please upgrade cube.js.');
    }
    await this.query(
      `CREATE SOURCE OR UPDATE ${this.quoteIdentifier(tableData.streamingSource.name)} as ? VALUES (${Object.keys(tableData.streamingSource.credentials).map(k => `${k} = ?`)})`,
      [tableData.streamingSource.type]
        .concat(
          Object.keys(tableData.streamingSource.credentials).map(k => tableData.streamingSource.credentials[k])
        ),
      queryTracingObj
    );

    let locations = [`stream://${tableData.streamingSource.name}/${tableData.streamingTable}`];

    if (tableData.partitions) {
      locations = [];

      for (let i = 0; i < tableData.partitions; i++) {
        locations.push(`stream://${tableData.streamingSource.name}/${tableData.streamingTable}/${i}`);
      }
    }

    const options: CreateTableOptions = {
      buildRangeEnd: queryTracingObj?.buildRangeEnd,
      uniqueKey: uniqueKeyColumns.join(','),
      indexes,
      files: locations,
      selectStatement: tableData.selectStatement,
      sourceTable: tableData.sourceTable,
      streamOffset: tableData.streamOffset,
      sealAt
    };
    return this.createTableWithOptions(table, columns, options, queryTracingObj);
  }

  public capabilities(): DriverCapabilities {
    return {
      csvImport: true,
      streamImport: true,
      incrementalSchemaLoading: true,
    };
  }
}
