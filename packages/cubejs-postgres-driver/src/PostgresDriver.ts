/**
 * @copyright Cube Dev, Inc.
 * @license Apache-2.0
 * @fileoverview The `PostgresDriver` and related types declaration.
 */

import { getEnv, assertDataSource, Pool, type PoolUserOptions, type MaybeCancelablePromise } from '@cubejs-backend/shared';
import { types, FieldDef, QueryResult } from 'pg';
// eslint-disable-next-line import/no-extraneous-dependencies
import { TypeId, TypeFormat } from 'pg-types';
import {
  BaseDriver,
  DownloadQueryResultsOptions, DownloadTableMemoryData, DriverInterface,
  GenericDataBaseType, IndexesSQL, TableStructure, StreamOptions,
  StreamTableDataWithTypes, QueryOptions, DownloadQueryResultsResult, DriverCapabilities, TableColumn, createPoolName,
  cancelable, cancelCombinator, releaseConnection, QueryCancellation, SaveCancelFn,
} from '@cubejs-backend/base-driver';
import { QueryStream } from './QueryStream';
import { PgClient, PgClientConfig } from './PgClient';
import { ConnectionError, PostgresError } from './errors';
import { dateTypeParser, timestampTypeParser, timestampTzTypeParser } from './type-parsers';

const GenericTypeToPostgres: Record<GenericDataBaseType, string> = {
  string: 'text',
  double: 'decimal',
  int: 'int8',
  // Revert mapping for internal pre-aggregations
  HLL_POSTGRES: 'hll',
};

const NativeTypeToPostgresType: Record<string, string> = {};

Object.entries(types.builtins).forEach(([key, value]) => {
  NativeTypeToPostgresType[value] = key;
});
// pg-types lacks the default `unknown` type since it's a pseudo-type
NativeTypeToPostgresType['705'] = 'UNKNOWN';

const PostgresToGenericType: Record<string, GenericDataBaseType> = {
  // bpchar (“blank-padded char”, the internal name of the character data type)
  bpchar: 'varchar',
  // External mapping
  hll: 'HLL_POSTGRES',
};

const hllTypeParser = (val: string) => Buffer.from(
  // Postgres uses prefix as \x for encoding
  val.slice(2),
  'hex'
).toString('base64');

export type PostgresDriverConfiguration = PgClientConfig & PoolUserOptions & {
  // @deprecated Please use maxPoolSize
  max?: number | undefined;
  // @deprecated Please use minPoolSize
  min?: number | undefined;

  storeTimezone?: string,
  executionTimeout?: number,
  readOnly?: boolean,

  /**
   * The export bucket CSV file escape symbol.
   */
  exportBucketCsvEscapeSymbol?: string,
};

/**
 * Postgres driver class.
 */
export class PostgresDriver<Config extends PostgresDriverConfiguration = PostgresDriverConfiguration>
  extends BaseDriver implements DriverInterface {
  /**
   * Returns default concurrency value.
   */
  public static getDefaultConcurrency(): number {
    return 2;
  }

  private enabled: boolean = false;

  protected readonly pool: Pool<PgClient>;

  protected readonly poolName: string;

  protected readonly poolConfig: PgClientConfig;

  protected readonly acquireTimeoutMillis: number;

  protected readonly config: Partial<Config>;

  public constructor(
    config: Partial<Config> & {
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
       * Min pool size value for the [cube]<-->[db] pool.
       */
      minPoolSize?: number,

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

    const poolConfig: PgClientConfig = {
      host: getEnv('dbHost', { dataSource, preAggregations }),
      database: getEnv('dbName', { dataSource, preAggregations }),
      port: getEnv('dbPort', { dataSource, preAggregations }),
      user: getEnv('dbUser', { dataSource, preAggregations }),
      password: getEnv('dbPass', { dataSource, preAggregations }),
      ssl: this.getSslOptions(dataSource, preAggregations),
      ...config
    };

    const poolName = createPoolName('postgres', dataSource, preAggregations);
    this.poolConfig = poolConfig;
    this.poolName = poolName;
    this.acquireTimeoutMillis = config.acquireTimeoutMillis || 20000;
    this.pool = new Pool<PgClient>(poolName, {
      create: async () => this.createConnection(poolConfig, poolName),
      validate: async (client) => {
        if (client.isEnding() || client.isEnded()) {
          return false;
        }

        return client.isQueryable();
      },
      destroy: async (client) => {
        await client.end();
      },
    }, {
      min: config.minPoolSize ||
        config.min ||
        getEnv('dbMinPoolSize', { dataSource, preAggregations }) ||
        0,
      max:
        config.maxPoolSize ||
        config.max ||
        getEnv('dbMaxPoolSize', { dataSource, preAggregations }) ||
        8,
      evictionRunIntervalMillis: config.evictionRunIntervalMillis || 10000,
      softIdleTimeoutMillis: config.softIdleTimeoutMillis || 30000,
      idleTimeoutMillis: config.idleTimeoutMillis || 30000,
      acquireTimeoutMillis: this.acquireTimeoutMillis,
      testOnBorrow: true,
    });

    // https://github.com/coopernurse/node-pool/blob/ee5db9ddb54ce3a142fde3500116b393d4f2f755/README.md#L220-L226
    this.pool.on('factoryCreateError', (err) => this.databasePoolError(err));
    this.pool.on('factoryDestroyError', (err) => this.databasePoolError(err));

    this.config = <Partial<Config>>{
      ...this.getInitialConfiguration(dataSource, preAggregations),
      executionTimeout: getEnv('dbQueryTimeout', { dataSource, preAggregations }),
      exportBucketCsvEscapeSymbol: getEnv('dbExportBucketCsvEscapeSymbol', { dataSource, preAggregations }),
      ...config,
    };
    this.enabled = true;
  }

  protected async createConnection(poolConfig: PgClientConfig, poolName: string): Promise<PgClient> {
    const client = new PgClient(poolConfig);
    client.on('error', (err) => this.databasePoolError(err));

    try {
      await client.connect();
    } catch (e: unknown) {
      throw new ConnectionError(e as Error, poolName);
    }

    return client;
  }

  // pg_catalog, not information_schema: constraint_column_usage hides tables the role doesn't own, and
  // constraint names are only unique per table. `columns` is the alias getColumnsForSpecificTables() filters on.
  protected primaryKeysQuery(conditionString?: string): string | null {
    return `SELECT
        columns.table_schema as ${this.quoteIdentifier('table_schema')},
        columns.table_name as ${this.quoteIdentifier('table_name')},
        columns.column_name as ${this.quoteIdentifier('column_name')}
      FROM (
        SELECT n.nspname AS table_schema, c.relname AS table_name, a.attname AS column_name
        FROM pg_catalog.pg_constraint con
        CROSS JOIN LATERAL unnest(con.conkey) AS k(attnum)
        JOIN pg_catalog.pg_class c ON c.oid = con.conrelid
        JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        JOIN pg_catalog.pg_attribute a ON a.attrelid = con.conrelid AND a.attnum = k.attnum
        WHERE con.contype = 'p'
      ) AS columns
      WHERE columns.table_schema NOT IN ('pg_catalog', 'information_schema')${conditionString ? ` AND (${conditionString})` : ''}`;
  }

  protected foreignKeysQuery(conditionString?: string): string | null {
    // Postgres 12+ clones an FK per partition of a referenced table on the same conrelid; joining the parent drops them.
    // conparentid only exists since Postgres 11 (Greenplum 6 is 9.4), and row_to_json yields NULL where it's missing.
    // TODO: use `con.conparentid` once Postgres 11 is the minimum.
    const parentConstraintOid = "(row_to_json(con) ->> 'conparentid')::oid";

    return `SELECT
        columns.table_schema as ${this.quoteIdentifier('table_schema')},
        columns.table_name as ${this.quoteIdentifier('table_name')},
        columns.column_name as ${this.quoteIdentifier('column_name')},
        columns.target_table as ${this.quoteIdentifier('target_table')},
        columns.target_column as ${this.quoteIdentifier('target_column')}
      FROM (
        SELECT n.nspname AS table_schema, c.relname AS table_name, a.attname AS column_name,
          fc.relname AS target_table, fa.attname AS target_column
        FROM pg_catalog.pg_constraint con
        CROSS JOIN LATERAL unnest(con.conkey, con.confkey) AS k(attnum, fattnum)
        JOIN pg_catalog.pg_class c ON c.oid = con.conrelid
        JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        JOIN pg_catalog.pg_attribute a ON a.attrelid = con.conrelid AND a.attnum = k.attnum
        JOIN pg_catalog.pg_class fc ON fc.oid = con.confrelid
        JOIN pg_catalog.pg_attribute fa ON fa.attrelid = con.confrelid AND fa.attnum = k.fattnum
        LEFT JOIN pg_catalog.pg_constraint parent ON parent.oid = ${parentConstraintOid}
        WHERE con.contype = 'f' AND parent.conrelid IS DISTINCT FROM con.conrelid
      ) AS columns
      WHERE columns.table_schema NOT IN ('pg_catalog', 'information_schema')${conditionString ? ` AND (${conditionString})` : ''}`;
  }

  /**
   * The easiest way how to add additional configuration from env variables, because
   * you cannot call method in RedshiftDriver.constructor before super.
   */
  protected getInitialConfiguration(
    _dataSource: string,
    _preAggregations?: boolean,
  ): Partial<PostgresDriverConfiguration> {
    return {
      readOnly: true,
    };
  }

  protected getTypeParser = (dataTypeID: TypeId, format: TypeFormat | undefined) => {
    // @link TypeId.DATE
    if (dataTypeID === 1082) {
      return dateTypeParser;
    }

    // @link TypeId.TIMESTAMP
    if (dataTypeID === 1114) {
      return timestampTypeParser;
    }

    // @link TypeId.TIMESTAMPTZ
    if (dataTypeID === 1184) {
      return timestampTzTypeParser;
    }

    const typeName = this.getPostgresTypeForField(dataTypeID);
    if (typeName === 'hll') {
      // We are using base64 encoding as main format for all HLL sketches, but in pg driver it uses binary encoding
      return hllTypeParser;
    }

    return types.getTypeParser(dataTypeID, format);
  };

  /**
   * It's not possible to detect user defined types via constant oids
   * For example HLL extensions is using CREATE TYPE HLL which will generate a new pg_type with different oids
   */
  protected userDefinedTypes: Record<string, string> | null = null;

  protected getPostgresTypeForField(dataTypeID: number): string | null {
    if (dataTypeID in NativeTypeToPostgresType) {
      return NativeTypeToPostgresType[dataTypeID].toLowerCase();
    }

    if (this.userDefinedTypes && dataTypeID in this.userDefinedTypes) {
      return this.userDefinedTypes[dataTypeID].toLowerCase();
    }

    return null;
  }

  public async testConnection(): Promise<void> {
    // eslint-disable-next-line no-underscore-dangle
    const conn: PgClient = await this.pool._factory.create();

    try {
      await conn.query('SELECT $1::int AS number', ['1']);
    } catch (e) {
      if ((e as Error).toString().indexOf('no pg_hba.conf entry for host') !== -1) {
        throw new PostgresError(`Please use CUBEJS_DB_SSL=true to connect: ${(e as Error).toString()}`, { cause: e as Error });
      }

      throw e;
    } finally {
      // eslint-disable-next-line no-underscore-dangle
      await this.pool._factory.destroy(conn);
    }
  }

  protected async loadUserDefinedTypes(conn: PgClient): Promise<void> {
    if (!this.userDefinedTypes) {
      // Postgres enum types defined as typcategory = 'E' these can be assumed
      // to be of type varchar for the drivers purposes.
      // Postgres array types defined as typcategory = 'A' these can be assumed
      // to be of type text for the drivers purposes.
      // TODO: if full implmentation the constraints can be looked up via pg_enum
      // https://www.postgresql.org/docs/9.1/catalog-pg-enum.html
      //
      // Postgres creates a row type for every relation and an array type over it, so
      // selecting all of typcategory = 'A' returns one row per relation in the database.
      // That's why there is a NOT EXIST filter.
      const customTypes = await conn.query(
        `SELECT
            t.oid,
            CASE
                WHEN t.typcategory = 'E' THEN 'varchar'
                WHEN t.typcategory = 'A' THEN 'text'
                ELSE t.typname
            END AS typname
        FROM
            pg_type t
        WHERE
            t.typcategory in ('U', 'E')
            OR (
                t.typcategory = 'A'
                AND NOT EXISTS (
                    SELECT 1
                    FROM pg_type e
                    JOIN pg_class c ON c.oid = e.typrelid
                    WHERE e.oid = t.typelem AND e.typtype = 'c' AND c.relkind <> 'c'
                )
            )`,
        []
      );

      const userDefinedTypes: Record<string, string> = {};

      for (const row of customTypes.rows) {
        userDefinedTypes[row.oid] = row.typname;
      }

      this.userDefinedTypes = userDefinedTypes;
    }
  }

  protected async prepareConnection(
    conn: PgClient,
    options: { executionTimeout: number } = {
      executionTimeout: this.config.executionTimeout ? <number>(this.config.executionTimeout) * 1000 : 600000
    }
  ) {
    await conn.query(`SET TIME ZONE '${this.config.storeTimezone || 'UTC'}'`);
    await conn.query(`SET statement_timeout TO ${options.executionTimeout}`);

    await this.loadUserDefinedTypes(conn);
  }

  protected mapFields(fields: FieldDef[]) {
    return fields.map((f) => {
      const postgresType = this.getPostgresTypeForField(f.dataTypeID);
      if (!postgresType) {
        throw new PostgresError(
          `Unable to detect type for field "${f.name}" with dataTypeID: ${f.dataTypeID}`
        );
      }

      return ({
        name: f.name,
        type: this.toGenericType(postgresType)
      });
    });
  }

  public stream(
    query: string,
    values: unknown[],
    { highWaterMark }: StreamOptions
  ): MaybeCancelablePromise<StreamTableDataWithTypes> {
    return cancelable(async (cancellation) => {
      PostgresDriver.checkValuesLimit(values);

      const conn = await this.pool.acquire();

      try {
        await this.prepareConnection(conn);
        cancellation.throwIfCancelled();

        const queryStream = new QueryStream(query, values, {
          types: {
            getTypeParser: this.getTypeParser,
          },
          highWaterMark
        });
        const interrupt = () => cancellation.interrupt(() => this.cancelStatement(conn));
        queryStream.interrupt = interrupt;
        // There is no stream to hand over until the first rows arrive, so the server reports the cancel
        cancellation.onCancel(interrupt);

        const rowStream: QueryStream = await conn.query(queryStream);
        const fields = await rowStream.fields();

        // The reader may not be listening yet when cancel() destroys the stream
        rowStream.on('error', () => undefined);
        cancellation.onCancel(() => rowStream.destroy(new PostgresError('Query was cancelled')));

        return {
          rowStream,
          types: this.mapFields(fields),
          release: async () => {
            // The connection is about to serve others, this stream must not cancel their statements
            delete queryStream.interrupt;
            await releaseConnection(this.pool, conn, cancellation, this.logger);
          }
        };
      } catch (e) {
        await releaseConnection(this.pool, conn, cancellation, this.logger);

        throw e;
      }
    });
  }

  protected static checkValuesLimit(values?: unknown[]) {
    // PostgreSQL protocol allows sending up to 65535 params in a single bind message
    // See https://github.com/postgres/postgres/blob/REL_16_0/src/backend/tcop/postgres.c#L1698-L1708
    // See https://github.com/postgres/postgres/blob/REL_16_0/src/backend/libpq/pqformat.c#L428-L431
    // But 'pg' module does not check for params count, and ends up sending incorrect bind message
    // See https://github.com/brianc/node-postgres/blob/92cb640fd316972e323ced6256b2acd89b1b58e0/packages/pg-protocol/src/serializer.ts#L155
    // See https://github.com/brianc/node-postgres/blob/92cb640fd316972e323ced6256b2acd89b1b58e0/packages/pg-protocol/src/buffer-writer.ts#L32-L37
    const length = (values?.length ?? 0);
    if (length >= 65536) {
      throw new PostgresError(`PostgreSQL protocol does not support more than 65535 parameters, but ${length} passed`);
    }
  }

  /**
   * Stops the statement `conn` is running. Override for a database which needs another way.
   */
  protected cancelStatement(conn: PgClient): Promise<void> {
    return conn.sendCancelRequest(this.poolConfig.stream);
  }

  protected async withConnection<T>(fn: (conn: PgClient) => Promise<T>, cancellation?: QueryCancellation): Promise<T> {
    const conn = await this.pool.acquire();

    try {
      return await fn(conn);
    } finally {
      await releaseConnection(this.pool, conn, cancellation, this.logger);
    }
  }

  protected queryResponse(query: string, values: unknown[]): MaybeCancelablePromise<QueryResult<any>> {
    return cancelable(async (cancellation) => {
      PostgresDriver.checkValuesLimit(values);

      return this.withConnection(async (conn) => {
        await this.prepareConnection(conn);
        cancellation.throwIfCancelled();
        cancellation.onCancel(() => cancellation.interrupt(() => this.cancelStatement(conn)));

        const res = await conn.query({
          text: query,
          values: values || [],
          types: {
            getTypeParser: this.getTypeParser,
          },
        });
        return res;
      }, cancellation);
    });
  }

  public async createTable(quotedTableName: string, columns: TableColumn[]): Promise<void> {
    if (quotedTableName.length > 63) {
      throw new PostgresError('PostgreSQL can not work with table names longer than 63 symbols. ' +
        `Consider using the 'sqlAlias' attribute in your cube definition for ${quotedTableName}.`);
    }
    return super.createTable(quotedTableName, columns);
  }

  // eslint-disable-next-line @typescript-eslint/no-unused-vars
  public query<R = unknown>(query: string, values: unknown[], options?: QueryOptions): MaybeCancelablePromise<R[]> {
    return cancelCombinator(async (saveCancelFn: SaveCancelFn) => {
      const result = await saveCancelFn(this.queryResponse(query, values));
      return result.rows;
    });
  }

  public downloadQueryResults(query: string, values: unknown[], options: DownloadQueryResultsOptions): MaybeCancelablePromise<DownloadQueryResultsResult> {
    if (options.streamImport) {
      return this.stream(query, values, options);
    }

    return cancelCombinator(async (saveCancelFn: SaveCancelFn) => {
      const res = await saveCancelFn(this.queryResponse(query, values));
      return {
        rows: res.rows,
        types: this.mapFields(res.fields),
      };
    });
  }

  public override async tableColumnTypes(table: string): Promise<TableStructure> {
    return this.tableColumnTypesWithPrecision(table);
  }

  protected override toGenericType(columnType: string, precision?: number | null, scale?: number | null): GenericDataBaseType {
    return PostgresToGenericType[columnType.toLowerCase()] || super.toGenericType(columnType, precision, scale);
  }

  public readOnly() {
    return !!this.config.readOnly;
  }

  public async uploadTableWithIndexes(
    table: string,
    columns: TableStructure,
    tableData: DownloadTableMemoryData,
    indexesSql: IndexesSQL
  ) {
    if (!tableData.rows) {
      throw new PostgresError(`${this.constructor} driver supports only rows upload`);
    }

    await this.createTable(table, columns);

    try {
      await this.query(
        `INSERT INTO ${table}
      (${columns.map(c => this.quoteIdentifier(c.name)).join(', ')})
      SELECT * FROM UNNEST (${columns.map((c, columnIndex) => `${this.param(columnIndex)}::${this.fromGenericType(c.type)}[]`).join(', ')})`,
        columns.map(c => tableData.rows.map(r => r[c.name]))
      );

      for (let i = 0; i < indexesSql.length; i++) {
        const [query, p] = indexesSql[i].sql;
        await this.query(query, p);
      }
    } catch (e) {
      await this.dropTable(table);
      throw e;
    }
  }

  public async release() {
    if (this.enabled) {
      await this.pool.drain();
      await this.pool.clear();
      this.enabled = false;
    }
  }

  public param(paramIndex: number) {
    return `$${paramIndex + 1}`;
  }

  public fromGenericType(columnType: string) {
    return GenericTypeToPostgres[columnType] || super.fromGenericType(columnType);
  }

  public capabilities(): DriverCapabilities {
    return {
      incrementalSchemaLoading: true,
    };
  }
}
