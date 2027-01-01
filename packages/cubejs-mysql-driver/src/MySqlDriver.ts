/**
 * @copyright Cube Dev, Inc.
 * @license Apache-2.0
 * @fileoverview The `MySqlDriver` and related types declaration.
 */

import {
  getEnv,
  assertDataSource,
  CancelablePromise,
  decorateWithCancel,
  Pool,
} from '@cubejs-backend/shared';
import mysql, { ConnectionOptions, QueryOptions } from 'mysql2';
import { promisify } from 'util';
import {
  BaseDriver,
  GenericDataBaseType,
  DriverInterface,
  StreamOptions,
  DownloadQueryResultsOptions,
  TableStructure,
  DownloadTableData,
  IndexesSQL,
  DownloadTableMemoryData,
  DriverCapabilities,
  TableColumn,
  createPoolName,
} from '@cubejs-backend/base-driver';

const GenericTypeToMySql: Record<GenericDataBaseType, string> = {
  string: 'varchar(255) CHARACTER SET utf8mb4',
  text: 'varchar(255) CHARACTER SET utf8mb4',
  decimal: 'decimal(38,10)',
};

/**
 * MySQL Native types -> SQL type
 * @link https://github.com/sidorares/node-mysql2/blob/master/lib/constants/types.js
 */
const MySqlNativeToMySqlType = {
  [mysql.Types.DECIMAL]: 'decimal',
  [mysql.Types.NEWDECIMAL]: 'decimal',
  [mysql.Types.TINY]: 'tinyint',
  [mysql.Types.SHORT]: 'smallint',
  [mysql.Types.LONG]: 'int',
  [mysql.Types.INT24]: 'mediumint',
  [mysql.Types.LONGLONG]: 'bigint',
  [mysql.Types.NEWDATE]: 'datetime',
  [mysql.Types.TIMESTAMP]: 'timestamp',
  [mysql.Types.DATETIME]: 'datetime',
  [mysql.Types.TIME]: 'time',
  [mysql.Types.TINY_BLOB]: 'tinytext',
  [mysql.Types.MEDIUM_BLOB]: 'mediumtext',
  [mysql.Types.LONG_BLOB]: 'longtext',
  [mysql.Types.BLOB]: 'text',
  [mysql.Types.VAR_STRING]: 'varchar',
  [mysql.Types.STRING]: 'varchar',
};

const MySqlToGenericType: Record<string, GenericDataBaseType> = {
  mediumtext: 'text',
  longtext: 'text',
  mediumint: 'int',
  smallint: 'int',
  bigint: 'int',
  tinyint: 'int',
  'mediumint unsigned': 'int',
  'smallint unsigned': 'int',
  'bigint unsigned': 'int',
  'tinyint unsigned': 'int',
};

type OnStatementStart = (query: string, values?: unknown[]) => void;

const PROCESS_LIST_INFO_MAX_BYTES = 65535;

const trimStatement = (sql: string) => {
  let end = sql.length;
  while (end > 0 && /[;\s]/.test(sql[end - 1])) {
    end--;
  }
  return sql.slice(0, end).trimStart();
};

/**
 * Tells if `info` of the process list shows `sql`. It has no whitespace around a statement and no
 * semicolons after it, has `?` for a 4-byte character, and is cut to a limit. MySQL 5.6 cuts it at
 * the first 4-byte character: too little to tell the statement from a similar one, so it's no match.
 */
const isShownAs = (sql: string, info: string): boolean => {
  const shown = (text: string) => text.replace(/[\u{10000}-\u{10FFFF}]/gu, '?');
  const statement = trimStatement(sql);
  const bytes = Buffer.from(statement);

  if (bytes.length <= PROCESS_LIST_INFO_MAX_BYTES) {
    return trimStatement(info) === shown(statement);
  }

  // The cut can split a character, so the last ones are left out
  return info.startsWith(shown(bytes.subarray(0, PROCESS_LIST_INFO_MAX_BYTES).toString()).slice(0, -4));
};

export interface MySqlDriverConfiguration extends ConnectionOptions {
  readOnly?: boolean,
  loadPreAggregationWithoutMetaLock?: boolean,
  storeTimezone?: string,
  pool?: any,
}

interface MySQLConnection {
  execute: (sql: string | QueryOptions, values?: any) => Promise<any>;
  query: any;
  end: any;
  connect: any;
  on: any;
  destroy: any;
  format: (sql: string, values?: unknown[]) => string;
}

/**
 * MySQL driver class.
 */
export class MySqlDriver extends BaseDriver implements DriverInterface {
  /**
   * Returns default concurrency value.
   */
  public static getDefaultConcurrency(): number {
    return 2;
  }

  protected readonly config: MySqlDriverConfiguration;

  protected readonly pool: Pool<MySQLConnection>;

  /**
   * Class constructor.
   */
  public constructor(
    config: MySqlDriverConfiguration & {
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

    const { pool, readOnly, ...restConfig } = config;
    this.config = {
      host: getEnv('dbHost', { dataSource, preAggregations }),
      database: getEnv('dbName', { dataSource, preAggregations }),
      port: getEnv('dbPort', { dataSource, preAggregations }),
      user: getEnv('dbUser', { dataSource, preAggregations }),
      password: getEnv('dbPass', { dataSource, preAggregations }),
      socketPath: getEnv('dbSocketPath', { dataSource, preAggregations }),
      timezone: 'Z',
      ssl: this.getSslOptions(dataSource, preAggregations) as any,
      dateStrings: true,
      decimalNumbers: false,
      readOnly: readOnly !== undefined ? readOnly : true,
      ...restConfig,
    };

    const poolName = createPoolName('mysql', dataSource, preAggregations);
    this.pool = new Pool(poolName, {
      create: async () => {
        // Extract driver-specific options that mysql2 doesn't recognize
        const { readOnly: _, loadPreAggregationWithoutMetaLock: __, storeTimezone: ___, ...connectionConfig } = this.config;
        const conn: any = mysql.createConnection(connectionConfig);
        const connect = promisify(conn.connect.bind(conn));

        if (conn.on) {
          conn.on('error', () => {
            conn.destroy();
          });
        }
        conn.execute = promisify(conn.query.bind(conn));

        await connect();

        return conn;
      },
      validate: async (connection) => {
        try {
          await connection.execute('SELECT 1');
        } catch (e) {
          this.databasePoolError(e);
          return false;
        }
        return true;
      },
      destroy: (connection) => promisify(connection.end.bind(connection))(),
    }, {
      min: 0,
      max:
        config.maxPoolSize ||
        getEnv('dbMaxPoolSize', { dataSource, preAggregations }) ||
        8,
      evictionRunIntervalMillis: 10000,
      softIdleTimeoutMillis: 30000,
      idleTimeoutMillis: 30000,
      testOnBorrow: true,
      acquireTimeoutMillis: 20000,
      ...pool
    });
  }

  protected primaryKeysQuery(conditionString?: string): string | null {
    // The `columns` alias is what the conditionString from getColumnsForSpecificTables() refers to
    return `SELECT
      columns.table_schema as ${this.quoteIdentifier('table_schema')},
      columns.table_name as ${this.quoteIdentifier('table_name')},
      columns.column_name as ${this.quoteIdentifier('column_name')}
  FROM
      information_schema.key_column_usage AS columns
  WHERE
      columns.constraint_name = 'PRIMARY'
      AND columns.table_schema NOT IN ('information_schema', 'mysql', 'performance_schema', 'sys')
      ${conditionString ? ` AND (${conditionString})` : ''}
  ORDER BY
      columns.table_schema,
      columns.table_name,
      columns.ordinal_position;`;
  }

  protected foreignKeysQuery(conditionString?: string): string | null {
    // In MySQL, key_column_usage.table_name/column_name is the referencing side of a foreign key,
    // the referenced side lives in referenced_table_name/referenced_column_name
    return `SELECT
        columns.table_schema as ${this.quoteIdentifier('table_schema')},
        columns.table_name as ${this.quoteIdentifier('table_name')},
        columns.column_name as ${this.quoteIdentifier('column_name')},
        columns.referenced_table_name as ${this.quoteIdentifier('target_table')},
        columns.referenced_column_name as ${this.quoteIdentifier('target_column')}
    FROM
        information_schema.key_column_usage AS columns
    WHERE
        columns.referenced_table_name IS NOT NULL
        AND columns.table_schema NOT IN ('information_schema', 'mysql', 'performance_schema', 'sys')${conditionString ? ` AND (${conditionString})` : ''};`;
  }

  public readOnly() {
    return !!this.config.readOnly;
  }

  /**
   * Cancelling stops the statement that `fn` passed to `onStart` right before it sent it, in MySQL.
   */
  protected withConnection<T>(fn: (conn: MySQLConnection, onStart?: OnStatementStart) => Promise<T>): CancelablePromise<T> {
    let cancelled = false;
    let settled = false;
    let running: { connectionId: number, sql: () => string } | undefined;
    let killing: Promise<void> | undefined;
    let mayBeKilled = false;

    const throwIfCancelled = () => {
      if (cancelled) {
        throw new Error('Query cancelled');
      }
    };

    const run = async (): Promise<T> => {
      const conn = await this.pool.acquire();

      try {
        throwIfCancelled();
        const [{ connectionId }] = await conn.execute('select connection_id() as connectionId');
        throwIfCancelled();

        const result = await fn(conn, (query, values) => {
          throwIfCancelled();
          running = { connectionId, sql: () => conn.format(query, values) };
        });
        throwIfCancelled();
        return result;
      } catch (e) {
        throwIfCancelled();
        throw e;
      } finally {
        settled = true;
        // The next query on this connection must not be the one that a late KILL hits
        await killing?.catch(() => undefined);
        await (mayBeKilled ? this.pool.destroy(conn) : this.pool.release(conn));
      }
    };

    return decorateWithCancel(run(), async () => {
      // `cancelCombinator` cancels every saved promise, finished ones included
      if (settled) {
        return;
      }

      cancelled = true;
      if (running) {
        mayBeKilled = true;
        // The queue cancels again after a failure, which then needs a new attempt
        killing ??= this.killQuery(running.connectionId, running.sql()).catch((e) => {
          killing = undefined;
          throw e;
        });
        await killing;
      }
    });
  }

  /**
   * Uses a connection of its own: the pool may have none left because of the queries to cancel.
   */
  protected async killQuery(connectionId: number, sql: string): Promise<void> {
    // eslint-disable-next-line no-underscore-dangle
    const conn: MySQLConnection = await (<any> this.pool)._factory.create();

    try {
      // Behind a load balancer or a proxy, the id can belong to somebody else's query
      const [process] = await conn.execute(
        'SELECT info AS info FROM information_schema.processlist WHERE id = ?',
        [connectionId]
      );
      if (!isShownAs(sql, process?.info || '')) {
        throw new Error(`Can't stop the query: connection ${connectionId} doesn't run it`);
      }
      await conn.execute(`KILL ${connectionId}`);
    } finally {
      // eslint-disable-next-line no-underscore-dangle
      await (<any> this.pool)._factory.destroy(conn);
    }
  }

  public async testConnection() {
    // eslint-disable-next-line no-underscore-dangle
    const conn: MySQLConnection = await (<any> this.pool)._factory.create();

    try {
      return await conn.execute('SELECT 1');
    } finally {
      // eslint-disable-next-line no-underscore-dangle
      await (<any> this.pool)._factory.destroy(conn);
    }
  }

  public async createTable(quotedTableName: string, columns: TableColumn[]): Promise<void> {
    if (quotedTableName.length > 64) {
      throw new Error('MySQL can not work with table names longer than 64 symbols. ' +
        `Consider using the 'sqlAlias' attribute in your cube definition for ${quotedTableName}.`);
    }
    return super.createTable(quotedTableName, columns);
  }

  // Not `async`: QueryCache registers the returned promise's `cancel`, which a new promise would drop
  public query(query: string, values: unknown[]): Promise<any> {
    return this.withConnection(async (conn, onStart) => {
      await this.setTimeZone(conn);

      onStart?.(query, values);
      return conn.execute(query, values);
    });
  }

  protected setTimeZone(conn: MySQLConnection) {
    return conn.execute(`SET time_zone = '${this.config.storeTimezone || '+00:00'}'`, []);
  }

  public async release() {
    await this.pool.drain();
    await this.pool.clear();
  }

  public informationSchemaQuery() {
    return `${super.informationSchemaQuery()} AND columns.table_schema = '${this.config.database}'`;
  }

  public quoteIdentifier(identifier: string) {
    return `\`${identifier}\``;
  }

  public fromGenericType(columnType: GenericDataBaseType) {
    return GenericTypeToMySql[columnType] || super.fromGenericType(columnType);
  }

  public loadPreAggregationIntoTable(preAggregationTableName: string, loadSql: any, params: any, tx: any) {
    if (this.config.loadPreAggregationWithoutMetaLock) {
      return this.cancelCombinator(async (saveCancelFn: any) => {
        await saveCancelFn(this.query(`${loadSql} LIMIT 0`, params));
        await saveCancelFn(this.query(loadSql.replace(/^CREATE TABLE (\S+) AS/i, 'INSERT INTO $1'), params));
      });
    }

    return super.loadPreAggregationIntoTable(preAggregationTableName, loadSql, params, tx);
  }

  public async stream(query: string, values: unknown[], { highWaterMark }: StreamOptions) {
    // eslint-disable-next-line no-underscore-dangle
    const conn: MySQLConnection = await (<any> this.pool)._factory.create();

    try {
      await this.setTimeZone(conn);

      const [rowStream, fields] = await (
        new Promise<[any, mysql.FieldPacket[]]>((resolve, reject) => {
          const stream = conn.query(query, values).stream({ highWaterMark });

          stream.on('fields', (f: mysql.FieldPacket[]) => {
            resolve([stream, f]);
          });
          stream.on('error', (e: Error) => {
            reject(e);
          });
        })
      );

      return {
        rowStream,
        types: this.mapFieldsToGenericTypes(fields),
        release: async () => {
          // eslint-disable-next-line no-underscore-dangle
          await (<any> this.pool)._factory.destroy(conn);
        }
      };
    } catch (e) {
      // eslint-disable-next-line no-underscore-dangle
      await (<any> this.pool)._factory.destroy(conn);

      throw e;
    }
  }

  protected mapFieldsToGenericTypes(fields: mysql.FieldPacket[] | mysql.FieldPacket[][]) {
    // mysql2 returns FieldPacket[] in callbacks
    const fieldArray = Array.isArray(fields) && fields.length > 0 && Array.isArray(fields[0])
      ? fields[0] as mysql.FieldPacket[]
      : fields as mysql.FieldPacket[];

    return fieldArray.map((field) => {
      // @ts-ignore
      let dbType = mysql.Types[field.type || 0];

      if (field.type && field.type in MySqlNativeToMySqlType) {
        // @ts-ignore
        dbType = MySqlNativeToMySqlType[field.type];
      }

      return {
        name: field.name,
        type: this.toGenericType(dbType)
      };
    });
  }

  // Not `async`, for the same reason as `query()`
  public downloadQueryResults(query: string, values: unknown[], options: DownloadQueryResultsOptions): Promise<any> {
    if ((options || {}).streamImport) {
      return this.stream(query, values, options);
    }

    return this.withConnection(async (conn, onStart) => {
      await this.setTimeZone(conn);

      onStart?.(query, values);
      return new Promise((resolve, reject) => {
        conn.query(query, values, (err: any, rows: any, fields: any) => {
          if (err) {
            reject(err);
          } else {
            resolve({
              rows,
              types: this.mapFieldsToGenericTypes(fields as mysql.FieldPacket[]),
            });
          }
        });
      });
    });
  }

  public toColumnValue(value: any, genericType: GenericDataBaseType) {
    if (genericType === 'timestamp' && typeof value === 'string') {
      return value && value.replace('Z', '');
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

  protected isDownloadTableDataRow(tableData: DownloadTableData): tableData is DownloadTableMemoryData {
    return (<DownloadTableMemoryData> tableData).rows !== undefined;
  }

  public async uploadTableWithIndexes(
    table: string,
    columns: TableStructure,
    tableData: DownloadTableData,
    indexesSql: IndexesSQL
  ) {
    if (!this.isDownloadTableDataRow(tableData)) {
      throw new Error(`${this.constructor} driver supports only rows upload`);
    }

    await this.createTable(table, columns);

    try {
      const batchSize = 1000; // TODO make dynamic?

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
          params
        );
      }

      for (let i = 0; i < indexesSql.length; i++) {
        const [query, p] = indexesSql[i].sql;
        await this.query(query, p);
      }
    } catch (e) {
      await this.dropTable(table);
      throw e;
    }
  }

  public override async tableColumnTypes(table: string): Promise<TableStructure> {
    return this.tableColumnTypesWithPrecision(table);
  }

  protected override toGenericType(columnType: string, precision?: number | null, scale?: number | null): GenericDataBaseType {
    return MySqlToGenericType[columnType.toLowerCase()] ||
      MySqlToGenericType[columnType.toLowerCase().split('(')[0]] ||
      super.toGenericType(columnType, precision, scale);
  }

  public capabilities(): DriverCapabilities {
    return {
      incrementalSchemaLoading: true,
    };
  }
}
