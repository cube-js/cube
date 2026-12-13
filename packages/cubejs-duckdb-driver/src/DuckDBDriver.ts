import {
  BaseDriver,
  DriverInterface,
  StreamOptions,
  QueryOptions,
  StreamTableData,
  GenericDataBaseType,
} from '@cubejs-backend/base-driver';
import { escapeStringLiteral, getEnv } from '@cubejs-backend/shared';
import { finished } from 'stream/promises';
import { DuckDBConnection, DuckDBInstance } from '@duckdb/node-api';

import { DuckDBQuery } from './DuckDBQuery';
import { DuckDBRowStream } from './RowStream';
import { buildTransform, convertDuckDBParams, transformChunk } from './Transform';

const { version } = require('../../package.json');

export type DuckDBDriverConfiguration = {
  databasePath?: string,
  dataSource?: string,
  initSql?: string,
  motherDuckToken?: string,
  schema?: string,
  duckdbS3UseCredentialChain?: boolean,
  preAggregations?: boolean,
};

type InitPromise = {
  defaultConnection: DuckDBConnection,
  instance: DuckDBInstance;
};

type ExecFn = (sql: string) => Promise<unknown>;

const DuckDBToGenericType: Record<string, GenericDataBaseType> = {
  // DATE_TRUNC returns DATE, but Cube Store still doesn't support DATE type;
  // Transform renders DATE values as ISO timestamps anyway, so declaring them timestamp is safe
  date: 'timestamp',
  // SUM over INTEGER/BIGINT returns HUGEINT. Cube Store's bare `decimal` is DECIMAL(18,5) and
  // `bigint` is i64, both too narrow for these, so they go to its 128-bit `int96`.
  hugeint: 'int96',
  uhugeint: 'int96',
  ubigint: 'int96',
  uinteger: 'bigint',
  usmallint: 'int',
  utinyint: 'int',
};

export class DuckDBDriver extends BaseDriver implements DriverInterface {
  protected initPromise: Promise<InitPromise> | null = null;

  protected readonly schema: string;

  public constructor(
    protected readonly config: DuckDBDriverConfiguration = {},
  ) {
    super();

    this.schema = this.config.schema || getEnv('duckdbSchema', this.config);
  }

  protected override toGenericType(columnType: string, precision?: number | null, scale?: number | null): GenericDataBaseType {
    const match = columnType.trim().toLowerCase().match(/^numeric\s*\(\s*(\d+)\s*,\s*(\d+)\s*\)$/i);

    if (match) {
      precision = Number(match[1]);
      scale = Number(match[2]);
    }

    return DuckDBToGenericType[columnType.toLowerCase()] || super.toGenericType(columnType.toLowerCase(), precision, scale);
  }

  private async installExtensions(extensions: string[], execAsync: ExecFn, repository: string = ''): Promise<void> {
    repository = repository ? ` FROM ${repository}` : '';

    for (const extension of extensions) {
      try {
        await execAsync(`INSTALL ${extension}${repository}`);
      } catch (e) {
        if (this.logger) {
          console.error(`DuckDB - error on installing ${extension}`, { e });
        }
        throw e;
      }
    }
  }

  private async loadExtensions(extensions: string[], execAsync: ExecFn): Promise<void> {
    for (const extension of extensions) {
      try {
        await execAsync(`LOAD ${extension}`);
      } catch (e) {
        if (this.logger) {
          console.error(`DuckDB - error on loading ${extension}`, { e });
        }
        throw e;
      }
    }
  }

  protected async init(): Promise<InitPromise> {
    const token = this.config.motherDuckToken || getEnv('duckdbMotherDuckToken', this.config);
    const dbPath = this.config.databasePath || getEnv('duckdbDatabasePath', this.config);
    let dbUrl: string;
    if (dbPath) {
      dbUrl = dbPath;
    } else if (token) {
      dbUrl = `md:?motherduck_token=${token}&custom_user_agent=Cube/${version}`;
    } else {
      dbUrl = ':memory:';
    }

    let dbOptions: Record<string, string> | undefined;
    if (token) {
      dbOptions = { custom_user_agent: `Cube/${version}` };
    }

    const instance = await DuckDBInstance.create(dbUrl, dbOptions);
    let defaultConnection: DuckDBConnection | undefined;

    try {
      defaultConnection = await instance.connect();
      await this.configureConnection(defaultConnection);

      return { defaultConnection, instance };
    } catch (e) {
      try {
        defaultConnection?.closeSync();
      } finally {
        instance.closeSync();
      }

      throw e;
    }
  }

  private async configureConnection(connection: DuckDBConnection): Promise<void> {
    const execAsync: ExecFn = (sql: string) => connection.run(sql);

    const configuration = [
      {
        key: 's3_region',
        value: getEnv('duckdbS3Region', this.config),
      },
      {
        key: 's3_endpoint',
        value: getEnv('duckdbS3Endpoint', this.config),
      },
      {
        key: 's3_access_key_id',
        value: getEnv('duckdbS3AccessKeyId', this.config),
      },
      {
        key: 's3_secret_access_key',
        value: getEnv('duckdbS3SecretAccessKeyId', this.config),
      },
      {
        key: 'memory_limit',
        value: getEnv('duckdbMemoryLimit', this.config),
      },
      {
        key: 'schema',
        value: this.schema,
      },
      {
        key: 's3_use_ssl',
        value: getEnv('duckdbS3UseSsl', this.config),
      },
      {
        key: 's3_url_style',
        value: getEnv('duckdbS3UrlStyle', this.config),
      },
      {
        key: 's3_session_token',
        value: getEnv('duckdbS3SessionToken', this.config),
      }
    ];

    for (const { key, value } of configuration) {
      if (value) {
        try {
          await execAsync(`SET ${key}=${escapeStringLiteral(value)}`);
        } catch (e) {
          if (this.logger) {
            console.error(`DuckDB - error on configuration, key: ${key}`, {
              e
            });
          }
        }
      }
    }

    const useCredentialChain = this.config.duckdbS3UseCredentialChain || getEnv('duckdbS3UseCredentialChain', this.config);
    if (useCredentialChain) {
      try {
        await execAsync('CREATE SECRET (TYPE S3, PROVIDER \'CREDENTIAL_CHAIN\')');
      } catch (e) {
        if (this.logger) {
          console.error('DuckDB - error on creating S3 credential chain secret', { e });
        }
        throw e;
      }
    }

    const officialExtensions = getEnv('duckdbExtensions', this.config);
    await this.installExtensions(officialExtensions, execAsync);
    await this.loadExtensions(officialExtensions, execAsync);
    const communityExtensions = getEnv('duckdbCommunityExtensions', this.config);
    // @see https://duckdb.org/community_extensions/
    await this.installExtensions(communityExtensions, execAsync, 'community');
    await this.loadExtensions(communityExtensions, execAsync);

    if (this.config.initSql) {
      try {
        await execAsync(this.config.initSql);
      } catch (e) {
        if (this.logger) {
          console.error('DuckDB - error on init sql (skipping)', {
            e
          });
        }
      }
    }
  }

  // Matches the value by name, ignoring case, the way `SET schema` resolves it. Reading the value,
  // not the connection's state, still lists a database that initSql attaches after that SET.
  protected schemaCondition(): string | null {
    if (!this.schema) {
      return null;
    }

    const dot = this.schema.indexOf('.');
    if (dot !== -1) {
      const database = escapeStringLiteral(this.schema.slice(0, dot));
      const schema = escapeStringLiteral(this.schema.slice(dot + 1));

      return `(lower(table_catalog) = lower(${database}) AND lower(table_schema) = lower(${schema}))`;
    }

    // A schema of the current database wins over a database with the same name.
    const value = escapeStringLiteral(this.schema);
    const isSchema = `table_catalog = current_database() AND lower(table_schema) = lower(${value})`;
    const schemaExists = `EXISTS (SELECT 1 FROM information_schema.schemata WHERE catalog_name = current_database() AND lower(schema_name) = lower(${value}))`;

    return `((${isSchema}) OR (lower(table_catalog) = lower(${value}) AND NOT ${schemaExists}))`;
  }

  protected schemaFilter(): string {
    const condition = this.schemaCondition();

    return condition ? ` AND ${condition}` : '';
  }

  public override informationSchemaQuery(): string {
    return `${super.informationSchemaQuery()}${this.schemaFilter()}`;
  }

  public override getSchemasQuery(): string {
    const condition = this.schemaCondition();
    if (condition) {
      return `
        SELECT table_schema as ${super.quoteIdentifier('schema_name')}
        FROM information_schema.tables
        WHERE ${condition}
        GROUP BY table_schema
      `;
    }

    return super.getSchemasQuery();
  }

  protected override getTablesForSpecificSchemasQuery(schemasPlaceholders: string): string {
    return `${super.getTablesForSpecificSchemasQuery(schemasPlaceholders)}${this.schemaFilter()}`;
  }

  protected override getColumnsForSpecificTablesQuery(conditionString: string): string {
    return super.getColumnsForSpecificTablesQuery(`(${conditionString})${this.schemaFilter()}`);
  }

  protected async getInitiatedState(): Promise<InitPromise> {
    if (!this.initPromise) {
      this.initPromise = this.init();
    }

    try {
      return await this.initPromise;
    } catch (e) {
      this.initPromise = null;

      throw e;
    }
  }

  public static dialectClass() {
    return DuckDBQuery;
  }

  public async query<R = unknown>(query: string, values: unknown[] = [], _options?: QueryOptions): Promise<R[]> {
    const { defaultConnection } = await this.getInitiatedState();

    const result = await defaultConnection.run(query, convertDuckDBParams(values));
    const transform = buildTransform(result.columnNames(), result.columnTypes());
    const rows: R[] = [];

    for (const chunk of await result.fetchAllChunks()) {
      for (const row of transformChunk(chunk, transform)) {
        rows.push(row as R);
      }
    }

    return rows;
  }

  public async stream(
    query: string,
    values: unknown[],
    { highWaterMark }: StreamOptions
  ): Promise<StreamTableData> {
    const { instance } = await this.getInitiatedState();

    // new connection, because stream can break with
    // Attempting to execute an unsuccessful or closed pending query result
    // PreAggregation queue has a concurrency limit, it's why pool is not needed here
    const connection = await instance.connect();
    let closed = false;
    const close = () => {
      if (!closed) {
        closed = true;
        connection.closeSync();
      }
    };

    try {
      const result = await connection.stream(query, convertDuckDBParams(values));
      const transform = buildTransform(result.columnNames(), result.columnTypes());

      // Chunks are fetched lazily, so the connection lives until the stream is destroyed,
      // which covers completion, release(), destroy() and an early `break` alike.
      const rowStream = new DuckDBRowStream(result, transform, close, highWaterMark);

      return {
        rowStream,
        release: async () => {
          rowStream.destroy();
          await finished(rowStream, { cleanup: true }).catch(() => {
            // the consumer already received the destroy error
          });
        }
      };
    } catch (e) {
      close();

      throw e;
    }
  }

  public async testConnection(): Promise<void> {
    await this.query('SELECT 1', []);
  }

  public readOnly() {
    return false;
  }

  public async release(): Promise<void> {
    if (this.initPromise) {
      const { initPromise } = this;
      this.initPromise = null;
      const { defaultConnection, instance } = await initPromise;

      try {
        defaultConnection.closeSync();
      } finally {
        instance.closeSync();
      }
    }
  }
}
