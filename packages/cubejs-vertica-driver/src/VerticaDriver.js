const { Pool } = require('vertica-nodejs');
const { BaseDriver } = require('@cubejs-backend/query-orchestrator');
const { getEnv, assertDataSource } = require('@cubejs-backend/shared');
const VerticaQuery = require('./VerticaQuery');

const defaultGenericType = 'text';
const VerticaTypeToGenericType = {
  boolean: 'boolean',
  int: 'bigint',
  float: 'double',
  date: 'date',
  timestamp: 'timestamp',
  timestamptz: 'timestamp',
  numeric: 'decimal',
};

const connectListener = async (client) => {
  await client.query('SET TIMEZONE TO \'UTC\'');
};

class VerticaDriver extends BaseDriver {
  constructor(config = {}) {
    super();

    const dataSource = config.dataSource || assertDataSource('default');
    const preAggregations = config.preAggregations || false;
    const host = config.host || getEnv('dbHost', { dataSource, preAggregations });
    // vertica-nodejs ignores `tls_mode` once `tls_config` is set, so leave TLS
    // to `V_TLS_MODE` or a connection string when they may turn TLS on:
    // otherwise `CUBEJS_DB_SSL` alone could silently drop the certificate
    // verification they ask for.
    const tlsMode = config.tls_mode || process.env.V_TLS_MODE;
    const ssl = (tlsMode && tlsMode !== 'disable') || config.connectionString
      ? undefined
      : this.getSslOptions(dataSource, preAggregations);

    this.pool = new Pool({
      max:
        getEnv('dbMaxPoolSize', { dataSource, preAggregations }) ||
        config.maxPoolSize || 8,
      host,
      database: getEnv('dbName', { dataSource, preAggregations }),
      port: getEnv('dbPort', { dataSource, preAggregations }),
      user: getEnv('dbUser', { dataSource, preAggregations }),
      password: getEnv('dbPass', { dataSource, preAggregations }),
      // vertica-nodejs ignores `ssl` and passes `tls_config` to `tls.connect()`
      // as is. `host` lets it verify the certificate against the server's name.
      ...(ssl ? { tls_config: { host, ...ssl } } : {}),
      ...config,
    });

    this.pool.addListener('connect', connectListener);
  }

  static dialectClass() {
    return VerticaQuery;
  }

  async query(query, values) {
    const queryResult = await this.pool.query(query, values);
    return queryResult.rows;
  }

  readOnly() {
    return true;
  }

  async testConnection() {
    return this.query('SELECT 1 AS n');
  }

  async release() {
    return this.pool.end();
  }

  informationSchemaQuery() {
    return `
      SELECT
        column_name,
        table_name,
        table_schema,
        data_type
      FROM v_catalog.columns;
    `;
  }

  async createSchemaIfNotExists(schemaName) {
    return this.query(`CREATE SCHEMA IF NOT EXISTS ${schemaName};`);
  }

  getTablesQuery(schemaName) {
    return this.query(
      `SELECT table_name FROM v_catalog.tables WHERE table_schema = ${this.param(0)}`,
      [schemaName]
    );
  }

  async tableColumnTypes(table) {
    const [schema, name] = table.split('.');

    const columns = await this.query(
      `SELECT
        column_name,
        data_type,
        numeric_precision,
        numeric_scale
      FROM v_catalog.columns
      WHERE table_name = ${this.param(0)}
        AND table_schema = ${this.param(1)}`,
      [name, schema]
    );

    return columns.map(c => ({ name: c.column_name, type: this.toGenericType(c.data_type, c.numeric_precision, c.numeric_scale) }));
  }

  toGenericType(columnType, precision, scale) {
    const type = columnType.toLowerCase().replace(/\([0-9,]+\)/, '');
    const genericType = VerticaTypeToGenericType[type] || defaultGenericType;

    if (genericType === 'decimal' && precision && scale && getEnv('preciseDecimalInCubestore')) {
      return `decimal(${precision}, ${scale})`;
    }

    return genericType;
  }
}

module.exports = VerticaDriver;
module.exports.VerticaDriver = VerticaDriver;
