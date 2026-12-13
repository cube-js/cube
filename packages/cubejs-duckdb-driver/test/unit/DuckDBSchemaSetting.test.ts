import { mkdtemp, rm } from 'fs/promises';
import { tmpdir } from 'os';
import { join } from 'path';
import { DuckDBDriver } from '../../src';

// `warehouse` is the database Cube opens; `other` is attached next to it and has
// schemas with the same names, so a filter that ignores the database shows up.
const WAREHOUSE_SQL = `
  CREATE SCHEMA analytics;
  CREATE TABLE main.orders (id INTEGER);
  CREATE TABLE analytics.events (id INTEGER);
`;

const OTHER_SQL = `
  CREATE SCHEMA analytics;
  CREATE TABLE main.customers (id INTEGER);
  CREATE TABLE analytics.visits (id INTEGER);
`;

type Tables = Record<string, string[]>;

function byTableSchema(rows: { schema_name: string, table_name: string }[]): Tables {
  const result: Tables = {};

  for (const { schema_name: schema, table_name: table } of rows) {
    result[schema] = [...(result[schema] || []), table].sort();
  }

  return result;
}

describe('DuckDBDriver with the schema setting', () => {
  let directory: string;
  let warehousePath: string;
  let otherPath: string;

  jest.setTimeout(2 * 60 * 1000);

  beforeAll(async () => {
    directory = await mkdtemp(join(tmpdir(), 'cube-duckdb-schema-'));
    warehousePath = join(directory, 'warehouse.duckdb');
    otherPath = join(directory, 'other.duckdb');

    for (const [path, sql] of [[warehousePath, WAREHOUSE_SQL], [otherPath, OTHER_SQL]]) {
      const setup = new DuckDBDriver({ databasePath: path });

      try {
        await setup.query(sql);
      } finally {
        await setup.release();
      }
    }
  });

  afterAll(async () => {
    await rm(directory, { recursive: true, force: true });
  });

  async function withDriver<T>(schema: string | undefined, fn: (driver: DuckDBDriver) => Promise<T>): Promise<T> {
    const driver = new DuckDBDriver({
      databasePath: warehousePath,
      initSql: `ATTACH '${otherPath}' AS other (READ_ONLY)`,
      schema,
    });

    try {
      return await fn(driver);
    } finally {
      await driver.release();
    }
  }

  test.each<[string, string | undefined, Tables]>([
    ['a schema name', 'main', { main: ['orders'] }],
    ['another schema name', 'analytics', { analytics: ['events'] }],
    ['a database name lists every schema in it', 'warehouse', { main: ['orders'], analytics: ['events'] }],
    ['a database and schema name', 'warehouse.analytics', { analytics: ['events'] }],
    ['no value lists every database', undefined, { main: ['customers', 'orders'], analytics: ['events', 'visits'] }],
  ])('%s', async (_, schema, expected) => {
    await withDriver(schema, async (driver) => {
      const tablesSchema = await driver.tablesSchema();
      const fromTablesSchema: Tables = {};

      for (const [schemaName, tables] of Object.entries(tablesSchema)) {
        fromTablesSchema[schemaName] = Object.keys(tables as object).sort();
      }

      expect(fromTablesSchema).toEqual(expected);

      // The incremental path: schemas, then their tables, then the columns of those tables.
      const schemas = await driver.getSchemas();
      expect(schemas.map(s => s.schema_name).sort()).toEqual(Object.keys(expected).sort());

      const tables = await driver.getTablesForSpecificSchemas(schemas);
      expect(byTableSchema(tables)).toEqual(expected);

      const columns = await driver.getColumnsForSpecificTables(tables);
      expect(byTableSchema(columns)).toEqual(expected);
    });
  });

  test('reads the value from CUBEJS_DB_DUCKDB_SCHEMA', async () => {
    process.env.CUBEJS_DB_DUCKDB_SCHEMA = 'analytics';

    try {
      const tables = await withDriver(undefined, driver => driver.getTablesForSpecificSchemas([{ schema_name: 'analytics' }]));
      expect(byTableSchema(tables)).toEqual({ analytics: ['events'] });
    } finally {
      delete process.env.CUBEJS_DB_DUCKDB_SCHEMA;
    }
  });
});
