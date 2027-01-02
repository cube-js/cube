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

const ANALYTICS_SQL = `
  CREATE TABLE main.reports (id INTEGER);
`;

type Tables = Record<string, string[]>;

function sortTables(tables: Tables): Tables {
  return Object.fromEntries(Object.entries(tables).map(([schema, names]) => [schema, [...names].sort()]));
}

function byTableSchema(rows: { schema_name: string, table_name: string }[]): Tables {
  const result: Tables = {};

  for (const { schema_name: schema, table_name: table } of rows) {
    (result[schema] ??= []).push(table);
  }

  return sortTables(result);
}

describe('DuckDBDriver with the schema setting', () => {
  const originalSchema = process.env.CUBEJS_DB_DUCKDB_SCHEMA;
  let directory: string;
  let warehousePath: string;
  let otherPath: string;
  let analyticsPath: string;

  jest.setTimeout(2 * 60 * 1000);

  beforeAll(async () => {
    delete process.env.CUBEJS_DB_DUCKDB_SCHEMA;
    directory = await mkdtemp(join(tmpdir(), 'cube-duckdb-schema-'));
    warehousePath = join(directory, 'warehouse.duckdb');
    otherPath = join(directory, 'other.duckdb');
    analyticsPath = join(directory, 'analytics.duckdb');

    for (const [path, sql] of [[warehousePath, WAREHOUSE_SQL], [otherPath, OTHER_SQL], [analyticsPath, ANALYTICS_SQL]]) {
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

    if (originalSchema !== undefined) {
      process.env.CUBEJS_DB_DUCKDB_SCHEMA = originalSchema;
    }
  });

  async function withDriver<T>(
    schema: string | undefined,
    fn: (driver: DuckDBDriver) => Promise<T>,
    initSql = `ATTACH '${otherPath}' AS other (READ_ONLY)`,
  ): Promise<T> {
    const driver = new DuckDBDriver({ databasePath: warehousePath, initSql, schema });

    try {
      return await fn(driver);
    } finally {
      await driver.release();
    }
  }

  // `queryable`: the listed `schema.table` names resolve in queries. They don't for a database
  // that initSql attaches, because `SET schema` runs before initSql.
  test.each<[string, string | undefined, Tables, boolean]>([
    ['a schema name', 'main', { main: ['orders'] }, true],
    ['a schema name in another case', 'MAIN', { main: ['orders'] }, true],
    ['another schema name', 'analytics', { analytics: ['events'] }, true],
    ['a database name lists every schema in it', 'warehouse', { main: ['orders'], analytics: ['events'] }, true],
    ['a database and schema name', 'warehouse.analytics', { analytics: ['events'] }, true],
    ['a database and schema name in another case', 'Warehouse.Analytics', { analytics: ['events'] }, true],
    ['a database attached in initSql', 'other', { main: ['customers'], analytics: ['visits'] }, false],
    ['a schema of a database attached in initSql', 'other.analytics', { analytics: ['visits'] }, false],
    ['a name that matches nothing lists nothing', 'missing', {}, true],
    ['no value lists every database', undefined, { main: ['customers', 'orders'], analytics: ['events', 'visits'] }, false],
  ])('%s', async (_, schema, expected, queryable) => {
    await withDriver(schema, async (driver) => {
      const tablesSchema = await driver.tablesSchema();
      const fromTablesSchema = sortTables(Object.fromEntries(
        Object.entries(tablesSchema).map(([schemaName, tables]) => [schemaName, Object.keys(tables)])
      ));

      expect(fromTablesSchema).toEqual(expected);

      if (queryable) {
        for (const [schemaName, tables] of Object.entries(expected)) {
          for (const table of tables) {
            await expect(driver.query(`SELECT count(*) FROM ${schemaName}.${table}`)).resolves.toHaveLength(1);
          }
        }
      }

      const schemas = await driver.getSchemas();
      expect(schemas.map(s => s.schema_name).sort()).toEqual(Object.keys(expected).sort());

      if (schemas.length) {
        const tables = await driver.getTablesForSpecificSchemas(schemas);
        expect(byTableSchema(tables)).toEqual(expected);

        const columns = await driver.getColumnsForSpecificTables(tables);
        expect(byTableSchema(columns)).toEqual(expected);
      }
    });
  });

  test('a schema of the current database wins over a database with the same name', async () => {
    const initSql = `ATTACH '${analyticsPath}' AS analytics (READ_ONLY)`;

    await withDriver('analytics', async (driver) => {
      expect(Object.keys(await driver.tablesSchema())).toEqual(['analytics']);
      expect(byTableSchema(await driver.getTablesForSpecificSchemas(await driver.getSchemas()))).toEqual({ analytics: ['events'] });
    }, initSql);
  });

  test('the schema option sets where unqualified table names resolve', async () => {
    await withDriver('analytics', async (driver) => {
      expect(await driver.query('SELECT count(*) AS count FROM events')).toEqual([{ count: '0' }]);
    });
  });

  test('reads the value from CUBEJS_DB_DUCKDB_SCHEMA', async () => {
    process.env.CUBEJS_DB_DUCKDB_SCHEMA = 'analytics';

    try {
      await withDriver(undefined, async (driver) => {
        expect((await driver.getSchemas()).map(s => s.schema_name)).toEqual(['analytics']);
        expect(await driver.query('SELECT count(*) AS count FROM events')).toEqual([{ count: '0' }]);
      });
    } finally {
      delete process.env.CUBEJS_DB_DUCKDB_SCHEMA;
    }
  });
});
