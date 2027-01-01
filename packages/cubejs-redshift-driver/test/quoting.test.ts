import { RedshiftDriver } from '../src/RedshiftDriver';

// Records the SQL instead of talking to Redshift. `SHOW` statements answer with
// one external schema, table and column, everything else with no rows.
class TestRedshiftDriver extends RedshiftDriver {
  public queries: string[] = [];

  public override async query<R = unknown>(query: string): Promise<R[]> {
    this.queries.push(query);

    const row = {
      schema_name: 'ext-schema', table_name: 'ext-table', column_name: 'id', data_type: 'integer'
    };

    return <R[]>(query.startsWith('SHOW') ? [row] : []);
  }

  public get showQueries() {
    return this.queries.filter(q => q.startsWith('SHOW'));
  }
}

describe('identifiers in SHOW statements', () => {
  const originalDbName = process.env.CUBEJS_DB_NAME;
  let driver: TestRedshiftDriver;

  beforeEach(() => {
    process.env.CUBEJS_DB_NAME = 'my-database';
    driver = new TestRedshiftDriver({ dataSource: 'default' });
  });

  afterEach(async () => {
    await driver.release();
    if (originalDbName === undefined) {
      delete process.env.CUBEJS_DB_NAME;
    } else {
      process.env.CUBEJS_DB_NAME = originalDbName;
    }
  });

  test('getSchemas() quotes the database', async () => {
    expect(await driver.getSchemas()).toEqual([{ schema_name: 'ext-schema' }]);
    expect(driver.showQueries).toEqual(['SHOW SCHEMAS FROM DATABASE "my-database"']);
  });

  test('getTablesForSpecificSchemas() quotes the database and the schema', async () => {
    await driver.getTablesForSpecificSchemas([{ schema_name: 'ext-schema' }]);
    expect(driver.showQueries).toEqual(['SHOW TABLES FROM SCHEMA "my-database"."ext-schema"']);
  });

  test('getColumnsForSpecificTables() quotes the database, the schema and the table', async () => {
    await driver.getColumnsForSpecificTables([{ schema_name: 'ext-schema', table_name: 'ext-table' }]);
    expect(driver.showQueries).toEqual(['SHOW COLUMNS FROM TABLE "my-database"."ext-schema"."ext-table"']);
  });

  test('tablesSchema() reads external tables of a hyphenated database', async () => {
    expect(await driver.tablesSchema()).toEqual({
      'ext-schema': { 'ext-table': [{ name: 'id', type: 'integer', attributes: [] }] },
    });
    expect(driver.showQueries).toEqual([
      'SHOW SCHEMAS FROM DATABASE "my-database"',
      'SHOW TABLES FROM SCHEMA "my-database"."ext-schema"',
      'SHOW COLUMNS FROM TABLE "my-database"."ext-schema"."ext-table"',
    ]);
  });
});
