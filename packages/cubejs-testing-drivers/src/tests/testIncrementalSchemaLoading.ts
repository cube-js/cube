import { jest, expect, beforeAll, afterAll } from '@jest/globals';
import {
  BaseDriver, QuerySchemasResult, QueryTablesResult,
} from '@cubejs-backend/base-driver';
import { Environment } from '../types/Environment';
import {
  getFixtures,
  getCreateQueries,
  getDriver,
  runEnvironment,
} from '../helpers';

type SchemaListing = {
  getSchemas: () => Promise<QuerySchemasResult[]>,
  getTables: () => Promise<QueryTablesResult[]>,
};

// Listing the whole account takes 40 seconds or more in Athena and BigQuery, so each list is
// loaded once, and testQueries starts loading before the first test. A failed load isn't kept.
export function createSchemaListing(driver: () => BaseDriver): SchemaListing {
  let schemas: Promise<QuerySchemasResult[]> | undefined;
  let tables: Promise<QueryTablesResult[]> | undefined;

  const getSchemas = () => {
    schemas ??= driver().getSchemas().catch((e) => {
      schemas = undefined;
      throw e;
    });
    return schemas;
  };

  const loadTables = async () => driver().getTablesForSpecificSchemas(
    (await getSchemas()).filter((s) => !!s.schema_name)
  );

  const getTables = () => {
    tables ??= loadTables().catch((e) => {
      tables = undefined;
      throw e;
    });
    return tables;
  };

  return { getSchemas, getTables };
}

export function incrementalSchemaLoadingSuite(
  execute: (name: string, test: () => Promise<void>) => void,
  driver: () => BaseDriver & { stream?: (query: string, values: string[], options: { highWaterMark: number }) => Promise<any> },
  tables: string[],
  { getSchemas, getTables }: SchemaListing
) {
  execute('should establish a connection', async () => {
    await driver().testConnection();
  });

  execute('should load and check driver capabilities', async () => {
    const capabilities = driver().capabilities();
    expect(capabilities).toHaveProperty('incrementalSchemaLoading');
    expect(capabilities.incrementalSchemaLoading).toBe(true);
  });

  execute('should load schemas', async () => {
    const inputSchemas = await getSchemas();
    expect(inputSchemas).toBeInstanceOf(Array);
    expect(inputSchemas.length).toBeGreaterThan(0);
    expect(inputSchemas).toContainEqual({
      schema_name: expect.any(String),
    });
  });

  execute('should load tables for specific schemas', async () => {
    const inputTables = await getTables();
    expect(inputTables).toBeInstanceOf(Array);
    expect(inputTables.length).toBeGreaterThan(0);
    expect(inputTables).toContainEqual({
      schema_name: expect.any(String),
      table_name: expect.any(String),
    });
  });

  execute('should load columns for specific tables', async () => {
    const createdTables = tables.map((t) => t.split('.').pop()?.toUpperCase());
    const inputTables = (await getTables()).filter((t) => createdTables.includes(t.table_name.toUpperCase()));
    const columnsForTables = await driver().getColumnsForSpecificTables(inputTables);
    expect(columnsForTables).toBeInstanceOf(Array);
    expect(columnsForTables.length).toBeGreaterThan(0);

    columnsForTables.forEach((it) => {
      expect(it.schema_name).toEqual(expect.any(String));
      expect(it.table_name).toEqual(expect.any(String));
      expect(it.column_name).toEqual(expect.any(String));
      expect(it.data_type).toEqual(expect.any(String));
    });
  });
}
