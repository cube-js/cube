import { CubeStoreDriver } from '../src/CubeStoreDriver';

jest.mock('@cubejs-backend/native', () => ({
  parseCubestoreResultMessage: jest.fn(),
}));

class TestDriver extends CubeStoreDriver {
  public queries: [string, any[]][] = [];

  public constructor(protected readonly answer: (query: string) => any[]) {
    super();
  }

  public async query(query: string, values: any[] = []): Promise<any[]> {
    this.queries.push([query, values]);
    const rows: any = this.answer(query);
    // As the result of a native query, which isn't an array
    return new Proxy({}, {
      get: (_, name) => (typeof rows[name] === 'function' ? rows[name].bind(rows) : rows[name]),
    }) as any[];
  }
}

describe('Schema of Iceberg sources in CubeStoreDriver', () => {
  const column = (schema: string, table: string, name: string, type: string) => ({
    table_schema: schema, table_name: table, column_name: name, data_type: type,
  });

  const withSource = () => new TestDriver((query) => {
    if (query.includes('system.sources')) {
      return [{ name: 'lake' }];
    }
    const isIceberg = query.includes('`lake`.information_schema');
    if (query.includes('information_schema.schemata')) {
      return [{ schema_name: 'shop' }, { schema_name: 'sales.eu' }];
    }
    if (/schema_name.*,[^]*data_type/.test(query)) {
      return [{ schema_name: isIceberg ? 'shop' : 'dev', table_name: 't', column_name: 'id', data_type: 'int' }];
    }
    if (query.includes('information_schema.columns')) {
      return isIceberg ? [column('shop', 'orders', 'id', 'bigint'), column('sales.eu', 'orders', 'at', 'timestamp')] : [column('dev', 'users', 'id', 'int')];
    }
    if (query.includes('GROUP BY table_schema')) {
      return [{ schema_name: 'dev' }];
    }
    return [{ schema_name: isIceberg ? 'shop' : 'dev', table_name: 't' }];
  });

  it('lists tables with the name of their source', async () => {
    expect(await withSource().tablesSchema()).toEqual({
      dev: { users: [{ name: 'id', type: 'int', attributes: [] }] },
      'lake.shop': { orders: [{ name: 'id', type: 'bigint', attributes: [] }] },
      'lake.sales.eu': { orders: [{ name: 'at', type: 'timestamp', attributes: [] }] },
    });
    expect(await withSource().getSchemas()).toEqual([
      { schema_name: 'dev' }, { schema_name: 'lake.shop' }, { schema_name: 'lake.sales.eu' },
    ]);
  });

  it('reports that schemas can be listed one by one', () => {
    const driver = withSource();

    expect(driver.capabilities().incrementalSchemaLoading).toBe(true);
    expect(driver.asDataSource().capabilities().incrementalSchemaLoading).toBe(true);
  });

  it('asks each source only for its own tables', async () => {
    const driver = withSource();
    const schemas = [{ schema_name: 'dev' }, { schema_name: 'lake.shop' }];

    expect(await driver.getTablesForSpecificSchemas(schemas)).toEqual([
      { schema_name: 'dev', table_name: 't' }, { schema_name: 'lake.shop', table_name: 't' },
    ]);
    expect(driver.queries.map(([, values]) => values).sort()).toEqual([[], ['dev'], ['shop']]);

    driver.queries = [];
    const tables = [{ schema_name: 'dev', table_name: 't' }, { schema_name: 'lake.shop', table_name: 't' }];

    expect(await driver.getColumnsForSpecificTables(tables)).toMatchObject([
      { schema_name: 'dev', table_name: 't', column_name: 'id' }, { schema_name: 'lake.shop', table_name: 't', column_name: 'id' },
    ]);
    expect(driver.queries.map(([, values]) => values).sort()).toEqual([[], ['dev', 't'], ['shop', 't']]);
  });

  it('numbers the parameters of a data source', async () => {
    const driver = withSource();
    const source = driver.asDataSource();
    const tables = ['a', 'b'].map(table => ({ schema_name: 'lake.shop', table_name: table }));

    await source.getTablesForSpecificSchemas([{ schema_name: 'lake.shop' }, { schema_name: 'lake.sales.eu' }]);
    await source.getColumnsForSpecificTables([...tables, { schema_name: 'lake.sales.eu', table_name: 'c' }]);

    const [byNamespace, byTable] = driver.queries.filter(([query]) => query.includes('"lake".information_schema'));
    expect(byNamespace).toEqual([expect.stringContaining('IN ($1, $2)'), ['shop', 'sales.eu']]);
    expect(byTable).toEqual([
      expect.stringMatching(/= \$1 AND table_name IN \(\$2, \$3\)\) OR \(table_schema = \$4 AND table_name IN \(\$5\)/),
      ['shop', 'a', 'b', 'sales.eu', 'c'],
    ]);
  });

  it('works with Cube Store that has no list of sources', async () => {
    const driver = new TestDriver((query) => {
      if (query.includes('system.sources')) {
        throw new Error('Internal: Error during planning: Table system.sources was not found');
      }
      return [column('dev', 'users', 'id', 'int')];
    });

    expect(Object.keys(await driver.tablesSchema())).toEqual(['dev']);
  });

  it('does not hide other errors', async () => {
    const driver = new TestDriver((query) => {
      if (query.includes('system.sources')) {
        throw new Error('Connection refused');
      }
      return [];
    });

    await expect(driver.tablesSchema()).rejects.toThrow('Connection refused');
  });

  it('splits a schema into the source and the namespace', () => {
    const driver = withSource();

    expect(driver.schemaNameParts('dev')).toEqual(['dev']);
    expect(driver.schemaNameParts('lake.shop')).toEqual(['lake', 'shop']);
    expect(driver.schemaNameParts('lake.sales.eu')).toEqual(['lake', 'sales.eu']);
  });

  it('keeps a schema of Cube Store with a dot whole', async () => {
    const driver = withSource();
    await driver.tablesSchema();

    expect(driver.schemaNameParts('a.b')).toEqual(['a.b']);
    expect(driver.schemaNameParts('lake.shop')).toEqual(['lake', 'shop']);
  });
});
