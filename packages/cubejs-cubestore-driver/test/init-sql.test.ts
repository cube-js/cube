import { mkdtemp, remove, writeFile } from 'fs-extra';
import { tmpdir } from 'os';
import { join } from 'path';
import { CubeStoreDriver } from '../src/CubeStoreDriver';
import { splitStatements, tableCreatedIfNotExists } from '../src/initSql';
import { WebSocketConnection } from '../src/WebSocketConnection';

jest.mock('@cubejs-backend/native', () => ({
  parseCubestoreResultMessage: jest.fn(),
}));

class TestDriver extends CubeStoreDriver {
  public declare readonly connection: WebSocketConnection;

  public uploads: { name: string, path: string }[] = [];

  protected async uploadTempFile(name: string, path: string) {
    this.uploads.push({ name, path });
  }
}

/** Answers every query with `answer` and returns the list of those that were sent. */
function mockConnection(driver: TestDriver, answer: (query: string) => any[] = () => []) {
  const queries: string[] = [];
  jest.spyOn(driver.connection, 'getCubeStoreVersion').mockResolvedValue('1.8.50');
  jest.spyOn(driver.connection, 'query').mockImplementation(async query => {
    queries.push(query);
    return answer(query);
  });
  return queries;
}

describe('statements of initSql', () => {
  it('are separated by semicolons outside of strings, quoted names and comments', () => {
    expect(splitStatements(`
      -- First; comment
      CREATE SCHEMA "a;b";; /* second;
      comment */
      SELECT 'it''s; -- text' AS "say ""hi"";"
    `)).toEqual(['CREATE SCHEMA "a;b"', 'SELECT \'it\'\'s; -- text\' AS "say ""hi"";"']);
  });

  it('are read in linear time when a comment or a string is not closed', () => {
    for (const unclosed of ['/*a', '"', '\'']) {
      const sql = unclosed.repeat(50001);
      expect(splitStatements(`SELECT 1; ${sql}`)[0]).toEqual('SELECT 1');
    }
  });

  it.each([
    ['CREATE TABLE IF NOT EXISTS files.Orders (id int)', { schema: 'files', table: 'orders' }],
    ['create table if not exists "My files" . "a ""b"""(id int)', { schema: 'My files', table: 'a "b"' }],
    ['CREATE TABLE files.orders (id int)', undefined],
    ['CREATE EXTERNAL TABLE IF NOT EXISTS files.orders (id int)', undefined],
  ])('tell which table they create: %s', (statement, table) => {
    expect(tableCreatedIfNotExists(statement)).toEqual(table);
  });
});

describe('CubeStoreDriver with initSql', () => {
  const createOrders = (location: string) => `CREATE TABLE IF NOT EXISTS files.orders (id int) LOCATION '${location}'`;

  let dir: string;

  beforeEach(async () => {
    dir = await mkdtemp(join(tmpdir(), 'init-sql-'));
  });

  afterEach(async () => {
    await remove(dir);
  });

  it('runs it once, before the first query of a data source', async () => {
    const external = new TestDriver({ host: 'localhost' });
    const queries = mockConnection(external);
    const source = external.asDataSource({ initSql: 'CREATE SCHEMA IF NOT EXISTS files; SELECT 2;' });

    await source.testConnection();
    await external.query('SELECT 0', []);
    await Promise.all([source.query('SELECT 3', []), source.query('SELECT 3', [])]);

    expect(queries).toEqual(['SELECT 1', 'SELECT 0', 'CREATE SCHEMA IF NOT EXISTS files', 'SELECT 2', 'SELECT 3', 'SELECT 3']);
  });

  it('takes it in the constructor for a data source with its own connection', async () => {
    const source = new TestDriver({ host: 'localhost', dataSource: 'default', initSql: 'SELECT 2' });
    const queries = mockConnection(source);

    await source.asDataSource().query('SELECT 3', []);

    expect(queries).toEqual(['SELECT 2', 'SELECT 3']);
  });

  it('fails queries when a statement fails, and runs it again for the next one', async () => {
    const source = new TestDriver({ host: 'localhost', dataSource: 'default', initSql: 'SELECT 1; SELECT \'secret\'' });
    let isBroken = true;
    const queries = mockConnection(source, query => {
      if (isBroken && query.includes('secret')) {
        throw new Error('Not ready');
      }
      return [];
    });

    await expect(source.query('SELECT 3', [])).rejects.toThrow(/^Statement 2 of initSql failed: Not ready$/);
    isBroken = false;
    queries.length = 0;
    await source.query('SELECT 3', []);

    expect(queries).toEqual(['SELECT 1', 'SELECT \'secret\'', 'SELECT 3']);
  });

  it.each([
    ['orders.csv', 'orders.csv'],
    ['orders(1).csv', 'orders(1).csv'],
    ['it\'s.csv', 'it\'s.csv'],
    // In a request error, the URL is encoded
    ['my orders.csv', 'my orders.csv'],
    ['my orders.csv', 'my%20orders.csv'],
  ])('leaves keys of signed URLs out of the error: %s, %s', async (file, fileInError) => {
    const url = (name: string) => `https://user:pass@example.com/${name}?sv=1&sig=secret`;
    const initSql = createOrders(url(file).replace(/'/g, '\'\''));
    const source = new TestDriver({ host: 'localhost', dataSource: 'default', initSql });
    mockConnection(source, query => {
      if (query.includes('CREATE TABLE')) {
        throw new Error(`error sending request for url (${url(fileInError)}): timed out`);
      }
      return [];
    });

    const error = await source.query('SELECT 3', []).catch(e => e.message);
    expect(error).toContain(`Statement 1 of initSql failed: error sending request for url (https://example.com/${fileInError}?...`);
    expect(error).not.toMatch(/secret|pass/);
  });

  it('uploads files of the project', async () => {
    const path = join(dir, 'it\'s.csv.gz');
    await writeFile(path, '');
    const initSql = createOrders(`file://${path.replace(/'/g, '\'\'')}`);
    const source = new TestDriver({ host: 'localhost', dataSource: 'default', initSql });
    const queries = mockConnection(source);

    await source.query('SELECT 3', []);

    expect(source.uploads).toEqual([{ name: expect.stringMatching(/^[\w-]+\.csv\.gz$/), path }]);
    expect(queries).toContain(createOrders(`temp://${source.uploads[0].name}`));
  });

  it('replaces the upload when a statement that failed runs again', async () => {
    const path = join(dir, 'orders.csv');
    const source = new TestDriver({ host: 'localhost', dataSource: 'default', initSql: createOrders(`file://${path}`) });
    mockConnection(source, query => {
      if (query.includes('CREATE TABLE')) {
        throw new Error('Wrong type');
      }
      return [];
    });
    const uploadAgain = async (content: string) => {
      await writeFile(path, content);
      await expect(source.query('SELECT 3', [])).rejects.toThrow('Wrong type');
    };

    await uploadAgain('id\nabc\n');
    await uploadAgain('id\nabc\n');
    await uploadAgain('id\n1\n');

    const [first, second, changed] = source.uploads.map(({ name }) => name);
    expect(second).toEqual(first);
    expect(changed).not.toEqual(first);
  });

  it('uploads a file under a name of its own for each instance that loads it', async () => {
    const path = join(dir, 'orders.csv');
    await writeFile(path, 'id\n1\n');
    const initSql = createOrders(`file://${path}`);
    const driver = new TestDriver({ host: 'localhost' });
    mockConnection(driver);
    const own = new TestDriver({ host: 'localhost', dataSource: 'default', initSql });
    mockConnection(own);

    await driver.asDataSource({ initSql }).query('SELECT 3', []);
    await driver.asDataSource({ initSql }).query('SELECT 3', []);
    await own.query('SELECT 3', []);

    const names = [...driver.uploads, ...own.uploads].map(({ name }) => name);
    expect(names).toHaveLength(3);
    expect(new Set(names).size).toBe(3);
  });

  it('uploads nothing when one of the files of a statement is missing', async () => {
    const path = join(dir, 'orders.csv');
    await writeFile(path, 'id\n1\n');
    const initSql = `${createOrders(`file://${path}`)}, 'file://data/missing.csv'`;
    const source = new TestDriver({ host: 'localhost', dataSource: 'default', initSql });
    mockConnection(source);

    await expect(source.query('SELECT 3', [])).rejects.toThrow('Can\'t read the file data/missing.csv');
    expect(source.uploads).toEqual([]);
  });

  it('leaves other locations to Cube Store', async () => {
    const initSql = createOrders('https://example.com/orders.csv');
    const source = new TestDriver({ host: 'localhost', dataSource: 'default', initSql });
    const queries = mockConnection(source);

    await source.query('SELECT 3', []);

    expect(source.uploads).toEqual([]);
    expect(queries).toContain(initSql);
  });

  it('uploads nothing for a table that exists', async () => {
    const initSql = createOrders('file://data/missing.csv');
    const source = new TestDriver({ host: 'localhost', dataSource: 'default', initSql });
    const queries = mockConnection(source, query => (query.includes('information_schema') ? [{ table_name: 'orders' }] : []));

    await source.query('SELECT 3', []);

    expect(source.uploads).toEqual([]);
    expect(queries).not.toContainEqual(expect.stringContaining('CREATE TABLE'));
  });

  it('names a file that is missing', async () => {
    const source = new TestDriver({ host: 'localhost', dataSource: 'default', initSql: createOrders('file://data/missing.csv') });
    mockConnection(source);

    await expect(source.query('SELECT 3', [])).rejects.toThrow(/^Statement 1 of initSql failed: Can't read the file data\/missing\.csv$/);
  });
});
