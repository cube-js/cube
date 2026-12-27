import { CubeStoreDriver } from '../src/CubeStoreDriver';

jest.mock('@cubejs-backend/native', () => ({
  parseCubestoreResultMessage: jest.fn(),
}));

class TestDriver extends CubeStoreDriver {
  public declare readonly baseUrl: string;

  public queries: string[] = [];

  public answers: any[][] = [];

  public async query(query: string): Promise<any[]> {
    this.queries.push(query);
    return this.answers.shift() || [];
  }
}

describe('CubeStoreDriver as a data source', () => {
  let env: NodeJS.ProcessEnv;

  beforeEach(() => {
    // `getEnv` holds on to the object, so it can't be replaced
    env = { ...process.env };
    process.env.CUBEJS_CUBESTORE_HOST = 'pre-aggregations';
    process.env.CUBEJS_CUBESTORE_PORT = '3035';
  });

  afterEach(() => {
    for (const key of Object.keys(process.env).filter(name => !(name in env))) {
      delete process.env[key];
    }
    Object.assign(process.env, env);
  });

  it('connects to the Cube Store of pre-aggregations by default', () => {
    expect(new TestDriver({ dataSource: 'default' }).baseUrl).toEqual('ws://pre-aggregations:3035');
  });

  it('connects to the host of its data source', () => {
    process.env.CUBEJS_DB_TYPE = 'cubestore';
    process.env.CUBEJS_DB_HOST = 'lake';

    expect(new TestDriver({ dataSource: 'default' }).baseUrl).toEqual('ws://lake:3035');

    process.env.CUBEJS_DB_PORT = '3036';

    expect(new TestDriver({ dataSource: 'default' }).baseUrl).toEqual('ws://lake:3036');
    // Not a data source: this one is for pre-aggregations
    expect(new TestDriver().baseUrl).toEqual('ws://pre-aggregations:3035');
  });

  it('gets column types from Cube Store, not from values', async () => {
    const driver = new TestDriver();
    const columns = {
      id: 'Int32',
      code: 'Utf8',
      amount: 'Decimal128(18, 4)',
      rate: 'Float64',
      paid: 'Boolean',
      created: 'Timestamp(µs)',
      createdBefore: 'Timestamp(Microsecond, None)',
      day: 'Date32',
      sketch: 'Binary',
    };
    driver.answers = [
      [Object.fromEntries(Object.keys(columns).map(name => [name, null]))],
      [Object.fromEntries(Object.values(columns).map((type, i) => [`c${i}`, type]))],
    ];

    expect(await driver.queryColumnTypes('SELECT * FROM t', [])).toEqual([
      { name: 'id', type: 'bigint' },
      { name: 'code', type: 'text' },
      { name: 'amount', type: 'decimal(18, 4)' },
      { name: 'rate', type: 'double' },
      { name: 'paid', type: 'boolean' },
      { name: 'created', type: 'timestamp' },
      { name: 'createdBefore', type: 'timestamp' },
      { name: 'day', type: 'timestamp' },
      { name: 'sketch', type: 'bytes' },
    ]);
    expect(driver.queries[1]).toContain('arrow_typeof(t.`code`) AS `c1`');
  });

  it('downloads bytes in the form that pre-aggregations take them in', async () => {
    const driver = new TestDriver();
    driver.answers = [
      [{ id: '0x01', sketch: '0x0102FF' }, { id: 'b', sketch: '0x' }, { id: 'c', sketch: null }],
      [{ id: null, sketch: null }],
      [{ c0: 'Utf8', c1: 'Binary' }],
    ];

    expect(await driver.downloadQueryResults('SELECT * FROM t', [], <any>{})).toMatchObject({ rows: [
      { id: '0x01', sketch: '01 02 FF ' },
      { id: 'b', sketch: '' },
      { id: 'c', sketch: null },
    ] });
  });

  it('builds pre-aggregations from query results', () => {
    expect(new TestDriver().readOnly()).toBe(true);
  });
});
