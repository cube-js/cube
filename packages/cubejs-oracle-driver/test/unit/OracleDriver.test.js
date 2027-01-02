const oracledb = require('oracledb');
const { OracleDriver } = require('../../driver/OracleDriver');

// Above the 100 000 rows the driver used to stop at.
const TOTAL_ROWS = 150000;

// execute() without a result set returns at most `maxRows` rows, from the call options
// or else from the module setting, and 0 means no limit.
const connection = {
  execute: async (_sql, _binds, options = {}) => {
    const maxRows = options.maxRows === undefined ? oracledb.maxRows : options.maxRows;
    const length = maxRows ? Math.min(maxRows, TOTAL_ROWS) : TOTAL_ROWS;

    return {
      rows: Array.from({ length }, (_, id) => ({ ID: id })),
      metaData: [{ name: 'ID', dbTypeName: 'NUMBER' }],
    };
  },
};

describe('OracleDriver', () => {
  let driver;

  beforeEach(() => {
    driver = new OracleDriver({});
    driver.withConnection = async (fn) => fn(connection);
  });

  afterEach(async () => {
    await driver.release();
  });

  test('query returns every row of a large result', async () => {
    const rows = await driver.query('SELECT id FROM t', []);

    expect(rows).toHaveLength(TOTAL_ROWS);
  });

  test('downloadQueryResults returns every row of a large result', async () => {
    const { rows } = await driver.downloadQueryResults('SELECT id FROM t', []);

    expect(rows).toHaveLength(TOTAL_ROWS);
  });
});
