/* globals describe, test, expect */
const AuroraServerlessMySqlDriver = require('../driver/AuroraServerlessMySqlDriver');

const DUMMY_SECRET_ARN = 'arn:aws:secretsmanager:us-east-1:123456789012:secret:dummy';
const DUMMY_RESOURCE_ARN = 'arn:aws:rds:us-east-1:123456789012:cluster:dummy';

const driver = new AuroraServerlessMySqlDriver({
  secretArn: DUMMY_SECRET_ARN,
  resourceArn: DUMMY_RESOURCE_ARN,
  database: 'mysql'
});

describe('AuroraServerlessMySqlDriver Unit', () => {
  test('quote identifier', () => {
    const identifier = driver.quoteIdentifier('test');
    expect(identifier).toEqual('`test`');
  });

  test('param: named parameter of the Data API', () => {
    expect(driver.param(0)).toEqual(':b0');
    expect(driver.param(7)).toEqual(':b7');
  });

  test('named parameters', () => {
    expect(driver.namedParameters(['x', 1])).toEqual({ b0: 'x', b1: 1 });
    expect(driver.namedParameters()).toEqual({});
  });

  test('query: sends the SQL as is, so a literal ? is never read as a placeholder', async () => {
    const calls = [];
    const stubbed = new AuroraServerlessMySqlDriver({
      secretArn: DUMMY_SECRET_ARN,
      resourceArn: DUMMY_RESOURCE_ARN,
      database: 'mysql'
    });
    stubbed.dataApi = {
      query: async (args) => {
        calls.push(args);
        return { records: [] };
      }
    };

    const sql = 'select `a?`, \'b?\' from t where x = :b0 and y = :b1';
    await stubbed.query(sql, ['x', 'y']);

    expect(calls).toEqual([{ sql, parameters: { b0: 'x', b1: 'y' } }]);
  });
});
