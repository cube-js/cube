// https://github.com/cube-js/cube/issues/6890
// A data source declared in lower case in CUBEJS_DATASOURCES is configured with
// CUBEJS_DS_<name>_* variables spelled the same way. Cube only reads the upper-cased
// variable name, so the lower-case DB_TYPE is ignored and queries fail with
// "Can't find dialect for 'datasource1' data source: undefined".
process.env.CUBEJS_DATASOURCES = 'default,datasource1';

import { getEnv } from '../src/env';

describe('Lower-case data source variable names (#6890)', () => {
  afterEach(() => {
    delete process.env.CUBEJS_DS_datasource1_DB_TYPE;
    delete process.env.CUBEJS_DS_DATASOURCE1_DB_TYPE;
  });

  test('upper-case variable is read', () => {
    process.env.CUBEJS_DS_DATASOURCE1_DB_TYPE = 'postgres';
    expect(getEnv('dbType', { dataSource: 'datasource1' })).toEqual('postgres');
  });

  test('variable spelled with the data source name as declared is read', () => {
    process.env.CUBEJS_DS_datasource1_DB_TYPE = 'postgres';
    expect(getEnv('dbType', { dataSource: 'datasource1' })).toEqual('postgres');
  });
});
