import { getEnv, keyByDataSource, hasPreAggregationsEnvVars } from '../src/env';

// Clean up any leftover datasources config
delete process.env.CUBEJS_DATASOURCES;

describe('Pre-aggregation env vars (single datasource)', () => {
  afterEach(() => {
    delete process.env.CUBEJS_DB_TYPE;
    delete process.env.CUBEJS_PRE_AGGREGATIONS_DB_TYPE;
    delete process.env.CUBEJS_DB_HOST;
    delete process.env.CUBEJS_PRE_AGGREGATIONS_DB_HOST;
    delete process.env.CUBEJS_DB_USER;
    delete process.env.CUBEJS_PRE_AGGREGATIONS_DB_USER;
    delete process.env.CUBEJS_DB_PASS;
    delete process.env.CUBEJS_PRE_AGGREGATIONS_DB_PASS;
    delete process.env.CUBEJS_DB_SSL;
    delete process.env.CUBEJS_PRE_AGGREGATIONS_DB_SSL;
    delete process.env.CUBEJS_DB_PORT;
    delete process.env.CUBEJS_PRE_AGGREGATIONS_DB_PORT;
  });

  test('preAggregations: true reads PRE_AGGREGATIONS variant', () => {
    process.env.CUBEJS_DB_HOST = 'regular-host';
    process.env.CUBEJS_PRE_AGGREGATIONS_DB_HOST = 'preagg-host';

    expect(getEnv('dbHost', { dataSource: 'default', preAggregations: true }))
      .toEqual('preagg-host');
    expect(getEnv('dbHost', { dataSource: 'default', preAggregations: false }))
      .toEqual('regular-host');
    expect(getEnv('dbHost', { dataSource: 'default' }))
      .toEqual('regular-host');
  });

  test('preAggregations: true returns undefined when PRE_AGGREGATIONS variant not set', () => {
    process.env.CUBEJS_DB_HOST = 'regular-host';

    expect(getEnv('dbHost', { dataSource: 'default', preAggregations: true }))
      .toBeUndefined();
  });

  test('preAggregations: false ignores PRE_AGGREGATIONS variant even when set', () => {
    process.env.CUBEJS_DB_HOST = 'regular-host';
    process.env.CUBEJS_PRE_AGGREGATIONS_DB_HOST = 'preagg-host';

    expect(getEnv('dbHost', { dataSource: 'default', preAggregations: false }))
      .toEqual('regular-host');
  });

  test('works with dbUser/dbPass', () => {
    process.env.CUBEJS_DB_USER = 'regular-user';
    process.env.CUBEJS_PRE_AGGREGATIONS_DB_USER = 'preagg-user';
    process.env.CUBEJS_DB_PASS = 'regular-pass';
    process.env.CUBEJS_PRE_AGGREGATIONS_DB_PASS = 'preagg-pass';

    expect(getEnv('dbUser', { dataSource: 'default', preAggregations: true }))
      .toEqual('preagg-user');
    expect(getEnv('dbPass', { dataSource: 'default', preAggregations: true }))
      .toEqual('preagg-pass');
    expect(getEnv('dbUser', { dataSource: 'default' }))
      .toEqual('regular-user');
    expect(getEnv('dbPass', { dataSource: 'default' }))
      .toEqual('regular-pass');
  });

  test('works with dbSsl (boolean parsing)', () => {
    process.env.CUBEJS_DB_SSL = 'false';
    process.env.CUBEJS_PRE_AGGREGATIONS_DB_SSL = 'true';

    expect(getEnv('dbSsl', { dataSource: 'default', preAggregations: true }))
      .toEqual(true);
    expect(getEnv('dbSsl', { dataSource: 'default' }))
      .toEqual(false);
  });

  test('works with dbPort (int parsing)', () => {
    process.env.CUBEJS_DB_PORT = '5432';
    process.env.CUBEJS_PRE_AGGREGATIONS_DB_PORT = '5433';

    expect(getEnv('dbPort', { dataSource: 'default', preAggregations: true }))
      .toEqual(5433);
    expect(getEnv('dbPort', { dataSource: 'default' }))
      .toEqual(5432);
  });

  test('keyByDataSource with preAggregations flag', () => {
    expect(keyByDataSource('CUBEJS_DB_HOST', 'default', true))
      .toEqual('CUBEJS_PRE_AGGREGATIONS_DB_HOST');
    expect(keyByDataSource('CUBEJS_DB_HOST', 'default', false))
      .toEqual('CUBEJS_DB_HOST');
    expect(keyByDataSource('CUBEJS_DB_HOST', 'default'))
      .toEqual('CUBEJS_DB_HOST');
  });
});

describe('Pre-aggregation env vars (multi datasource)', () => {
  beforeEach(() => {
    process.env.CUBEJS_DATASOURCES = 'default,analytics';
  });

  afterEach(() => {
    delete process.env.CUBEJS_DATASOURCES;
    delete process.env.CUBEJS_DB_HOST;
    delete process.env.CUBEJS_PRE_AGGREGATIONS_DB_HOST;
    delete process.env.CUBEJS_DS_ANALYTICS_DB_HOST;
    delete process.env.CUBEJS_DS_ANALYTICS_PRE_AGGREGATIONS_DB_HOST;
    delete process.env.CUBEJS_DB_TYPE;
    delete process.env.CUBEJS_DS_ANALYTICS_DB_TYPE;
    delete process.env.CUBEJS_DS_ANALYTICS_PRE_AGGREGATIONS_DB_TYPE;
  });

  test('multi-datasource: PRE_AGGREGATIONS variant for named datasource', () => {
    process.env.CUBEJS_DS_ANALYTICS_DB_HOST = 'analytics-host';
    process.env.CUBEJS_DS_ANALYTICS_PRE_AGGREGATIONS_DB_HOST = 'analytics-preagg-host';

    expect(getEnv('dbHost', { dataSource: 'analytics', preAggregations: true }))
      .toEqual('analytics-preagg-host');
    expect(getEnv('dbHost', { dataSource: 'analytics' }))
      .toEqual('analytics-host');
  });

  test('multi-datasource: returns undefined when PRE_AGGREGATIONS variant not set', () => {
    process.env.CUBEJS_DS_ANALYTICS_DB_HOST = 'analytics-host';

    expect(getEnv('dbHost', { dataSource: 'analytics', preAggregations: true }))
      .toBeUndefined();
  });

  test('multi-datasource: default datasource uses CUBEJS_PRE_AGGREGATIONS prefix', () => {
    process.env.CUBEJS_DB_HOST = 'default-host';
    process.env.CUBEJS_PRE_AGGREGATIONS_DB_HOST = 'default-preagg-host';

    expect(getEnv('dbHost', { dataSource: 'default', preAggregations: true }))
      .toEqual('default-preagg-host');
    expect(getEnv('dbHost', { dataSource: 'default' }))
      .toEqual('default-host');
  });

  test('keyByDataSource with preAggregations for named datasource', () => {
    expect(keyByDataSource('CUBEJS_DB_HOST', 'analytics', true))
      .toEqual('CUBEJS_DS_ANALYTICS_PRE_AGGREGATIONS_DB_HOST');
    expect(keyByDataSource('CUBEJS_DB_HOST', 'analytics'))
      .toEqual('CUBEJS_DS_ANALYTICS_DB_HOST');
  });
});

describe('hasPreAggregationsEnvVars', () => {
  // Change process.env in place: getEnv keeps a reference to the original object.
  const originalCubeEnv = Object.fromEntries(
    Object.entries(process.env).filter(([key]) => key.startsWith('CUBEJS_'))
  );

  function resetCubeEnv(env: NodeJS.ProcessEnv = {}) {
    Object.keys(process.env)
      .filter((key) => key.startsWith('CUBEJS_'))
      .forEach((key) => delete process.env[key]);
    Object.assign(process.env, env);
  }

  beforeEach(() => resetCubeEnv());

  afterEach(() => resetCubeEnv(originalCubeEnv));

  test('returns false when no PRE_AGGREGATIONS vars set', () => {
    expect(hasPreAggregationsEnvVars('default')).toBe(false);
  });

  test.each([
    'CUBEJS_PRE_AGGREGATIONS_DB_HOST',
    'CUBEJS_PRE_AGGREGATIONS_DB_EXPORT_BUCKET',
    'CUBEJS_PRE_AGGREGATIONS_JDBC_URL',
    'CUBEJS_PRE_AGGREGATIONS_AWS_REGION',
    'CUBEJS_PRE_AGGREGATIONS_DATABASE',
    'CUBEJS_PRE_AGGREGATIONS_DATABASE_SECRET_ARN',
    'CUBEJS_PRE_AGGREGATIONS_FIREBOLT_ENGINE_NAME',
  ])('returns true for the default data source when %s is set', (key) => {
    process.env[key] = 'value';
    expect(hasPreAggregationsEnvVars('default')).toBe(true);
  });

  test.each([
    'CUBEJS_PRE_AGGREGATIONS_SCHEMA',
    'CUBEJS_PRE_AGGREGATIONS_BUILDER',
    'CUBEJS_PRE_AGGREGATIONS_BACKOFF_MAX_TIME',
    'CUBEJS_PRE_AGGREGATIONS_ALLOW_NON_STRICT_DATE_RANGE_MATCH',
    'CUBEJS_PRE_AGGREGATIONS_ORCHESTRATOR_ID_FROM_ROUTER',
    'CUBEJS_PRE_AGGREGATIONS_DB_TYPE',
  ])('returns false for the default data source when only %s is set', (key) => {
    process.env[key] = 'true';
    expect(hasPreAggregationsEnvVars('default')).toBe(false);
  });

  test('returns true when a connection var is set alongside other PRE_AGGREGATIONS vars', () => {
    process.env.CUBEJS_PRE_AGGREGATIONS_BUILDER = 'true';
    process.env.CUBEJS_PRE_AGGREGATIONS_ORCHESTRATOR_ID_FROM_ROUTER = 'true';
    process.env.CUBEJS_PRE_AGGREGATIONS_DB_HOST = 'some-host';
    expect(hasPreAggregationsEnvVars('default')).toBe(true);
  });

  test.each([
    'CUBEJS_DS_ANALYTICS_PRE_AGGREGATIONS_DB_HOST',
    'CUBEJS_DS_ANALYTICS_PRE_AGGREGATIONS_JDBC_URL',
    'CUBEJS_DS_ANALYTICS_PRE_AGGREGATIONS_AWS_REGION',
    'CUBEJS_DS_ANALYTICS_PRE_AGGREGATIONS_DATABASE',
    'CUBEJS_DS_ANALYTICS_PRE_AGGREGATIONS_FIREBOLT_ENGINE_NAME',
  ])('returns true for a named data source when %s is set', (key) => {
    process.env.CUBEJS_DATASOURCES = 'default,analytics';
    process.env[key] = 'value';
    expect(hasPreAggregationsEnvVars('analytics')).toBe(true);
  });

  test.each([
    'CUBEJS_DS_ANALYTICS_PRE_AGGREGATIONS_SCHEMA',
    'CUBEJS_DS_ANALYTICS_PRE_AGGREGATIONS_DB_TYPE',
  ])('returns false for a named data source when only %s is set', (key) => {
    process.env.CUBEJS_DATASOURCES = 'default,analytics';
    process.env[key] = 'value';
    expect(hasPreAggregationsEnvVars('analytics')).toBe(false);
  });

  test('does not mix up data sources', () => {
    process.env.CUBEJS_DATASOURCES = 'default,analytics,other';
    process.env.CUBEJS_DS_ANALYTICS_PRE_AGGREGATIONS_DB_HOST = 'some-host';
    expect(hasPreAggregationsEnvVars('default')).toBe(false);
    expect(hasPreAggregationsEnvVars('other')).toBe(false);
    expect(hasPreAggregationsEnvVars('analytics')).toBe(true);
  });

  test('does not count the default data source vars for a named data source', () => {
    process.env.CUBEJS_DATASOURCES = 'default,analytics';
    process.env.CUBEJS_PRE_AGGREGATIONS_DB_HOST = 'some-host';
    expect(hasPreAggregationsEnvVars('analytics')).toBe(false);
  });
});
