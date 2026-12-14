import { afterEach, expect, test, vi } from 'vitest';

import { SnowflakeDriver } from '../../src/SnowflakeDriver';

class TestSnowflakeDriver extends SnowflakeDriver {
  public override prepareConnectOptions() {
    return super.prepareConnectOptions();
  }
}

afterEach(() => {
  vi.unstubAllEnvs();
});

test('passes AWS workload identity and the Snowflake user to the SDK without Snowflake credentials', async () => {
  vi.stubEnv('CUBEJS_DB_SNOWFLAKE_AUTHENTICATOR', 'WORKLOAD_IDENTITY');
  vi.stubEnv('CUBEJS_DB_USER', 'cube_service');
  const options = await new TestSnowflakeDriver({
    password: 'password',
    privateKey: 'private-key',
    privateKeyPath: '/path/to/key',
    privateKeyPass: 'key-passphrase',
    oauthToken: 'oauth-token',
  }).prepareConnectOptions();

  expect(options).toMatchObject({
    authenticator: 'WORKLOAD_IDENTITY',
    workloadIdentityProvider: 'AWS',
    username: 'cube_service',
  });

  for (const key of ['password', 'privateKey', 'privateKeyPath', 'privateKeyPass', 'token']) {
    expect(options).not.toHaveProperty(key);
  }
});
