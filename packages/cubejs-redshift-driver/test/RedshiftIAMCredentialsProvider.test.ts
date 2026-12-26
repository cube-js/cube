import { GetClusterCredentialsWithIAMCommand, RedshiftClient } from '@aws-sdk/client-redshift';
import { GetCredentialsCommand, RedshiftServerlessClient } from '@aws-sdk/client-redshift-serverless';
import {
  RedshiftBaseIAMCredentialsProvider,
  RedshiftDriver,
  RedshiftIAMCredentials,
  RedshiftIAMCredentialsProvider,
  RedshiftPlainCredentialsProvider,
  RedshiftServerlessIAMCredentialsProvider,
} from '../src';

const MINUTE_MS = 60 * 1000;
const expiration = new Date(Date.now() + 30 * MINUTE_MS);

describe('RedshiftDriver credentials provider', () => {
  class TestRedshiftDriver extends RedshiftDriver {
    public getCredentialsProvider() {
      return this.credentials;
    }
  }

  const originalEnv = { ...process.env };

  // getEnv() holds on to the process.env object, so it has to be changed in place
  function setEnv(env: NodeJS.ProcessEnv) {
    Object.keys(process.env)
      .filter((key) => key.startsWith('CUBEJS_'))
      .forEach((key) => { delete process.env[key]; });
    Object.assign(process.env, env);
  }

  function createProvider(env: NodeJS.ProcessEnv) {
    setEnv({ CUBEJS_DB_NAME: 'dev', CUBEJS_DB_REDSHIFT_AWS_REGION: 'us-east-1', ...env });

    return new TestRedshiftDriver().getCredentialsProvider();
  }

  afterEach(() => {
    setEnv(originalEnv);
  });

  test('uses the Serverless API for a workgroup', () => {
    expect(createProvider({ CUBEJS_DB_REDSHIFT_WORKGROUP_NAME: 'my-workgroup' }))
      .toBeInstanceOf(RedshiftServerlessIAMCredentialsProvider);
  });

  test('uses the cluster API for a cluster', () => {
    expect(createProvider({ CUBEJS_DB_REDSHIFT_CLUSTER_IDENTIFIER: 'my-cluster' }))
      .toBeInstanceOf(RedshiftIAMCredentialsProvider);
  });

  test.each([
    'CUBEJS_DB_REDSHIFT_WORKGROUP_NAME',
    'CUBEJS_DB_REDSHIFT_CLUSTER_IDENTIFIER',
  ])('prefers a password over %s', async (key) => {
    const provider = createProvider({ [key]: 'name', CUBEJS_DB_USER: 'cube', CUBEJS_DB_PASS: 'secret' });

    expect(provider).toBeInstanceOf(RedshiftPlainCredentialsProvider);
    await expect(provider.getCredentials()).resolves.toEqual({ user: 'cube', password: 'secret' });
  });

  test('rejects a cluster together with a workgroup', () => {
    expect(() => createProvider({
      CUBEJS_DB_REDSHIFT_CLUSTER_IDENTIFIER: 'my-cluster',
      CUBEJS_DB_REDSHIFT_WORKGROUP_NAME: 'my-workgroup',
    })).toThrow('can not be used together');
  });
});

describe('IAM credentials requests', () => {
  afterEach(() => {
    jest.restoreAllMocks();
  });

  describe('Serverless', () => {
    const provider = () => new RedshiftServerlessIAMCredentialsProvider({
      region: 'us-east-1', dbName: 'dev', workgroupName: 'my-workgroup',
    });

    function mockResponse(response: object): jest.SpyInstance {
      const send: jest.SpyInstance = jest.spyOn(RedshiftServerlessClient.prototype, 'send');

      return send.mockResolvedValue(response);
    }

    test('requests credentials for the workgroup', async () => {
      const send = mockResponse({ dbUser: 'IAMR:cube', dbPassword: 'temporary', expiration });

      await expect(provider().getCredentials()).resolves.toMatchObject({ user: 'IAMR:cube', password: 'temporary' });

      const [command] = send.mock.calls[0];
      expect(command).toBeInstanceOf(GetCredentialsCommand);
      expect(command.input).toEqual({ workgroupName: 'my-workgroup', dbName: 'dev', durationSeconds: 1800 });
    });

    test.each(['dbUser', 'dbPassword', 'expiration'])('rejects a response without %s', async (field) => {
      mockResponse({ dbUser: 'IAMR:cube', dbPassword: 'temporary', expiration, [field]: undefined });

      await expect(provider().getCredentials()).rejects.toThrow('GetCredentials returned incomplete response');
    });
  });

  describe('provisioned cluster', () => {
    const provider = () => new RedshiftIAMCredentialsProvider({
      region: 'us-east-1', dbName: 'dev', clusterIdentifier: 'my-cluster',
    });

    function mockResponse(response: object): jest.SpyInstance {
      const send: jest.SpyInstance = jest.spyOn(RedshiftClient.prototype, 'send');

      return send.mockResolvedValue(response);
    }

    test('requests credentials for the cluster', async () => {
      const send = mockResponse({ DbUser: 'IAMR:cube', DbPassword: 'temporary', Expiration: expiration });

      await expect(provider().getCredentials()).resolves.toMatchObject({ user: 'IAMR:cube', password: 'temporary' });

      const [command] = send.mock.calls[0];
      expect(command).toBeInstanceOf(GetClusterCredentialsWithIAMCommand);
      expect(command.input).toEqual({ ClusterIdentifier: 'my-cluster', DbName: 'dev', DurationSeconds: 1800 });
    });

    test.each(['DbUser', 'DbPassword', 'Expiration'])('rejects a response without %s', async (field) => {
      mockResponse({ DbUser: 'IAMR:cube', DbPassword: 'temporary', Expiration: expiration, [field]: undefined });

      await expect(provider().getCredentials()).rejects.toThrow('GetClusterCredentialsWithIAM returned incomplete response');
    });
  });
});

describe('IAM credentials caching', () => {
  class TestProvider extends RedshiftBaseIAMCredentialsProvider {
    public fetches = 0;

    public error: Error | null = null;

    public constructor(protected readonly ttlMs: number) {
      super({ region: 'us-east-1', dbName: 'dev' });
    }

    protected override async fetchCredentials(): Promise<RedshiftIAMCredentials> {
      this.fetches++;

      if (this.error) {
        throw this.error;
      }

      return { user: 'cube', password: `password-${this.fetches}`, expiration: new Date(Date.now() + this.ttlMs) };
    }
  }

  test('concurrent connections share one request', async () => {
    const provider = new TestProvider(30 * MINUTE_MS);

    const [first, second] = await Promise.all([provider.getCredentials(), provider.getCredentials()]);

    expect(provider.fetches).toBe(1);
    expect(second).toEqual(first);
  });

  test.each([
    ['reused until a minute before they expire', 1.5 * MINUTE_MS, 'password-1'],
    ['renewed in the last minute', 0.5 * MINUTE_MS, 'password-2'],
  ])('credentials are %s', async (_name, ttlMs, password) => {
    const provider = new TestProvider(ttlMs);

    await provider.getCredentials();

    await expect(provider.getCredentials()).resolves.toMatchObject({ password });
  });

  test('a failed request does not block the next one', async () => {
    const provider = new TestProvider(30 * MINUTE_MS);
    provider.error = new Error('AccessDenied');
    await expect(provider.getCredentials()).rejects.toThrow('AccessDenied');

    provider.error = null;

    await expect(provider.getCredentials()).resolves.toMatchObject({ password: 'password-2' });
  });
});
