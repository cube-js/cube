import { mkdtempSync, rmSync, writeFileSync } from 'fs';
import { createServer as createHttpServer } from 'http';
import { AddressInfo, createServer as createTcpServer, Server, Socket } from 'net';
import { tmpdir } from 'os';
import { join } from 'path';
import { RedshiftDriver, RedshiftIAMCredentialsProvider } from '../src';

const DB_USER = 'IAMR:cube-role';
const SERVERLESS_PASSWORD = 'serverless-password';
const CLUSTER_PASSWORD = 'cluster-password';
const HOUR_MS = 60 * 60 * 1000;

interface AwsRequest {
  operation: string;
  params: Record<string, unknown>;
  accessKeyId?: string;
}

function assumeRoleResponse(operation: string, accessKeyId: string): string {
  return `<${operation}Response xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><${operation}Result><Credentials>
    <AccessKeyId>${accessKeyId}</AccessKeyId>
    <SecretAccessKey>secret</SecretAccessKey>
    <SessionToken>token</SessionToken>
    <Expiration>${new Date(Date.now() + HOUR_MS).toISOString()}</Expiration>
  </Credentials></${operation}Result></${operation}Response>`;
}

function pgMessage(type: string, body: Buffer): Buffer {
  const header = Buffer.alloc(5);
  header.write(type);
  header.writeInt32BE(body.length + 4, 1);

  return Buffer.concat([header, body]);
}

// getEnv() holds on to the process.env object, so it has to be changed in place
function resetEnv(env: NodeJS.ProcessEnv): void {
  Object.keys(process.env).forEach((key) => { delete process.env[key]; });
  Object.assign(process.env, env);
}

describe('Redshift IAM authentication', () => {
  const originalEnv = { ...process.env };
  const servers: Server[] = [];
  const sockets: Socket[] = [];

  let tmp: string;
  let awsRequests: AwsRequest[];
  let credentialsTtlMs: number;
  let serverlessResponse: () => Record<string, unknown>;

  async function listen(server: Server): Promise<number> {
    servers.push(server);
    server.on('connection', (socket) => {
      sockets.push(socket);
      socket.on('error', () => undefined);
    });
    await new Promise<void>((resolve) => { server.listen(0, '127.0.0.1', resolve); });

    return (server.address() as AddressInfo).port;
  }

  // Answers in the wire format of each service, so requests go through the real AWS SDK clients
  function startAws(): Promise<number> {
    return listen(createHttpServer(async (req, res) => {
      const chunks: Buffer[] = [];

      for await (const chunk of req) {
        chunks.push(chunk);
      }

      const body = Buffer.concat(chunks).toString();
      const accessKeyId = req.headers.authorization?.match(/Credential=([^/]+)\//)?.[1];
      const target = req.headers['x-amz-target'];

      if (target) {
        awsRequests.push({ operation: String(target), params: JSON.parse(body), accessKeyId });
        res.setHeader('Content-Type', 'application/x-amz-json-1.1');
        res.end(JSON.stringify(serverlessResponse()));
        return;
      }

      const { Action: operation, Version: _version, ...params } = Object.fromEntries(new URLSearchParams(body));
      awsRequests.push({ operation, params, accessKeyId });
      res.setHeader('Content-Type', 'text/xml');

      if (operation === 'GetClusterCredentialsWithIAM') {
        res.end(`<${operation}Response><${operation}Result>
          <DbUser>${DB_USER}</DbUser>
          <DbPassword>${CLUSTER_PASSWORD}</DbPassword>
          <Expiration>${new Date(Date.now() + credentialsTtlMs).toISOString()}</Expiration>
        </${operation}Result></${operation}Response>`);
      } else {
        res.end(assumeRoleResponse(operation, operation === 'AssumeRole' ? 'ASSUMED' : 'WEBIDENTITY'));
      }
    }));
  }

  // Asks for a cleartext password and resolves with what the client logged in with
  async function startRedshift(): Promise<{ port: number, logins: { user: string, password: string }[] }> {
    const logins: { user: string, password: string }[] = [];
    const port = await listen(createTcpServer((socket) => {
      socket.once('data', (startup) => {
        const params = startup.subarray(8).toString().split('\0');
        const user = params[params.indexOf('user') + 1];

        socket.once('data', (message) => {
          logins.push({ user, password: message.subarray(5, -1).toString() });
          socket.write(Buffer.concat([pgMessage('R', Buffer.alloc(4)), pgMessage('Z', Buffer.from('I'))]));
        });
        socket.write(pgMessage('R', Buffer.from([0, 0, 0, 3])));
      });
    }));

    return { port, logins };
  }

  beforeEach(async () => {
    tmp = mkdtempSync(join(tmpdir(), 'cube-redshift-iam-'));
    awsRequests = [];
    credentialsTtlMs = HOUR_MS;
    serverlessResponse = () => ({
      dbUser: DB_USER,
      dbPassword: SERVERLESS_PASSWORD,
      expiration: (Date.now() + credentialsTtlMs) / 1000,
    });

    // Without the developer's own AWS and Cube settings
    resetEnv({
      ...Object.fromEntries(
        Object.entries(originalEnv).filter(([key]) => !key.startsWith('AWS_') && !key.startsWith('CUBEJS_'))
      ),
      AWS_CONFIG_FILE: join(tmp, 'config'),
      AWS_SHARED_CREDENTIALS_FILE: join(tmp, 'credentials'),
      AWS_EC2_METADATA_DISABLED: 'true',
      AWS_ACCESS_KEY_ID: 'STATIC',
      AWS_SECRET_ACCESS_KEY: 'secret',
      AWS_ENDPOINT_URL: `http://127.0.0.1:${await startAws()}`,
    });
  });

  afterEach(async () => {
    resetEnv(originalEnv);
    sockets.splice(0).forEach((socket) => socket.destroy());
    await Promise.all(servers.splice(0).map((server) => new Promise((resolve) => { server.close(resolve); })));
    rmSync(tmp, { recursive: true });
  });

  describe('driver', () => {
    let redshift: Awaited<ReturnType<typeof startRedshift>>;

    beforeEach(async () => {
      redshift = await startRedshift();
      Object.assign(process.env, {
        CUBEJS_DB_HOST: '127.0.0.1',
        CUBEJS_DB_PORT: String(redshift.port),
        CUBEJS_DB_NAME: 'dev',
        CUBEJS_DB_REDSHIFT_AWS_REGION: 'eu-central-1',
      });
    });

    test('connects to a Serverless workgroup with a web identity and no password', async () => {
      delete process.env.AWS_ACCESS_KEY_ID;
      delete process.env.AWS_SECRET_ACCESS_KEY;
      process.env.AWS_ROLE_ARN = 'arn:aws:iam::123456789012:role/cube-role';
      process.env.AWS_WEB_IDENTITY_TOKEN_FILE = join(tmp, 'token');
      writeFileSync(process.env.AWS_WEB_IDENTITY_TOKEN_FILE, 'oidc-token');
      process.env.CUBEJS_DB_REDSHIFT_WORKGROUP_NAME = 'my-workgroup';

      await new RedshiftDriver().testConnection();

      expect(awsRequests).toEqual([
        {
          operation: 'AssumeRoleWithWebIdentity',
          params: expect.objectContaining({
            RoleArn: 'arn:aws:iam::123456789012:role/cube-role',
            WebIdentityToken: 'oidc-token',
          }),
          accessKeyId: undefined,
        },
        {
          operation: 'RedshiftServerless.GetCredentials',
          params: { workgroupName: 'my-workgroup', dbName: 'dev', durationSeconds: 1800 },
          accessKeyId: 'WEBIDENTITY',
        },
      ]);
      expect(redshift.logins).toEqual([{ user: DB_USER, password: SERVERLESS_PASSWORD }]);
    });

    test('connects to a provisioned cluster', async () => {
      process.env.CUBEJS_DB_REDSHIFT_CLUSTER_IDENTIFIER = 'my-cluster';

      await new RedshiftDriver().testConnection();

      expect(awsRequests).toEqual([{
        operation: 'GetClusterCredentialsWithIAM',
        params: { ClusterIdentifier: 'my-cluster', DbName: 'dev', DurationSeconds: '1800' },
        accessKeyId: 'STATIC',
      }]);
      expect(redshift.logins).toEqual([{ user: DB_USER, password: CLUSTER_PASSWORD }]);
    });

    test('prefers a password over the workgroup', async () => {
      Object.assign(process.env, {
        CUBEJS_DB_REDSHIFT_WORKGROUP_NAME: 'my-workgroup',
        CUBEJS_DB_USER: 'cube',
        CUBEJS_DB_PASS: 'password',
      });

      await new RedshiftDriver().testConnection();

      expect(awsRequests).toEqual([]);
      expect(redshift.logins).toEqual([{ user: 'cube', password: 'password' }]);
    });

    test('rejects a cluster and a workgroup set together', () => {
      process.env.CUBEJS_DB_REDSHIFT_CLUSTER_IDENTIFIER = 'my-cluster';
      process.env.CUBEJS_DB_REDSHIFT_WORKGROUP_NAME = 'my-workgroup';

      expect(() => new RedshiftDriver()).toThrow('can not be used together');
    });
  });

  describe('Serverless credentials', () => {
    const options = { region: 'eu-central-1', workgroupName: 'my-workgroup', dbName: 'dev' };

    test('are requested as the assumed role', async () => {
      await new RedshiftIAMCredentialsProvider({
        ...options,
        assumeRoleArn: 'arn:aws:iam::210987654321:role/redshift',
        assumeRoleExternalId: 'external-id',
      }).getCredentials();

      expect(awsRequests).toEqual([
        {
          operation: 'AssumeRole',
          params: expect.objectContaining({
            RoleArn: 'arn:aws:iam::210987654321:role/redshift',
            ExternalId: 'external-id',
          }),
          accessKeyId: 'STATIC',
        },
        expect.objectContaining({ operation: 'RedshiftServerless.GetCredentials', accessKeyId: 'ASSUMED' }),
      ]);
    });

    test('are shared by concurrent and later connections until they are about to expire', async () => {
      const provider = new RedshiftIAMCredentialsProvider(options);

      await Promise.all([provider.getCredentials(), provider.getCredentials()]);
      await provider.getCredentials();
      expect(awsRequests).toHaveLength(1);
    });

    test('are renewed before they expire', async () => {
      credentialsTtlMs = 30 * 1000;
      const provider = new RedshiftIAMCredentialsProvider(options);

      await provider.getCredentials();
      await provider.getCredentials();
      expect(awsRequests).toHaveLength(2);
    });

    test('fail when AWS returns an incomplete response', async () => {
      serverlessResponse = () => ({ dbUser: DB_USER });

      await expect(new RedshiftIAMCredentialsProvider(options).getCredentials())
        .rejects.toThrow('Redshift Serverless GetCredentials returned incomplete response');
    });
  });

  test('requires a cluster or a workgroup', () => {
    expect(() => new RedshiftIAMCredentialsProvider({ region: 'eu-central-1', dbName: 'dev' }))
      .toThrow('CUBEJS_DB_REDSHIFT_CLUSTER_IDENTIFIER or CUBEJS_DB_REDSHIFT_WORKGROUP_NAME is required');
  });
});
