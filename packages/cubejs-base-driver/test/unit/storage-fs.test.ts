import fs from 'fs';
import http from 'http';
import https from 'https';
import os from 'os';
import path from 'path';
import type { AddressInfo } from 'net';
import { S3 } from '@aws-sdk/client-s3';
import { Storage } from '@google-cloud/storage';
import { DefaultAzureCredential } from '@azure/identity';

import { normalizeS3ClientConfig, resolveS3Credentials } from '../../src/storage-fs/aws.fs';
import { extractFilesFromGCS, hasGCSCredentials } from '../../src/storage-fs/gcs.fs';

describe('storage-fs credential normalization', () => {
  describe('normalizeS3ClientConfig', () => {
    test('drops static credentials when both key and secret are blank', () => {
      const config = normalizeS3ClientConfig({
        credentials: { accessKeyId: '', secretAccessKey: '' },
        region: 'us-east-1',
      });

      expect(config.credentials).toBeUndefined();
      expect(config.region).toBe('us-east-1');
    });

    test('drops static credentials when only one of key/secret is set', () => {
      expect(
        normalizeS3ClientConfig({ credentials: { accessKeyId: 'AKIA', secretAccessKey: '' } }).credentials
      ).toBeUndefined();
      expect(
        normalizeS3ClientConfig({ credentials: { accessKeyId: '', secretAccessKey: 'secret' } }).credentials
      ).toBeUndefined();
    });

    test('keeps fully-populated static credentials', () => {
      const credentials = { accessKeyId: 'AKIA', secretAccessKey: 'secret' };
      expect(normalizeS3ClientConfig({ credentials }).credentials).toEqual(credentials);
    });

    test('keeps a credential provider function untouched', () => {
      // e.g. fromTemporaryCredentials / fromWebToken — a function, resolved lazily.
      const provider = async () => ({ accessKeyId: 'AKIA', secretAccessKey: 'secret' });
      expect(normalizeS3ClientConfig({ credentials: provider }).credentials).toBe(provider);
    });

    test('drops a blank region', () => {
      expect(normalizeS3ClientConfig({ region: '' }).region).toBeUndefined();
      expect(normalizeS3ClientConfig({ region: '   ' }).region).toBeUndefined();
      expect(normalizeS3ClientConfig({ region: 'eu-west-1' }).region).toBe('eu-west-1');
    });

    test('does not mutate the input config', () => {
      const input = { credentials: { accessKeyId: '', secretAccessKey: '' }, region: '' };
      normalizeS3ClientConfig(input);
      expect(input.credentials).toEqual({ accessKeyId: '', secretAccessKey: '' });
      expect(input.region).toBe('');
    });

    // This is the actual reproduction of the Freshworks / CUB-3000 failure mode:
    // the AWS SDK must accept a config with no credentials so it can resolve the
    // default provider chain (web identity token file) instead of throwing.
    test('the S3 client constructs without throwing when credentials are omitted', () => {
      expect(() => new S3(normalizeS3ClientConfig({
        credentials: { accessKeyId: '', secretAccessKey: '' },
        region: 'us-east-1',
      }))).not.toThrow();
    });
  });

  describe('resolveS3Credentials', () => {
    const envKeys = ['AWS_ACCESS_KEY_ID', 'AWS_SECRET_ACCESS_KEY', 'AWS_SESSION_TOKEN'];
    const saved: Record<string, string | undefined> = {};

    beforeEach(() => {
      envKeys.forEach((k) => {
        saved[k] = process.env[k];
      });
    });

    afterEach(() => {
      envKeys.forEach((k) => {
        if (saved[k] === undefined) {
          delete process.env[k];
        } else {
          process.env[k] = saved[k];
        }
      });
    });

    test('resolves temporary credentials from the default provider chain', async () => {
      process.env.AWS_ACCESS_KEY_ID = 'ASIATEMP';
      process.env.AWS_SECRET_ACCESS_KEY = 'temp-secret';
      process.env.AWS_SESSION_TOKEN = 'temp-token';

      await expect(resolveS3Credentials({ region: 'us-east-1' })).resolves.toEqual({
        accessKeyId: 'ASIATEMP',
        secretAccessKey: 'temp-secret',
        sessionToken: 'temp-token',
      });
    });

    test('ignores blank static credentials and still uses the chain', async () => {
      process.env.AWS_ACCESS_KEY_ID = 'ASIATEMP';
      process.env.AWS_SECRET_ACCESS_KEY = 'temp-secret';
      delete process.env.AWS_SESSION_TOKEN;

      const creds = await resolveS3Credentials({
        credentials: { accessKeyId: '', secretAccessKey: '' },
        region: 'us-east-1',
      });
      expect(creds.accessKeyId).toBe('ASIATEMP');
      expect(creds.sessionToken).toBeUndefined();
    });
  });

  describe('hasGCSCredentials', () => {
    test('treats empty/undefined/empty-object as absent', () => {
      expect(hasGCSCredentials(undefined)).toBe(false);
      expect(hasGCSCredentials('')).toBe(false);
      expect(hasGCSCredentials({})).toBe(false);
    });

    test('treats a non-empty credentials object as present', () => {
      expect(hasGCSCredentials({ project_id: 'p', client_email: 'e' })).toBe(true);
    });

    test('the GCS client constructs without throwing when credentials are absent', () => {
      // Without credentials, the client must fall back to ADC, not throw.
      expect(() => new Storage(undefined)).not.toThrow();
    });
  });

  describe('extractFilesFromGCS with workload identity federation', () => {
    const serviceAccount = 'sa@p.iam.gserviceaccount.com';
    const requests: string[] = [];
    const savedEnv = { ...process.env };
    let dir: string;
    let server: http.Server;

    // Stands in for Google's APIs. The service account can read the bucket and
    // sign URLs, but it has no access to the project.
    const respond = (host: string, url: string): [number, unknown] => {
      if (host === 'sts.googleapis.com') {
        return [200, { access_token: 'federated', token_type: 'Bearer', expires_in: 3600 }];
      }
      if (url.endsWith(':generateAccessToken')) {
        return [200, { accessToken: 'sa', expireTime: new Date(Date.now() + 3600000).toISOString() }];
      }
      if (url.endsWith(':signBlob')) {
        return [200, { signedBlob: 'c2ln' }];
      }
      if (host === 'storage.googleapis.com') {
        return [200, { items: [{ name: 'orders/0.csv.gz' }] }];
      }
      return [403, { error: { code: 403, message: 'The caller does not have permission' } }];
    };

    beforeEach(async () => {
      requests.length = 0;
      server = http.createServer((req, res) => {
        const host = req.headers['x-original-host'] as string;
        requests.push(host);
        const [status, body] = respond(host, req.url!);
        res.writeHead(status, { 'content-type': 'application/json' });
        res.end(JSON.stringify(body));
      });
      await new Promise<void>((resolve) => { server.listen(0, '127.0.0.1', resolve); });
      const { port } = server.address() as AddressInfo;

      jest.spyOn(https, 'request').mockImplementation(((target: any, second: any, third: any) => {
        const isUrl = typeof target === 'string' || target instanceof URL;
        const url = isUrl ? new URL(target) : undefined;
        const options = isUrl ? { ...second, hostname: url!.hostname, path: `${url!.pathname}${url!.search}` } : target;
        return http.request({
          host: '127.0.0.1',
          port,
          method: options.method,
          path: options.path,
          headers: { ...options.headers, 'x-original-host': options.hostname || options.host },
        }, typeof second === 'function' ? second : third);
      }) as any);

      dir = fs.mkdtempSync(path.join(os.tmpdir(), 'gcs-wif-'));
      fs.writeFileSync(path.join(dir, 'token'), 'jwt');
      fs.writeFileSync(path.join(dir, 'config.json'), JSON.stringify({
        type: 'external_account',
        audience: '//iam.googleapis.com/projects/1/locations/global/workloadIdentityPools/pool/providers/cube',
        subject_token_type: 'urn:ietf:params:oauth:token-type:jwt',
        token_url: 'https://sts.googleapis.com/v1/token',
        credential_source: { file: path.join(dir, 'token') },
        service_account_impersonation_url:
          `https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/${serviceAccount}:generateAccessToken`,
      }));
      process.env.GOOGLE_APPLICATION_CREDENTIALS = path.join(dir, 'config.json');
      // Don't probe the network for a GCE metadata server.
      process.env.METADATA_SERVER_DETECTION = 'none';
      delete process.env.GOOGLE_CLOUD_PROJECT;
      delete process.env.GCLOUD_PROJECT;
    });

    afterEach(async () => {
      jest.restoreAllMocks();
      process.env = { ...savedEnv };
      fs.rmSync(dir, { recursive: true });
      await new Promise((resolve) => { server.close(resolve); });
    });

    test('signs the URLs without access to the project', async () => {
      const [url] = await extractFilesFromGCS({ credentials: undefined }, 'my-bucket', 'orders');

      expect(url).toContain('https://storage.googleapis.com/my-bucket/orders/0.csv.gz');
      expect(new URL(url).searchParams.get('GoogleAccessId')).toBe(serviceAccount);
      expect(requests).not.toContain('cloudresourcemanager.googleapis.com');
    });
  });

  describe('azure DefaultAzureCredential', () => {
    test('constructs without throwing when no static key/secret is provided', () => {
      // extractFilesFromAzure falls through to DefaultAzureCredential when only
      // clientId/tenantId (or nothing) are provided; it must construct so the
      // federated token file (AZURE_FEDERATED_TOKEN_FILE) can be resolved.
      // Options are built as a variable to mirror extractFilesFromAzure (and to
      // pass clientId/tenantId, which the SDK reads at runtime).
      const opts = { clientId: 'c', tenantId: 't', tokenFilePath: undefined };
      expect(() => new DefaultAzureCredential({})).not.toThrow();
      expect(() => new DefaultAzureCredential(opts)).not.toThrow();
    });
  });
});
