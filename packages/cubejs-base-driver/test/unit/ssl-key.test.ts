import { generateKeyPairSync } from 'crypto';
import fs from 'fs';
import os from 'os';
import path from 'path';

import { BaseDriver } from '../../src';

class SslKeyDriver extends BaseDriver {
  // eslint-disable-next-line @typescript-eslint/no-empty-function
  public async testConnection(): Promise<void> {}

  public async query<R>(): Promise<R[]> {
    return [];
  }

  public getSslOptions(dataSource: string) {
    return super.getSslOptions(dataSource);
  }
}

// Every variable getSslOptions reads for the default data source, so the environment can't leak in
const SSL_ENV_KEYS = [
  'CUBEJS_DATASOURCES',
  'CUBEJS_DB_SSL',
  'CUBEJS_DB_SSL_REJECT_UNAUTHORIZED',
  'CUBEJS_DB_SSL_CA',
  'CUBEJS_DB_SSL_CERT',
  'CUBEJS_DB_SSL_KEY',
  'CUBEJS_DB_SSL_CIPHERS',
  'CUBEJS_DB_SSL_PASSPHRASE',
  'CUBEJS_DB_SSL_SERVERNAME',
];

const { privateKey: rsaKey } = generateKeyPairSync('rsa', { modulusLength: 2048 });
const { privateKey: ecKey } = generateKeyPairSync('ec', { namedCurve: 'prime256v1' });

const keys: [string, string, string][] = [
  ['an RSA PKCS#8 key', String(rsaKey.export({ type: 'pkcs8', format: 'pem' })), '-----BEGIN PRIVATE KEY-----'],
  ['an EC PKCS#8 key', String(ecKey.export({ type: 'pkcs8', format: 'pem' })), '-----BEGIN PRIVATE KEY-----'],
  [
    'an encrypted PKCS#8 key',
    String(rsaKey.export({ type: 'pkcs8', format: 'pem', cipher: 'aes-256-cbc', passphrase: 'secret' })),
    '-----BEGIN ENCRYPTED PRIVATE KEY-----',
  ],
  ['an RSA PKCS#1 key', String(rsaKey.export({ type: 'pkcs1', format: 'pem' })), '-----BEGIN RSA PRIVATE KEY-----'],
  ['an EC SEC1 key', String(ecKey.export({ type: 'sec1', format: 'pem' })), '-----BEGIN EC PRIVATE KEY-----'],
];

describe('BaseDriver.getSslOptions: CUBEJS_DB_SSL_KEY', () => {
  const savedEnv: Record<string, string | undefined> = {};
  let tmpDir: string;

  beforeAll(() => {
    tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'cube-ssl-key-'));
  });

  afterAll(() => {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  });

  beforeEach(() => {
    SSL_ENV_KEYS.forEach((key) => {
      savedEnv[key] = process.env[key];
      delete process.env[key];
    });
    process.env.CUBEJS_DB_SSL = 'true';
  });

  afterEach(() => {
    SSL_ENV_KEYS.forEach((key) => {
      if (savedEnv[key] === undefined) {
        delete process.env[key];
      } else {
        process.env[key] = savedEnv[key];
      }
    });
  });

  test.each(keys)('accepts %s as content', (_name, key, header) => {
    expect(key.startsWith(header)).toBe(true);
    process.env.CUBEJS_DB_SSL_KEY = key;

    expect(new SslKeyDriver().getSslOptions('default')?.key).toBe(key);
  });

  test.each(keys)('accepts %s from a file', (_name, key) => {
    const file = path.join(tmpDir, 'key.pem');
    fs.writeFileSync(file, key);
    process.env.CUBEJS_DB_SSL_KEY = file;

    expect(new SslKeyDriver().getSslOptions('default')?.key).toBe(key);
  });

  test('rejects a file that holds no private key', () => {
    const file = path.join(tmpDir, 'public.pem');
    fs.writeFileSync(file, '-----BEGIN PUBLIC KEY-----\nAbcDEF\n-----END PUBLIC KEY-----\n');
    process.env.CUBEJS_DB_SSL_KEY = file;

    expect(() => new SslKeyDriver().getSslOptions('default')).toThrow(
      'Content of the file from CUBEJS_DB_SSL_KEY is not a valid SSL key.'
    );
  });
});
