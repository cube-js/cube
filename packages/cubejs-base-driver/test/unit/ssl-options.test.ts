import fs from 'fs';
import os from 'os';
import path from 'path';

import { BaseDriver } from '../../src';

class SslDriver extends BaseDriver {
  // eslint-disable-next-line @typescript-eslint/no-empty-function
  public async testConnection(): Promise<void> {}

  public async query() {
    return [];
  }

  public getSslOptions(dataSource: string, preAggregations?: boolean) {
    return super.getSslOptions(dataSource, preAggregations);
  }
}

// PEM blocks that fail validation; the `/` in the body makes them look like a file path
const SECRET = 'MIIEvQIBADANBgkqhkiG9w0BAQEFAASC/s3cr3tB0dy+AbCdEf';
const pem = (label: string) => `-----BEGIN ${label}-----\n${SECRET}\n-----END ${label}-----\n`;

describe('BaseDriver.getSslOptions with an invalid value', () => {
  const envKeys = [
    'CUBEJS_DATASOURCES',
    ...['', 'DS_ANALYTICS_'].flatMap((prefix) => [
      'DB_SSL',
      'DB_SSL_REJECT_UNAUTHORIZED',
      'DB_SSL_CA',
      'DB_SSL_CERT',
      'DB_SSL_KEY',
      'DB_SSL_CIPHERS',
      'DB_SSL_PASSPHRASE',
      'DB_SSL_SERVERNAME',
    ].map((name) => `CUBEJS_${prefix}${name}`)),
  ];

  const savedEnv: Record<string, string | undefined> = {};

  beforeEach(() => {
    envKeys.forEach((key) => {
      savedEnv[key] = process.env[key];
      delete process.env[key];
    });
  });

  afterEach(() => {
    envKeys.forEach((key) => {
      if (savedEnv[key] === undefined) {
        delete process.env[key];
      } else {
        process.env[key] = savedEnv[key];
      }
    });
  });

  const errorOf = (dataSource: string): Error => {
    try {
      new SslDriver().getSslOptions(dataSource);
    } catch (e) {
      return e as Error;
    }

    throw new Error('getSslOptions did not throw');
  };

  test.each([
    ['default', 'CUBEJS_DB_SSL_KEY', pem('PRIVATE KEY')],
    ['default', 'CUBEJS_DB_SSL_KEY', pem('ENCRYPTED PRIVATE KEY')],
    // Text before the PEM block, as `openssl pkcs12` writes it
    ['default', 'CUBEJS_DB_SSL_KEY', `Bag Attributes\n    localKeyID: 01/02\n${pem('RSA PRIVATE KEY')}`],
    // Not PEM at all, but path-like: reaches the file branch
    ['default', 'CUBEJS_DB_SSL_KEY', SECRET],
    ['default', 'CUBEJS_DB_SSL_CERT', pem('TRUSTED CERTIFICATE')],
    ['default', 'CUBEJS_DB_SSL_CA', pem('X509 CRL')],
    ['analytics', 'CUBEJS_DS_ANALYTICS_DB_SSL_KEY', pem('PRIVATE KEY')],
  ])('%s: names %s without echoing its value', (dataSource, envKey, value) => {
    process.env.CUBEJS_DATASOURCES = 'default,analytics';
    process.env[dataSource === 'default' ? 'CUBEJS_DB_SSL' : 'CUBEJS_DS_ANALYTICS_DB_SSL'] = 'true';
    process.env[envKey] = value;

    const { message } = errorOf(dataSource);

    expect(message).toContain(`${envKey} is not a valid SSL`);
    expect(message).not.toContain(SECRET);
    expect(message).not.toContain('-----BEGIN');
  });

  test('reports PEM contents as an invalid key, not as a missing file', () => {
    process.env.CUBEJS_DB_SSL = 'true';
    process.env.CUBEJS_DB_SSL_KEY = pem('PRIVATE KEY');

    expect(errorOf('default').message).toBe(
      "CUBEJS_DB_SSL_KEY is not a valid SSL key: the PEM contents are in a form Cube doesn't support."
    );
  });

  test('still reads a key from an existing file', () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'cube-ssl-'));
    const file = path.join(dir, 'client.key');
    const key = pem('RSA PRIVATE KEY');
    fs.writeFileSync(file, key);

    try {
      process.env.CUBEJS_DB_SSL = 'true';
      process.env.CUBEJS_DB_SSL_KEY = file;

      expect(new SslDriver().getSslOptions('default')).toEqual({
        key,
        rejectUnauthorized: false,
      });
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });
});
