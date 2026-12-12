import { BaseDriver, detectTypesFromTabular } from '../../src';

class BaseDriverImplementedMock extends BaseDriver {
  public constructor(protected readonly response: any) {
    super();
  }

  // eslint-disable-next-line @typescript-eslint/no-empty-function
  public async testConnection(): Promise<void> {}

  public async query(_query: string, _values: unknown[]) {
    return this.response;
  }
}

describe('BaseDriver', () => {
  test('downloadQueryResults - test type detection', async () => {
    const rows = [{
      bigint: 21474836479,
      bigint_because_int_max: 2147483648,
      bigint_because_int_min: -2147483649,
      bigint_str_because_int_max: '2147483648',
      bigint_str_because_int_min: '-2147483649',
      int: 1,
      int_zero: 0,
      int_as_str: '1',
      int_as_str_zero: '0',
      int_as_str_negative: '-1',
      decimal_as_str: '1.000000000001',
      decimal_as_str_zero: '0.0000000',
      decimal_as_str_negative: '-1.000000000001',
      decimal_because_bigint_max: '9223372036854775808',
      decimal_because_bigint_min: '-9223372036854775809',
      string: 'str',
    }];

    const driver = new BaseDriverImplementedMock(rows);

    // @ts-expect-error redundant test case
    expect((await driver.downloadQueryResults()).types).toEqual([
      { name: 'bigint', type: 'bigint' },
      { name: 'bigint_because_int_max', type: 'bigint' },
      { name: 'bigint_because_int_min', type: 'bigint' },
      { name: 'bigint_str_because_int_max', type: 'bigint' },
      { name: 'bigint_str_because_int_min', type: 'bigint' },
      { name: 'int', type: 'int' },
      { name: 'int_zero', type: 'int' },
      { name: 'int_as_str', type: 'int' },
      { name: 'int_as_str_zero', type: 'int' },
      { name: 'int_as_str_negative', type: 'int' },
      { name: 'decimal_as_str', type: 'decimal' },
      { name: 'decimal_as_str_zero', type: 'decimal' },
      { name: 'decimal_as_str_negative', type: 'decimal' },
      { name: 'decimal_because_bigint_max', type: 'decimal' },
      { name: 'decimal_because_bigint_min', type: 'decimal' },
      { name: 'string', type: 'string' }
    ]);
  });
  
  test('downloadQueryResults - type detection ignores NULL values (#11094)', async () => {
    const rows = [
      {
        decimal_with_null: '1.000000000001',
        int_with_null: 1,
        bigint_with_null: 21474836479,
        timestamp_with_null: '2020-01-01T00:00:00.000',
        string_with_null: 'str',
        boolean_with_null: true,
        all_null: null,
      },
      {
        decimal_with_null: null,
        int_with_null: null,
        bigint_with_null: null,
        timestamp_with_null: null,
        string_with_null: null,
        boolean_with_null: null,
        all_null: null,
      },
    ];

    const driver = new BaseDriverImplementedMock(rows);

    // @ts-expect-error redundant test case
    expect((await driver.downloadQueryResults()).types).toEqual([
      { name: 'decimal_with_null', type: 'decimal' },
      { name: 'int_with_null', type: 'int' },
      { name: 'bigint_with_null', type: 'bigint' },
      { name: 'timestamp_with_null', type: 'timestamp' },
      { name: 'string_with_null', type: 'string' },
      { name: 'boolean_with_null', type: 'boolean' },
      // A column that holds only NULLs has no detectable type
      { name: 'all_null', type: 'text' },
    ]);
  });

  test('detectTypesFromTabular - throws on empty tabular data', () => {
    expect(() => detectTypesFromTabular([])).toThrow('Unable to detect column types');
  });

  test('detectTypesFromTabular - infers type from a later row when the first is NULL (#11094)', () => {
    const rows = [
      { decimal: null, int: null, string: null },
      { decimal: '1.5', int: 1, string: 'str' },
    ];

    expect(detectTypesFromTabular(rows)).toEqual([
      { name: 'decimal', type: 'decimal' },
      { name: 'int', type: 'int' },
      { name: 'string', type: 'string' },
    ]);
  });

  test('detectTypesFromTabular - a column that is NULL across all rows falls back to text (#11094)', () => {
    const rows = [
      { known: 1, unknown: null },
      { known: 2, unknown: null },
    ];

    expect(detectTypesFromTabular(rows)).toEqual([
      { name: 'known', type: 'int' },
      { name: 'unknown', type: 'text' },
    ]);
  });

  test('wrapQueryWithLimit wraps the query with a limit', () => {
    const driver = new BaseDriverImplementedMock({});
    const query = { query: 'SELECT * FROM users', limit: 10 };
    driver.wrapQueryWithLimit(query);
    expect(query).toEqual({
      query: 'SELECT * FROM (SELECT * FROM users) AS t LIMIT 10',
      limit: 10,
    });
  });
});

class SslOptionsDriver extends BaseDriverImplementedMock {
  public getSslOptions(dataSource: string, preAggregations?: boolean) {
    return super.getSslOptions(dataSource, preAggregations);
  }
}

describe('BaseDriver.getSslOptions', () => {
  const sslEnvKeys = [
    'CUBEJS_DATASOURCES',
    'CUBEJS_DB_SSL',
    'CUBEJS_DB_SSL_CA',
    'CUBEJS_DB_SSL_CIPHERS',
    'CUBEJS_DB_SSL_PASSPHRASE',
    'CUBEJS_DB_SSL_SERVERNAME',
    'CUBEJS_DS_ANALYTICS_DB_SSL',
    'CUBEJS_DS_ANALYTICS_DB_SSL_CIPHERS',
    'CUBEJS_DS_ANALYTICS_DB_SSL_PASSPHRASE',
    'CUBEJS_DS_ANALYTICS_DB_SSL_SERVERNAME',
  ];

  const savedEnv: Record<string, string | undefined> = {};

  beforeEach(() => {
    sslEnvKeys.forEach((key) => {
      savedEnv[key] = process.env[key];
      delete process.env[key];
    });
  });

  afterEach(() => {
    sslEnvKeys.forEach((key) => {
      if (savedEnv[key] === undefined) {
        delete process.env[key];
      } else {
        process.env[key] = savedEnv[key];
      }
    });
  });

  test('passes ciphers, passphrase and servername through to the TLS options', () => {
    process.env.CUBEJS_DB_SSL = 'true';
    process.env.CUBEJS_DB_SSL_CIPHERS = 'ECDHE-RSA-AES128-GCM-SHA256:ECDHE-RSA-AES256-GCM-SHA384';
    process.env.CUBEJS_DB_SSL_PASSPHRASE = 'secret passphrase';
    process.env.CUBEJS_DB_SSL_SERVERNAME = 'db.example.com';

    expect(new SslOptionsDriver([]).getSslOptions('default')).toEqual({
      ciphers: 'ECDHE-RSA-AES128-GCM-SHA256:ECDHE-RSA-AES256-GCM-SHA384',
      passphrase: 'secret passphrase',
      servername: 'db.example.com',
      rejectUnauthorized: false,
    });
  });

  test.each([
    ['ciphers', 'CUBEJS_DB_SSL_CIPHERS', 'HIGH:!aNULL'],
    ['passphrase', 'CUBEJS_DB_SSL_PASSPHRASE', 'secret'],
    ['servername', 'CUBEJS_DB_SSL_SERVERNAME', 'db.example.com'],
  ])('passes %s through on its own', (name, envKey, value) => {
    process.env.CUBEJS_DB_SSL = 'true';
    process.env[envKey] = value;

    expect(new SslOptionsDriver([]).getSslOptions('default')).toEqual({
      [name]: value,
      rejectUnauthorized: false,
    });
  });

  test('passes the options of an additional data source through', () => {
    process.env.CUBEJS_DATASOURCES = 'default,analytics';
    process.env.CUBEJS_DS_ANALYTICS_DB_SSL = 'true';
    process.env.CUBEJS_DS_ANALYTICS_DB_SSL_CIPHERS = 'HIGH:!aNULL';
    process.env.CUBEJS_DS_ANALYTICS_DB_SSL_PASSPHRASE = 'secret';
    process.env.CUBEJS_DS_ANALYTICS_DB_SSL_SERVERNAME = 'analytics.example.com';
    process.env.CUBEJS_DB_SSL_SERVERNAME = 'default.example.com';

    expect(new SslOptionsDriver([]).getSslOptions('analytics')).toEqual({
      ciphers: 'HIGH:!aNULL',
      passphrase: 'secret',
      servername: 'analytics.example.com',
      rejectUnauthorized: false,
    });
  });

  test('still rejects a CA that is neither a certificate nor a path', () => {
    process.env.CUBEJS_DB_SSL = 'true';
    process.env.CUBEJS_DB_SSL_CA = 'not-a-certificate';

    expect(() => new SslOptionsDriver([]).getSslOptions('default')).toThrow(
      'CUBEJS_DB_SSL_CA is not a valid SSL ca'
    );
  });

  test('returns undefined when SSL is off', () => {
    process.env.CUBEJS_DB_SSL_SERVERNAME = 'db.example.com';

    expect(new SslOptionsDriver([]).getSslOptions('default')).toBeUndefined();
  });
});
