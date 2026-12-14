import { getEnv, convertTimeStrToSeconds, convertSizeToBytes, resolveDevMode } from '../src/env';

test('convertTimeStrToMs', () => {
  expect(convertTimeStrToSeconds('1', 'VARIABLE_ENV')).toBe(1);
  expect(convertTimeStrToSeconds('1s', 'VARIABLE_ENV')).toBe(1);
  expect(convertTimeStrToSeconds('5s', 'VARIABLE_ENV')).toBe(5);
  expect(convertTimeStrToSeconds('1m', 'VARIABLE_ENV')).toBe(1 * 60);
  expect(convertTimeStrToSeconds('10m', 'VARIABLE_ENV')).toBe(10 * 60);
  expect(convertTimeStrToSeconds('1h', 'VARIABLE_ENV')).toBe(60 * 60);
  expect(convertTimeStrToSeconds('2h', 'VARIABLE_ENV')).toBe(2 * 60 * 60);
});

test('convertTimeStrToMs(exception)', () => {
  expect(() => convertTimeStrToSeconds('', 'VARIABLE_ENV')).toThrowError(
    `Value "" is not valid for VARIABLE_ENV. Must be a number in seconds or duration string (1s, 1m, 1h).`
  );
});

test('convertSizeToBytes', () => {
  expect(convertSizeToBytes('1024', 'VARIABLE_ENV')).toBe(1024);
  expect(convertSizeToBytes('1kb', 'VARIABLE_ENV')).toBe(1024);
  expect(convertSizeToBytes('10KB', 'VARIABLE_ENV')).toBe(10 * 1024);
  expect(convertSizeToBytes('1mb', 'VARIABLE_ENV')).toBe(1024 * 1024);
  expect(convertSizeToBytes('50MB', 'VARIABLE_ENV')).toBe(50 * 1024 * 1024);
  expect(convertSizeToBytes('1gb', 'VARIABLE_ENV')).toBe(1024 * 1024 * 1024);
  expect(convertSizeToBytes('2GB', 'VARIABLE_ENV')).toBe(2 * 1024 * 1024 * 1024);
});

test('convertSizeToBytes(exception)', () => {
  expect(() => convertSizeToBytes('', 'VARIABLE_ENV')).toThrowError(
    `Value "" is not valid for VARIABLE_ENV. Must be a number in bytes or size string (1kb, 1mb, 1gb).`
  );
  expect(() => convertSizeToBytes('abc', 'VARIABLE_ENV')).toThrowError(
    `Value "abc" is not valid for VARIABLE_ENV. Must be a number in bytes or size string (1kb, 1mb, 1gb).`
  );
  expect(() => convertSizeToBytes('1tb', 'VARIABLE_ENV')).toThrowError(
    `Value "1tb" is not valid for VARIABLE_ENV. Must be a number in bytes or size string (1kb, 1mb, 1gb).`
  );
});

describe('getEnv', () => {
  test('port(exception)', () => {
    process.env.PORT = '100000000';

    expect(() => getEnv('port')).toThrowError(
      'Value "100000000" is not valid for PORT. Should be lower or equal than 65535.'
    );

    process.env.PORT = '-1000';

    expect(() => getEnv('port')).toThrowError(
      'Value "-1000" is not valid for PORT. Should be a positive integer.'
    );
  });

  test('refreshWorkerMode (from refreshTimer)', () => {
    process.env.NODE_ENV = 'production';
    delete process.env.CUBEJS_SCHEDULED_REFRESH_TIMER;
    expect(getEnv('refreshWorkerMode')).toBe(false);

    process.env.NODE_ENV = 'development';
    delete process.env.CUBEJS_SCHEDULED_REFRESH_TIMER;
    expect(getEnv('refreshWorkerMode')).toBe(true);

    process.env.CUBEJS_SCHEDULED_REFRESH_TIMER = '60';
    expect(getEnv('refreshWorkerMode')).toBe(60);

    process.env.CUBEJS_SCHEDULED_REFRESH_TIMER = '1m';
    expect(getEnv('refreshWorkerMode')).toBe(60);

    process.env.CUBEJS_SCHEDULED_REFRESH_TIMER = 'true';
    expect(getEnv('refreshWorkerMode')).toBe(true);

    process.env.CUBEJS_SCHEDULED_REFRESH_TIMER = 'false';
    expect(getEnv('refreshWorkerMode')).toBe(false);

    process.env.CUBEJS_SCHEDULED_REFRESH_TIMER = 'True';
    expect(getEnv('refreshWorkerMode')).toBe(true);

    process.env.CUBEJS_SCHEDULED_REFRESH_TIMER = 'False';
    expect(getEnv('refreshWorkerMode')).toBe(false);
  });

  test('refreshWorkerModeExplicit ignores the NODE_ENV default', () => {
    process.env.NODE_ENV = 'development';
    delete process.env.CUBEJS_REFRESH_WORKER;
    delete process.env.CUBEJS_SCHEDULED_REFRESH;
    delete process.env.CUBEJS_SCHEDULED_REFRESH_TIMER;
    expect(getEnv('refreshWorkerModeExplicit')).toBe(undefined);
    expect(getEnv('refreshWorkerMode')).toBe(true);

    process.env.CUBEJS_SCHEDULED_REFRESH_TIMER = '60';
    expect(getEnv('refreshWorkerModeExplicit')).toBe(60);

    delete process.env.CUBEJS_SCHEDULED_REFRESH_TIMER;
    process.env.CUBEJS_REFRESH_WORKER = 'false';
    expect(getEnv('refreshWorkerModeExplicit')).toBe(false);
    delete process.env.CUBEJS_REFRESH_WORKER;
  });

  test('refreshWorkerMode(exception)', () => {
    process.env.CUBEJS_SCHEDULED_REFRESH_TIMER = '11fffffff';

    expect(() => getEnv('refreshWorkerMode')).toThrowError(
      'Value "11fffffff" is not valid for CUBEJS_SCHEDULED_REFRESH_TIMER. Should be boolean or number (in seconds) or string in time format (1s, 1m, 1h)'
    );
  });

  test('dbPollTimeout', () => {
    process.env.CUBEJS_DB_POLL_TIMEOUT = '1m';
    expect(
      getEnv('dbPollTimeout', { dataSource: 'default' })
    ).toBe(60);
  });

  test('dbPollMaxInterval', () => {
    expect(
      getEnv('dbPollMaxInterval', { dataSource: 'default' })
    ).toBe(5);

    process.env.CUBEJS_DB_POLL_MAX_INTERVAL = '10s';
    expect(
      getEnv('dbPollMaxInterval', { dataSource: 'default' })
    ).toBe(10);
  });

  test('refreshKeyLocalTime', () => {
    delete process.env.CUBEJS_REFRESH_KEY_LOCAL_TIME;
    expect(getEnv('refreshKeyLocalTime')).toBe(false);

    process.env.CUBEJS_REFRESH_KEY_LOCAL_TIME = 'true';
    expect(getEnv('refreshKeyLocalTime')).toBe(true);

    process.env.CUBEJS_REFRESH_KEY_LOCAL_TIME = 'false';
    expect(getEnv('refreshKeyLocalTime')).toBe(false);
  });

  test('refreshKeyLocalTime(exception)', () => {
    process.env.CUBEJS_REFRESH_KEY_LOCAL_TIME = 'yes';

    expect(() => getEnv('refreshKeyLocalTime')).toThrowError();

    delete process.env.CUBEJS_REFRESH_KEY_LOCAL_TIME;
  });

  test('livePreview', () => {
    expect(getEnv('livePreview')).toBe(true);

    process.env.CUBEJS_LIVE_PREVIEW = 'true';
    expect(getEnv('livePreview')).toBe(true);

    process.env.CUBEJS_LIVE_PREVIEW = 'false';
    expect(getEnv('livePreview')).toBe(false);
  });

  test('maxRequestSize', () => {
    delete process.env.CUBEJS_MAX_REQUEST_SIZE;
    expect(getEnv('maxRequestSize')).toBe(50 * 1024 * 1024); // default 50mb

    process.env.CUBEJS_MAX_REQUEST_SIZE = '64mb';
    expect(getEnv('maxRequestSize')).toBe(64 * 1024 * 1024);

    process.env.CUBEJS_MAX_REQUEST_SIZE = '100kb';
    expect(getEnv('maxRequestSize')).toBe(100 * 1024);

    process.env.CUBEJS_MAX_REQUEST_SIZE = '512kb';
    expect(getEnv('maxRequestSize')).toBe(512 * 1024);
  });

  test('maxRequestSize(exception)', () => {
    process.env.CUBEJS_MAX_REQUEST_SIZE = '50kb';
    expect(() => getEnv('maxRequestSize')).toThrowError(
      'Value "50kb" is not valid for CUBEJS_MAX_REQUEST_SIZE. Must be between 100kb and 64mb.'
    );

    process.env.CUBEJS_MAX_REQUEST_SIZE = '100mb';
    expect(() => getEnv('maxRequestSize')).toThrowError(
      'Value "100mb" is not valid for CUBEJS_MAX_REQUEST_SIZE. Must be between 100kb and 64mb.'
    );
  });
});

describe('getEnv(apiSecret / apiSecrets)', () => {
  afterEach(() => {
    delete process.env.CUBEJS_API_SECRET;
    delete process.env.CUBEJS_API_SECRETS;
  });

  test('apiSecret', () => {
    expect(getEnv('apiSecret')).toBeUndefined();

    process.env.CUBEJS_API_SECRET = 'secret';
    expect(getEnv('apiSecret')).toBe('secret');
  });

  test('apiSecrets - unset / empty / blanks resolve to undefined', () => {
    expect(getEnv('apiSecrets')).toBeUndefined();

    process.env.CUBEJS_API_SECRETS = '';
    expect(getEnv('apiSecrets')).toBeUndefined();

    process.env.CUBEJS_API_SECRETS = ',  ,,';
    expect(getEnv('apiSecrets')).toBeUndefined();
  });

  test('apiSecrets - trims, drops empties, deduplicates, preserves order', () => {
    process.env.CUBEJS_API_SECRETS = ' a , b , c ';
    expect(getEnv('apiSecrets')).toEqual(['a', 'b', 'c']);

    process.env.CUBEJS_API_SECRETS = 'a,b,a,c,b';
    expect(getEnv('apiSecrets')).toEqual(['a', 'b', 'c']);

    process.env.CUBEJS_API_SECRETS = 'only';
    expect(getEnv('apiSecrets')).toEqual(['only']);
  });
});

describe('getEnv(defaultTimezone / scheduledRefreshTimezones)', () => {
  afterEach(() => {
    delete process.env.CUBEJS_DEFAULT_TIMEZONE;
    delete process.env.CUBEJS_SCHEDULED_REFRESH_TIMEZONES;
  });

  // env-var's .default() does not fire for a present but blank value, and it does not trim.
  test('defaultTimezone - unset / blank / padded resolve to UTC', () => {
    delete process.env.CUBEJS_DEFAULT_TIMEZONE;
    expect(getEnv('defaultTimezone')).toBe('UTC');

    process.env.CUBEJS_DEFAULT_TIMEZONE = '';
    expect(getEnv('defaultTimezone')).toBe('UTC');

    process.env.CUBEJS_DEFAULT_TIMEZONE = '   ';
    expect(getEnv('defaultTimezone')).toBe('UTC');

    process.env.CUBEJS_DEFAULT_TIMEZONE = ' UTC ';
    expect(getEnv('defaultTimezone')).toBe('UTC');
  });

  test('defaultTimezone - normalizes to the canonical IANA name', () => {
    process.env.CUBEJS_DEFAULT_TIMEZONE = 'America/Los_Angeles';
    expect(getEnv('defaultTimezone')).toBe('America/Los_Angeles');

    process.env.CUBEJS_DEFAULT_TIMEZONE = 'america/los_angeles';
    expect(getEnv('defaultTimezone')).toBe('America/Los_Angeles');

    process.env.CUBEJS_DEFAULT_TIMEZONE = 'utc';
    expect(getEnv('defaultTimezone')).toBe('UTC');
  });

  test('defaultTimezone(exception)', () => {
    process.env.CUBEJS_DEFAULT_TIMEZONE = 'Europ/Berlin';
    expect(() => getEnv('defaultTimezone')).toThrowError(
      'Value "Europ/Berlin" is not valid for CUBEJS_DEFAULT_TIMEZONE. Must be a valid IANA time zone name, e.g. UTC or America/Los_Angeles.'
    );

    process.env.CUBEJS_DEFAULT_TIMEZONE = '+05:00';
    expect(() => getEnv('defaultTimezone')).toThrowError(
      'Value "+05:00" is not valid for CUBEJS_DEFAULT_TIMEZONE. Must be a valid IANA time zone name, e.g. UTC or America/Los_Angeles.'
    );
  });

  test('scheduledRefreshTimezones - unset resolves to an empty list', () => {
    delete process.env.CUBEJS_SCHEDULED_REFRESH_TIMEZONES;
    expect(getEnv('scheduledRefreshTimezones')).toEqual([]);
  });

  test('scheduledRefreshTimezones - trims and normalizes each entry', () => {
    process.env.CUBEJS_SCHEDULED_REFRESH_TIMEZONES = 'utc, europe/berlin';
    expect(getEnv('scheduledRefreshTimezones')).toEqual(['UTC', 'Europe/Berlin']);

    process.env.CUBEJS_SCHEDULED_REFRESH_TIMEZONES = 'America/New_York';
    expect(getEnv('scheduledRefreshTimezones')).toEqual(['America/New_York']);
  });

  // Trailing/repeated separators are common in .env files and compose YAML.
  test('scheduledRefreshTimezones - ignores empty entries', () => {
    process.env.CUBEJS_SCHEDULED_REFRESH_TIMEZONES = 'UTC,';
    expect(getEnv('scheduledRefreshTimezones')).toEqual(['UTC']);

    process.env.CUBEJS_SCHEDULED_REFRESH_TIMEZONES = 'UTC,,America/Los_Angeles';
    expect(getEnv('scheduledRefreshTimezones')).toEqual(['UTC', 'America/Los_Angeles']);

    process.env.CUBEJS_SCHEDULED_REFRESH_TIMEZONES = ' UTC , ';
    expect(getEnv('scheduledRefreshTimezones')).toEqual(['UTC']);
  });

  test('scheduledRefreshTimezones - blank resolves to an empty list', () => {
    process.env.CUBEJS_SCHEDULED_REFRESH_TIMEZONES = '';
    expect(getEnv('scheduledRefreshTimezones')).toEqual([]);

    process.env.CUBEJS_SCHEDULED_REFRESH_TIMEZONES = '   ';
    expect(getEnv('scheduledRefreshTimezones')).toEqual([]);

    process.env.CUBEJS_SCHEDULED_REFRESH_TIMEZONES = ',';
    expect(getEnv('scheduledRefreshTimezones')).toEqual([]);
  });

  test('scheduledRefreshTimezones(exception)', () => {
    process.env.CUBEJS_SCHEDULED_REFRESH_TIMEZONES = 'UTC,Nope/Zone';
    expect(() => getEnv('scheduledRefreshTimezones')).toThrowError(
      'Value "Nope/Zone" is not valid for CUBEJS_SCHEDULED_REFRESH_TIMEZONES. Must be a comma-separated list of valid IANA time zone names, e.g. UTC,America/Los_Angeles.'
    );
  });
});

describe('getEnv(compilerCacheSize)', () => {
  afterEach(() => {
    delete process.env.CUBEJS_COMPILER_CACHE_SIZE;
  });

  test('defaults to 250', () => {
    expect(getEnv('compilerCacheSize')).toBe(250);
  });

  test('reads CUBEJS_COMPILER_CACHE_SIZE', () => {
    process.env.CUBEJS_COMPILER_CACHE_SIZE = '1000';
    expect(getEnv('compilerCacheSize')).toBe(1000);
  });

  test('throws on zero, so it is never silently coerced to the default', () => {
    process.env.CUBEJS_COMPILER_CACHE_SIZE = '0';
    expect(() => getEnv('compilerCacheSize')).toThrowError(
      'Value "0" is not valid for CUBEJS_COMPILER_CACHE_SIZE. Must be a positive integer. The compiler cache can not be disabled.'
    );
  });

  test.each([
    '-1',
    'abc',
    '1.5',
  ])('throws on the negative or non-integer value %j', (value) => {
    process.env.CUBEJS_COMPILER_CACHE_SIZE = value;
    expect(() => getEnv('compilerCacheSize')).toThrowError(
      /CUBEJS_COMPILER_CACHE_SIZE/
    );
  });
});

describe('getEnv(compilerConcurrency)', () => {
  const original = process.env.CUBEJS_COMPILER_CONCURRENCY;

  beforeEach(() => {
    delete process.env.CUBEJS_COMPILER_CONCURRENCY;
  });

  afterEach(() => {
    if (original === undefined) {
      delete process.env.CUBEJS_COMPILER_CONCURRENCY;
    } else {
      process.env.CUBEJS_COMPILER_CONCURRENCY = original;
    }
  });

  test('defaults to unlimited', () => {
    expect(getEnv('compilerConcurrency')).toBeUndefined();
  });

  test.each(['1', '2', '100'])('accepts %s', (value) => {
    process.env.CUBEJS_COMPILER_CONCURRENCY = value;
    expect(getEnv('compilerConcurrency')).toBe(Number(value));
  });

  test.each(['', ' ', '0', '-1', '1.5', '2x', 'NaN', 'Infinity', '1e2', '0x10', '9007199254740992'])('rejects %j', (value) => {
    process.env.CUBEJS_COMPILER_CONCURRENCY = value;
    expect(() => getEnv('compilerConcurrency')).toThrow(/CUBEJS_COMPILER_CONCURRENCY/);
  });
});

describe('getEnv(maxCompiledMembers)', () => {
  afterEach(() => {
    delete process.env.CUBEJS_MAX_COMPILED_MEMBERS;
  });

  test('is undefined when unset, so only the model count bounds the cache', () => {
    expect(getEnv('maxCompiledMembers')).toBeUndefined();
  });

  test('reads CUBEJS_MAX_COMPILED_MEMBERS', () => {
    process.env.CUBEJS_MAX_COMPILED_MEMBERS = '5000';
    expect(getEnv('maxCompiledMembers')).toBe(5000);
  });

  test('throws on zero rather than reading it as unset', () => {
    process.env.CUBEJS_MAX_COMPILED_MEMBERS = '0';
    expect(() => getEnv('maxCompiledMembers')).toThrowError(
      'Value "0" is not valid for CUBEJS_MAX_COMPILED_MEMBERS. Must be a positive integer. Unset it to disable the member budget.'
    );
  });

  test.each([
    '-1',
    'abc',
    '1.5',
  ])('throws on the negative or non-integer value %j', (value) => {
    process.env.CUBEJS_MAX_COMPILED_MEMBERS = value;
    expect(() => getEnv('maxCompiledMembers')).toThrowError(
      /CUBEJS_MAX_COMPILED_MEMBERS/
    );
  });
});

const restoreNodeEnv = (value: string | undefined) => {
  if (value === undefined) {
    delete process.env.NODE_ENV;
  } else {
    process.env.NODE_ENV = value;
  }
};

describe('getEnv(devMode)', () => {
  const nodeEnv = process.env.NODE_ENV;

  beforeEach(() => {
    delete process.env.CUBEJS_DEV_MODE;
    delete process.env.NODE_ENV;
  });

  afterAll(() => {
    delete process.env.CUBEJS_DEV_MODE;
    restoreNodeEnv(nodeEnv);
  });

  test('is off when neither CUBEJS_DEV_MODE nor NODE_ENV is set', () => {
    expect(getEnv('devMode')).toBe(false);
  });

  test('ignores NODE_ENV, which is deprecated for this decision', () => {
    process.env.NODE_ENV = 'development';
    expect(getEnv('devMode')).toBe(false);

    process.env.NODE_ENV = 'test';
    expect(getEnv('devMode')).toBe(false);

    process.env.NODE_ENV = 'production';
    expect(getEnv('devMode')).toBe(false);
  });

  test('follows CUBEJS_DEV_MODE whatever NODE_ENV says', () => {
    process.env.CUBEJS_DEV_MODE = 'true';
    expect(getEnv('devMode')).toBe(true);

    process.env.NODE_ENV = 'production';
    expect(getEnv('devMode')).toBe(true);

    process.env.CUBEJS_DEV_MODE = 'false';
    expect(getEnv('devMode')).toBe(false);

    process.env.NODE_ENV = 'development';
    expect(getEnv('devMode')).toBe(false);
  });
});

describe('resolveDevMode', () => {
  beforeEach(() => {
    delete process.env.CUBEJS_DEV_MODE;
  });

  afterAll(() => {
    delete process.env.CUBEJS_DEV_MODE;
  });

  test('follows CUBEJS_DEV_MODE when devServer is not set', () => {
    expect(resolveDevMode(undefined)).toBe(false);

    process.env.CUBEJS_DEV_MODE = 'true';
    expect(resolveDevMode(undefined)).toBe(true);

    process.env.CUBEJS_DEV_MODE = 'false';
    expect(resolveDevMode(undefined)).toBe(false);
  });

  test('lets devServer win over an unset or true CUBEJS_DEV_MODE', () => {
    expect(resolveDevMode(true)).toBe(true);
    expect(resolveDevMode(false)).toBe(false);

    process.env.CUBEJS_DEV_MODE = 'true';
    expect(resolveDevMode(true)).toBe(true);
    expect(resolveDevMode(false)).toBe(false);
  });

  test('lets an explicit CUBEJS_DEV_MODE=false turn off devServer: true', () => {
    process.env.CUBEJS_DEV_MODE = 'false';
    expect(resolveDevMode(true)).toBe(false);

    process.env.CUBEJS_DEV_MODE = 'FALSE';
    expect(resolveDevMode(true)).toBe(false);
  });

  test('treats a blank CUBEJS_DEV_MODE as unset next to devServer: true', () => {
    process.env.CUBEJS_DEV_MODE = '';
    expect(resolveDevMode(true)).toBe(true);

    process.env.CUBEJS_DEV_MODE = ' ';
    expect(resolveDevMode(true)).toBe(true);
  });

  test('fails on a CUBEJS_DEV_MODE that is neither true nor false', () => {
    process.env.CUBEJS_DEV_MODE = '0';
    expect(() => resolveDevMode(true)).toThrow('CUBEJS_DEV_MODE');
  });
});

describe('pinPreAggregationsSchema', () => {
  const saved = process.env.CUBEJS_PRE_AGGREGATIONS_SCHEMA;
  let logSpy: jest.SpyInstance;

  // Both the pin and displayCLIWarningOnce latch for the life of the module registry,
  // so each case needs a fresh one
  beforeEach(() => {
    jest.resetModules();
    delete process.env.CUBEJS_PRE_AGGREGATIONS_SCHEMA;
    logSpy = jest.spyOn(console, 'log').mockImplementation(() => {
      // swallow
    });
  });

  afterEach(() => {
    logSpy.mockRestore();

    if (saved === undefined) {
      delete process.env.CUBEJS_PRE_AGGREGATIONS_SCHEMA;
    } else {
      process.env.CUBEJS_PRE_AGGREGATIONS_SCHEMA = saved;
    }
  });

  const pinWarnings = () => logSpy.mock.calls
    .map(([message]) => String(message))
    .filter((message) => message.includes('is already set for this process'));

  // eslint-disable-next-line global-require
  const freshEnv = () => require('../src/env');

  test('warns when a second instance needs a different schema', () => {
    const env = freshEnv();

    env.pinPreAggregationsSchema('dev_pre_aggregations');
    env.pinPreAggregationsSchema('prod_pre_aggregations');

    // One variable cannot answer for two instances and a driver reads it directly, so
    // the second instance's driver is on the first's schema whatever is done here
    expect(process.env.CUBEJS_PRE_AGGREGATIONS_SCHEMA).toEqual('dev_pre_aggregations');
    expect(pinWarnings()).toHaveLength(1);
    expect(pinWarnings()[0]).toContain('prod_pre_aggregations');
    // Two instances, so dropping a setting is not it - neither of them set the variable
    expect(pinWarnings()[0]).toContain('one Cube instance per process');
    expect(pinWarnings()[0]).not.toContain('Drop either');
  });

  test('pins over an empty value, which every consumer reads as absent', () => {
    // `CUBEJS_PRE_AGGREGATIONS_SCHEMA=` in a .env produces this. Skipping the pin here
    // would leave server-core and a driver each falling back to their own answer
    process.env.CUBEJS_PRE_AGGREGATIONS_SCHEMA = '';

    const env = freshEnv();

    env.pinPreAggregationsSchema('dev_pre_aggregations');

    expect(process.env.CUBEJS_PRE_AGGREGATIONS_SCHEMA).toEqual('dev_pre_aggregations');
    expect(env.userPreAggregationsSchema()).toBeUndefined();
  });

  test('stays quiet when the second instance needs the same schema', () => {
    const env = freshEnv();

    env.pinPreAggregationsSchema('prod_pre_aggregations');
    env.pinPreAggregationsSchema('prod_pre_aggregations');

    expect(pinWarnings()).toHaveLength(0);
  });

  test('releasing lets a reload pin the schema its new config resolved', () => {
    const env = freshEnv();

    env.pinPreAggregationsSchema('dev_pre_aggregations');
    env.dropPreAggregationsSchemaPin();

    // Without the release the second pin is refused and the drivers stay on `dev_`,
    // while the reloaded instance names `analytics_preaggs` in the statement
    expect(process.env.CUBEJS_PRE_AGGREGATIONS_SCHEMA).toBeUndefined();

    env.pinPreAggregationsSchema('analytics_preaggs');

    expect(process.env.CUBEJS_PRE_AGGREGATIONS_SCHEMA).toEqual('analytics_preaggs');
    expect(pinWarnings()).toHaveLength(0);
  });

  test('keeps the pin while another instance that resolved it is still up', () => {
    const env = freshEnv();

    const first = env.pinPreAggregationsSchema('dev_pre_aggregations');
    const second = env.pinPreAggregationsSchema('dev_pre_aggregations');

    // The second pin is a no-op on the variable, so without tracking holders nothing
    // records that a second instance is relying on it
    env.releasePreAggregationsSchemaPin(first);

    expect(process.env.CUBEJS_PRE_AGGREGATIONS_SCHEMA).toEqual('dev_pre_aggregations');

    env.releasePreAggregationsSchemaPin(second);

    expect(process.env.CUBEJS_PRE_AGGREGATIONS_SCHEMA).toBeUndefined();
  });

  test('a share a reload dropped cannot be spent against the next pin', () => {
    const env = freshEnv();

    const a = env.pinPreAggregationsSchema('dev_pre_aggregations');
    const b = env.pinPreAggregationsSchema('dev_pre_aggregations');

    env.releasePreAggregationsSchemaPin(a);
    // A reload while B is still up: it drops the pin from under B, whose share is now
    // stale. B's shutdown must not spend it against the pin the reload's own instance
    // takes next, or C's drivers fall back while C's plans still name the schema
    env.dropPreAggregationsSchemaPin();

    const c = env.pinPreAggregationsSchema('dev_pre_aggregations');

    env.releasePreAggregationsSchemaPin(b);

    expect(process.env.CUBEJS_PRE_AGGREGATIONS_SCHEMA).toEqual('dev_pre_aggregations');

    env.releasePreAggregationsSchemaPin(c);

    expect(process.env.CUBEJS_PRE_AGGREGATIONS_SCHEMA).toBeUndefined();
  });

  test('takes no share for an instance whose schema lost', () => {
    const env = freshEnv();

    const held = env.pinPreAggregationsSchema('dev_pre_aggregations');
    // Refused, so there is no share to give up later - and releasing nothing must not
    // drop the pin the instance that did take one is still serving on
    const refused = env.pinPreAggregationsSchema('prod_pre_aggregations');

    expect(refused).toBeUndefined();

    env.releasePreAggregationsSchemaPin(<symbol>refused);

    expect(process.env.CUBEJS_PRE_AGGREGATIONS_SCHEMA).toEqual('dev_pre_aggregations');

    env.releasePreAggregationsSchemaPin(held);

    expect(process.env.CUBEJS_PRE_AGGREGATIONS_SCHEMA).toBeUndefined();
  });

  test('a reload drops the pin whatever the count', () => {
    const env = freshEnv();

    env.pinPreAggregationsSchema('dev_pre_aggregations');
    env.pinPreAggregationsSchema('dev_pre_aggregations');

    // The whole process is re-reading its configuration, so nothing it pinned earlier
    // survives to be shared, however many instances were holding it
    env.dropPreAggregationsSchemaPin();

    expect(process.env.CUBEJS_PRE_AGGREGATIONS_SCHEMA).toBeUndefined();
  });

  test('releasing a share the pin never issued leaves it alone', () => {
    const env = freshEnv();

    const held = env.pinPreAggregationsSchema('dev_pre_aggregations');
    // An instance that never held the pin shutting down, so it is not its to drop
    env.releasePreAggregationsSchemaPin(Symbol('someone else'));

    expect(process.env.CUBEJS_PRE_AGGREGATIONS_SCHEMA).toEqual('dev_pre_aggregations');

    env.releasePreAggregationsSchemaPin(held);

    expect(process.env.CUBEJS_PRE_AGGREGATIONS_SCHEMA).toBeUndefined();
  });

  test('releasing leaves a value the user set in place', () => {
    process.env.CUBEJS_PRE_AGGREGATIONS_SCHEMA = 'my_schema';

    const env = freshEnv();

    env.dropPreAggregationsSchemaPin();

    // A reload re-reads `.env`, but the user's own choice outlives it
    expect(process.env.CUBEJS_PRE_AGGREGATIONS_SCHEMA).toEqual('my_schema');
    expect(env.userPreAggregationsSchema()).toEqual('my_schema');
  });

  test('stays quiet when the user set the variable and the instance agrees', () => {
    process.env.CUBEJS_PRE_AGGREGATIONS_SCHEMA = 'my_schema';

    const env = freshEnv();

    // What OptsHandler resolves from a user-set variable, absent a CreateOptions override
    env.pinPreAggregationsSchema('my_schema');

    expect(process.env.CUBEJS_PRE_AGGREGATIONS_SCHEMA).toEqual('my_schema');
    expect(pinWarnings()).toHaveLength(0);
    expect(env.userPreAggregationsSchema()).toEqual('my_schema');
  });

  test('warns when a user-set variable disagrees with the resolved schema', () => {
    process.env.CUBEJS_PRE_AGGREGATIONS_SCHEMA = 'my_schema';

    const env = freshEnv();

    // CreateOptions.preAggregationsSchema overrules the variable through `...opts`, so
    // server-core names one schema and a driver reading the variable names the other
    env.pinPreAggregationsSchema('analytics_preaggs');

    expect(process.env.CUBEJS_PRE_AGGREGATIONS_SCHEMA).toEqual('my_schema');
    expect(pinWarnings()).toHaveLength(1);
    expect(pinWarnings()[0]).toContain('my_schema');
    expect(pinWarnings()[0]).toContain('analytics_preaggs');
    // One instance, so telling them to run one per process is advice they cannot take
    expect(pinWarnings()[0]).toContain('Drop either CUBEJS_PRE_AGGREGATIONS_SCHEMA');
    expect(pinWarnings()[0]).not.toContain('one Cube instance per process');
  });

  test('names each instance whose schema loses, not only the first', () => {
    const env = freshEnv();

    env.pinPreAggregationsSchema('dev_pre_aggregations');
    env.pinPreAggregationsSchema('prod_pre_aggregations');
    env.pinPreAggregationsSchema('analytics_preaggs');

    // displayCLIWarningOnce is keyed per message, so a constant key would let the
    // second instance silence the third - which is the one left guessing why its
    // Databricks driver is qualifying queries with a schema it never named
    expect(pinWarnings()).toHaveLength(2);
    expect(pinWarnings()[0]).toContain('prod_pre_aggregations');
    expect(pinWarnings()[1]).toContain('analytics_preaggs');
  });

  test('names the one driver that actually follows the variable', () => {
    const env = freshEnv();

    env.pinPreAggregationsSchema('dev_pre_aggregations');
    env.pinPreAggregationsSchema('prod_pre_aggregations');

    // Every other driver takes the schema off the descriptor server-core resolved, so
    // a warning saying "drivers will use it" sends those deployments hunting a
    // table-location bug they do not have
    expect(pinWarnings()[0]).toContain('Databricks');
    expect(pinWarnings()[0]).toContain('catalog');
  });
});

describe('the NODE_ENV deprecation warning', () => {
  const nodeEnv = process.env.NODE_ENV;
  let logSpy: jest.SpyInstance;

  // The warning is printed at most once per process, so each case needs a fresh
  // module registry to reset displayCLIWarningOnce's bookkeeping
  beforeEach(() => {
    jest.resetModules();
    delete process.env.CUBEJS_DEV_MODE;
    delete process.env.NODE_ENV;
    logSpy = jest.spyOn(console, 'log').mockImplementation(() => {
      // swallow
    });
  });

  afterEach(() => {
    logSpy.mockRestore();
    delete process.env.CUBEJS_DEV_MODE;
    restoreNodeEnv(nodeEnv);
  });

  const nodeEnvWarnings = () => logSpy.mock.calls
    .map(([message]) => String(message))
    .filter((message) => message.includes('NODE_ENV'));

  // eslint-disable-next-line global-require
  const freshGetEnv = () => require('../src/env').getEnv;

  test('is printed once when NODE_ENV is non-production and CUBEJS_DEV_MODE is unset', () => {
    process.env.NODE_ENV = 'development';

    const getEnvFresh = freshGetEnv();
    expect(getEnvFresh('devMode')).toBe(false);
    expect(getEnvFresh('devMode')).toBe(false);

    expect(nodeEnvWarnings()).toHaveLength(1);
    expect(nodeEnvWarnings()[0]).toContain('no longer taken into account');
  });

  test('does not tell an instance that wants development mode off to switch it on', () => {
    process.env.NODE_ENV = 'staging';

    expect(freshGetEnv()('devMode')).toBe(false);

    expect(nodeEnvWarnings()[0]).toContain('otherwise no action is needed');
  });

  test('is suppressed once CUBEJS_DEV_MODE is set, whatever its value', () => {
    process.env.NODE_ENV = 'development';
    process.env.CUBEJS_DEV_MODE = 'false';

    expect(freshGetEnv()('devMode')).toBe(false);

    expect(nodeEnvWarnings()).toHaveLength(0);
  });

  test('is not printed for NODE_ENV=production', () => {
    process.env.NODE_ENV = 'production';

    expect(freshGetEnv()('devMode')).toBe(false);

    expect(nodeEnvWarnings()).toHaveLength(0);
  });

  // An unset NODE_ENV used to mean development mode, so this instance is one the
  // change affects and must not be left without a signal
  test('is printed when NODE_ENV is unset, the case this change flips', () => {
    expect(freshGetEnv()('devMode')).toBe(false);

    expect(nodeEnvWarnings()).toHaveLength(1);
    expect(nodeEnvWarnings()[0]).toContain('including when NODE_ENV was unset');
  });

  // Both dev server paths leave CUBEJS_DEV_MODE unset, and the warning fires on any
  // non-production NODE_ENV including none at all — so without this it would greet
  // every `cubejs-server dev-server` run telling a dev server to enable development mode
  test('is silenced by markDevModeResolvedByCaller', () => {
    process.env.NODE_ENV = 'development';

    // eslint-disable-next-line global-require
    const env = require('../src/env');
    env.markDevModeResolvedByCaller();

    expect(env.getEnv('devMode')).toBe(false);

    expect(nodeEnvWarnings()).toHaveLength(0);
  });

  test('is not silenced for a process that never called it', () => {
    process.env.NODE_ENV = 'development';

    // A fresh registry, so the latch the case above set cannot leak into this one
    expect(freshGetEnv()('devMode')).toBe(false);

    expect(nodeEnvWarnings()).toHaveLength(1);
  });
});

describe('getEnv(sqlIncludeTraceId)', () => {
  afterEach(() => {
    delete process.env.CUBEJS_SQL_INCLUDE_TRACE_ID;
  });

  test('defaults to off', () => {
    expect(getEnv('sqlIncludeTraceId')).toBe(false);
  });

  test('sqlIncludeTraceId', () => {
    process.env.CUBEJS_SQL_INCLUDE_TRACE_ID = 'true';
    expect(getEnv('sqlIncludeTraceId')).toBe(true);

    process.env.CUBEJS_SQL_INCLUDE_TRACE_ID = 'false';
    expect(getEnv('sqlIncludeTraceId')).toBe(false);
  });

  test('rejects a non-boolean value', () => {
    process.env.CUBEJS_SQL_INCLUDE_TRACE_ID = 'yes';
    expect(() => getEnv('sqlIncludeTraceId')).toThrow();
  });
});

describe('getEnv(preAggregationsOrchestratorIdFromRouter)', () => {
  afterEach(() => {
    delete process.env.CUBEJS_PRE_AGGREGATIONS_ORCHESTRATOR_ID_FROM_ROUTER;
  });

  test('defaults to off', () => {
    expect(getEnv('preAggregationsOrchestratorIdFromRouter')).toBe(false);
  });

  test('reads the flag', () => {
    process.env.CUBEJS_PRE_AGGREGATIONS_ORCHESTRATOR_ID_FROM_ROUTER = 'true';
    expect(getEnv('preAggregationsOrchestratorIdFromRouter')).toBe(true);

    process.env.CUBEJS_PRE_AGGREGATIONS_ORCHESTRATOR_ID_FROM_ROUTER = 'false';
    expect(getEnv('preAggregationsOrchestratorIdFromRouter')).toBe(false);
  });

  test('rejects a non-boolean value', () => {
    process.env.CUBEJS_PRE_AGGREGATIONS_ORCHESTRATOR_ID_FROM_ROUTER = 'yes';
    expect(() => getEnv('preAggregationsOrchestratorIdFromRouter')).toThrow();
  });
});
