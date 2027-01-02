import { Pool, PoolTimeoutError } from '../src/pool';

// The pause after the first failure
const MIN_PAUSE = 100;
const options = { max: 1, acquireTimeoutMillis: 1000 };

describe('Pool', () => {
  test('pauses between failed create() calls', async () => {
    const create = jest.fn(async () => {
      throw new Error('password authentication failed');
    });
    const pool = new Pool<object>('test', { create, destroy: async () => undefined }, options);

    await expect(pool.acquire()).rejects.toThrow(PoolTimeoutError);

    // At 0, 100, 300 and 700 ms at the earliest. The next one is due after 1500 ms.
    expect(create.mock.calls.length).toBeGreaterThan(1);
    expect(create.mock.calls.length).toBeLessThanOrEqual(4);
  });

  test('a timeout tells why create() failed', async () => {
    const reason = new Error('password authentication failed');
    const pool = new Pool<object>('test', {
      create: async () => {
        throw reason;
      },
      destroy: async () => undefined,
    }, options);

    const error = await pool.acquire().then(() => null, (e: unknown) => e);

    expect(error).toMatchObject({
      message: 'ResourceRequest timed out (test): password authentication failed',
      cause: reason,
    });
  });

  test.each([
    ['jdbc:hive2://user:pa55@db:10000/x refused', 'jdbc:hive2://redacted@db:10000/x refused'],
    ['bad url jdbc:db://db:443;user=u;password=pa55;ssl=1', 'bad url jdbc:db://db:443;user=u;password=redacted;ssl=1'],
  ])('a timeout does not quote the credentials of a connection URL: %s', async (message, expected) => {
    const pool = new Pool<object>('test', {
      create: async () => {
        throw new Error(message);
      },
      destroy: async () => undefined,
    }, { max: 1, acquireTimeoutMillis: 50 });

    await expect(pool.acquire()).rejects.toThrow(`ResourceRequest timed out (test): ${expected}`);
  });

  test('a timeout of a busy pool does not repeat an earlier create() error', async () => {
    const create = jest.fn(async () => ({}));
    create.mockRejectedValueOnce(new Error('the database system is starting up'));
    const pool = new Pool<object>('test', { create, destroy: async () => undefined }, options);

    // The first create() fails and the second one works
    await pool.acquire();
    const error = await pool.acquire().then(() => null, (e: unknown) => e);

    expect(error).toMatchObject({ message: 'ResourceRequest timed out (test)' });
    expect((error as Error).cause).toBeUndefined();
  });

  test('a create() which failed and then worked is not repeated', async () => {
    const create = jest.fn(async () => ({}));
    create.mockRejectedValueOnce(new Error('the database system is starting up'));
    const pool = new Pool<object>('test', { create, destroy: async () => undefined }, options);

    // Both wait from the start, the first one gets the only resource
    const [, second] = await Promise.allSettled([pool.acquire(), pool.acquire()]);

    expect(second).toMatchObject({ status: 'rejected', reason: { message: 'ResourceRequest timed out (test)' } });
  });

  test('does not pause after a create() which worked', async () => {
    const create = jest.fn(async () => ({}));
    create.mockRejectedValueOnce(new Error('the database system is starting up'));
    const pool = new Pool<object>('test', { create, destroy: async () => undefined }, { ...options, max: 2 });

    await pool.acquire();
    const started = Date.now();
    await pool.acquire();

    expect(create).toHaveBeenCalledTimes(3);
    expect(Date.now() - started).toBeLessThan(MIN_PAUSE);
  });
});
