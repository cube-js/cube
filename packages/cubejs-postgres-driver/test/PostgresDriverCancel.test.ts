import { PostgresDriver } from '../src';

const tick = () => new Promise((resolve) => setImmediate(resolve));

const gate = <T = void>() => {
  let open: (value: T) => void;
  let fail: (error: Error) => void;
  const opened = new Promise<T>((resolve, reject) => {
    open = resolve;
    fail = reject;
  });

  return { open: open!, fail: fail!, opened };
};

describe('PostgresDriver cancel', () => {
  let driver: any;
  let conn: { query: jest.Mock };
  let release: jest.SpyInstance;
  let destroy: jest.SpyInstance;
  let cancelStatement: jest.SpyInstance;
  let statement: ReturnType<typeof gate<{ rows: unknown[] }>>;

  beforeEach(() => {
    driver = new PostgresDriver({});
    statement = gate();
    conn = { query: jest.fn(() => statement.opened) };

    jest.spyOn(driver.pool, 'acquire').mockResolvedValue(conn);
    release = jest.spyOn(driver.pool, 'release').mockResolvedValue(undefined);
    destroy = jest.spyOn(driver.pool, 'destroy').mockResolvedValue(undefined);
    jest.spyOn(driver, 'prepareConnection').mockResolvedValue(undefined);
    cancelStatement = jest.spyOn(driver, 'cancelStatement').mockImplementation(async () => {
      statement.fail(new Error('canceling statement due to user request'));
    });
  });

  afterEach(async () => {
    jest.restoreAllMocks();
    await driver.release();
  });

  test('cancels the running statement and drops the connection', async () => {
    const query = driver.query('SELECT 1', []);
    const rejected = expect(query).rejects.toThrow('canceling statement due to user request');
    await tick();

    await query.cancel();
    await rejected;

    expect(cancelStatement).toHaveBeenCalledWith(conn);
    expect(destroy).toHaveBeenCalledWith(conn);
    expect(release).not.toHaveBeenCalled();
  });

  test('keeps the connection until the cancel request is delivered', async () => {
    const delivery = gate();
    cancelStatement.mockImplementation(() => delivery.opened);
    const query = driver.query('SELECT 1', []);
    await tick();

    const cancelled = query.cancel();
    statement.open({ rows: [] });
    await tick();

    expect(destroy).not.toHaveBeenCalled();
    expect(release).not.toHaveBeenCalled();

    delivery.open();
    await cancelled;
    await query;

    expect(destroy).toHaveBeenCalledWith(conn);
  });

  test('does not run the statement if cancelled before it has a connection', async () => {
    const query = driver.query('SELECT 1', []);
    const rejected = expect(query).rejects.toThrow('Query was cancelled');

    await query.cancel();
    await rejected;

    expect(conn.query).not.toHaveBeenCalled();
    expect(cancelStatement).not.toHaveBeenCalled();
    expect(release).toHaveBeenCalledWith(conn);
  });

  test('cancel() after the statement ended does nothing', async () => {
    const query = driver.downloadQueryResults('SELECT 1', [], {});
    await tick();
    statement.open({ rows: [], fields: [] } as any);
    await query;

    await query.cancel();

    expect(cancelStatement).not.toHaveBeenCalled();
    expect(release).toHaveBeenCalledWith(conn);
    expect(destroy).not.toHaveBeenCalled();
  });

  test('rejects cancel() and drops the connection if the request fails', async () => {
    cancelStatement.mockRejectedValue(new Error('connect ECONNREFUSED'));
    const query = driver.query('SELECT 1', []);
    await tick();

    await expect(query.cancel()).rejects.toThrow('connect ECONNREFUSED');
    statement.open({ rows: [1] });

    await expect(query).resolves.toEqual([1]);
    expect(destroy).toHaveBeenCalledWith(conn);
  });
});
