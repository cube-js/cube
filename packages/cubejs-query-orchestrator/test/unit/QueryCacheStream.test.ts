import { Readable } from 'stream';
import type { DriverInterface } from '@cubejs-backend/base-driver';

import { LocalQueueDriverConnection } from '../../src/orchestrator/LocalQueueDriverConnection';
import { QueryCache } from '../../src/orchestrator/QueryCache';
import { QueryOrchestrator } from '../../src/orchestrator/QueryOrchestrator';
import { asDriver, unusedDriverFactory } from './mocks';

type OpenedStream = { rowStream: Readable, release?: () => Promise<void> };

class StreamMockDriver {
  public released = 0;

  public constructor(
    protected readonly open: (query: string) => Promise<OpenedStream> | OpenedStream
  ) {}

  public capabilities() {
    return {};
  }

  public async query(): Promise<unknown[]> {
    return [];
  }

  public async stream(query: string) {
    const { rowStream, release } = await this.open(query);

    return {
      rowStream,
      release: (): Promise<void> => {
        this.released += 1;

        return release ? release() : Promise.resolve();
      },
    };
  }

  public async release(): Promise<null> {
    return null;
  }

  public nowTimestamp() {
    return new Date().getTime();
  }
}

// An uncaught exception - an 'error' event nobody listens for - fails the running test in Jest,
// so no test here needs to watch for one itself.
const waitFor = async (condition: () => boolean) => {
  const deadline = Date.now() + 4000;

  while (!condition()) {
    if (Date.now() > deadline) {
      throw new Error('Timed out waiting for a condition');
    }

    await new Promise((resolve) => setTimeout(resolve, 5));
  }
};

const endless = (options: ConstructorParameters<typeof Readable>[0] = {}) => new Readable({
  objectMode: true,
  read() {
    this.push({ id: 1 });
  },
  ...options,
});

const failingAfter = (rows: unknown[], error: Error) => {
  const pending = [...rows];

  return new Readable({
    objectMode: true,
    read() {
      if (pending.length > 0) {
        this.push(pending.shift());
      } else {
        this.destroy(error);
      }
    },
  });
};

const drain = async (stream: Readable) => {
  const rows: unknown[] = [];

  for await (const row of stream) {
    rows.push(row);
  }

  return rows;
};

const gate = () => {
  let open: () => void = () => undefined;
  const opened = new Promise<void>((resolve) => { open = resolve; });

  return { open, opened };
};

describe('QueryCache stream handler', () => {
  let orchestrator: QueryOrchestrator;
  let driver: StreamMockDriver;
  let logs: { msg: string, params: Record<string, any> }[];
  let counter = 0;

  const setup = (open: ConstructorParameters<typeof StreamMockDriver>[0], queueOptions = {}) => {
    driver = new StreamMockDriver(open);
    counter += 1;
    orchestrator = new QueryOrchestrator(
      `STREAM_TEST_${counter}`,
      () => asDriver(driver),
      (msg, params) => logs.push({ msg, params }),
      {
        cacheAndQueueDriver: 'memory',
        queryCacheOptions: {
          queueOptions: () => ({ concurrency: 1, ...queueOptions }),
        },
      },
    );
  };

  const fetchStream = (query = 'SELECT 1'): Promise<Readable> => orchestrator.fetchQuery({
    query, values: [], requestId: 'stream-test', persistent: true,
  });

  const logged = (msg: string) => logs.filter((l) => l.msg === msg);
  const settled = () => logged('Streaming successfully completed').length + logged('Streaming done with error').length > 0;

  beforeEach(() => {
    logs = [];
  });

  afterEach(async () => {
    await orchestrator.cleanup();
  });

  test('streams rows and releases the source', async () => {
    const rows = [{ id: 1 }, { id: 2 }];
    setup(() => ({ rowStream: Readable.from(rows) }));

    await expect(drain(await fetchStream())).resolves.toEqual(rows);
    await waitFor(settled);

    expect(driver.released).toBe(1);
    expect(logged('Streaming successfully completed')).toHaveLength(1);
    expect(logged('Streaming done with error')).toHaveLength(0);
  });

  test('forwards a mid-stream source error to the reader', async () => {
    const error = new Error('Bad double value: abc');
    setup(() => ({ rowStream: failingAfter([{ id: 1 }], error) }));

    await expect(drain(await fetchStream())).rejects.toBe(error);
    await waitFor(settled);

    expect(driver.released).toBe(1);
    expect(logged('Streaming done with error')).toHaveLength(1);
    expect(logged('Streaming successfully completed')).toHaveLength(0);
  });

  test('destroys the source when the reader abandons the stream', async () => {
    const source = endless();
    setup(() => ({ rowStream: source }));

    (await fetchStream()).destroy();
    await waitFor(settled);

    expect(source.destroyed).toBe(true);
    expect(driver.released).toBe(1);
    expect(logged('Streaming successfully completed')).toHaveLength(1);
    expect(logged('Streaming done with error')).toHaveLength(0);
  });

  test('releases the source only once it is closed', async () => {
    let closedOnRelease: boolean | undefined;
    const source = endless({
      destroy(error, callback) {
        setTimeout(() => callback(error), 30);
      },
    });
    setup(() => ({
      rowStream: source,
      release: async () => {
        closedOnRelease = source.closed;
      },
    }));

    (await fetchStream()).destroy();
    await waitFor(settled);

    expect(closedOnRelease).toBe(true);
  });

  test('fails the stream when the source closes before ending', async () => {
    const source = new Readable({ objectMode: true, read() { /* never ends */ } });
    setup(() => ({ rowStream: source }));

    const read = drain(await fetchStream());
    source.destroy();

    await expect(read).rejects.toMatchObject({ code: 'ERR_STREAM_PREMATURE_CLOSE' });
    await waitFor(settled);

    expect(logged('Streaming done with error')).toHaveLength(1);
  });

  describe('a query repeated after its stream has failed runs again', () => {
    const rows = [{ id: 1 }];

    const failOnceWith = (failing: () => Readable) => {
      let opened = 0;
      setup(() => {
        opened += 1;

        return { rowStream: opened === 1 ? failing() : Readable.from(rows) };
      });
    };

    // The queue stores the outcome of the failed query just before it reports the error
    const failureStored = () => waitFor(() => logged('Error while querying').length > 0);

    test('after the idle timeout', async () => {
      process.env.CUBEJS_DB_QUERY_STREAM_IDLE_TIMEOUT = '1';

      try {
        failOnceWith(() => new Readable({ objectMode: true, read() { /* no rows */ } }));

        await expect(drain(await fetchStream())).rejects.toThrow('received no rows for 1 seconds');
        await failureStored();

        await expect(drain(await fetchStream())).resolves.toEqual(rows);
      } finally {
        delete process.env.CUBEJS_DB_QUERY_STREAM_IDLE_TIMEOUT;
      }
    });

    test('after a mid-stream source error', async () => {
      failOnceWith(() => failingAfter([{ id: 1 }], new Error('Bad double value: abc')));

      await expect(drain(await fetchStream())).rejects.toThrow('Bad double value: abc');
      await failureStored();

      await expect(drain(await fetchStream())).resolves.toEqual(rows);
    });

    test('after the driver has failed to open a stream', async () => {
      failOnceWith(() => { throw new Error('Syntax error'); });

      // The stream may fail before it is handed over, so the error can come from either await
      await expect((async () => drain(await fetchStream()))()).rejects.toThrow();
      await waitFor(settled);

      await expect(drain(await fetchStream())).resolves.toEqual(rows);
    });
  });

  test('fails the stream when the query is cancelled', async () => {
    const source = new Readable({ objectMode: true, read() { /* no rows yet */ } });
    setup(() => ({ rowStream: source }));

    const read = drain(await fetchStream());
    // Attached before the cancellation, which fails the read while it is awaited
    const failed = expect(read).rejects.toThrow('Query stream was cancelled (reason: cancelled_by_request_id)');
    await orchestrator.cancelQueryByRequestId('stream-test');

    await failed;
    await waitFor(settled);

    expect(source.destroyed).toBe(true);
    expect(driver.released).toBe(1);
    expect(logged('Streaming done with error')).toHaveLength(1);
    expect(logged('Streaming successfully completed')).toHaveLength(0);
  });

  test('fails the stream when the queue removes the query as stalled', async () => {
    const source = new Readable({ objectMode: true, read() { /* no rows yet */ } });
    setup(() => ({ rowStream: source }), { heartBeatInterval: 0.01 });
    const heartbeat = jest.spyOn(LocalQueueDriverConnection.prototype, 'updateHeartBeat').mockResolvedValue();

    const read = drain(await fetchStream());
    const failed = expect(read).rejects.toThrow(
      'Query stream was cancelled (reason: stalled_or_orphaned)'
    );
    await new Promise((resolve) => setTimeout(resolve, 100));
    await orchestrator.getQueryCache().getQueues().default.reconcileQueue();
    heartbeat.mockRestore();

    await failed;
    await waitFor(settled);

    expect(source.destroyed).toBe(true);
  });

  describe('when the reader abandons the stream before the driver returns one', () => {
    test('destroys and releases the source', async () => {
      const { open, opened } = gate();
      const source = endless();
      setup(async () => {
        await opened;

        return { rowStream: source };
      });

      const target = await fetchStream();
      target.destroy();
      await waitFor(() => target.closed);
      open();
      await waitFor(settled);

      expect(source.destroyed).toBe(true);
      expect(driver.released).toBe(1);
      expect(logged('Streaming successfully completed')).toHaveLength(1);
      expect(logged('Streaming done with error')).toHaveLength(0);
    });

    test('survives a source which fails while it is torn down', async () => {
      const { open, opened } = gate();
      const source = endless({
        destroy(_error, callback) {
          callback(new Error('Cursor is already closed'));
        },
      });
      setup(async () => {
        await opened;

        return { rowStream: source };
      });

      const target = await fetchStream();
      target.destroy();
      await waitFor(() => target.closed);
      open();
      await waitFor(settled);

      expect(driver.released).toBe(1);
    });

    test('frees the queue when the driver then fails to open the stream', async () => {
      const { open, opened } = gate();
      const rows = [{ id: 2 }];
      setup(async (query) => {
        if (query === 'SELECT 1') {
          await opened;

          throw new Error('Syntax error');
        }

        return { rowStream: Readable.from(rows) };
      });

      const target = await fetchStream('SELECT 1');
      target.destroy();
      await waitFor(() => target.closed);
      open();

      // The queue runs one query at a time, so this one starts only once the first has settled
      await expect(drain(await fetchStream('SELECT 2'))).resolves.toEqual(rows);
    });
  });

  test('destroys the stream when the driver fails to open one', async () => {
    const { open, opened } = gate();
    const error = new Error('Syntax error');
    setup(async () => {
      await opened;

      throw error;
    });

    const target = await fetchStream();
    const read = drain(target);
    open();

    await expect(read).rejects.toBe(error);
    await waitFor(() => target.closed);

    expect(target.destroyed).toBe(true);
  });

  describe('when releasing the source fails', () => {
    test('rejects with the release error', async () => {
      const releaseError = new Error('Connection is already closed');
      setup(() => ({
        rowStream: Readable.from([{ id: 1 }]),
        release: () => Promise.reject(releaseError),
      }));

      await drain(await fetchStream());
      await waitFor(settled);

      expect(logged('Streaming done with error')).toHaveLength(1);
      expect(logged('Streaming done with error')[0].params.error).toBe(releaseError);
    });

    test('treats a synchronous throw the same way', async () => {
      const releaseError = new Error('Request is already finished');
      setup(() => ({
        rowStream: Readable.from([{ id: 1 }]),
        release: () => {
          throw releaseError;
        },
      }));

      await drain(await fetchStream());
      await waitFor(settled);

      expect(logged('Streaming done with error')).toHaveLength(1);
      expect(logged('Streaming done with error')[0].params.error).toBe(releaseError);
    });

    test('keeps the stream error as the cause', async () => {
      const error = new Error('Bad double value: abc');
      const releaseError = new Error('Connection is already closed');
      setup(() => ({
        rowStream: failingAfter([{ id: 1 }], error),
        release: () => Promise.reject(releaseError),
      }));

      await expect(drain(await fetchStream())).rejects.toBe(error);
      await waitFor(settled);

      expect(logged('Streaming done with error')).toHaveLength(1);
      expect(logged('Streaming done with error')[0].params.error).toBe(error);
      expect(logged('Streaming release error')).toHaveLength(1);
      expect(logged('Streaming release error')[0].params.error).toBe(releaseError);
    });
  });
});

class TestQueryCache extends QueryCache {
  public async csvQuery(client: DriverInterface, query: object) {
    return super.csvQuery(client, query);
  }
}

describe('QueryCache.csvQuery', () => {
  const lambdaTypes = [{ name: 'id', type: 'int' }, { name: 'sketch', type: 'bytes' }];
  const query = { query: 'SELECT id, sketch FROM t', values: ['a'], requestId: 'r', lambdaTypes };

  const run = async (rowStream: Readable) => {
    const stream = jest.fn(async () => ({ rowStream }));
    const cache = new TestQueryCache('TEST_CSV', unusedDriverFactory, () => undefined, { cacheAndQueueDriver: 'memory' });

    try {
      return { stream, result: await cache.csvQuery(asDriver<DriverInterface>({ stream }), query) };
    } finally {
      await cache.cleanup();
    }
  };

  test('streams rows in the form that imports take', async () => {
    const { stream, result } = await run(Readable.from([{ id: 1, sketch: '01 02 ' }, { id: 2, sketch: null }]));

    expect(stream).toHaveBeenCalledWith(
      expect.stringContaining(query.query), ['a'], expect.objectContaining({ forImport: true, requestId: 'r' })
    );
    expect(result).toEqual({ types: lambdaTypes, csvRows: '1,01 02 \n2,\n', rowCount: 2 });
  });

  test('fails if the stream fails after some rows', async () => {
    await expect(run(failingAfter([{ id: 1, sketch: null }], new Error('connection lost')))).rejects.toThrow('connection lost');
  });
});
