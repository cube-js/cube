import { QueryStream } from '../../src/orchestrator/QueryStream';

// With no CUBEJS_DB_QUERY_STREAM_IDLE_TIMEOUT, the query timeout: CUBEJS_DB_QUERY_TIMEOUT defaults to 10m
const TIMEOUT = 10 * 60 * 1000;

// Node emits a destroy error on the next tick, which the fake timers do not run
const nextTick = () => new Promise<void>((resolve) => { setImmediate(resolve); });

function streamWithError() {
  const stream = new QueryStream({ key: 'key', streams: new Map(), aliasNameToMember: null });
  const errors: Error[] = [];
  stream.on('error', (e) => errors.push(e));
  return { stream, errors };
}

describe('QueryStream idle timeout', () => {
  beforeEach(() => {
    jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate'] });
  });

  afterEach(() => {
    jest.useRealTimers();
  });

  test('a stream with no rows is destroyed with an error, not closed silently', async () => {
    const { stream, errors } = streamWithError();

    jest.advanceTimersByTime(TIMEOUT - 1);
    expect(stream.destroyed).toBe(false);

    jest.advanceTimersByTime(1);
    await nextTick();
    expect(stream.destroyed).toBe(true);
    expect(errors).toHaveLength(1);
    expect(errors[0].message).toContain('received no rows for 600 seconds');
  });

  test('the first rows may take longer than five minutes', () => {
    const { stream, errors } = streamWithError();

    jest.advanceTimersByTime(330 * 1000);
    stream.write({ id: 1 });

    expect(stream.destroyed).toBe(false);
    expect(errors).toHaveLength(0);
  });

  test('every row resets the timer, not only every highWaterMark rows', async () => {
    const { stream, errors } = streamWithError();
    stream.resume();

    for (let i = 0; i < 5; i++) {
      jest.advanceTimersByTime(TIMEOUT - 1000);
      stream.write({ id: i });
    }
    expect(stream.destroyed).toBe(false);

    jest.advanceTimersByTime(TIMEOUT);
    await nextTick();
    expect(stream.destroyed).toBe(true);
    expect(errors).toHaveLength(1);
  });

  test('an error without a listener of the reader does not crash the process', async () => {
    const stream = new QueryStream({ key: 'key', streams: new Map(), aliasNameToMember: null });

    jest.advanceTimersByTime(TIMEOUT);
    await nextTick();
    expect(stream.destroyed).toBe(true);
  });

  test('CUBEJS_DB_QUERY_STREAM_IDLE_TIMEOUT sets the time', async () => {
    process.env.CUBEJS_DB_QUERY_STREAM_IDLE_TIMEOUT = '20m';
    try {
      const { stream, errors } = streamWithError();

      jest.advanceTimersByTime(TIMEOUT);
      expect(stream.destroyed).toBe(false);

      jest.advanceTimersByTime(20 * 60 * 1000 - TIMEOUT);
      await nextTick();
      expect(stream.destroyed).toBe(true);
      expect(errors[0].message).toContain('received no rows for 1200 seconds');
    } finally {
      delete process.env.CUBEJS_DB_QUERY_STREAM_IDLE_TIMEOUT;
    }
  });

  test('destroying the stream removes it from the waiting streams', () => {
    const streams = new Map();
    const stream = new QueryStream({ key: 'key', streams, aliasNameToMember: null });
    streams.set('key', stream);

    jest.advanceTimersByTime(TIMEOUT);
    expect(streams.has('key')).toBe(false);
  });
});
