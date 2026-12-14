import { QueryStream } from '../../src/orchestrator/QueryStream';

// https://github.com/cube-js/cube/issues/13923
describe('QueryStream idle timeout', () => {
  beforeEach(() => {
    jest.useFakeTimers();
  });

  afterEach(() => {
    jest.useRealTimers();
  });

  test('a stream that is idle until the timeout ends with an error, not a silent close', () => {
    const stream = new QueryStream({ key: 'key', streams: new Map(), aliasNameToMember: null });

    const events: string[] = [];
    stream.on('end', () => events.push('end'));
    stream.on('error', () => events.push('error'));
    stream.on('close', () => events.push('close'));
    stream.resume();

    // The driver hasn't returned its first rows yet, e.g. the warehouse is still running the query
    jest.advanceTimersByTime(5 * 60 * 1000 + 1);
    jest.runOnlyPendingTimers();

    // A reader piped to this stream (the SQL API writer) only finishes on 'end' or 'error'.
    // A close without either leaves the SQL API client waiting forever.
    expect(stream.destroyed).toBe(true);
    expect(stream.errored).toBeInstanceOf(Error);
    expect(events).toContain('error');
  });
});
