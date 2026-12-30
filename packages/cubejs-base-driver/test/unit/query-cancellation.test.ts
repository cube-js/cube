import { cancelable, QueryCancellation } from '../../src/query-cancellation';

describe('QueryCancellation', () => {
  test('cancel() runs the current stop and waits for the request', async () => {
    const cancellation = new QueryCancellation();
    const send = jest.fn(async () => undefined);
    cancellation.onCancel(() => cancellation.interrupt(send));

    await cancellation.cancel();
    await cancellation.cancel();

    expect(send).toHaveBeenCalledTimes(1);
    expect(cancellation.request).not.toBeNull();
  });

  test('a stop registered after cancel() runs at once', async () => {
    const cancellation = new QueryCancellation();
    const stop = jest.fn();

    await cancellation.cancel();
    cancellation.onCancel(stop);

    expect(stop).toHaveBeenCalledTimes(1);
    expect(() => cancellation.throwIfCancelled()).toThrow('Query was cancelled');
  });

  test('cancelable() hands cancel() to the caller', async () => {
    const promise = cancelable(async (cancellation) => {
      await Promise.resolve();
      cancellation.throwIfCancelled();
    });
    const rejected = expect(promise).rejects.toThrow('Query was cancelled');

    await promise.cancel();

    await rejected;
  });
});
