import { CancelReason, QueryQueue, QueryQueueOptions } from '../../src/orchestrator/QueryQueue';
import { QueryQueueTest } from './QueryQueue.abstract';

QueryQueueTest('Local', {
  cacheAndQueueDriver: 'memory',
});

class TestQueryQueue extends QueryQueue {
  public processCancel(...args: Parameters<QueryQueue['processCancel']>) {
    return super.processCancel(...args);
  }
}

describe('QueryQueue cancel reason', () => {
  let counter = 0;

  const setup = (options: Partial<QueryQueueOptions>) => {
    const rejects = new Map<string, (error: Error) => void>();
    const cancel = jest.fn(async (query: any, _reason: CancelReason) => {
      rejects.get(query.cancelHandler)?.(new Error('Query was cancelled'));
    });

    counter += 1;
    const queue = new TestQueryQueue(`CANCEL_REASON_TEST_${counter}`, {
      cacheAndQueueDriver: 'memory',
      logger: () => undefined,
      concurrency: 1,
      queryHandlers: {
        query: async (_query, setCancelHandle) => {
          const running = new Promise((_resolve, reject) => { rejects.set('handle', reject); });
          // Rejected by the cancellation, maybe after the queue has stopped waiting for it
          running.catch((): undefined => undefined);
          await setCancelHandle('handle');

          return running;
        },
      },
      cancelHandlers: { query: cancel },
      ...options,
    });

    return { queue, cancel };
  };

  test('a timeout outside of the queue cancels the query and is reported as a timeout', async () => {
    const { queue, cancel } = setup({ skipQueue: true, executionTimeout: 0.05 });

    await expect(queue.executeInQueue('query', 'key', { query: 'SELECT 1' } as any)).rejects.toThrow(
      'Query execution timeout'
    );

    expect(cancel).toHaveBeenCalledTimes(1);
    expect(cancel).toHaveBeenCalledWith(
      expect.objectContaining({ queryKey: 'key', cancelHandler: 'handle' }),
      'execution_timeout_skip_queue'
    );
  });

  test('a reason which a custom sendCancelMessageFn has lost is reported as unknown', async () => {
    const { queue, cancel } = setup({
      sendCancelMessageFn: (query, queueId) => queue.processCancel(
        query, queueId, undefined as unknown as CancelReason
      ),
      executionTimeout: 0.05,
    });

    await expect(queue.executeInQueue('query', 'key', { query: 'SELECT 1' } as any)).rejects.toThrow(
      'Query execution timeout'
    );
    await queue.shutdown();

    expect(cancel).toHaveBeenCalledWith(expect.anything(), 'unknown_custom_send_cancel_message_fn');
  });
});
