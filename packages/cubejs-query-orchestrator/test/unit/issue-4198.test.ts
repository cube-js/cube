import crypto from 'crypto';
import type { QueryKey } from '@cubejs-backend/base-driver';

import { LocalQueueDriver } from '../../src';

// https://github.com/cube-js/cube/issues/4198
// getResultBlocking races the result against a continueWaitTimeout timer and never clears it,
// so a resolved wait still keeps the event loop alive until the timer fires
describe('LocalQueueDriver getResultBlocking timer (#4198)', () => {
  const refedTimeouts = () => process.getActiveResourcesInfo().filter((r) => r === 'Timeout').length;

  test('does not leave a ref\'d continueWaitTimeout timer after the result arrives', async () => {
    const driver = new LocalQueueDriver({
      redisQueuePrefix: `${crypto.randomBytes(6).toString('hex')}#issue_4198`,
      concurrency: 1,
      continueWaitTimeout: 30,
      orphanedTimeout: 60,
      heartBeatTimeout: 60,
    });
    const connection = await driver.createConnection();
    const key: QueryKey = ['select 1', []];
    const hash = connection.redisHash(key);

    const [, queueId] = await connection.addToQueue(
      key,
      'delay',
      { isJob: true },
      10,
      { queueId: 1, stageQueryKey: key, requestId: 'r1', orphanedTimeout: 60 }
    );
    await connection.retrieveForProcessing(hash, queueId);

    const before = refedTimeouts();
    const waiting = connection.getResultBlocking(hash, queueId);
    await connection.setResultAndRemoveQuery(hash, { rows: [1] }, queueId);

    expect(await waiting).toEqual({ rows: [1] });
    expect(refedTimeouts()).toBe(before);
  });
});
