import type { Readable } from 'stream';
import type { StreamTableData } from '@cubejs-backend/base-driver';

import { PrestoDriver } from '../../src/PrestoDriver';

type ExecuteCallbacks = {
  columns: (error: unknown, columns: { name: string, type: string }[]) => void;
  data: (error: unknown, data: unknown[][], columns: { name: string, type: string }[]) => void;
  success: () => void;
  error: (error: { message: string, error?: string }) => void;
};

class TestPrestoDriver extends PrestoDriver {
  public callbacks: ExecuteCallbacks | undefined;

  public constructor() {
    super({
      host: 'coordinator.local',
      port: '8080',
      catalog: 'test',
      schema: 'default',
      dataSource: 'default',
    });

    this.client = {
      execute: (options: ExecuteCallbacks) => {
        this.callbacks = options;
      },
    };
  }
}

const drain = async (stream: Readable) => {
  const rows: unknown[] = [];

  for await (const row of stream) {
    rows.push(row);
  }

  return rows;
};

describe('PrestoDriver stream errors', () => {
  const columns = [{ name: 'one', type: 'integer' }];

  it('rejects when the query fails before it returns columns', async () => {
    const driver = new TestPrestoDriver();
    const result = driver.queryPromised('SELECT 1', true);

    driver.callbacks!.error({ message: 'line 1:8: Column "x" cannot be resolved' });

    await expect(result).rejects.toThrow('Column "x" cannot be resolved');
  });

  it('fails the row stream when the query fails after it returned columns', async () => {
    const driver = new TestPrestoDriver();
    const result = driver.queryPromised('SELECT 1', true);

    driver.callbacks!.columns(null, columns);
    const { rowStream } = <StreamTableData>(await result);
    const read = drain(rowStream as Readable);

    driver.callbacks!.data(null, [[1]], columns);
    driver.callbacks!.error({ message: 'Query exceeded the maximum execution time limit of 1.00s' });

    await expect(read).rejects.toThrow('Query exceeded the maximum execution time limit of 1.00s');
  });

  it('ends the row stream when the query succeeds', async () => {
    const driver = new TestPrestoDriver();
    const result = driver.queryPromised('SELECT 1', true);

    driver.callbacks!.columns(null, columns);
    const { rowStream } = <StreamTableData>(await result);

    driver.callbacks!.data(null, [[1]], columns);
    driver.callbacks!.success();

    await expect(drain(rowStream as Readable)).resolves.toEqual([{ one: 1 }]);
  });
});
