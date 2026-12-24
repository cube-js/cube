import { Readable } from 'stream';
import type { DriverCapabilities, DriverInterface, SaveCancelFn } from '@cubejs-backend/base-driver';

import { PreAggregationLoader } from '../../src/orchestrator/PreAggregationLoader';
import type { PreAggregationDescription, PreAggregations, PreAggregationTableToTempTable } from '../../src/orchestrator/PreAggregations';
import type { QueryCache } from '../../src/orchestrator/QueryCache';
import type { PreAggregationLoadCache } from '../../src/orchestrator/PreAggregationLoadCache';
import { partialMock } from './mocks';

class TestPreAggregationLoader extends PreAggregationLoader {
  public releaseTableData(...args: Parameters<PreAggregationLoader['releaseTableData']>) {
    return super.releaseTableData(...args);
  }

  public getTableDataWithTempTable(...args: Parameters<PreAggregationLoader['getTableDataWithTempTable']>) {
    return super.getTableDataWithTempTable(...args);
  }

  public getTableDataWithoutTempTable(...args: Parameters<PreAggregationLoader['getTableDataWithoutTempTable']>) {
    return super.getTableDataWithoutTempTable(...args);
  }
}

const waitFor = async (condition: () => boolean) => {
  const deadline = Date.now() + 4000;

  while (!condition()) {
    if (Date.now() > deadline) {
      throw new Error('Timed out waiting for a condition');
    }

    await new Promise((resolve) => setTimeout(resolve, 5));
  }
};

describe('PreAggregationLoader table data', () => {
  const saveCancelFn: SaveCancelFn = (promise) => promise;
  const capabilities: DriverCapabilities = { streamImport: true };
  const typesError = new Error('Permission denied for information_schema');
  const queryOptions = partialMock<Parameters<PreAggregationLoader['getTableDataWithTempTable']>[3]>({ requestId: 'table-data-test' });

  let source: Readable;
  let released: number;

  const createLoader = () => new TestPreAggregationLoader(
    () => { throw new Error('Not used'); },
    () => undefined,
    partialMock<QueryCache>({}),
    partialMock<PreAggregations>({}),
    partialMock<PreAggregationDescription>({
      preAggregationId: 'orders.main',
      sql: ['SELECT 1', []],
    }),
    [],
    partialMock<PreAggregationLoadCache>({}),
    { requestId: 'table-data-test' },
  );

  // unload is there but not supported - no export bucket - which is what routes to streaming
  const createClient = () => partialMock<DriverInterface>({
    unload: async () => { throw new Error('Not used'); },
    isUnloadSupported: async () => false,
    stream: async () => ({
      rowStream: source,
      release: async () => {
        released += 1;
      },
    }),
    tableColumnTypes: async () => { throw typesError; },
    queryColumnTypes: async () => { throw typesError; },
  });

  beforeEach(() => {
    released = 0;
    source = new Readable({ objectMode: true, read() { this.push({ id: 1 }); } });
  });

  test('gives the stream back when column types fail to load (temp table)', async () => {
    await expect(
      createLoader().getTableDataWithTempTable(createClient(), 'orders_main', saveCancelFn, queryOptions, capabilities)
    ).rejects.toBe(typesError);
    await waitFor(() => source.destroyed);

    expect(released).toBe(1);
  });

  test('gives the stream back when column types fail to load (no temp table)', async () => {
    await expect(
      createLoader().getTableDataWithoutTempTable(createClient(), 'orders_main', saveCancelFn, queryOptions, capabilities)
    ).rejects.toBe(typesError);
    await waitFor(() => source.destroyed);

    expect(released).toBe(1);
  });

  describe('a build from another pre-aggregation (no temp table)', () => {
    const sql = 'SELECT status FROM prod_pre_aggregations.orders_base GROUP BY 1';
    const versionedSql = 'SELECT status FROM prod_pre_aggregations.orders_base_cccc3333_dddd4444_1600000000000 GROUP BY 1';

    const createDependentLoader = () => new TestPreAggregationLoader(
      () => { throw new Error('Not used'); },
      () => undefined,
      partialMock<QueryCache>({}),
      partialMock<PreAggregations>({}),
      partialMock<PreAggregationDescription>({
        preAggregationId: 'orders.main',
        sql: [sql, []],
      }),
      [
        ['prod_pre_aggregations.orders_base', { targetTableName: 'prod_pre_aggregations.orders_base_cccc3333_dddd4444_1600000000000' }],
      ] as PreAggregationTableToTempTable[],
      partialMock<PreAggregationLoadCache>({}),
      { requestId: 'table-data-test' },
    );

    test('unloads the query reading the versioned table', async () => {
      const unloaded: string[] = [];
      const client = partialMock<DriverInterface>({
        isUnloadSupported: async () => true,
        unload: async (_table: string, options: { query?: { sql: string } }) => {
          unloaded.push(options.query!.sql);
          return { csvFile: [], types: [] };
        },
      });

      await createDependentLoader().getTableDataWithoutTempTable(
        client, 'orders_main', saveCancelFn, queryOptions, { csvImport: true }
      );

      expect(unloaded).toEqual([versionedSql]);
    });

    test('streams the query reading the versioned table', async () => {
      const streamed: string[] = [];
      const client = partialMock<DriverInterface>({
        stream: async (query: string) => {
          streamed.push(query);
          return { rowStream: source, types: [] };
        },
      });

      const tableData = await createDependentLoader().getTableDataWithoutTempTable(
        client, 'orders_main', saveCancelFn, queryOptions, capabilities
      );
      await createLoader().releaseTableData(tableData);

      expect(streamed).toEqual([versionedSql]);
    });
  });

  describe('release', () => {
    const tableData = () => ({
      rowStream: source,
      release: async () => {
        released += 1;
      },
    });

    test('closes a stream which was not read before releasing it', async () => {
      await createLoader().releaseTableData(tableData());

      expect(source.destroyed).toBe(true);
      expect(released).toBe(1);
    });

    test('survives a stream which fails while it is torn down', async () => {
      source = new Readable({
        objectMode: true,
        read() { this.push({ id: 1 }); },
        destroy(_error, callback) {
          callback(new Error('Cursor is already closed'));
        },
      });

      await createLoader().releaseTableData(tableData());
      await waitFor(() => source.closed);

      expect(released).toBe(1);
    });

    test('leaves a stream which was read to its end alone', async () => {
      source = Readable.from([{ id: 1 }]);
      const destroy = jest.spyOn(source, 'destroy');

      for await (const _row of source) {
        // drain
      }
      await waitFor(() => source.destroyed);
      destroy.mockClear();

      await createLoader().releaseTableData(tableData());

      expect(destroy).not.toHaveBeenCalled();
      expect(released).toBe(1);
    });

    test('releases data which has no stream', async () => {
      await createLoader().releaseTableData({
        rows: [],
        release: async () => {
          released += 1;
        },
      });

      expect(released).toBe(1);
    });
  });
});
