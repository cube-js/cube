import type { DriverInterface, SaveCancelFn } from '@cubejs-backend/base-driver';

import { PreAggregationLoader } from '../../src/orchestrator/PreAggregationLoader';
import type { PreAggregationDescription, PreAggregations } from '../../src/orchestrator/PreAggregations';
import type { QueryCache } from '../../src/orchestrator/QueryCache';
import type { PreAggregationLoadCache } from '../../src/orchestrator/PreAggregationLoadCache';
import { partialMock } from './mocks';

class TestPreAggregationLoader extends PreAggregationLoader {
  public onDropOrphanedTables: () => void = () => undefined;

  public refreshReadOnlyExternalStrategy(...args: Parameters<PreAggregationLoader['refreshReadOnlyExternalStrategy']>) {
    return super.refreshReadOnlyExternalStrategy(...args);
  }

  protected async dropOrphanedTables() {
    this.onDropOrphanedTables();
    return false;
  }
}

describe('PreAggregationLoader builds in the external database', () => {
  const saveCancelFn: SaveCancelFn = (promise) => promise;
  const versionEntry: Parameters<PreAggregationLoader['refreshReadOnlyExternalStrategy']>[1] = {
    table_name: 'pre.orders_main',
    content_version: 'aaaa1111',
    structure_version: 'bbbb2222',
    last_updated_at: 1600000000000,
    naming_version: 2,
  };

  let createTableFromQuery: jest.Mock;
  let uploadTableWithIndexes: jest.Mock;
  let dropTable: jest.Mock;
  let downloadQueryResults: jest.Mock;
  let fetchTables: jest.Mock;
  let dropOrphanedTables: jest.Mock;

  const refresh = async (preAggregation: Partial<PreAggregationDescription> = {}) => {
    const client = partialMock<DriverInterface>({ downloadQueryResults });
    const externalDriver = partialMock<DriverInterface>({
      createTableFromQuery,
      uploadTableWithIndexes,
      dropTable,
      capabilities: () => ({}),
    });
    const loader = new TestPreAggregationLoader(
      () => { throw new Error('Not used'); },
      () => undefined,
      partialMock<QueryCache>({}),
      partialMock<PreAggregations>({ externalDriverFactory: async () => externalDriver as any }),
      partialMock<PreAggregationDescription>({
        preAggregationId: 'orders.main',
        tableName: 'pre.orders_main',
        external: true,
        sql: ['SELECT code, sum(amount) FROM pre.orders_base WHERE a = ? GROUP BY 1', ['x']],
        aggregationsColumns: ['sum(amount)'],
        createTableIndexes: [{ indexName: 'pre.orders_main_by_code', type: 'aggregate', columns: ['code'] }],
        ...preAggregation,
      }),
      [['pre.orders_base', { targetTableName: 'pre.orders_base_v1' }]] as any,
      partialMock<PreAggregationLoadCache>({ fetchTables }),
      { requestId: 'in-place-test', externalRefresh: false } as any,
    );

    loader.onDropOrphanedTables = dropOrphanedTables;
    await loader.refreshReadOnlyExternalStrategy(client, versionEntry, saveCancelFn, []);
    return { client };
  };

  beforeEach(() => {
    createTableFromQuery = jest.fn(async () => true);
    uploadTableWithIndexes = jest.fn().mockResolvedValue(null);
    dropTable = jest.fn().mockResolvedValue(null);
    downloadQueryResults = jest.fn().mockResolvedValue({ rows: [] as unknown[], types: [] as unknown[] });
    fetchTables = jest.fn().mockResolvedValue(null);
    dropOrphanedTables = jest.fn();
  });

  test('without downloading rows', async () => {
    const { client } = await refresh();

    expect(createTableFromQuery).toHaveBeenCalledTimes(1);
    const [source, table, sql, params, , options] = createTableFromQuery.mock.calls[0];
    expect(source).toBe(client);
    expect(table).toMatch(/^pre\.orders_main_aaaa1111_bbbb2222_/);
    expect(sql).toBe('SELECT code, sum(amount) FROM pre.orders_base_v1 WHERE a = ? GROUP BY 1');
    expect(params).toEqual(['x']);
    expect(options).toEqual({
      aggregationsColumns: ['sum(amount)'],
      createTableIndexes: [expect.objectContaining({ type: 'aggregate', columns: ['code'] })],
    });
    expect(downloadQueryResults).not.toHaveBeenCalled();
    expect(uploadTableWithIndexes).not.toHaveBeenCalled();
    // The cached list of tables must not keep the dropped ones
    expect(dropOrphanedTables).toHaveBeenCalledTimes(1);
    expect(fetchTables.mock.invocationCallOrder.at(-1)).toBeGreaterThan(dropOrphanedTables.mock.invocationCallOrder[0]);
  });

  test('or downloads the rows if the database can not', async () => {
    createTableFromQuery.mockResolvedValue(false);
    await refresh();

    expect(downloadQueryResults).toHaveBeenCalledTimes(1);
    expect(uploadTableWithIndexes).toHaveBeenCalledTimes(1);
  });

  test('or downloads the rows of a stream', async () => {
    await refresh({ streamOffset: 'earliest' });

    expect(createTableFromQuery).not.toHaveBeenCalled();
    expect(downloadQueryResults).toHaveBeenCalledTimes(1);
  });

  test('and drops the table of a failed build', async () => {
    createTableFromQuery.mockRejectedValue(new Error('Out of memory'));

    await expect(refresh()).rejects.toThrow('Out of memory');
    expect(dropTable).toHaveBeenCalledWith(createTableFromQuery.mock.calls[0][1]);
    expect(downloadQueryResults).not.toHaveBeenCalled();
    expect(fetchTables).not.toHaveBeenCalled();
  });
});
