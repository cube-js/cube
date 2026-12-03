import { PreAggregationDescription, PreAggregations, QueryOrchestrator } from '../../src';

// Version entries are listed in the schema the compiler resolved for each pre-aggregation's
// tables: with `cubeStorePreAggregationsSchema` set, an external one's differs from the
// pre-aggregations schema the caller passes
describe('QueryOrchestrator.getPreAggregationVersionEntries', () => {
  const versionEntriesFor = async (
    preAggregations: { preAggregation: { preAggregation: Record<string, unknown> }, partitions: Partial<PreAggregationDescription>[] }[],
  ) => {
    const listedIn: { dataSource: string, preAggregationsSchema: string }[] = [];
    const orchestrator = Object.create(QueryOrchestrator.prototype);
    orchestrator.preAggregations = {
      getVersionEntries: async (descriptions: { dataSource: string, preAggregationsSchema: string }[]) => {
        listedIn.push(...descriptions.map(({ dataSource, preAggregationsSchema }) => ({ dataSource, preAggregationsSchema })));
        return descriptions.map((): unknown[] => []);
      },
    } as Partial<PreAggregations>;

    await (orchestrator as QueryOrchestrator).getPreAggregationVersionEntries(
      preAggregations as Parameters<QueryOrchestrator['getPreAggregationVersionEntries']>[0],
      'src_pre_aggs',
      'request-id',
    );

    return listedIn;
  };

  it('lists an external pre-aggregation in the schema of its partitions', async () => {
    expect(await versionEntriesFor([
      {
        preAggregation: { preAggregation: { external: true } },
        partitions: [{
          dataSource: 'default',
          preAggregationsSchema: 'cs_pre_aggs',
          tableName: 'cs_pre_aggs.orders_main',
          loadSql: ['CREATE TABLE cs_pre_aggs.orders_main AS SELECT 1', []],
        }],
      },
      {
        preAggregation: { preAggregation: { external: false } },
        partitions: [{
          dataSource: 'default',
          preAggregationsSchema: 'src_pre_aggs',
          tableName: 'src_pre_aggs.orders_in_source',
          loadSql: ['CREATE TABLE src_pre_aggs.orders_in_source AS SELECT 1', []],
        }],
      },
    ])).toEqual([
      { dataSource: 'default', preAggregationsSchema: 'cs_pre_aggs' },
      { dataSource: 'default', preAggregationsSchema: 'src_pre_aggs' },
    ]);
  });

  it('falls back to the pre-aggregations schema without partitions', async () => {
    expect(await versionEntriesFor([
      { preAggregation: { preAggregation: { external: true } }, partitions: [] },
    ])).toEqual([
      { dataSource: 'default', preAggregationsSchema: 'src_pre_aggs' },
    ]);
  });
});
