import { FROM_PARTITION_RANGE, TO_PARTITION_RANGE, QueryDateRange } from '@cubejs-backend/shared';
import { PreAggregationDescription, PreAggregationPartitionRangeLoader } from '@cubejs-backend/query-orchestrator';
import { CompilerCache } from '../../src/compiler/CompilerCache';

const preAggregation = (timezone: string): PreAggregationDescription => ({
  preAggregationsSchema: 'test',
  type: 'rollup',
  preAggregationId: 'Events.byDay',
  tableName: 'test.events_by_day',
  priority: 0,
  dataSource: 'default',
  external: false,
  timezone,
  granularity: 'day',
  partitionGranularity: 'day',
  timestampFormat: 'YYYY-MM-DDTHH:mm:ss.SSS',
  timestampPrecision: 3,
  expandedPartition: false,
  matchedTimeDimensionDateRange: null!,
  unionWithSourceData: null!,
  indexesSql: [],
  invalidateKeyQueries: [],
  partitionInvalidateKeyQueries: [['SELECT 1', []]],
  preAggregationStartEndQueries: [['SELECT MIN(ts)', []], ['SELECT MAX(ts)', []]],
  previewSql: ['SELECT * FROM test.events_by_day', []],
  structureVersionLoadSql: ['SELECT 1', []],
  loadSql: ['CREATE TABLE test.events_by_day AS SELECT * FROM events WHERE ts >= ? AND ts <= ?', [FROM_PARTITION_RANGE, TO_PARTITION_RANGE]],
  sql: ['SELECT * FROM events WHERE ts >= ? AND ts <= ?', [FROM_PARTITION_RANGE, TO_PARTITION_RANGE]],
});

test('CompilerCache retains only the last partition plan per identity across hundreds of updates', async () => {
  const compiler = new CompilerCache({ maxQueryCacheSize: 100, maxQueryCacheAge: 60 });
  const baseQuery = { measures: ['Events.count'] };
  const query = compiler.getQueryCache(baseQuery);
  const entries = new Map<string, unknown>();
  const createEntry = jest.fn();
  const compilerCacheFn = <T>(key: string[], fn: () => T): T => query.cache(['expandPartitions', ...key], () => {
    const entry = fn();
    createEntry(key);
    entries.set(JSON.stringify(key), entry);
    return entry;
  });
  const loaders = ['UTC', 'Europe/Paris'].map(timezone => new PreAggregationPartitionRangeLoader(
    async () => null!, jest.fn(), null!, null!, preAggregation(timezone), [], null!,
    { compilerCacheFn, maxPartitions: 10000, maxSourceRowLimit: 10000 },
  ));
  const bounds = loaders.map(loader => jest.spyOn(loader, 'loadBuildRange'));
  let lastPlans: PreAggregationDescription[][] = [];
  let lastRange: QueryDateRange = ['2024-01-01T00:00:00.000', '2024-01-02T12:00:00.000'];

  for (let i = 0; i < 300; i++) {
    lastRange = [lastRange[0], new Date(Date.UTC(2024, 0, 2, 12, 0, i)).toISOString().slice(0, -1)];

    for (const spy of bounds) {
      spy.mockResolvedValue(lastRange);
    }
    const plans = await Promise.all(loaders.map(loader => loader.partitionPreAggregations()));

    for (const [index, plan] of plans.entries()) {
      expect(plan).toHaveLength(2);
      expect(plan).not.toBe(lastPlans[index]);
      expect(plan[1].buildRangeEnd).toBe(lastRange[1]);
    }
    lastPlans = plans;
  }

  expect(compiler.getQueryCache(baseQuery)).toBe(query);
  expect(createEntry).toHaveBeenCalledTimes(2);
  expect(entries.size).toBe(2);
  expect([...entries.keys()].map(key => JSON.parse(key)[0])).toEqual(['partitionPlan', 'partitionPlan']);
  expect([...entries.values()]).toEqual(lastPlans.map(descriptions => expect.objectContaining({
    rangeKey: JSON.stringify([lastRange, lastRange[1]]), descriptions,
  })));

  for (const [index, loader] of loaders.entries()) {
    expect(await loader.partitionPreAggregations()).toBe(lastPlans[index]);
  }
});

test('A partition plan is expanded again when the invalidate key queries change', async () => {
  const compiler = new CompilerCache({ maxQueryCacheSize: 100, maxQueryCacheAge: 60 });
  const query = compiler.getQueryCache({ measures: ['Events.count'] });
  const compilerCacheFn = <T>(key: string[], fn: () => T): T => query.cache(['expandPartitions', ...key], fn);
  const range: QueryDateRange = ['2024-01-01T00:00:00.000', '2024-01-02T12:00:00.000'];
  // The SQL of an `every` refresh key inlines the UTC offset, which a DST switch changes
  const plan = async (invalidateKeySql: string) => {
    const loader = new PreAggregationPartitionRangeLoader(
      async () => null!, jest.fn(), null!, null!,
      { ...preAggregation('America/Los_Angeles'), invalidateKeyQueries: [[invalidateKeySql, []]] },
      [], null!,
      { compilerCacheFn, maxPartitions: 10000, maxSourceRowLimit: 10000 },
    );
    jest.spyOn(loader, 'loadBuildRange').mockResolvedValue(range);
    return loader.partitionPreAggregations();
  };

  await plan('SELECT FLOOR((-25200 + EXTRACT(EPOCH FROM NOW())) / 86400)');
  const descriptions = await plan('SELECT FLOOR((-28800 + EXTRACT(EPOCH FROM NOW())) / 86400)');

  expect(descriptions.map(d => d.invalidateKeyQueries[0][0]))
    .toEqual(descriptions.map(() => 'SELECT FLOOR((-28800 + EXTRACT(EPOCH FROM NOW())) / 86400)'));
});

test('A partition plan is expanded again when the load SQL changes', async () => {
  const compiler = new CompilerCache({ maxQueryCacheSize: 100, maxQueryCacheAge: 60 });
  const query = compiler.getQueryCache({ measures: ['Events.count'] });
  const planKeys = new Set<string>();
  const compilerCacheFn = <T>(key: string[], fn: () => T): T => {
    planKeys.add(JSON.stringify(key));
    return query.cache(['expandPartitions', ...key], fn);
  };
  const range: QueryDateRange = ['2024-01-01T00:00:00.000', '2024-01-02T12:00:00.000'];
  // Dialects that convert to a fixed offset inline it into the build SQL, which a DST switch changes
  const plan = async (offset: string) => {
    const base = preAggregation('America/Los_Angeles');
    const loader = new PreAggregationPartitionRangeLoader(
      async () => null!, jest.fn(), null!, null!,
      { ...base, loadSql: [base.loadSql[0].replace('SELECT *', `SELECT CONVERT_TZ(ts, '+00:00', '${offset}')`), base.loadSql[1]] },
      [], null!,
      { compilerCacheFn, maxPartitions: 10000, maxSourceRowLimit: 10000 },
    );
    jest.spyOn(loader, 'loadBuildRange').mockResolvedValue(range);
    return loader.partitionPreAggregations();
  };

  await plan('-07:00');
  const descriptions = await plan('-08:00');

  expect(descriptions.every(d => d.loadSql[0].includes("'-08:00'"))).toBe(true);
  // The new plan replaces the old one rather than being kept next to it
  expect(planKeys.size).toBe(1);
});

test('A partition plan is expanded again when a refresh group version changes', async () => {
  const compiler = new CompilerCache({ maxQueryCacheSize: 100, maxQueryCacheAge: 60 });
  const query = compiler.getQueryCache({ measures: ['Events.count'] });
  const compilerCacheFn = <T>(key: string[], fn: () => T): T => query.cache(['expandPartitions', ...key], fn);
  const range: QueryDateRange = ['2024-01-01T00:00:00.000', '2024-01-02T12:00:00.000'];
  // A group version hashes every member's build SQL, so another member's DST change moves it
  const plan = async (version: string) => {
    const loader = new PreAggregationPartitionRangeLoader(
      async () => null!, jest.fn(), null!, null!,
      { ...preAggregation('America/Los_Angeles'), refreshGroups: [{ id: 'Events.etl', invalidateKeyQueries: [], version }] },
      [], null!,
      { compilerCacheFn, maxPartitions: 10000, maxSourceRowLimit: 10000 },
    );
    jest.spyOn(loader, 'loadBuildRange').mockResolvedValue(range);
    return loader.partitionPreAggregations();
  };

  await plan('before');
  const descriptions = await plan('after');

  expect(descriptions.map(d => d.refreshGroups?.[0].version)).toEqual(descriptions.map(() => 'after'));
});
