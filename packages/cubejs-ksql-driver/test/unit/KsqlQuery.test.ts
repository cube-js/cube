import { prepareCompiler } from '@cubejs-backend/schema-compiler';
import { KsqlQuery } from '../../src/KsqlQuery';

describe('KsqlQuery', () => {
  it('reads the partitions of an original_sql pre-aggregation from the stream', async () => {
    const compilers = prepareCompiler({
      localPath: () => __dirname,
      dataSchemaFiles: () => Promise.resolve([{
        fileName: 'main.js',
        content: `
          cube('events', {
            sql: 'SELECT * FROM EVENTS',

            measures: {
              count: { type: 'count' },
            },

            dimensions: {
              created_at: { sql: 'created_at', type: 'time' },
            },

            pre_aggregations: {
              main: {
                type: 'original_sql',
                external: true,
                time_dimension: created_at,
                partition_granularity: 'day',
                build_range_start: { sql: "SELECT '2024-01-01'" },
                build_range_end: { sql: "SELECT '2024-01-31'" },
              },
            },
          });
        `
      }])
    }, { adapter: 'ksql' });
    await compilers.compiler.compile();

    const query = new KsqlQuery(compilers, { measures: ['events.count'], timezone: 'UTC' });
    const [description]: any = query.preAggregations?.preAggregationsDescription();

    expect(description.sql).toEqual(['SELECT * FROM EVENTS', []]);
    expect(description.readOnly).toBe(true);
  });
});
