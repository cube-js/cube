import { getEnv } from '@cubejs-backend/shared';
import { prepareYamlCompiler } from '../../unit/PrepareCompiler';
import { PostgresQuery } from '../../../src/adapter/PostgresQuery';
import { dbRunner } from './PostgresDBRunner';

// A sub-query dimension doesn't have the query's date range, so the partitions of an
// `original_sql` pre-aggregation have to cover the rows of both.
//
// Payments: February = 5, March = 10, April = 20.
describe('Sub-query dimensions over a partitioned original_sql pre-aggregation', () => {
  jest.setTimeout(200000);

  const partitionedByMonth = `
        partition_granularity: month
        build_range_start:
          sql: "SELECT '2024-01-01'::timestamp"
        build_range_end:
          sql: "SELECT '2024-05-31'::timestamp"`;

  const rollup = (dimensions: string) => `
      - name: payments_rollup
        type: rollup
        external: false
        measures: [payments.total]
        dimensions: [${dimensions}]
        time_dimension: payments.paid_at
        granularity: day
        use_original_sql_pre_aggregations: true${partitionedByMonth}`;

  const compilersFor = (preAggregations = '') => prepareYamlCompiler(`
cubes:
  - name: channels
    sql: "SELECT 'web' AS name"

    joins:
      - name: payments
        sql: "{CUBE}.name = {payments}.channel"
        relationship: one_to_many

    dimensions:
      - name: name
        sql: name
        type: string
        primary_key: true
        public: true

      - name: total
        sql: "{payments.total}"
        type: number
        sub_query: true

      - name: total_in_dates
        sql: "{payments.total}"
        type: number
        sub_query: true
        propagate_filters_to_sub_query: true

  - name: payments
    sql: >
      SELECT * FROM (
        SELECT 1 AS id, 5 AS amount, 'web' AS channel, '2024-02-10'::timestamp AS paid_at
        UNION ALL
        SELECT 2 AS id, 10 AS amount, 'web' AS channel, '2024-03-10'::timestamp AS paid_at
        UNION ALL
        SELECT 3 AS id, 20 AS amount, 'web' AS channel, '2024-04-10'::timestamp AS paid_at
      ) AS p
      WHERE {FILTER_PARAMS.payments.paid_at.filter('paid_at')}

    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true

      - name: paid_at
        sql: paid_at
        type: time

    measures:
      - name: total
        sql: amount
        type: sum

    pre_aggregations:
      - name: payments_main
        type: original_sql
        external: false
        time_dimension: paid_at${partitionedByMonth}
${preAggregations}
  `);

  const april: [string, string] = ['2024-04-01', '2024-04-30'];
  const aprilRange = ['2024-04-01T00:00:00.000', '2024-04-30T23:59:59.999'];

  const run = async (dimension: string, preAggregations?: string, options: Record<string, unknown> = {}) => {
    const compilers = compilersFor(preAggregations);
    await compilers.compile();
    const query = compilers.createQuery(PostgresQuery, {
      measures: ['payments.total'],
      dimensions: [dimension],
      timeDimensions: [{ dimension: 'payments.paid_at', granularity: 'month', dateRange: april }],
      timezone: 'UTC',
      preAggregationsSchema: '',
      ...options,
    });
    const rows: any = await dbRunner.evaluateQueryWithPreAggregations(query);

    return {
      totals: rows.map((row: Record<string, string>) => [row[dimension.replace('.', '__')], row.payments__total]),
      descriptions: Object.fromEntries(
        query.preAggregations!.preAggregationsDescription().map(description => [description.preAggregationId, description])
      ),
    };
  };

  it('reads every month in the sub-query', async () => {
    const { totals, descriptions } = await run('channels.total');

    expect(totals).toEqual([['35', '20']]);
    expect(descriptions['payments.payments_main'].matchedTimeDimensionDateRange).toBeUndefined();
  });

  it('reads every month in the sub-query of a query with a date filter', async () => {
    const { totals } = await run('channels.total', '', {
      timeDimensions: [],
      filters: [{ member: 'payments.paid_at', operator: 'inDateRange', values: april }],
    });

    expect(totals).toEqual([['35', '20']]);
  });

  it('reads the requested month and the month that a filter of the sub-query asks for', async () => {
    const { totals, descriptions } = await run('channels.total', '', {
      subQueryFilters: [{
        dimension: 'channels.total',
        filter: { member: 'payments.paid_at', operator: 'inDateRange', values: ['2024-03-01', '2024-03-31'] },
      }],
    });

    expect(totals).toEqual([['10', '20']]);
    expect(descriptions['payments.payments_main'].matchedTimeDimensionDateRange).toEqual(['2024-03-01T00:00:00.000', aprilRange[1]]);
  });

  it('builds a rollup that stores the sub-query dimension from every month', async () => {
    const { totals, descriptions } = await run('channels.total', rollup('channels.total'));

    expect(totals).toEqual([['35', '20']]);
    expect(descriptions['payments.payments_rollup'].matchedTimeDimensionDateRange).toEqual(aprilRange);
    expect(descriptions['payments.payments_main'].matchedTimeDimensionDateRange).toBeUndefined();
    // With a usage here, the loader would read only the partitions of the usage's dates
    expect(Object.keys(descriptions['payments.payments_main'].usageMapping || {})).toEqual([]);
  });

  it('builds a rollup for a query without dates from every month', async () => {
    const { totals, descriptions } = await run('channels.total', rollup('channels.total'), {
      timeDimensions: [{ dimension: 'payments.paid_at', granularity: 'month' }],
    });

    expect(totals).toEqual([['35', '5'], ['35', '10'], ['35', '20']]);
    expect(descriptions['payments.payments_main'].matchedTimeDimensionDateRange).toBeUndefined();
  });

  it('builds a rollup for a query with a date filter from the requested month', async () => {
    const { totals, descriptions } = await run('channels.name', rollup('channels.name'), {
      timeDimensions: [],
      filters: [{ member: 'payments.paid_at', operator: 'inDateRange', values: april }],
    });

    expect(totals).toEqual([['web', '20']]);
    expect(descriptions['payments.payments_main'].matchedTimeDimensionDateRange).toEqual(aprilRange);
  });

  // Tesseract's sub-queries don't read rollups
  if (!getEnv('nativeSqlPlanner')) {
    it('builds a rollup that only the sub-query reads from every month', async () => {
      const { totals, descriptions } = await run('channels.total', rollup('channels.name'));

      expect(totals).toEqual([['35', '20']]);
      expect(descriptions['payments.payments_rollup'].matchedTimeDimensionDateRange).toBeUndefined();
      expect(descriptions['payments.payments_main'].matchedTimeDimensionDateRange).toBeUndefined();
    });

    it('reads a rollup over the dates of every sub-query', async () => {
      const { totals, descriptions } = await run('channels.total', rollup('channels.name'), {
        dimensions: ['channels.total_in_dates', 'channels.total'],
      });

      expect(totals).toEqual([['35', '20']]);
      expect(descriptions['payments.payments_rollup'].matchedTimeDimensionDateRange).toBeUndefined();
    });
  }

  it.each([
    ['a sub-query with the filters of the query', 'channels.total_in_dates', '', [['20', '20']]],
    [
      'a rollup that stores a sub-query dimension with the filters of the query',
      'channels.total_in_dates', rollup('channels.total_in_dates'), [['20', '20']],
    ],
    ['a query without a sub-query', 'channels.name', '', [['web', '20']]],
    ['a rollup without a sub-query dimension', 'channels.name', rollup('channels.name'), [['web', '20']]],
  ])('%s loads only the requested month', async (_, dimension, preAggregations, expected) => {
    const { totals, descriptions } = await run(dimension, preAggregations);

    expect(totals).toEqual(expected);
    expect(descriptions['payments.payments_main'].matchedTimeDimensionDateRange).toEqual(aprilRange);
  });
});
