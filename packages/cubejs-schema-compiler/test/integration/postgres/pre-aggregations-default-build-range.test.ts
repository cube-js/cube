import { PreAggregationPartitionRangeLoader } from '@cubejs-backend/query-orchestrator';
import { PostgresQuery } from '../../../src/adapter/PostgresQuery';
import { prepareJsCompiler } from '../../unit/PrepareCompiler';
import { PostgresDBRunner } from './PostgresDBRunner';

// In New York, 4 more hours back move the last payment to April. In Tokyo, 9 more hours forward
// move the first payment to April.
const compilers = prepareJsCompiler(`
  cube('payments', {
    sql: \`
      SELECT 1 AS id, '2024-03-31 11:00:00'::timestamp AS paid_at, 10 AS amount
      UNION ALL SELECT 2, '2024-04-10 00:00:00'::timestamp, 5
      UNION ALL SELECT 3, '2024-05-01 05:00:00'::timestamp, 7
    \`,

    measures: {
      total: { sql: 'amount', type: 'sum' },
    },

    dimensions: {
      id: { sql: 'id', type: 'number', primary_key: true },
      paidAt: { sql: 'paid_at', type: 'time' },
    },

    pre_aggregations: {
      byDay: {
        measures: [total],
        time_dimension: paidAt,
        granularity: 'day',
        partition_granularity: 'month',
      },
    },
  });
`);

describe('PreAggregations default build range', () => {
  jest.setTimeout(200000);

  const dbRunner = new PostgresDBRunner();

  beforeAll(() => compilers.compile());

  afterAll(() => dbRunner.tearDown());

  it.each([
    ['America/New_York', '2024-03-31T07:00:00.000', '2024-05-01T01:00:00.000'],
    ['UTC', '2024-03-31T11:00:00.000', '2024-05-01T05:00:00.000'],
    ['Asia/Tokyo', '2024-03-31T20:00:00.000', '2024-05-01T14:00:00.000'],
  ])('covers all rows in %s', async (timezone, start, end) => {
    const query = compilers.createQuery(PostgresQuery, {
      measures: ['payments.total'],
      timeDimensions: [{
        dimension: 'payments.paidAt',
        granularity: 'month',
        dateRange: ['2024-03-01', '2024-05-31'],
      }],
      order: [{ id: 'payments.paidAt' }],
      timezone,
      preAggregationsSchema: '',
    });

    const [description] = query.preAggregations!.preAggregationsDescription();
    const range = await Promise.all(description.preAggregationStartEndQueries.map(
      async (rangeQuery: [string, unknown[]]) => PreAggregationPartitionRangeLoader.extractDate(
        await dbRunner.testQueries([rangeQuery]), timezone
      )
    ));
    expect(range).toEqual([start, end]);

    expect(await dbRunner.evaluateQueryWithPreAggregations(query)).toEqual([
      { payments__paid_at_month: '2024-03-01T00:00:00.000Z', payments__total: '10' },
      { payments__paid_at_month: '2024-04-01T00:00:00.000Z', payments__total: '5' },
      { payments__paid_at_month: '2024-05-01T00:00:00.000Z', payments__total: '7' },
    ]);
  });
});
