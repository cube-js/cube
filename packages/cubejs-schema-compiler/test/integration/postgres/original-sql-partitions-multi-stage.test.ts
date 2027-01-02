import { getEnv } from '@cubejs-backend/shared';
import { prepareYamlCompiler } from '../../unit/PrepareCompiler';
import { PostgresQuery } from '../../../src/adapter/PostgresQuery';
import { dbRunner } from './PostgresDBRunner';

// A multi-stage measure can read rows outside the query's date range, so the
// partitions of an `original_sql` pre-aggregation have to cover those rows too.
//
// Sales and payments: February = 5, March = 10, April = 20.
describe('Multi-stage measures over a partitioned original_sql pre-aggregation', () => {
  jest.setTimeout(200000);

  const compilers = prepareYamlCompiler(`
cubes:
  - name: days
    sql: >
      SELECT * FROM (
        SELECT generate_series('2024-01-01'::timestamp, '2024-05-31'::timestamp, '1 day') AS date
      ) AS d
      WHERE {FILTER_PARAMS.days.date.filter('date')}

    dimensions:
      - name: date
        sql: date
        type: time
        primary_key: true
        public: true

    pre_aggregations:
      - name: days_main
        type: original_sql
        external: false
        time_dimension: date
        partition_granularity: month
        build_range_start:
          sql: "SELECT '2024-01-01'::timestamp"
        build_range_end:
          sql: "SELECT '2024-05-31'::timestamp"

  - name: sales
    sql: >
      SELECT 1 AS id, 5 AS amount, '2024-02-10'::timestamp AS sold_on
      UNION ALL
      SELECT 2 AS id, 10 AS amount, '2024-03-10'::timestamp AS sold_on
      UNION ALL
      SELECT 3 AS id, 20 AS amount, '2024-04-10'::timestamp AS sold_on

    joins:
      - name: days
        sql: "{CUBE}.sold_on = {days.date}"
        relationship: many_to_one

      - name: retail_days
        sql: "{CUBE}.sold_on = {retail_days.date}"
        relationship: many_to_one

    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true

    measures:
      - name: total
        sql: amount
        type: sum

      - name: total_prior_month
        multi_stage: true
        sql: "{total}"
        type: number
        time_shift:
          - time_dimension: days.date
            interval: 1 month
            type: prior

      - name: total_prior_retail_month
        multi_stage: true
        sql: "{total}"
        type: number
        time_shift:
          - time_dimension: retail_days.retail_date
            interval: 1 month
            type: prior

      - name: total_two_months_ago
        multi_stage: true
        sql: "{total_prior_month}"
        type: number
        time_shift:
          - time_dimension: days.date
            interval: 1 month
            type: prior

      - name: growth
        multi_stage: true
        sql: "{total} - {total_prior_month}"
        type: number

      - name: total_two_months
        multi_stage: true
        sql: "{total}"
        type: sum
        rolling_window:
          trailing: 2 month

  - name: retail_days
    calendar: true
    sql: >
      SELECT * FROM (
        SELECT date, date - interval '3 days' AS retail_date
        FROM generate_series('2024-01-01'::timestamp, '2024-05-31'::timestamp, '1 day') AS date
      ) AS d
      WHERE {FILTER_PARAMS.retail_days.date.filter('date')}

    dimensions:
      - name: date
        sql: date
        type: time
        primary_key: true
        public: true

      - name: retail_date
        sql: retail_date
        type: time

    pre_aggregations:
      - name: retail_days_main
        type: original_sql
        external: false
        time_dimension: date
        partition_granularity: month
        build_range_start:
          sql: "SELECT '2024-01-01'::timestamp"
        build_range_end:
          sql: "SELECT '2024-05-31'::timestamp"

  - name: channels
    sql: "SELECT 'web' AS name"

    dimensions:
      - name: name
        sql: name
        type: string
        primary_key: true

      - name: total_all_dates
        sql: "{payments.total_all_dates}"
        type: number
        sub_query: true

    joins:
      - name: payments
        sql: "{CUBE}.name = {payments}.channel"
        relationship: one_to_many

  - name: payments
    sql: >
      SELECT * FROM (
        SELECT 1 AS id, 5 AS amount, 'web' AS channel, '2024-02-10'::timestamp AS paid_at, '2024-02-20'::timestamp AS settled_at
        UNION ALL
        SELECT 2 AS id, 10 AS amount, 'web' AS channel, '2024-03-10'::timestamp AS paid_at, '2024-03-20'::timestamp AS settled_at
        UNION ALL
        SELECT 3 AS id, 20 AS amount, 'web' AS channel, '2024-04-10'::timestamp AS paid_at, '2024-04-20'::timestamp AS settled_at
      ) AS p
      WHERE {FILTER_PARAMS.payments.paid_at.filter('paid_at')}

    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true

      - name: channel
        sql: channel
        type: string

      - name: paid_at
        sql: paid_at
        type: time

      - name: period
        type: switch
        values: [current, prior]

      - name: settled_at
        sql: settled_at
        type: time

    measures:
      - name: total
        sql: amount
        type: sum

      - name: total_prior_month
        multi_stage: true
        sql: "{total}"
        type: number
        time_shift:
          - interval: 1 month
            type: prior

      - name: total_prior_paid_month
        multi_stage: true
        sql: "{total}"
        type: number
        time_shift:
          - time_dimension: paid_at
            interval: 1 month
            type: prior

      - name: total_prior_settlement_month
        multi_stage: true
        sql: "{total}"
        type: number
        time_shift:
          - time_dimension: settled_at
            interval: 1 month
            type: prior

      - name: total_masked_as_prior
        multi_stage: true
        sql: "{total}"
        type: number
        mask:
          sql: "{total_prior_month}"

      - name: total_all_dates
        multi_stage: true
        sql: "{total}"
        type: sum
        filter:
          exclude:
            - paid_at

      - name: total_all_settlement_dates
        multi_stage: true
        sql: "{total}"
        type: sum
        filter:
          exclude:
            - settled_at

      - name: growth
        multi_stage: true
        sql: "{total} - {total_prior_month}"
        type: number

      - name: total_in_period
        multi_stage: true
        type: number
        case:
          switch: "{period}"
          when:
            - value: prior
              sql: "{total_prior_month}"
          else:
            sql: "{total}"

      - name: total_two_months
        sql: amount
        type: sum
        rolling_window:
          trailing: 2 month

      - name: total_two_months_in_period
        multi_stage: true
        type: number
        case:
          switch: "{period}"
          when:
            - value: prior
              sql: "{total_two_months}"
          else:
            sql: "{total}"

      - name: total_only_channel_filters
        multi_stage: true
        sql: "{total}"
        type: sum
        filter:
          keep_only:
            - channel

      - name: total_of_user_channel
        sql: amount
        type: sum
        filters:
          - sql: "{SECURITY_CONTEXT.channel.requiredFilter('channel')}"

      - name: total_all_channels
        multi_stage: true
        sql: "{total}"
        type: sum
        filter:
          exclude:
            - channel

      - name: total_only_date_filters
        multi_stage: true
        sql: "{total}"
        type: sum
        filter:
          keep_only:
            - paid_at

    pre_aggregations:
      - name: payments_main
        type: original_sql
        external: false
        time_dimension: paid_at
        partition_granularity: month
        build_range_start:
          sql: "SELECT '2024-01-01'::timestamp"
        build_range_end:
          sql: "SELECT '2024-05-31'::timestamp"

views:
  - name: payments_view
    cubes:
      - join_path: payments
        includes: [total, total_prior_month, paid_at]

    measures:
      - name: own_total_prior_month
        multi_stage: true
        sql: "{payments.total}"
        type: number
        time_shift:
          - interval: 1 month
            type: prior

  - name: renamed_view
    cubes:
      - join_path: payments
        includes:
          - total_prior_paid_month
          - total_prior_settlement_month
          - name: paid_at
            alias: date
  `);

  const query = async (measure: string, options: Record<string, unknown> = {}, date = 'days.date') => {
    await compilers.compile();
    return compilers.createQuery(PostgresQuery, {
      measures: [measure],
      timeDimensions: [{ dimension: date, granularity: 'month', dateRange: ['2024-04-01', '2024-04-30'] }],
      timezone: 'UTC',
      preAggregationsSchema: '',
      ...options,
    });
  };

  const totalFor = async (measure: string, options?: Record<string, unknown>, date?: string) => {
    const rows: any = await dbRunner.evaluateQueryWithPreAggregations(await query(measure, options, date));
    return rows.map((row: Record<string, string>) => row[measure.replace('.', '__')]);
  };

  // Grouped by month, the rows of the other months would be dropped from the result
  const withoutGranularity = { timeDimensions: [{ dimension: 'payments.paid_at', dateRange: ['2024-04-01', '2024-04-30'] }] };

  const channelFilter = { member: 'payments.channel', operator: 'equals', values: ['web'] };
  const idFilter = { member: 'payments.id', operator: 'equals', values: ['3'] };
  const totalFilter = { member: 'payments.total', operator: 'gt', values: ['1'] };

  if (getEnv('nativeSqlPlanner')) {
    it('a time shift reads the shifted month', async () => {
      expect(await totalFor('sales.total_prior_month')).toEqual(['10']);
    });

    it('a time shift of a shifted measure reads the month of both shifts', async () => {
      expect(await totalFor('sales.total_two_months_ago')).toEqual(['5']);
    });

    it('a measure built from a shifted one reads the shifted month', async () => {
      expect(await totalFor('sales.growth')).toEqual(['10']);
    });

    it('a time shift reads the shifted month through a view', async () => {
      expect(await totalFor('payments_view.total_prior_month', {}, 'payments_view.paid_at')).toEqual(['10']);
    });

    // The shift moves the join to the calendar, so the calendar's own rows stay those of the requested month
    it('a time shift of another dimension of a calendar loads only the requested month', async () => {
      const [description] = (await query('sales.total_prior_retail_month', {}, 'retail_days.date'))
        .preAggregations!.preAggregationsDescription();

      expect(description.preAggregationId).toEqual('retail_days.retail_days_main');
      expect(description.matchedTimeDimensionDateRange).toEqual(['2024-04-01T00:00:00.000', '2024-04-30T23:59:59.999']);
      expect(await totalFor('sales.total_prior_retail_month', {}, 'retail_days.date')).toEqual(['10']);
    });

    it('a time shift of a measure that a view defines reads the shifted month', async () => {
      expect(await totalFor('payments_view.own_total_prior_month', {}, 'payments_view.paid_at')).toEqual(['10']);
    });

    it('a time shift reads the shifted month through a view that renames its dimension', async () => {
      expect(await totalFor('renamed_view.total_prior_paid_month', {}, 'renamed_view.date')).toEqual(['10']);
    });

    it('a time shift of a dimension that the view leaves out loads only the requested month', async () => {
      const [description] = (await query('renamed_view.total_prior_settlement_month', {}, 'renamed_view.date'))
        .preAggregations!.preAggregationsDescription();

      expect(description.matchedTimeDimensionDateRange).toEqual(['2024-04-01T00:00:00.000', '2024-04-30T23:59:59.999']);
    });

    it('a measure masked with a shifted one reads the shifted month', async () => {
      const options = { maskedMembers: [{ member: 'payments.total_masked_as_prior' }] };
      expect(await totalFor('payments.total_masked_as_prior', options, 'payments.paid_at')).toEqual(['10']);
    });

    it('a time shift moves the dates of a plain filter', async () => {
      expect(await totalFor('sales.total_prior_month', {
        timeDimensions: [],
        filters: [{ member: 'days.date', operator: 'inDateRange', values: ['2024-04-01', '2024-04-30'] }],
      })).toEqual(['10']);
    });

    it('a rolling window reads the months before the requested one', async () => {
      expect(await totalFor('sales.total_two_months')).toEqual(['30']);
    });

    it('a measure that excludes the date filter reads every month', async () => {
      expect(await totalFor('payments.total_all_dates', withoutGranularity)).toEqual(['35']);
    });

    it('a sub-query dimension over a measure that excludes the date filter reads every month', async () => {
      const options = { dimensions: ['channels.total_all_dates'] };
      const rows: any = await dbRunner.evaluateQueryWithPreAggregations(await query('payments.total', options, 'payments.paid_at'));
      expect(rows).toEqual([{
        channels__total_all_dates: '35',
        payments__paid_at_month: '2024-04-01T00:00:00.000Z',
        payments__total: '20',
      }]);
    });

    it('a shifted measure in a case branch reads the shifted month', async () => {
      const options = { dimensions: ['payments.period'], order: [{ id: 'payments.period' }] };
      expect(await totalFor('payments.total_in_period', options, 'payments.paid_at')).toEqual(['20', '10']);
    });

    it('a rolling window in a case branch reads the months before the requested one', async () => {
      const options = { dimensions: ['payments.period'], order: [{ id: 'payments.period' }] };
      expect(await totalFor('payments.total_two_months_in_period', options, 'payments.paid_at')).toEqual(['20', '30']);
    });

    it('a query that masks the measure first does not narrow the months of the next one', async () => {
      const masked = await query('payments.growth', {
        maskedMembers: [{ member: 'payments.growth' }],
        contextSymbols: { securityContext: { masked: true } },
      }, 'payments.paid_at');
      masked.preAggregations!.preAggregationsDescription();

      expect(await totalFor('payments.growth', {}, 'payments.paid_at')).toEqual(['10']);
    });

    it('a measure in a filter group reads every month', async () => {
      const filter = { member: 'payments.total_all_dates', operator: 'gt', values: ['30'] };
      expect(await totalFor('payments.total', { ...withoutGranularity, filters: [{ and: [filter, totalFilter] }] })).toEqual(['20']);
    });

    it('a measure that keeps only another filter reads every month', async () => {
      expect(await totalFor('payments.total_only_channel_filters', withoutGranularity)).toEqual(['35']);
    });
  } else {
    it.skip('multi-stage measures need Tesseract', () => {
      // Multi-stage measures are planned by Tesseract only.
    });
  }

  it.each([
    'payments.total',
    'payments.total_all_channels',
    'payments.total_all_settlement_dates',
    'payments.total_only_date_filters',
    'payments_view.total',
  ])('%s loads only the requested month', async (measure) => {
    const date = `${measure.split('.')[0]}.paid_at`;
    const [description] = (await query(measure, {}, date)).preAggregations!.preAggregationsDescription();

    expect(description.preAggregationId).toEqual('payments.payments_main');
    expect(description.matchedTimeDimensionDateRange).toEqual(['2024-04-01T00:00:00.000', '2024-04-30T23:59:59.999']);
    expect(await totalFor(measure, {}, date)).toEqual(['20']);
  });

  it.each([
    ['dimensions', { or: [channelFilter, idFilter] }],
    ['dimensions with a nested group', { or: [{ and: [channelFilter, idFilter] }, idFilter] }],
    ['measures', { or: [totalFilter, totalFilter] }],
  ])('a filter group of %s loads only the requested month', async (_, filter) => {
    const options = { filters: [filter] };
    const [description] = (await query('payments.total', options, 'payments.paid_at')).preAggregations!.preAggregationsDescription();

    expect(description.matchedTimeDimensionDateRange).toEqual(['2024-04-01T00:00:00.000', '2024-04-30T23:59:59.999']);
    expect(await totalFor('payments.total', options, 'payments.paid_at')).toEqual(['20']);
  });

  it('a measure that needs the security context gets it', async () => {
    const options = { contextSymbols: { securityContext: { channel: 'web' } } };
    expect(await totalFor('payments.total_of_user_channel', options, 'payments.paid_at')).toEqual(['20']);
  });
});
