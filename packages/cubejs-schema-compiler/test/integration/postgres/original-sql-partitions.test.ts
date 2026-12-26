import { getEnv } from '@cubejs-backend/shared';
import { prepareYamlCompiler } from '../../unit/PrepareCompiler';
import { PostgresQuery } from '../../../src/adapter/PostgresQuery';
import { dbRunner } from './PostgresDBRunner';

// Each partition of an `original_sql` pre-aggregation has to store only the rows of its dates:
// a query reads the union of the partitions, so a row stored in several of them counts several times.
describe('Partitions of an original_sql pre-aggregation', () => {
  jest.setTimeout(200000);

  const rows = `
        SELECT 1 AS id, 10 AS amount, 1 AS order_id, '2024-03-10 10:00:00'::timestamp AS paid_at
        UNION ALL
        SELECT 2 AS id, 1 AS amount, 1 AS order_id, '2024-04-01 02:00:00'::timestamp AS paid_at
        UNION ALL
        SELECT 3 AS id, 5 AS amount, 2 AS order_id, '2024-04-05 10:00:00'::timestamp AS paid_at
        UNION ALL
        SELECT 4 AS id, 100 AS amount, 2 AS order_id, NULL::timestamp AS paid_at`;

  const orderRows = `
        SELECT 1 AS id, '2024-03-01'::timestamp AS created_at
        UNION ALL
        SELECT 2 AS id, '2024-04-01'::timestamp AS created_at`;

  const cube = (name: string, sql: string, { timeDimension = 'paid_at', granularity = 'month', rollup = '' } = {}) => `
  - name: ${name}
    sql: >
      ${sql}

    joins:
      - name: orders
        sql: "{CUBE}.order_id = {orders}.id"
        relationship: many_to_one
      - name: ${name}
        alias: ${name}_first
        sql: "{CUBE}.order_id = {${name}_first}.id"
        relationship: many_to_one

    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true

      - name: paid_at
        sql: paid_at
        type: time

      - name: paid_at_expression
        sql: "COALESCE({CUBE}.paid_at, {paid_at})"
        type: time

      - name: first_paid_at
        sql: "{${name}_first.paid_at}"
        type: time

      - name: ordered_at
        sql: "{orders.created_at}"
        type: time

      - name: first_item_at
        sql: "{orders.first_item_at}"
        type: time
        sub_query: true

    measures:
      - name: total
        sql: amount
        type: sum

    pre_aggregations:
      - name: main
        type: original_sql
        external: false
        time_dimension: ${timeDimension}
        partition_granularity: ${granularity}
        build_range_start:
          sql: "SELECT '2024-03-01'::timestamp"
        build_range_end:
          sql: "SELECT '2024-04-30'::timestamp"
${rollup}`;

  const filteredByOrderDate = (member: string, filter = '\'o.created_at\'') => `
      SELECT p.* FROM (${rows}) AS p
      JOIN (${orderRows}) AS o ON o.id = p.order_id
      WHERE {FILTER_PARAMS.${member}.filter(${filter})}`;

  const rollup = `
      - name: by_day
        type: rollup
        external: false
        measures: [total]
        time_dimension: paid_at
        granularity: day
        partition_granularity: month
        use_original_sql_pre_aggregations: true
        build_range_start:
          sql: "SELECT '2024-03-01'::timestamp"
        build_range_end:
          sql: "SELECT '2024-04-30'::timestamp"
`;

  const compilers = prepareYamlCompiler(`
cubes:
  - name: orders
    sql: >
      SELECT * FROM (${orderRows}) AS o

    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true

      - name: created_at
        sql: created_at
        type: time

    measures:
      - name: first_item_at
        sql: created_at
        type: min

  - name: receipts
    sql: >
      SELECT 1 AS id, 1 AS payment_id UNION ALL SELECT 2 AS id, 2 AS payment_id UNION ALL SELECT 3 AS id, 2 AS payment_id

    joins:
      - name: payments
        sql: "{CUBE}.payment_id = {payments}.id"
        relationship: many_to_one
      - name: payments_by_order_date_filtered
        sql: "{CUBE}.payment_id = {payments_by_order_date_filtered}.id"
        relationship: many_to_one

    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true

    measures:
      - name: count
        type: count
${cube('payments', `SELECT * FROM (${rows}) AS p`)}
${cube('payments_by_expression', `SELECT * FROM (${rows}) AS p`, { timeDimension: 'paid_at_expression' })}
${cube('payments_with_rollup', `SELECT * FROM (${rows}) AS p`, { granularity: 'day', rollup })}
${cube('payments_filtered', `SELECT * FROM (${rows}) AS p WHERE {FILTER_PARAMS.payments_filtered.paid_at.filter('paid_at')}`)}
${cube('payments_filtered_wide', `SELECT * FROM (${rows}) AS p WHERE {FILTER_PARAMS.payments_filtered_wide.paid_at.filter(lambda x, y: f"paid_at >= {x}::timestamptz - INTERVAL '30 days' AND paid_at <= {y}::timestamptz")}`)}
${cube('payments_by_order_date', `SELECT * FROM (${rows}) AS p`, { timeDimension: 'ordered_at' })}
${cube('payments_by_order_cube', `SELECT * FROM (${rows}) AS p`, { timeDimension: 'orders.created_at' })}
${cube('payments_by_alias', `SELECT * FROM (${rows}) AS p`, { timeDimension: 'first_paid_at' })}
${cube('payments_by_sub_query', `SELECT * FROM (${rows}) AS p`, { timeDimension: 'first_item_at' })}
${cube('payments_by_base_cube', `SELECT * FROM (${rows}) AS p WHERE {FILTER_PARAMS.payments.paid_at.filter('paid_at')}`, { timeDimension: 'payments.paid_at' })}
${cube('payments_by_order_date_filtered', filteredByOrderDate('payments_by_order_date_filtered.ordered_at'), { timeDimension: 'ordered_at' })}
${cube('payments_by_order_date_from', filteredByOrderDate('payments_by_order_date_from.ordered_at', 'lambda x, y: f"o.created_at >= {x}::timestamptz"'), { timeDimension: 'ordered_at' })}
  `);

  const query = async (cubeName: string, options: Record<string, unknown> = {}) => {
    await compilers.compile();
    return compilers.createQuery(PostgresQuery, {
      measures: [`${cubeName}.total`],
      timeDimensions: [{
        dimension: `${cubeName}.paid_at`,
        granularity: 'month',
        dateRange: ['2024-03-01', '2024-04-30'],
      }],
      timezone: 'UTC',
      preAggregationsSchema: '',
      ...options,
    });
  };

  const totals = async (cubeName: string, options: Record<string, unknown> = {}) => {
    const result: any = await dbRunner.evaluateQueryWithPreAggregations(await query(cubeName, options));
    return result.map((row: Record<string, string>) => row[`${cubeName}__total`]);
  };

  it('stores each row once without FILTER_PARAMS', async () => {
    expect(await totals('payments')).toEqual(['10', '6']);
  });

  it('stores each row once in a query without dates', async () => {
    expect(await totals('payments', { timeDimensions: [] })).toEqual(['16']);
  });

  it('partitions by the time zone of the query', async () => {
    // April 1, 02:00 UTC is March 31 in Los Angeles
    expect(await totals('payments', { timezone: 'America/Los_Angeles' })).toEqual(['11', '5']);
  });

  it('filters by a time dimension that is an expression', async () => {
    expect(await totals('payments_by_expression')).toEqual(['10', '6']);
  });

  it('stores each row once with FILTER_PARAMS', async () => {
    expect(await totals('payments_filtered')).toEqual(['10', '6']);
  });

  it('stores each row once when FILTER_PARAMS reads more dates than the partition', async () => {
    expect(await totals('payments_filtered_wide')).toEqual(['10', '6']);
  });

  it('builds a rollup with the right totals', async () => {
    const rollupQuery = await query('payments_with_rollup');
    const descriptions: any = rollupQuery.preAggregations?.preAggregationsDescription();
    expect(descriptions.map(({ type }: { type: string }) => type)).toEqual(['originalSql', 'rollup']);

    expect(await totals('payments_with_rollup')).toEqual(['10', '6']);
  });

  it.each(['payments.paid_at', 'payments_by_order_date_filtered.paid_at'])('stores each row once when another cube joins %s', async (dimension) => {
    const result: any = await dbRunner.evaluateQueryWithPreAggregations(await query('payments', {
      measures: ['receipts.count'],
      timeDimensions: [{ dimension, granularity: 'month', dateRange: ['2024-03-01', '2024-04-30'] }],
    }));
    expect(result.map((row: Record<string, string>) => row.receipts__count)).toEqual(['1', '2']);
  });

  it.each([
    ['payments_by_order_date', 'payments_by_order_date.ordered_at'],
    ['payments_by_order_cube', 'orders.created_at'],
    ...(getEnv('nativeSqlPlanner') ? [['payments_by_alias', 'payments_by_alias.first_paid_at']] : []),
    ['payments_by_sub_query', 'payments_by_sub_query.first_item_at'],
    ['payments_by_order_date_from', 'payments_by_order_date_from.ordered_at'],
  ])('fails when the time dimension of %s needs a join and the SQL does not filter by both of its dates', async (cubeName, dimension) => {
    const joinQuery = await query(cubeName);
    expect(() => joinQuery.preAggregations?.preAggregationsDescription()).toThrow(
      `Can't partition the original_sql pre-aggregation of '${cubeName}' by '${dimension}'`
    );
  });

  // Such as a cube that extends the one whose time dimension it names
  it.each(['payments_by_order_date_filtered', 'payments_by_base_cube'])('leaves the dates of %s to FILTER_PARAMS', async (cubeName) => {
    expect(await totals(cubeName)).toEqual(['10', '6']);
  });
});
