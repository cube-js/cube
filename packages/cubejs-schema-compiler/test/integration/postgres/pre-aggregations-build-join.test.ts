import { PreAggregationPartitionRangeLoader } from '@cubejs-backend/query-orchestrator';
import { getEnv, MAX_SOURCE_ROW_LIMIT } from '@cubejs-backend/shared';
import { BaseQueryOptions, PostgresQuery } from '../../../src/adapter';
import { prepareYamlCompiler } from '../../unit/PrepareCompiler';
import { dbRunner } from './PostgresDBRunner';

// Tesseract matches a rollup by the join of its members in the order they are declared in,
// so the SQL that builds the rollup has to join cubes the same way, whatever their names.
const describeTesseract = getEnv('nativeSqlPlanner') ? describe : describe.skip;

describeTesseract('Join of the SQL that builds a rollup', () => {
  jest.setTimeout(200000);

  const compilers = prepareYamlCompiler(`
cubes:
  # 'payments' and 'accounts' join each other, so either can be the join root
  - name: payments
    sql: >
      SELECT 1 AS id, 1 AS account_id, 'card' AS service, 10 AS amount, '2024-01-01'::timestamptz AS created_at UNION ALL
      SELECT 2, 2, 'wire', 20, '2024-01-02'::timestamptz UNION ALL
      SELECT 3, NULL, 'cash', 30, '2024-02-01'::timestamptz
    joins:
      - name: accounts
        relationship: many_to_one
        sql: "{CUBE}.account_id = {accounts.id}"
    dimensions:
      - name: id
        type: number
        sql: id
        primary_key: true
      - name: service
        type: string
        sql: service
      - name: created_at
        type: time
        sql: created_at
      - name: label
        type: string
        sql: "{CUBE}.service || ' ' || COALESCE({accounts.name}, '-')"
    measures:
      - name: amount
        type: sum
        sql: amount
      - name: amount_total
        type: sum
        sql: amount
    pre_aggregations:
      - name: names_by_service
        type: rollup
        external: false
        dimensions:
          - service
          - accounts.name
      - name: names_by_month
        type: rollup
        external: false
        dimensions:
          - service
          - accounts.city
        time_dimension: created_at
        granularity: day
        partition_granularity: month
      - name: two_facts
        type: rollup
        external: false
        measures:
          - amount
          - accounts.count
        dimensions:
          - service
          - accounts.region
      - name: totals
        type: rollup
        external: false
        measures:
          - amount_total
          - accounts.count
      - name: labels
        type: rollup
        external: false
        dimensions:
          - label
          - accounts.id

  - name: accounts
    sql: >
      SELECT 1 AS id, 'acme' AS name, 'Oslo' AS city, 'EU' AS region UNION ALL
      SELECT 2, 'globex', 'Rome', 'EU' UNION ALL
      SELECT 3, 'initech', 'Lima', 'SA'
    joins:
      - name: payments
        relationship: one_to_many
        sql: "{CUBE.id} = {payments}.account_id"
    dimensions:
      - name: id
        type: number
        sql: id
        primary_key: true
      - name: name
        type: string
        sql: name
      - name: city
        type: string
        sql: city
      - name: region
        type: string
        sql: region
    measures:
      - name: count
        type: count

  # 'regions' is reached from 'sales' through 'stores' and through 'buyers'
  - name: sales
    sql: >
      SELECT 1 AS id, 1 AS store_id, 2 AS buyer_id, 10 AS amount, '2024-01-01'::timestamptz AS created_at UNION ALL
      SELECT 2, 1, 3, 20, '2024-01-01'::timestamptz UNION ALL
      SELECT 3, 2, 2, 40, '2024-01-01'::timestamptz
    joins:
      - name: stores
        relationship: many_to_one
        sql: "{CUBE}.store_id = {stores.id}"
      - name: buyers
        relationship: many_to_one
        sql: "{CUBE}.buyer_id = {buyers.id}"
    dimensions:
      - name: id
        type: number
        sql: id
        primary_key: true
      - name: created_at
        type: time
        sql: created_at
    measures:
      - name: amount
        type: sum
        sql: amount
      - name: total
        type: sum
        sql: amount
      - name: count
        type: count
    segments:
      - name: large
        sql: "{CUBE}.amount > 15"
    pre_aggregations:
      - name: by_region
        type: rollup
        external: false
        measures:
          - amount
        dimensions:
          - sales.stores.regions.name
          - sales.buyers.regions.code
      # The count is over 'stores' alone: a store without sales has to be in it
      - name: stores_by_city
        type: rollup
        external: false
        measures:
          - total
          - stores.count
        dimensions:
          - stores.city
      - name: daily_lambda
        type: rollup_lambda
        union_with_source_data: true
        rollups:
          - CUBE.daily
      - name: daily
        type: rollup
        external: false
        measures:
          - count
        dimensions:
          - sales.stores.regions.name
          - sales.buyers.regions.code
        time_dimension: created_at
        granularity: day
        partition_granularity: month

  - name: stores
    sql: "SELECT 1 AS id, 1 AS region_id, 'Oslo' AS city UNION ALL SELECT 2, 2, 'Rome' UNION ALL SELECT 3, 3, 'Lima'"
    joins:
      - name: regions
        relationship: many_to_one
        sql: "{CUBE}.region_id = {regions.id}"
    dimensions:
      - name: id
        type: number
        sql: id
        primary_key: true
      - name: city
        type: string
        sql: city
    measures:
      - name: count
        type: count
    pre_aggregations:
      # Only 'sales' joins 'stores', so the segment makes 'sales' the join root
      - name: with_large_sales
        type: rollup
        external: false
        dimensions:
          - id
        segments: sales.large

  - name: buyers
    sql: "SELECT 2 AS id, 2 AS region_id UNION ALL SELECT 3, 3"
    joins:
      - name: regions
        relationship: many_to_one
        sql: "{CUBE}.region_id = {regions.id}"
    dimensions:
      - name: id
        type: number
        sql: id
        primary_key: true

  - name: regions
    sql: "SELECT 1 AS id, 'North' AS name, 'N' AS code UNION ALL SELECT 2, 'South', 'S' UNION ALL SELECT 3, 'West', 'W'"
    dimensions:
      - name: id
        type: number
        sql: id
        primary_key: true
      - name: name
        type: string
        sql: name
      - name: code
        type: string
        sql: code

views:
  - name: payments_view
    cubes:
      - join_path: payments
        includes: [service, label, amount, amount_total, created_at]
      - join_path: payments.accounts
        includes: [id, name, city, region, count]
  - name: sales_by_store
    cubes:
      - join_path: sales
        includes: [amount, count, created_at]
      - join_path: sales.stores.regions
        includes: [name]
`);

  beforeAll(async () => {
    await compilers.compile();
  });

  const createQuery = (options: BaseQueryOptions) => compilers.createQuery(PostgresQuery, {
    timezone: 'UTC',
    preAggregationsSchema: '',
    ...options,
  });

  const cases: { rollup: string, query: BaseQueryOptions, rows: number }[] = [{
    rollup: 'payments.names_by_service',
    query: {
      dimensions: ['payments_view.service', 'payments_view.name'],
      order: [{ id: 'payments_view.service' }],
    },
    rows: 3,
  }, {
    rollup: 'payments.names_by_month',
    query: {
      dimensions: ['payments_view.service', 'payments_view.city'],
      timeDimensions: [{ dimension: 'payments_view.created_at', granularity: 'day' }],
      order: [{ id: 'payments_view.service' }],
    },
    rows: 3,
  }, {
    rollup: 'payments.two_facts',
    query: {
      measures: ['payments_view.amount'],
      dimensions: ['payments_view.service', 'payments_view.region'],
      order: [{ id: 'payments_view.service' }],
    },
    rows: 3,
  }, {
    rollup: 'payments.totals',
    query: { measures: ['payments_view.amount_total'] },
    rows: 1,
  }, {
    rollup: 'payments.labels',
    query: {
      dimensions: ['payments_view.label', 'payments_view.id'],
      order: [{ id: 'payments_view.label' }],
    },
    rows: 3,
  }, {
    rollup: 'stores.with_large_sales',
    query: {
      dimensions: ['stores.id'],
      segments: ['sales.large'],
      order: [{ id: 'stores.id' }],
    },
    rows: 2,
  }, {
    rollup: 'sales.stores_by_city',
    query: {
      measures: ['sales.total', 'stores.count'],
      dimensions: ['stores.city'],
      order: [{ id: 'stores.city' }],
    },
    rows: 3,
  }, {
    rollup: 'sales.by_region',
    query: {
      measures: ['sales_by_store.amount'],
      dimensions: ['sales_by_store.name'],
      order: [{ id: 'sales_by_store.name' }],
    },
    rows: 2,
  }];

  for (const { rollup, query, rows } of cases) {
    it(`${rollup} serves the same rows as the data source`, async () => {
      const fromRollup = createQuery(query);
      expect(fromRollup.preAggregations?.preAggregationsDescription().map((p: any) => p.preAggregationId)).toEqual([rollup]);

      const expected = await dbRunner.testQuery(createQuery({ ...query, disableRollupPreAggregations: true }).buildSqlAndParams());
      expect(expected).toHaveLength(rows);
      expect(await dbRunner.evaluateQueryWithPreAggregations(fromRollup)).toEqual(expected);
    });

    it(`${rollup} matches its refresh query`, async () => {
      const [{ id, references }] = compilers.cubeEvaluator.preAggregations({ preAggregationIds: [rollup] });
      const refresh = createQuery({ ...references, preAggregationId: id });
      expect(refresh.preAggregations?.preAggregationsDescription().map((p: any) => p.preAggregationId)).toEqual([rollup]);
    });
  }

  it('the source data that a lambda adds is joined the way its rollup is', async () => {
    const query = createQuery({
      measures: ['sales_by_store.count'],
      dimensions: ['sales_by_store.name'],
      timeDimensions: [{ dimension: 'sales_by_store.created_at', granularity: 'day' }],
    });
    const { 'sales.daily': { sqlAndParams: [sql, params] } } = query.buildLambdaQuery() as any;
    const placeholders: Record<string, unknown> = {
      [PreAggregationPartitionRangeLoader.FROM_PARTITION_RANGE]: '2023-12-31T00:00:00.000Z',
      [MAX_SOURCE_ROW_LIMIT]: 100,
    };
    const rows = await dbRunner.testQuery([sql, params.map((p: string) => placeholders[p] ?? p)]);
    expect(rows.map((row: any) => [row.regions__name, row.sales__count]).sort()).toEqual([
      ['North', '2'],
      ['South', '1'],
    ]);
  });

  it('a query without the segment that picks the join root reads the data source', async () => {
    const query = createQuery({ dimensions: ['stores.id'], order: [{ id: 'stores.id' }] });
    expect(query.preAggregations?.preAggregationsDescription()).toEqual([]);
    expect(await dbRunner.testQuery(query.buildSqlAndParams())).toHaveLength(3);
  });
});
