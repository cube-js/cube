import { getEnv } from '@cubejs-backend/shared';
import { PostgresQuery } from '../../../src/adapter';
import { prepareYamlCompiler } from '../../unit/PrepareCompiler';
import { dbRunner } from './PostgresDBRunner';

// A query reads the table of an `original_sql` pre-aggregation under the name Cube gives it once
// it's built, so each one the SQL reads has to be in the query's pre-aggregation list.
describe('original_sql pre-aggregations a query reads', () => {
  jest.setTimeout(200000);

  // Only Tesseract supports calendar cubes and measures of several facts
  const itTesseract = getEnv('nativeSqlPlanner') ? it : it.skip;

  // Retail months start on 2024-03-03 and 2024-04-07. The order of 2024-04-03 belongs to the first one.
  // language=YAML
  const compilers = prepareYamlCompiler(`
cubes:
  - name: calendar
    calendar: true
    sql: >
      SELECT (DATE '2024-03-03' + gs.n)::timestamp AS date,
             (CASE WHEN gs.n < 35 THEN DATE '2024-03-03' ELSE DATE '2024-04-07' END)::timestamp AS month_begin
      FROM generate_series(0, 62) AS gs(n)
    dimensions:
      - name: date
        sql: date
        type: time
        primary_key: true
        granularities:
          - name: month
            sql: "{CUBE}.month_begin"
    pre_aggregations:
      - name: cal_main
        type: original_sql
        external: false

  - name: orders
    sql: >
      SELECT 1 AS id, 1 AS city_id, 10 AS amount, '2024-04-03'::timestamp AS created_at UNION ALL
      SELECT 2 AS id, 1 AS city_id, 100 AS amount, '2024-04-07'::timestamp AS created_at UNION ALL
      SELECT 3 AS id, 2 AS city_id, 1000 AS amount, '2024-04-21'::timestamp AS created_at
    joins:
      - name: calendar
        sql: "{CUBE}.created_at = {calendar.date}"
        relationship: many_to_one
      - name: cities
        sql: "{CUBE}.city_id = {cities.id}"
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
      - name: mtd
        sql: amount
        type: sum
        rolling_window:
          type: to_date
          granularity: month
    pre_aggregations:
      - name: orders_main
        type: original_sql
        external: false
      - name: by_day
        measures:
          - mtd
        time_dimension: calendar.date
        granularity: day
        external: false
      - name: by_city
        measures:
          - total
          - shipments.count
        dimensions:
          - cities.id
        external: false
        use_original_sql_pre_aggregations: true

  - name: shipments
    sql: >
      SELECT 1 AS id, 1 AS city_id UNION ALL
      SELECT 2 AS id, 2 AS city_id UNION ALL
      SELECT 3 AS id, 2 AS city_id
    joins:
      - name: cities
        sql: "{CUBE}.city_id = {cities.id}"
        relationship: many_to_one
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
    measures:
      - name: count
        type: count

  - name: cities
    sql: SELECT 1 AS id, 'Oslo' AS name UNION ALL SELECT 2 AS id, 'Rome' AS name
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: name
        sql: name
        type: string
    pre_aggregations:
      - name: cities_main
        type: original_sql
        external: false
`);

  beforeAll(() => compilers.compile());

  const createQuery = (options: Record<string, unknown>) => compilers.createQuery(PostgresQuery, {
    timezone: 'UTC',
    preAggregationsSchema: '',
    ...options,
  });

  const listedIds = (query: PostgresQuery) => query.preAggregations!.preAggregationsDescription()
    .map(p => p.preAggregationId);

  const monthToDate = {
    measures: ['orders.mtd'],
    timeDimensions: [{ dimension: 'calendar.date', granularity: 'day', dateRange: ['2024-04-20', '2024-04-22'] }],
    order: [{ id: 'calendar.date' }],
  };

  itTesseract('lists the calendar\'s next to the rollup that serves the measure', async () => {
    const query = createQuery(monthToDate);
    const [sql] = query.buildSqlAndParams();

    expect(sql).toContain('orders_by_day');
    expect(sql).toContain('calendar_cal_main');
    expect(sql).not.toContain('orders_orders_main');
    // The rollup is last: the orchestrator resolves the query's build range params from the last one
    expect(listedIds(query)).toEqual(['calendar.cal_main', 'orders.by_day']);

    expect(await dbRunner.evaluateQueryWithPreAggregations(createQuery(monthToDate))).toEqual([
      { calendar__date_day: '2024-04-20T00:00:00.000Z', orders__mtd: '100' },
      { calendar__date_day: '2024-04-21T00:00:00.000Z', orders__mtd: '1100' },
      { calendar__date_day: '2024-04-22T00:00:00.000Z', orders__mtd: '1100' },
    ]);
  });

  itTesseract('lists the same ones when only the pre-aggregations are requested', () => {
    // `preAggregationsDescription` without a build matches the rollup on its own
    expect(listedIds(createQuery(monthToDate))).toEqual(['calendar.cal_main', 'orders.by_day']);
  });

  itTesseract('lists only the rollup when it is requested to be built', () => {
    expect(listedIds(createQuery({
      measures: ['orders.mtd'],
      timeDimensions: [{ dimension: 'calendar.date', granularity: 'day' }],
      preAggregationId: 'orders.by_day',
    }))).toEqual(['orders.by_day']);
  });

  itTesseract('lists those of a query over several facts', async () => {
    const severalFacts = {
      measures: ['orders.total', 'shipments.count'],
      dimensions: ['cities.name'],
      order: [{ id: 'cities.name' }],
    };
    const query = createQuery(severalFacts);
    const [sql] = query.buildSqlAndParams();

    expect(sql).toContain('orders_orders_main');
    expect(sql).toContain('cities_cities_main');
    expect(listedIds(query).sort()).toEqual(['cities.cities_main', 'orders.orders_main']);

    expect(await dbRunner.evaluateQueryWithPreAggregations(createQuery(severalFacts))).toEqual([
      { cities__name: 'Oslo', orders__total: '110', shipments__count: '1' },
      { cities__name: 'Rome', orders__total: '1000', shipments__count: '2' },
    ]);
  });

  itTesseract('lists those a rollup over several facts is built from', async () => {
    const byCity = {
      measures: ['orders.total', 'shipments.count'],
      dimensions: ['cities.id'],
      order: [{ id: 'cities.id' }],
    };
    const query = createQuery(byCity);
    const [sql] = query.buildSqlAndParams();

    expect(sql).toContain('orders_by_city');
    expect(listedIds(query)).toEqual(['cities.cities_main', 'orders.orders_main', 'orders.by_city']);
    // The build reads the same tables when the refresh worker requests the rollup
    expect(listedIds(createQuery({ ...byCity, preAggregationId: 'orders.by_city' })))
      .toEqual(['cities.cities_main', 'orders.orders_main', 'orders.by_city']);

    expect(await dbRunner.evaluateQueryWithPreAggregations(createQuery(byCity))).toEqual([
      { cities__id: 1, orders__total: '110', shipments__count: '1' },
      { cities__id: 2, orders__total: '1000', shipments__count: '2' },
    ]);
  });

  describe('partitioned', () => {
    // language=YAML
    const partitioned = prepareYamlCompiler(`
cubes:
  - name: days
    # Without FILTER_PARAMS, each partition would hold every row
    sql: >
      SELECT date FROM (
        SELECT ('2024-03-01'::timestamp + n * interval '1 day') AS date FROM generate_series(0, 60) AS n
      ) AS all_days WHERE {FILTER_PARAMS.days.date.filter('date')}
    dimensions:
      - name: date
        sql: date
        type: time
        primary_key: true
    pre_aggregations:
      - name: days_main
        type: original_sql
        external: false
        time_dimension: date
        partition_granularity: month

  - name: sales
    sql: >
      SELECT 1 AS id, 10 AS amount, '2024-03-10'::timestamp AS created_at UNION ALL
      SELECT 2 AS id, 100 AS amount, '2024-04-10'::timestamp AS created_at
    joins:
      - name: days
        sql: "{CUBE}.created_at = {days.date}"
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
        sql: "{total}"
        type: number
        multi_stage: true
        time_shift:
          - interval: 1 month
            type: prior

  - name: visits
    sql: SELECT 1 AS id, '2024-04-10'::timestamp AS created_at
    joins:
      - name: days
        sql: "{CUBE}.created_at = {days.date}"
        relationship: many_to_one
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
    measures:
      - name: count
        type: count
`);

    beforeAll(() => partitioned.compile());

    itTesseract('loads the partitions a time shift reads outside the query\'s date range', async () => {
      const query = partitioned.createQuery(PostgresQuery, {
        measures: ['sales.total_prior_month', 'visits.count'],
        timeDimensions: [{ dimension: 'days.date', granularity: 'month', dateRange: ['2024-04-01', '2024-04-30'] }],
        timezone: 'UTC',
        preAggregationsSchema: '',
      });

      expect(await dbRunner.evaluateQueryWithPreAggregations(query)).toEqual([
        { days__date_month: '2024-04-01T00:00:00.000Z', sales__total_prior_month: '10', visits__count: '1' },
      ]);
    });
  });
});
