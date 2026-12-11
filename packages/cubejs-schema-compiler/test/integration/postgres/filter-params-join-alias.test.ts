import { getEnv } from '@cubejs-backend/shared';
import { PostgresQuery } from '../../../src/adapter/PostgresQuery';
import { prepareYamlCompiler } from '../../unit/PrepareCompiler';
import { dbRunner } from './PostgresDBRunner';

// A fact joins one calendar twice, once per date role, under join aliases.
// FILTER_PARAMS names a role by the member's path through its alias, so a
// filter on that role is restated on the role's own date inside the fact scan.
describe('FILTER_PARAMS on a join alias', () => {
  jest.setTimeout(200000);

  const compilers = prepareYamlCompiler(`
cubes:
  - name: calendar
    sql: >
      SELECT d::timestamp AS dt_ts, to_char(d, 'YYYY') AS dt_year
      FROM generate_series(DATE '2025-01-01', DATE '2026-12-31', interval '1 day') d
    dimensions:
      - name: dt_ts
        sql: dt_ts
        type: time
        primary_key: true
      - name: dt_year
        sql: dt_year
        type: string

  - name: subscriptions
    sql: >
      SELECT * FROM (
        SELECT 1 AS id, TIMESTAMP '2025-03-10' AS purchase_date, TIMESTAMP '2026-02-05' AS cancel_date UNION ALL
        SELECT 2, TIMESTAMP '2025-06-01', TIMESTAMP '2025-09-01' UNION ALL
        SELECT 3, TIMESTAMP '2026-01-15', TIMESTAMP '2026-02-20'
      ) AS s
      WHERE {FILTER_PARAMS.subscriptions.purchase_calendar.dt_year.filter("to_char(purchase_date, 'YYYY')")}
        AND {FILTER_PARAMS.subscriptions.cancel_calendar.dt_year.filter("to_char(cancel_date, 'YYYY')")}
        AND {FILTER_PARAMS.subscriptions.cancel_calendar.dt_ts.filter('cancel_date')}
    joins:
      - name: calendar
        alias: purchase_calendar
        relationship: many_to_one
        sql: "{CUBE}.purchase_date = {purchase_calendar.dt_ts}"
      - name: calendar
        alias: cancel_calendar
        relationship: many_to_one
        sql: "{CUBE}.cancel_date = {cancel_calendar.dt_ts}"
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
    measures:
      - name: count
        type: count

  - name: refunds
    sql: >
      SELECT * FROM (
        SELECT 1 AS id, TIMESTAMP '2025-11-03' AS refunded_at UNION ALL
        SELECT 2, TIMESTAMP '2026-04-12'
      ) AS r
      WHERE {FILTER_PARAMS.refund_calendar.dt_year.filter("to_char(refunded_at, 'YYYY')")}
        AND {FILTER_PARAMS.calendar.dt_year.filter("to_char(refunded_at, 'MM')")}
    joins:
      - name: calendar
        alias: refund_calendar
        relationship: many_to_one
        sql: "{CUBE}.refunded_at = {refund_calendar.dt_ts}"
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
    measures:
      - name: count
        type: count

views:
  - name: biz
    dimensions:
      - name: year
        shared: true
    cubes:
      - join_path: subscriptions
        alias: cancels
        prefix: true
        includes:
          - count
        dimension_remap:
          year: subscriptions.cancel_calendar.dt_year

  - name: ledger
    cubes:
      - join_path: subscriptions
        includes:
          - count
      - join_path: subscriptions.cancel_calendar
        prefix: true
        includes:
          - dt_year

  - name: refund_ledger
    cubes:
      - join_path: refunds
        includes:
          - count
      - join_path: refunds.refund_calendar
        prefix: true
        includes:
          - dt_year
`);

  // The fact's `sql` is a subquery aliased as the cube, so everything before
  // that alias is what the pushdown produced.
  const factSql = (sql: string) => {
    const alias = sql.indexOf('AS "subscriptions"');
    expect(alias).toBeGreaterThan(-1);
    return sql.slice(0, alias);
  };

  const buildSql = async (query: any) => {
    await compilers.compile();
    return compilers.createQuery(PostgresQuery, { timezone: 'UTC', ...query }).buildSqlAndParams()[0];
  };

  const yearFilter = (member: string) => ({
    filters: [{ member, operator: 'equals', values: ['2026'] }],
  });

  // Either planner evaluates a cube's sql naming its own join alias when the
  // query filters something else.
  it('runs a query on a cube whose sql names its own join alias', async () => dbRunner.runQueryTest({
    measures: ['refunds.count'],
    filters: [{ member: 'refunds.id', operator: 'equals', values: ['2'] }],
    timezone: 'UTC',
  }, [
    { refunds__count: '1' },
  ], compilers));

  if (getEnv('nativeSqlPlanner')) {
    it('pushes a filter on one role into that role\'s binding only', async () => {
      const sql = factSql(await buildSql({
        measures: ['subscriptions.count'],
        ...yearFilter('subscriptions.cancel_calendar.dt_year'),
      }));

      expect(sql).toMatch(/\(to_char\(cancel_date, 'YYYY'\) = \$\d\)/);
      expect(sql).not.toMatch(/to_char\(purchase_date/);
    });

    it('pushes the other role\'s filter into its own binding', async () => {
      const sql = factSql(await buildSql({
        measures: ['subscriptions.count'],
        ...yearFilter('subscriptions.purchase_calendar.dt_year'),
      }));

      expect(sql).toMatch(/\(to_char\(purchase_date, 'YYYY'\) = \$\d\)/);
      expect(sql).not.toMatch(/to_char\(cancel_date/);
    });

    it('pushes a date range on a role\'s time dimension', async () => {
      const sql = factSql(await buildSql({
        measures: ['subscriptions.count'],
        timeDimensions: [{
          dimension: 'subscriptions.cancel_calendar.dt_ts',
          dateRange: ['2026-01-01', '2026-12-31'],
        }],
      }));

      expect(sql).toMatch(/cancel_date >= \$\d/);
    });

    it('pushes a filter on a view member included from the role', async () => {
      const sql = factSql(await buildSql({
        measures: ['ledger.count'],
        ...yearFilter('ledger.cancel_calendar_dt_year'),
      }));

      expect(sql).toMatch(/\(to_char\(cancel_date, 'YYYY'\) = \$\d\)/);
    });

    it('pushes a filter on a shared dimension remapped to the role', async () => {
      const sql = factSql(await buildSql({
        measures: ['biz.cancels_count'],
        ...yearFilter('biz.year'),
      }));

      expect(sql).toMatch(/\(to_char\(cancel_date, 'YYYY'\) = \$\d\)/);
    });

    // Inside a cube's `sql` a path may start at the cube's own join alias. The
    // calendar cube itself is not that role, so its binding stays open.
    it('pushes a filter into a binding named from the cube\'s own join alias', async () => {
      const sql = await buildSql({
        measures: ['refunds.count'],
        ...yearFilter('refunds.refund_calendar.dt_year'),
      });
      const scan = sql.slice(0, sql.indexOf('AS "refunds"'));

      expect(scan).toMatch(/\(to_char\(refunded_at, 'YYYY'\) = \$\d\)/);
      expect(scan).not.toMatch(/to_char\(refunded_at, 'MM'\)/);
    });

    it('pushes a filter on a view member into a binding named from the alias', async () => {
      const sql = await buildSql({
        measures: ['refund_ledger.count'],
        ...yearFilter('refund_ledger.refund_calendar_dt_year'),
      });

      expect(sql.slice(0, sql.indexOf('AS "refunds"'))).toMatch(/\(to_char\(refunded_at, 'YYYY'\) = \$\d\)/);
    });

    it('counts refunds in 2026 through the cube\'s own join alias', async () => dbRunner.runQueryTest({
      measures: ['refund_ledger.count'],
      ...yearFilter('refund_ledger.refund_calendar_dt_year'),
      timezone: 'UTC',
    }, [
      { refund_ledger__count: '1' },
    ], compilers));

    it('counts subscriptions cancelled in 2026', async () => dbRunner.runQueryTest({
      measures: ['subscriptions.count'],
      ...yearFilter('subscriptions.cancel_calendar.dt_year'),
      timezone: 'UTC',
    }, [
      { subscriptions__count: '2' },
    ], compilers));

    it('counts subscriptions purchased in 2026', async () => dbRunner.runQueryTest({
      measures: ['subscriptions.count'],
      ...yearFilter('subscriptions.purchase_calendar.dt_year'),
      timezone: 'UTC',
    }, [
      { subscriptions__count: '1' },
    ], compilers));
  } else {
    test.skip('FILTER_PARAMS on a join alias', () => { expect(1).toBe(1); });
  }
});

// FILTER_PARAMS in the sql of a cube reached through an alias.
describe('FILTER_PARAMS paths inside cube instances', () => {
  jest.setTimeout(200000);

  const compilers = prepareYamlCompiler(`
cubes:
  - name: periods
    sql: SELECT '2026' AS year
    dimensions:
      - name: year
        sql: year
        type: string
        primary_key: true

  - name: fiscal
    sql: SELECT '2026' AS year
    dimensions:
      - name: year
        sql: year
        type: string
        primary_key: true

  - name: calendar
    sql: >
      SELECT * FROM (
        SELECT d::timestamp AS dt_ts, to_char(d, 'YYYY') AS period_year, to_char(d, 'YYYY') AS fiscal_year
        FROM generate_series(DATE '2025-01-01', DATE '2026-12-31', interval '1 day') d
      ) AS dates
      WHERE {FILTER_PARAMS.calendar.fy.year.filter('period_year')}
        AND {FILTER_PARAMS.fiscal.year.filter('fiscal_year')}
    joins:
      - name: periods
        alias: fy
        relationship: many_to_one
        sql: "{CUBE}.period_year = {fy.year}"
      - name: fiscal
        relationship: many_to_one
        sql: "{CUBE}.fiscal_year = {fiscal.year}"
    dimensions:
      - name: dt_ts
        sql: dt_ts
        type: time
        primary_key: true

  - name: products
    sql: SELECT 1 AS id, 'lamp' AS name UNION ALL SELECT 2, 'desk'
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: name
        sql: name
        type: string

  - name: people
    sql: SELECT 1 AS id, 'ann' AS name UNION ALL SELECT 2, 'bob'
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: name
        sql: name
        type: string

  - name: users
    sql: SELECT 1 AS id, 1 AS manager_id UNION ALL SELECT 2, 2
    joins:
      - name: people
        alias: manager
        relationship: many_to_one
        sql: "{CUBE}.manager_id = {manager.id}"
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true

  - name: orders
    sql: >
      SELECT * FROM (
        SELECT 1 AS id, TIMESTAMP '2026-03-01' AS ordered_at, 1 AS product_id, 'lamp' AS product_name,
          1 AS user_id, 'ann' AS manager_name UNION ALL
        SELECT 2, TIMESTAMP '2025-03-01', 2, 'desk', 2, 'bob'
      ) AS o
      WHERE {FILTER_PARAMS.orders.products.name.filter('product_name')}
        AND {FILTER_PARAMS.orders.users.manager.name.filter('manager_name')}
    joins:
      - name: products
        relationship: many_to_one
        sql: "{CUBE}.product_id = {products.id}"
      - name: users
        relationship: many_to_one
        sql: "{CUBE}.user_id = {users.id}"
      - name: calendar
        alias: order_calendar
        relationship: many_to_one
        sql: "{CUBE}.ordered_at = {order_calendar.dt_ts}"
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
    measures:
      - name: count
        type: count

  - name: stray
    sql: SELECT * FROM (SELECT 1 AS id) AS t WHERE {FILTER_PARAMS.order_calendar.dt_ts.filter('id')}
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
    measures:
      - name: count
        type: count

  - name: typo
    sql: SELECT * FROM (SELECT 1 AS id) AS t WHERE {FILTER_PARAMS.typo.cancel_calender.dt_ts.filter('id')}
    joins:
      - name: calendar
        alias: cancel_calendar
        relationship: many_to_one
        sql: "{CUBE}.id = 1"
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
    measures:
      - name: count
        type: count
`);

  const buildSql = async (query: any) => {
    await compilers.compile();
    return compilers.createQuery(PostgresQuery, { timezone: 'UTC', ...query }).buildSqlAndParams()[0];
  };

  const scanOf = (sql: string, alias: string) => {
    const end = sql.indexOf(`AS "${alias}"`);
    expect(end).toBeGreaterThan(-1);
    return sql.slice(sql.lastIndexOf('SELECT * FROM (', end), end);
  };

  const yearFilter = (member: string) => ({
    filters: [{ member, operator: 'equals', values: ['2026'] }],
  });

  if (getEnv('nativeSqlPlanner')) {
    it('binds a path from the instance\'s own cube name', async () => {
      const sql = await buildSql({
        measures: ['orders.count'],
        ...yearFilter('orders.order_calendar.fy.year'),
      });
      const scan = scanOf(sql, 'orders__order_calendar');

      expect(scan).toMatch(/\(period_year = \$\d\)/);
      expect(scan).not.toMatch(/fiscal_year = /);
    });

    it('binds a plain join of the instance\'s cube', async () => {
      const sql = await buildSql({
        measures: ['orders.count'],
        ...yearFilter('orders.order_calendar.fiscal.year'),
      });
      const scan = scanOf(sql, 'orders__order_calendar');

      expect(scan).toMatch(/\(fiscal_year = \$\d\)/);
      expect(scan).not.toMatch(/period_year = /);
    });

    it('counts orders in the 2026 period through the instance binding', async () => dbRunner.runQueryTest({
      measures: ['orders.count'],
      ...yearFilter('orders.order_calendar.fy.year'),
      timezone: 'UTC',
    }, [
      { orders__count: '1' },
    ], compilers));

    // At the root a plain join keeps naming its cube, as member references do.
    it('binds a plain join of a root cube by its cube', async () => {
      const sql = await buildSql({
        measures: ['orders.count'],
        filters: [{ member: 'products.name', operator: 'equals', values: ['lamp'] }],
      });
      const scan = scanOf(sql, 'orders');

      expect(scan).toMatch(/\(product_name = \$\d\)/);
      expect(scan).not.toMatch(/manager_name = /);
    });

    it('binds an alias behind a plain join of a root cube', async () => {
      const sql = await buildSql({
        measures: ['orders.count'],
        filters: [{ member: 'users.manager.name', operator: 'equals', values: ['bob'] }],
      });
      const scan = scanOf(sql, 'orders');

      expect(scan).toMatch(/\(manager_name = \$\d\)/);
      expect(scan).not.toMatch(/product_name = /);
    });

    it('counts orders managed by bob through the pushed-down binding', async () => dbRunner.runQueryTest({
      measures: ['orders.count'],
      filters: [{ member: 'users.manager.name', operator: 'equals', values: ['bob'] }],
      timezone: 'UTC',
    }, [
      { orders__count: '1' },
    ], compilers));

    it('rejects a path from a join alias of another cube', async () => {
      await expect(buildSql({ measures: ['stray.count'] }))
        .rejects.toThrow('`order_calendar` is neither a cube nor a join of cube `stray`');
    });

    it('rejects a path through a join the cube does not have', async () => {
      await expect(buildSql({ measures: ['typo.count'] }))
        .rejects.toThrow('`cancel_calender` is not a join of cube `typo`');
    });
  } else {
    test.skip('FILTER_PARAMS paths inside cube instances', () => { expect(1).toBe(1); });
  }
});
