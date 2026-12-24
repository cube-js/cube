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

  - name: calendar
    sql: >
      SELECT * FROM (
        SELECT d::timestamp AS dt_ts, to_char(d, 'YYYY') AS period_year, 'paid' AS order_status
        FROM generate_series(DATE '2025-01-01', DATE '2026-12-31', interval '1 day') d
      ) AS dates
      WHERE {FILTER_PARAMS.calendar.fy.year.filter('period_year')}
        AND {FILTER_PARAMS.orders.status.filter('order_status')}
    joins:
      - name: periods
        alias: fy
        relationship: many_to_one
        sql: "{CUBE}.period_year = {fy.year}"
      - name: orders
        relationship: one_to_many
        sql: "{CUBE}.dt_ts = {orders.ordered_at}"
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
          1 AS user_id, 'ann' AS manager_name, 'paid' AS status UNION ALL
        SELECT 2, TIMESTAMP '2025-03-01', 2, 'desk', 2, 'bob', 'open'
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
      - name: status
        sql: status
        type: string
      - name: ordered_at
        sql: ordered_at
        type: time
    measures:
      - name: count
        type: count

  - name: ghosty
    sql: SELECT * FROM (SELECT 1 AS id) AS t WHERE {FILTER_PARAMS.ghost.status.filter('id')}
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
    measures:
      - name: count
        type: count

  - name: from_alias
    sql: SELECT * FROM (SELECT 1 AS id) AS t WHERE {FILTER_PARAMS.order_calendar.fy.year.filter('id')}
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
      expect(scan).not.toMatch(/order_status = /);
    });

    // A two-part path names the query member, wherever the sql sits.
    it('binds a two-part path inside an instance to the query member', async () => {
      const sql = await buildSql({
        measures: ['orders.count'],
        dimensions: ['orders.order_calendar.dt_ts'],
        filters: [{ member: 'orders.status', operator: 'equals', values: ['paid'] }],
      });
      const scan = scanOf(sql, 'orders__order_calendar');

      expect(scan).toMatch(/\(order_status = \$\d\)/);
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

    // A two-part path naming no cube matches no filter; only a path with steps
    // is checked.
    it('leaves a two-part path naming no cube open', async () => {
      const sql = await buildSql({ measures: ['ghosty.count'] });

      expect(sql).toMatch(/WHERE 1\s*=\s*1/);
    });

    // A path with steps starts at a cube: a join alias is reached from its cube.
    it('rejects a path with steps that starts at a join alias', async () => {
      await expect(buildSql({ measures: ['from_alias.count'] }))
        .rejects.toThrow('`order_calendar` is not a cube');
    });

    it('rejects a path through a join the cube does not have', async () => {
      await expect(buildSql({ measures: ['typo.count'] }))
        .rejects.toThrow('`cancel_calender` is not a join of cube `typo`');
    });
  } else {
    test.skip('FILTER_PARAMS paths inside cube instances', () => { expect(1).toBe(1); });
  }
});

// A view's shared `day` is remapped per branch onto a calendar reached by a
// different join map: two aliases of one fact, an alias of another fact and a
// plain join of a third. A filter on `day` must reach each branch's binding.
describe('FILTER_PARAMS on a shared dimension remapped per branch', () => {
  jest.setTimeout(200000);

  const compilers = prepareYamlCompiler(`
cubes:
  - name: calendar
    sql: >
      SELECT d::timestamp AS date
      FROM generate_series(DATE '2025-01-01', DATE '2026-12-31', interval '1 day') d
    dimensions:
      - name: date
        sql: date
        type: time
        primary_key: true

  - name: subscriptions
    sql: >
      SELECT * FROM (VALUES
        (1, TIMESTAMP '2025-12-20', TIMESTAMP '2026-01-10'),
        (2, TIMESTAMP '2026-01-05', TIMESTAMP '2026-03-01'),
        (3, TIMESTAMP '2026-01-20', TIMESTAMP '2026-01-25'),
        (4, TIMESTAMP '2025-06-01', TIMESTAMP '2025-07-01')
      ) AS s(id, purchase_date, cancel_date)
      WHERE {FILTER_PARAMS.subscriptions.purchase_calendar.date.filter('purchase_date')}
        AND {FILTER_PARAMS.subscriptions.cancel_calendar.date.filter('cancel_date')}
    joins:
      - name: calendar
        alias: purchase_calendar
        relationship: many_to_one
        sql: "{CUBE}.purchase_date = {purchase_calendar.date}"
      - name: calendar
        alias: cancel_calendar
        relationship: many_to_one
        sql: "{CUBE}.cancel_date = {cancel_calendar.date}"
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
    measures:
      - name: count
        type: count

  - name: payments
    sql: >
      SELECT * FROM (VALUES
        (1, TIMESTAMP '2026-01-03'),
        (2, TIMESTAMP '2026-01-15'),
        (3, TIMESTAMP '2026-01-28'),
        (4, TIMESTAMP '2025-12-31')
      ) AS p(id, paid_at)
      WHERE {FILTER_PARAMS.payments.paid_calendar.date.filter('paid_at')}
    joins:
      - name: calendar
        alias: paid_calendar
        relationship: many_to_one
        sql: "{CUBE}.paid_at = {paid_calendar.date}"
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
      SELECT * FROM (VALUES
        (1, TIMESTAMP '2026-01-09'),
        (2, TIMESTAMP '2026-04-01')
      ) AS r(id, refunded_at)
      WHERE {FILTER_PARAMS.calendar.date.filter('refunded_at')}
    joins:
      - name: calendar
        relationship: many_to_one
        sql: "{CUBE}.refunded_at = {calendar.date}"
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
    measures:
      - name: count
        type: count

views:
  - name: activity
    dimensions:
      - name: day
        shared: true
    cubes:
      - join_path: subscriptions
        alias: purchased
        prefix: true
        includes:
          - count
        dimension_remap:
          day: subscriptions.purchase_calendar.date
      - join_path: subscriptions
        alias: cancelled
        prefix: true
        includes:
          - count
        dimension_remap:
          day: subscriptions.cancel_calendar.date
      - join_path: payments
        prefix: true
        includes:
          - count
        dimension_remap:
          day: payments.paid_calendar.date
      - join_path: refunds
        prefix: true
        includes:
          - count
        dimension_remap:
          day: refunds.calendar.date
`);

  const allBranches = [
    'activity.purchased_count',
    'activity.cancelled_count',
    'activity.payments_count',
    'activity.refunds_count',
  ];

  const january = ['2026-01-01', '2026-01-31'];

  const buildSql = async (query: any) => {
    await compilers.compile();
    return compilers.createQuery(PostgresQuery, { timezone: 'UTC', ...query }).buildSqlAndParams()[0];
  };

  // The WHERE of each scan of a fact's `sql`, in query order.
  const bindingsOf = (sql: string, table: string, columns: string) => [
    ...sql.matchAll(new RegExp(`AS \\w\\(${columns}\\)\\s+WHERE ([^]*?)\\)\\s+AS "${table}"`, 'g')),
  ].map((m) => m[1].replace(/\s+/g, ' ').trim());

  const pushed = (column: string) => new RegExp(`\\(${column} >= \\$\\d+::timestamptz AND ${column} <= \\$\\d+::timestamptz\\)`);

  const expectSubscriptionBranches = (sql: string) => {
    const scans = bindingsOf(sql, 'subscriptions', 'id, purchase_date, cancel_date');
    expect(scans).toHaveLength(2);
    const purchased = scans.find((w) => pushed('purchase_date').test(w));
    const cancelled = scans.find((w) => pushed('cancel_date').test(w));
    expect(purchased).toMatch(/AND 1 = 1$/);
    expect(cancelled).toMatch(/^1 = 1 AND/);
  };

  const expectSingleScan = (sql: string, table: string, columns: string, column: string) => {
    const scans = bindingsOf(sql, table, columns);
    expect(scans).toHaveLength(1);
    expect(scans[0]).toMatch(pushed(column));
  };

  if (getEnv('nativeSqlPlanner')) {
    it('pushes a date range on the shared day into every branch\'s binding', async () => {
      const sql = await buildSql({
        measures: allBranches,
        timeDimensions: [{ dimension: 'activity.day', dateRange: january }],
      });

      expectSubscriptionBranches(sql);
      expectSingleScan(sql, 'payments', 'id, paid_at', 'paid_at');
      expectSingleScan(sql, 'refunds', 'id, refunded_at', 'refunded_at');
    });

    it('pushes a filter on the shared day into every branch\'s binding', async () => {
      const sql = await buildSql({
        measures: allBranches,
        filters: [{ member: 'activity.day', operator: 'inDateRange', values: january }],
      });

      expectSubscriptionBranches(sql);
      expectSingleScan(sql, 'payments', 'id, paid_at', 'paid_at');
      expectSingleScan(sql, 'refunds', 'id, refunded_at', 'refunded_at');
    });

    it('pushes one alias branch into its own binding only', async () => {
      const sql = await buildSql({
        measures: ['activity.cancelled_count'],
        filters: [{ member: 'activity.day', operator: 'inDateRange', values: january }],
      });

      const scans = bindingsOf(sql, 'subscriptions', 'id, purchase_date, cancel_date');
      expect(scans).toHaveLength(1);
      expect(scans[0]).toMatch(/^1 = 1 AND/);
      expect(scans[0]).toMatch(pushed('cancel_date'));
    });

    // Purchased in January: 2 and 3. Cancelled in January: 1 and 3. A branch
    // bound to the other role would count only 3.
    it('counts every branch in January', async () => dbRunner.runQueryTest({
      measures: allBranches,
      timeDimensions: [{ dimension: 'activity.day', dateRange: january }],
      timezone: 'UTC',
    }, [{
      activity__purchased_count: '2',
      activity__cancelled_count: '2',
      activity__payments_count: '3',
      activity__refunds_count: '1',
    }], compilers));

    it('counts every branch by day in January', async () => dbRunner.runQueryTest({
      measures: ['activity.purchased_count', 'activity.cancelled_count'],
      timeDimensions: [{ dimension: 'activity.day', granularity: 'day', dateRange: january }],
      order: [{ id: 'activity.day' }],
      timezone: 'UTC',
    }, [
      { activity__day_day: '2026-01-05T00:00:00.000Z', activity__purchased_count: '1', activity__cancelled_count: null },
      { activity__day_day: '2026-01-10T00:00:00.000Z', activity__purchased_count: null, activity__cancelled_count: '1' },
      { activity__day_day: '2026-01-20T00:00:00.000Z', activity__purchased_count: '1', activity__cancelled_count: null },
      { activity__day_day: '2026-01-25T00:00:00.000Z', activity__purchased_count: null, activity__cancelled_count: '1' },
    ], compilers));
  } else {
    test.skip('FILTER_PARAMS on a shared dimension remapped per branch', () => { expect(1).toBe(1); });
  }
});

// The roles' bindings in one FILTER_GROUP: a filter tree over both roles is
// restated as a whole, and a shared dimension remapped per branch reaches its
// own role inside the group.
describe('FILTER_GROUP over join alias bindings', () => {
  jest.setTimeout(200000);

  const compilers = prepareYamlCompiler(`
cubes:
  - name: calendar
    sql: >
      SELECT d::timestamp AS date
      FROM generate_series(DATE '2025-01-01', DATE '2026-12-31', interval '1 day') d
    dimensions:
      - name: date
        sql: date
        type: time
        primary_key: true

  - name: subscriptions
    sql: >
      SELECT * FROM (VALUES
        (1, TIMESTAMP '2025-12-20', TIMESTAMP '2026-01-10'),
        (2, TIMESTAMP '2026-01-05', TIMESTAMP '2026-03-01'),
        (3, TIMESTAMP '2026-01-20', TIMESTAMP '2026-01-25'),
        (4, TIMESTAMP '2025-06-01', TIMESTAMP '2025-07-01')
      ) AS s(id, purchase_date, cancel_date)
      WHERE {FILTER_GROUP(
        FILTER_PARAMS.subscriptions.purchase_calendar.date.filter('purchase_date'),
        FILTER_PARAMS.subscriptions.cancel_calendar.date.filter('cancel_date')
      )}
    joins:
      - name: calendar
        alias: purchase_calendar
        relationship: many_to_one
        sql: "{CUBE}.purchase_date = {purchase_calendar.date}"
      - name: calendar
        alias: cancel_calendar
        relationship: many_to_one
        sql: "{CUBE}.cancel_date = {cancel_calendar.date}"
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
    measures:
      - name: count
        type: count

views:
  - name: activity
    dimensions:
      - name: day
        shared: true
    cubes:
      - join_path: subscriptions
        alias: purchased
        prefix: true
        includes:
          - count
        dimension_remap:
          day: subscriptions.purchase_calendar.date
      - join_path: subscriptions
        alias: cancelled
        prefix: true
        includes:
          - count
        dimension_remap:
          day: subscriptions.cancel_calendar.date
`);

  const january = ['2026-01-01', '2026-01-31'];
  const inJanuary = (member: string) => ({ member, operator: 'inDateRange', values: january });
  const purchasedInJanuary = inJanuary('subscriptions.purchase_calendar.date');
  const cancelledInJanuary = inJanuary('subscriptions.cancel_calendar.date');

  const buildSql = async (query: any) => {
    await compilers.compile();
    return compilers.createQuery(PostgresQuery, { timezone: 'UTC', ...query }).buildSqlAndParams()[0];
  };

  // The WHERE of each scan of the fact's `sql`, in query order.
  const groupsOf = (sql: string) => [
    ...sql.matchAll(/AS s\(id, purchase_date, cancel_date\)\s+WHERE ([^]*?)\)\s+AS "subscriptions"/g),
  ].map((m) => m[1].replace(/\s+/g, ' ').trim());

  const range = (column: string) => `\\(${column} >= \\$\\d+::timestamptz AND ${column} <= \\$\\d+::timestamptz\\)`;

  if (getEnv('nativeSqlPlanner')) {
    it('restates a filter on one role only', async () => {
      const groups = groupsOf(await buildSql({
        measures: ['subscriptions.count'],
        filters: [cancelledInJanuary],
      }));

      expect(groups).toHaveLength(1);
      expect(groups[0]).toMatch(new RegExp(`^${range('cancel_date')}$`));
    });

    it('restates an or over both roles', async () => {
      const groups = groupsOf(await buildSql({
        measures: ['subscriptions.count'],
        filters: [{ or: [purchasedInJanuary, cancelledInJanuary] }],
      }));

      expect(groups).toHaveLength(1);
      expect(groups[0]).toMatch(new RegExp(`^\\(${range('purchase_date')} OR ${range('cancel_date')}\\)$`));
    });

    it('restates the shared dimension of each branch on its own role', async () => {
      const groups = groupsOf(await buildSql({
        measures: ['activity.purchased_count', 'activity.cancelled_count'],
        filters: [inJanuary('activity.day')],
      }));

      expect(groups).toHaveLength(2);
      expect(groups.filter((g) => new RegExp(`^${range('purchase_date')}$`).test(g))).toHaveLength(1);
      expect(groups.filter((g) => new RegExp(`^${range('cancel_date')}$`).test(g))).toHaveLength(1);
    });

    // Purchased in January: 2 and 3. Cancelled in January: 1 and 3.
    it('counts subscriptions purchased or cancelled in January', async () => dbRunner.runQueryTest({
      measures: ['subscriptions.count'],
      filters: [{ or: [purchasedInJanuary, cancelledInJanuary] }],
      timezone: 'UTC',
    }, [{ subscriptions__count: '3' }], compilers));

    it('counts subscriptions purchased and cancelled in January', async () => dbRunner.runQueryTest({
      measures: ['subscriptions.count'],
      filters: [purchasedInJanuary, cancelledInJanuary],
      timezone: 'UTC',
    }, [{ subscriptions__count: '1' }], compilers));

    it('counts each branch of the shared dimension in January', async () => dbRunner.runQueryTest({
      measures: ['activity.purchased_count', 'activity.cancelled_count'],
      filters: [inJanuary('activity.day')],
      timezone: 'UTC',
    }, [{ activity__purchased_count: '2', activity__cancelled_count: '2' }], compilers));
  } else {
    test.skip('FILTER_GROUP over join alias bindings', () => { expect(1).toBe(1); });
  }
});

describe('FILTER_PARAMS paths with steps without Tesseract', () => {
  const compilers = prepareYamlCompiler(`
cubes:
  - name: products
    sql: SELECT 1 AS id, 'apple' AS name
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: name
        sql: name
        type: string

  - name: orders
    sql: >
      SELECT 1 AS id, 1 AS product_id
      WHERE {FILTER_PARAMS.orders.products.name.filter('product_id::text')}
    joins:
      - name: products
        relationship: many_to_one
        sql: "{CUBE}.product_id = {products.id}"
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
    measures:
      - name: count
        type: count
`);

  if (getEnv('nativeSqlPlanner')) {
    test.skip('FILTER_PARAMS paths with steps without Tesseract', () => { expect(1).toBe(1); });
  } else {
    it('keeps a path with steps an error', async () => {
      await compilers.compile();
      const query = compilers.createQuery(PostgresQuery, { timezone: 'UTC', measures: ['orders.count'] });
      expect(() => query.buildSqlAndParams()).toThrow("reading 'filter'");
    });
  }
});
