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
