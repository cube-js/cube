import { PostgresQuery } from '../../../src/adapter/PostgresQuery';
import { prepareYamlCompiler } from '../../unit/PrepareCompiler';
import { dbRunner } from './PostgresDBRunner';

// https://github.com/cube-js/cube/issues/9549
//
// A multi-stage measure with `time_shift: 1 year` queried by `week` buckets the
// shifted rows as `date_trunc('week', date + interval '1 year')`: it shifts each
// raw timestamp and then truncates it, instead of shifting the already truncated
// week bucket. Week grids of consecutive years don't align, so one prior-year
// week ends up split across two current-year weeks, and each current-year week
// gets a blend of two prior-year weeks. Year, quarter and month buckets are not
// affected because their boundaries survive a 1 year shift.
//
// The test only asserts that each prior-year weekly value is the revenue of a
// whole prior-year week, whichever week it maps to.
// A `52 week` shift keeps the week grid and gives whole weeks.
describe('Issue 9549: multi-stage time_shift with week granularity', () => {
  jest.setTimeout(200000);

  // 100 per day in the week of 2023-12-25 (700 in total),
  // 1 per day in the week of 2024-01-01 (7 in total).
  const compilers = prepareYamlCompiler(`
cubes:
  - name: sales
    sql: >
      SELECT d::TIMESTAMP AS date, CASE WHEN d < '2024-01-01' THEN 100 ELSE 1 END AS revenue
      FROM generate_series('2023-12-25'::date, '2024-01-07'::date, interval '1 day') d

    dimensions:
      - name: date
        sql: date
        type: time

    measures:
      - name: revenue
        sql: revenue
        type: sum

      - name: revenue_prior_year
        multi_stage: true
        sql: "{revenue}"
        type: number
        time_shift:
          - time_dimension: date
            interval: 1 year
            type: prior
`);

  async function weekly(measure: string, dateRange: [string, string]) {
    const query = compilers.createQuery(PostgresQuery, {
      measures: [measure],
      timeDimensions: [{ dimension: 'sales.date', granularity: 'week', dateRange }],
      order: [{ id: 'sales.date' }],
      timezone: 'UTC',
    });
    const res: any = await dbRunner.testQuery(query.buildSqlAndParams());
    const column = measure.replace('.', '__');
    return res.map((row: any) => row[column]).filter((v: string | null) => v !== null);
  }

  beforeAll(async () => {
    await compilers.compile();
  });

  it('prior-year weekly revenue is the revenue of whole prior-year weeks', async () => {
    const priorYearWeeks = await weekly('sales.revenue', ['2023-12-18', '2024-01-14']);
    expect(priorYearWeeks).toEqual(['700', '7']);

    const shifted = await weekly('sales.revenue_prior_year', ['2024-12-16', '2025-01-12']);
    expect(shifted.length).toBeGreaterThan(0);
    // Values that are not the revenue of any whole prior-year week
    expect(shifted.filter((v: string) => !priorYearWeeks.includes(v))).toEqual([]);
  });
});
