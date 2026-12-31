import { prepareCompiler as originalPrepareCompiler } from '@cubejs-backend/schema-compiler';

const DremioQuery = require('../../../driver/DremioQuery');

const prepareCompiler = (content: string) => originalPrepareCompiler({
  localPath: () => __dirname,
  dataSchemaFiles: () => Promise.resolve([{ fileName: 'main.js', content }]),
}, { adapter: 'postgres' });

const MODEL = `
  cube('orders', {
    sql_table: 'orders',

    measures: {
      count: {
        type: 'count',
      },
      count_rolling_week: {
        type: 'count',
        rolling_window: {
          trailing: '7 day',
        },
      },
      count_previous_day: {
        type: 'number',
        sql: \`\${count}\`,
        multi_stage: true,
        time_shift: [{
          time_dimension: created_at,
          interval: '1 day',
          type: 'prior',
        }],
      },
    },

    dimensions: {
      id: {
        sql: 'id',
        type: 'number',
        primary_key: true,
      },
      created_at: {
        sql: 'created_at',
        type: 'time',
      },
    },
  });
`;

// Dremio has no quarter or week intervals, so these render as months and days.
const INTERVALS: [string, string][] = [
  ['2 year', 'CAST(2 as INTERVAL YEAR)'],
  ['2 quarter', 'CAST(6 as INTERVAL MONTH)'],
  ['2 month', 'CAST(2 as INTERVAL MONTH)'],
  ['2 week', 'CAST(14 as INTERVAL DAY)'],
  ['2 day', 'CAST(2 as INTERVAL DAY)'],
  ['2 hour', 'CAST(2 as INTERVAL HOUR)'],
  ['2 minute', 'CAST(2 as INTERVAL MINUTE)'],
  ['2 second', 'CAST(2 as INTERVAL SECOND)'],
];

describe('DremioQuery intervals', () => {
  // Building a query loads the native planner, which on a cold run - the unit job
  // starts one right after installing - takes longer than jest's default budget.
  jest.setTimeout(60 * 1000);

  const compilers = prepareCompiler(MODEL);

  beforeAll(() => compilers.compile());

  const createQuery = (measure: string) => compilers.createQuery(DremioQuery, {
    measures: [measure],
    timeDimensions: [{
      dimension: 'orders.created_at',
      granularity: 'day',
      dateRange: ['2024-01-01', '2024-01-31'],
    }],
    timezone: 'UTC',
    useNativeSqlPlanner: true,
  });

  it.each(INTERVALS)('renders %s', (interval, expected) => {
    const query = createQuery('orders.count');

    expect(query.addInterval('d', interval)).toEqual(`DATE_ADD(d, ${expected})`);
    expect(query.subtractInterval('d', interval)).toEqual(`DATE_SUB(d, ${expected})`);
  });

  it('builds a rolling window in days', () => {
    const [sql] = createQuery('orders.count_rolling_week').buildSqlAndParams();

    expect(sql).toMatch(/DATE_SUB\([^()]+, CAST\(7 as INTERVAL DAY\)\)/);
  });

  it('builds a time shift in days', () => {
    const [sql] = createQuery('orders.count_previous_day').buildSqlAndParams();

    expect(sql).toContain('DATE_ADD("orders".created_at, CAST(1 as INTERVAL DAY))');
  });
});
