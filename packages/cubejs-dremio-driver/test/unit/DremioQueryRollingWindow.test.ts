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
      count_rolling_week: {
        type: 'count',
        rolling_window: {
          trailing: '1 week',
        },
      },
      count_month_to_date: {
        type: 'count',
        rolling_window: {
          type: 'to_date',
          granularity: 'month',
        },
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

const TIME_SERIES = [
  'SELECT TO_TIMESTAMP(dates.f, \'YYYY-MM-DD"T"HH24:MI:SS.FFF\') date_from,',
  'TO_TIMESTAMP(dates.t, \'YYYY-MM-DD"T"HH24:MI:SS.FFF\') date_to FROM (',
  'select \'2024-01-01T00:00:00.000\' f, \'2024-01-01T23:59:59.999\' t UNION ALL',
  'select \'2024-01-02T00:00:00.000\' f, \'2024-01-02T23:59:59.999\' t',
  ') AS dates',
].join(' ');

describe('DremioQuery rolling windows', () => {
  // Building a query loads the native planner, which on a cold run - the unit job
  // starts one right after installing - takes longer than jest's default budget.
  jest.setTimeout(60 * 1000);

  const compilers = prepareCompiler(MODEL);

  beforeAll(() => compilers.compile());

  it.each(['count_rolling_week', 'count_month_to_date'])('renders the time series without Postgres casts for %s', (measure) => {
    const query = compilers.createQuery(DremioQuery, {
      measures: [`orders.${measure}`],
      timeDimensions: [{
        dimension: 'orders.created_at',
        granularity: 'day',
        dateRange: ['2024-01-01', '2024-01-02'],
      }],
      timezone: 'UTC',
      useNativeSqlPlanner: true,
    });

    const [sql] = query.buildSqlAndParams();

    expect(sql.replace(/\s+/g, ' ')).toContain(TIME_SERIES);
    expect(sql).not.toContain('::');
  });
});
