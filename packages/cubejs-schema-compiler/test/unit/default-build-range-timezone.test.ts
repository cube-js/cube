import { AthenaQuery } from '../../src/adapter/AthenaQuery';
import { BaseQuery } from '../../src/adapter/BaseQuery';
import { BigqueryQuery } from '../../src/adapter/BigqueryQuery';
import { ClickHouseQuery } from '../../src/adapter/ClickHouseQuery';
import { MssqlQuery } from '../../src/adapter/MssqlQuery';
import { MysqlQuery } from '../../src/adapter/MysqlQuery';
import { PostgresQuery } from '../../src/adapter/PostgresQuery';
import { PrestodbQuery } from '../../src/adapter/PrestodbQuery';
import { SnowflakeQuery } from '../../src/adapter/SnowflakeQuery';
import { SqliteQuery } from '../../src/adapter/SqliteQuery';
import { TrinoQuery } from '../../src/adapter/TrinoQuery';
import { prepareJsCompiler } from './PrepareCompiler';

const compilers = prepareJsCompiler(`
  cube('payments', {
    sql: \`SELECT * FROM payments\`,

    joins: {
      orders: {
        relationship: 'many_to_one',
        sql: \`\${CUBE}.order_id = \${orders}.id\`,
      },
    },

    measures: {
      total: { sql: 'amount', type: 'sum' },
    },

    dimensions: {
      id: { sql: 'id', type: 'number', primary_key: true },
      paidAt: { sql: 'paid_at', type: 'time' },
      orderedAt: { sql: \`\${orders.createdAt}\`, type: 'time' },
      paidAtLocal: { sql: \`\${SQL_UTILS.convertTz('paid_at')}\`, type: 'time' },
    },

    pre_aggregations: {
      byPaidAt: {
        measures: [total],
        time_dimension: paidAt,
        granularity: 'day',
        partition_granularity: 'month',
      },
      byOrderedAt: {
        measures: [total],
        time_dimension: orderedAt,
        granularity: 'day',
        partition_granularity: 'month',
      },
      byPaidAtLocal: {
        measures: [total],
        time_dimension: paidAtLocal,
        granularity: 'day',
        partition_granularity: 'month',
      },
    },
  });

  cube('orders', {
    sql: \`SELECT * FROM orders\`,

    dimensions: {
      id: { sql: 'id', type: 'number', primary_key: true },
      createdAt: { sql: 'created_at', type: 'time' },
    },
  });

  cube('archivedPayments', {
    sql: \`SELECT * FROM payments\`,
    data_source: 'archive',

    measures: {
      total: { sql: 'amount', type: 'sum' },
    },

    dimensions: {
      paidAt: { sql: 'paid_at', type: 'time' },
    },

    pre_aggregations: {
      archivedByPaidAt: {
        measures: [total],
        time_dimension: paidAt,
        granularity: 'day',
        partition_granularity: 'month',
      },
    },
  });
`);

const buildRangeSql = (QueryClass: typeof BaseQuery, name: string, timezone: string): string[] => {
  const query = compilers.createQuery(QueryClass, { measures: ['payments.total'], timezone });
  const { preAggregation } = compilers.cubeEvaluator.scheduledPreAggregations()
    .find(({ preAggregationName }) => preAggregationName === name)!;

  return query.preAggregationStartEndQueries('payments', preAggregation).map(([sql]) => sql as string);
};

describe('default build range of a pre-aggregation', () => {
  beforeAll(() => compilers.compile());

  // The query orchestrator reads the range as UTC and converts it to the time zone of the query
  describe.each([
    AthenaQuery, BigqueryQuery, ClickHouseQuery, MssqlQuery, MysqlQuery, PostgresQuery, PrestodbQuery, SnowflakeQuery,
    SqliteQuery, TrinoQuery,
  ].map(QueryClass => ({ name: QueryClass.name, QueryClass })))('$name', ({ QueryClass }) => {
    it.each(['byPaidAt', 'byOrderedAt'])('is in UTC in every time zone: %s', (name) => {
      const utc = buildRangeSql(QueryClass, name, 'UTC');

      expect(utc).toHaveLength(2);
      expect(buildRangeSql(QueryClass, name, 'America/New_York')).toEqual(utc);
      expect(buildRangeSql(QueryClass, name, 'Asia/Tokyo')).toEqual(utc);
    });
  });

  it('uses the time zone settings of the data source of the cube', () => {
    process.env.CUBEJS_DATASOURCES = 'default,archive';
    process.env.CUBEJS_DB_MYSQL_USE_NAMED_TIMEZONES = 'true';
    process.env.CUBEJS_DS_ARCHIVE_DB_MYSQL_USE_NAMED_TIMEZONES = 'false';

    try {
      const query = compilers.createQuery(MysqlQuery, {
        measures: ['archivedPayments.total'],
        timezone: 'America/New_York',
      });
      const { preAggregation } = compilers.cubeEvaluator.scheduledPreAggregations()
        .find(({ cube }) => cube === 'archivedPayments')!;
      const [[start]] = query.preAggregationStartEndQueries('archivedPayments', preAggregation);

      expect(start).toContain('@@session.time_zone, \'+00:00\')');
    } finally {
      delete process.env.CUBEJS_DATASOURCES;
      delete process.env.CUBEJS_DB_MYSQL_USE_NAMED_TIMEZONES;
      delete process.env.CUBEJS_DS_ARCHIVE_DB_MYSQL_USE_NAMED_TIMEZONES;
    }
  });

  it('keeps the conversion that gives the result its type', () => {
    expect(buildRangeSql(PostgresQuery, 'byPaidAt', 'America/New_York')).toEqual([
      expect.stringMatching(/^select min\(\(.*paid_at::timestamptz AT TIME ZONE 'UTC'\)\) from /),
      expect.stringMatching(/^select max\(\(.*paid_at::timestamptz AT TIME ZONE 'UTC'\)\) from /),
    ]);
  });

  it('keeps the time zone of the query in the SQL of the time dimension', () => {
    const [start] = buildRangeSql(PostgresQuery, 'byPaidAtLocal', 'America/New_York');

    expect(start).toContain('(paid_at::timestamptz AT TIME ZONE \'America/New_York\')::timestamptz AT TIME ZONE \'UTC\'');
  });
});
