import { MysqlQuery } from '../../src/adapter/MysqlQuery';
import { PostgresQuery } from '../../src/adapter/PostgresQuery';
import { SqliteQuery } from '../../src/adapter/SqliteQuery';
import { prepareYamlCompiler } from './PrepareCompiler';

describe.each([true, false])('Date range end, Tesseract: %s', (useNativeSqlPlanner) => {
  const compilers = prepareYamlCompiler(`
cubes:
  - name: payments
    sql_table: payments
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: paid_at
        sql: paid_at
        type: time
      - name: paid_on
        sql: paid_on
        type: time
        field_type: string
    measures:
      - name: count
        type: count

  - name: payments_rollup
    extends: payments
    pre_aggregations:
      - name: main
        measures:
          - count
        time_dimension: paid_at
        granularity: day
        partition_granularity: month
`);

  const query = (Query: any, dateRange: [string, string], options = {}) => new Query(compilers, {
    measures: ['payments.count'],
    timeDimensions: [{ dimension: 'payments.paid_at', dateRange }],
    timezone: 'UTC',
    useNativeSqlPlanner,
    ...options,
  });

  beforeAll(async () => {
    await compilers.compiler.compile();
  });

  it('keeps the format of the dialect', () => {
    const [sql, params] = query(MysqlQuery, ['2024-03-01', '2024-03-31']).buildSqlAndParams();
    expect(sql).toMatch(/paid_at < TIMESTAMP/);
    expect(params).toEqual(['2024-03-01T00:00:00.000', '2024-04-01T00:00:00.000']);
  });

  // Midnight on 2024-03-31 doesn't exist in Beirut. The end stays one millisecond after the last
  // one of the range, wherever the conversion to UTC puts it.
  it('is one millisecond after the last one of the range at a DST change', () => {
    const lastMs = new PostgresQuery(compilers, { timezone: 'Asia/Beirut' }).inDbTimeZone('2024-03-30T23:59:59.999');
    const [, params] = query(PostgresQuery, ['2024-03-01', '2024-03-30'], { timezone: 'Asia/Beirut' }).buildSqlAndParams();
    expect(Date.parse(params[1])).toEqual(Date.parse(lastMs!) + 1);
  });

  // As text, `2024-04-01` is less than `2024-04-01T00:00:00.000`, so an exclusive end would add a day
  it('stays inclusive in a dialect that compares dates as text', () => {
    const [sql, params] = query(SqliteQuery, ['2024-03-01', '2024-03-31']).buildSqlAndParams();
    expect(sql).toMatch(/paid_at <= strftime/);
    expect(params[1]).toEqual('2024-03-31T23:59:59.999Z');
  });

  it('stays inclusive at the end of the year 9999', () => {
    const [sql, params] = query(PostgresQuery, ['2024-03-01', '9999-12-31']).buildSqlAndParams();
    expect(sql).toMatch(/paid_at <= \$2/);
    expect(params[1]).toEqual('9999-12-31T23:59:59.999Z');
  });

  it('stays inclusive in a dimension with dates as text', () => {
    const [sql, params] = query(PostgresQuery, ['2024-03-01', '2024-03-31'], {
      timeDimensions: [{ dimension: 'payments.paid_on', dateRange: ['2024-03-01', '2024-03-31'] }],
    }).buildSqlAndParams();
    expect(sql).toMatch(/paid_on <= \$2/);
    expect(params[1]).toEqual('2024-03-31T23:59:59.999Z');
  });

  // The bounds of a partition are a part of the structure version of its table
  it('stays inclusive in the SQL that builds a partition', () => {
    const [description]: any[] = query(PostgresQuery, ['2024-03-01', '2024-03-31'], {
      measures: ['payments_rollup.count'],
      timeDimensions: [{ dimension: 'payments_rollup.paid_at', granularity: 'day', dateRange: ['2024-03-01', '2024-03-31'] }],
      preAggregationsSchema: '',
    }).preAggregations.preAggregationsDescription();
    const [sql, params] = description.loadSql;
    expect(sql).toMatch(/paid_at <= \$2::timestamptz/);
    expect(params).toEqual(['__FROM_PARTITION_RANGE', '__TO_PARTITION_RANGE']);
    expect(description.matchedTimeDimensionDateRange).toEqual(['2024-03-01T00:00:00.000', '2024-03-31T23:59:59.999']);
  });
});
