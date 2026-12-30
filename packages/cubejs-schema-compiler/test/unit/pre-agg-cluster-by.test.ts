import { PostgresQuery } from '../../src/adapter/PostgresQuery';
import { prepareJsCompiler, prepareYamlCompiler } from './PrepareCompiler';

/**
 * `cluster_by` puts members first in a rollup's table, which Cube Store sorts by its
 * columns in order. Without it, the columns keep the alphabetical order of their paths.
 */
const model = (preAggregations: string, extraOrders = '') => `
cubes:
  - name: orders
    sql: SELECT * FROM public.orders
    joins:
      - name: users
        sql: "{CUBE.user_id} = {users.id}"
        relationship: many_to_one
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: app_id
        sql: app_id
        type: string
      - name: org_id
        sql: org_id
        type: string
      - name: user_id
        sql: user_id
        type: number
      - name: status
        sql: status
        type: string
      - name: created_at
        sql: created_at
        type: time
    segments:
      - name: completed
        sql: "{CUBE}.status = 'completed'"
    measures:
      - name: count
        type: count
    pre_aggregations:
${preAggregations}
${extraOrders}

  - name: users
    sql: SELECT * FROM public.users
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: name
        sql: name
        type: string
`;

const rollup = (extra: string, dimensions = '[app_id, org_id, status]') => `
      - name: main
        type: rollup
        measures: [count]
        dimensions: ${dimensions}
        time_dimension: created_at
        granularity: day
        partition_granularity: month
${extra}`;

const ordersQuery = {
  measures: ['orders.count'],
  dimensions: ['orders.app_id', 'orders.org_id', 'orders.status'],
  timeDimensions: [{
    dimension: 'orders.created_at',
    granularity: 'day',
    dateRange: ['2026-01-01', '2026-01-31'],
  }],
  timezone: 'UTC',
};

// The column aliases of a SELECT, in order, up to its FROM
const selectedColumns = (sql: string) => {
  const select = sql.slice(sql.indexOf('SELECT'), sql.search(/\sFROM\s/)).trimEnd();
  return [...select.matchAll(/ "?([a-z_]+__[a-z_]+)"?(?:,|$)/g)].map(m => m[1]);
};

const compileYaml = async (content: string) => {
  const compilers = prepareYamlCompiler(content);
  await compilers.compile();
  return compilers;
};

const descriptionFor = async (content: string, query: any = ordersQuery) => {
  const compilers = await compileYaml(content);
  const sqlQuery = compilers.createQuery(PostgresQuery, query);
  const [description] = sqlQuery.preAggregations.preAggregationsDescription();
  return { compilers, sqlQuery, description };
};

describe('pre-aggregation cluster_by', () => {
  it('keeps the alphabetical column order without cluster_by', async () => {
    const { description } = await descriptionFor(model(rollup('', '[status, org_id, app_id]')));

    expect(selectedColumns(description.loadSql[0])).toEqual([
      'orders__app_id',
      'orders__org_id',
      'orders__status',
      'orders__created_at_day',
      'orders__count',
    ]);
  });

  it('builds the same load SQL without cluster_by as an equivalent model with one listing nothing new', async () => {
    // Listing the member that already sorts first leaves every column where it was
    const { description: without } = await descriptionFor(model(rollup('')));
    const { description: withFirst } = await descriptionFor(model(rollup('        cluster_by: [app_id]')));

    expect(withFirst.loadSql).toEqual(without.loadSql);
  });

  it('puts the cluster_by columns first, in the order listed', async () => {
    const { description } = await descriptionFor(model(rollup('        cluster_by: [status, org_id]')));

    expect(selectedColumns(description.loadSql[0])).toEqual([
      'orders__status',
      'orders__org_id',
      'orders__app_id',
      'orders__created_at_day',
      'orders__count',
    ]);
    // GROUP BY follows the select list by position
    expect(description.loadSql[0]).toMatch(/GROUP BY\s+1, 2, 3, 4/);
  });

  it('changes the load SQL, so a changed cluster_by rebuilds the rollup under the same table name', async () => {
    const { description: without } = await descriptionFor(model(rollup('')));
    const { description: clustered } = await descriptionFor(model(rollup('        cluster_by: [org_id]')));

    expect(clustered.loadSql[0]).not.toEqual(without.loadSql[0]);
    // The structure version is a hash of the load SQL, the table name is not versioned by it
    expect(clustered.tableName).toEqual(without.tableName);
  });

  it('orders the output column types the same way', async () => {
    const { description } = await descriptionFor(model(rollup(`        cluster_by: [org_id]
        output_column_types:
          - member: count
            type: integer
          - member: app_id
            type: text
          - member: org_id
            type: text
          - member: status
            type: text`)));

    expect(description.outputColumnTypes).toEqual([
      { name: 'orders__org_id', type: 'text' },
      { name: 'orders__app_id', type: 'text' },
      { name: 'orders__status', type: 'text' },
      { name: 'orders__created_at_day', type: 'TIMESTAMP' },
      { name: 'orders__count', type: 'integer' },
    ]);
    expect((description.outputColumnTypes as { name: string }[]).map(c => c.name)).toEqual(selectedColumns(description.loadSql[0]));
  });

  it('accepts a member of a joined cube', async () => {
    const { description } = await descriptionFor(
      model(rollup('        cluster_by: [users.name, org_id]', '[org_id, status, users.name]')),
      {
        ...ordersQuery,
        dimensions: ['orders.org_id', 'orders.status', 'users.name'],
      }
    );

    expect(selectedColumns(description.loadSql[0])).toEqual([
      'users__name',
      'orders__org_id',
      'orders__status',
      'orders__created_at_day',
      'orders__count',
    ]);
  });

  it('accepts a segment', async () => {
    const { description } = await descriptionFor(
      model(`
      - name: main
        type: rollup
        measures: [count]
        dimensions: [org_id, status]
        segments: [completed]
        time_dimension: created_at
        granularity: day
        cluster_by: [completed, org_id]`),
      {
        ...ordersQuery,
        dimensions: ['orders.org_id', 'orders.status'],
        segments: ['orders.completed'],
      }
    );

    expect(selectedColumns(description.loadSql[0])).toEqual([
      'orders__completed',
      'orders__org_id',
      'orders__status',
      'orders__created_at_day',
      'orders__count',
    ]);
  });

  it('accepts a single member without a list', async () => {
    const { description } = await descriptionFor(model(rollup('        cluster_by: org_id')));

    expect(selectedColumns(description.loadSql[0])[0]).toEqual('orders__org_id');
  });

  it.each(['clusterBy', 'cluster_by'])('works in a JavaScript model as %s', async (key) => {
    const compilers = prepareJsCompiler(`
      cube('orders', {
        sql: 'SELECT * FROM public.orders',
        dimensions: {
          id: { sql: 'id', type: 'number', primaryKey: true },
          app_id: { sql: 'app_id', type: 'string' },
          org_id: { sql: 'org_id', type: 'string' },
          created_at: { sql: 'created_at', type: 'time' },
        },
        measures: {
          count: { type: 'count' },
        },
        preAggregations: {
          main: {
            measures: [CUBE.count],
            dimensions: [CUBE.app_id, CUBE.org_id],
            timeDimension: CUBE.created_at,
            granularity: 'day',
            ${key}: [CUBE.org_id],
          },
        },
      });
    `);
    await compilers.compile();
    const query = compilers.createQuery(PostgresQuery, {
      ...ordersQuery,
      dimensions: ['orders.app_id', 'orders.org_id'],
    });
    const [description] = query.preAggregations.preAggregationsDescription();

    expect(selectedColumns(description.loadSql[0])).toEqual([
      'orders__org_id',
      'orders__app_id',
      'orders__created_at_day',
      'orders__count',
    ]);
  });

  it('still serves queries from the rollup, reading its columns by name', async () => {
    const { sqlQuery } = await descriptionFor(model(rollup('        cluster_by: [status, org_id]')));
    const [sql] = sqlQuery.buildSqlAndParams();

    expect(sql).toContain('orders_main');
    expect(sql).toMatch(/"orders__app_id" "orders__app_id"/);
    expect(sql).toMatch(/"orders__org_id" "orders__org_id"/);
    expect(sql).toMatch(/"orders__status" "orders__status"/);
  });

  it('selects the lambda source rows in the rollup\'s column order', async () => {
    const compilers = await compileYaml(model(`
      - name: lambda
        type: rollup_lambda
        union_with_source_data: true
        rollups: [main]
${rollup(`        cluster_by: [status, org_id]
        build_range_start:
          sql: SELECT DATE '2026-01-01'
        build_range_end:
          sql: SELECT CURRENT_DATE`)}`));
    const query = compilers.createQuery(PostgresQuery, ordersQuery);
    const [description] = query.preAggregations.preAggregationsDescription();
    const [lambdaQuery] = Object.values<any>(query.buildLambdaQuery());

    expect(description.preAggregationId).toEqual('orders.main');
    // The orchestrator unions these with the partitions using SELECT *, so the order must match
    expect(selectedColumns(lambdaQuery.sqlAndParams[0])).toEqual(selectedColumns(description.loadSql[0]));
    expect(selectedColumns(lambdaQuery.sqlAndParams[0])).toEqual([
      'orders__status',
      'orders__org_id',
      'orders__app_id',
      'orders__created_at_day',
      'orders__count',
    ]);
  });

  describe('validation', () => {
    const compileError = async (content: string): Promise<string> => {
      const compilers = prepareYamlCompiler(content);
      const error = await compilers.compile().then(() => null, (e: Error) => e);

      expect(error).not.toBeNull();

      return error!.message;
    };

    it('rejects a member that isn\'t a dimension or segment of the rollup', async () => {
      const message = await compileError(model(rollup('        cluster_by: [user_id]')));
      expect(message).toContain(
        'Pre-aggregation \'orders.main\' lists \'orders.user_id\' in cluster_by, but it isn\'t one of the pre-aggregation\'s dimensions or segments'
      );
    });

    it('rejects the time dimension', async () => {
      const message = await compileError(model(rollup('        cluster_by: [created_at]')));
      expect(message).toContain('lists \'orders.created_at\' in cluster_by');
    });

    it('rejects a member listed twice', async () => {
      const message = await compileError(model(rollup('        cluster_by: [org_id, org_id]')));
      expect(message).toContain('lists \'orders.org_id\' more than once in cluster_by');
    });

    it('rejects an empty list', async () => {
      const message = await compileError(model(rollup('        cluster_by: []')));
      expect(message).toContain('has an empty cluster_by');
    });

    it('rejects cluster_by with unique_key_columns', async () => {
      const message = await compileError(model(rollup(`        cluster_by: [org_id]
        unique_key_columns: [org_id]`)));
      expect(message).toContain('sets both cluster_by and unique_key_columns');
    });

    it('rejects cluster_by on a pre-aggregation that isn\'t a rollup', async () => {
      const message = await compileError(model(`
      - name: original
        type: original_sql
        cluster_by: [org_id]`));
      expect(message).toMatch(/clusterBy|cluster_by/);
    });
  });
});
