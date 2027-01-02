import fs from 'fs';
import path from 'path';
import { FROM_PARTITION_RANGE, MAX_SOURCE_ROW_LIMIT } from '@cubejs-backend/shared';
import { Compilers } from '../../src/compiler/PrepareCompiler';
import { prepareJsCompiler, prepareYamlCompiler } from './PrepareCompiler';
import { createECommerceSchema, createSchemaYaml } from './utils';
import { CubeStoreQuery, MysqlQuery, PostgresQuery, queryClass, QueryFactory } from '../../src';
import { RedshiftQuery } from '../../src/adapter/RedshiftQuery';
import {
  FullPreAggregationDescription,
  PreAggregationForQuery,
  PreAggregations,
  PreAggregationUsageInfo,
} from '../../src/adapter/PreAggregations';

class OpenedPreAggregations extends PreAggregations {
  public declare preAggregationMatch: PreAggregationForQuery | null | undefined;

  public declare preAggregationUsageInfos: PreAggregationUsageInfo[] | undefined;

  public static mergeDescriptionsByTable(descriptions: FullPreAggregationDescription[]): FullPreAggregationDescription[] {
    return super.mergeDescriptionsByTable(descriptions);
  }
}

class OpenedPostgresQuery extends PostgresQuery {
  public declare preAggregations: OpenedPreAggregations;

  public newPreAggregations() {
    return new OpenedPreAggregations(this, this.options.historyQueries || [], this.options.cubeLatticeCache);
  }
}

describe('pre-aggregations', () => {
  it('rollupJoin scheduledRefresh', async () => {
    process.env.CUBEJS_SCHEDULED_REFRESH_DEFAULT = 'true';
    const compilers = prepareJsCompiler(
      `
        cube(\`Users\`, {
          sql: \`SELECT * FROM public.users\`,

          preAggregations: {
            usersRollup: {
              dimensions: [CUBE.id],
            },
          },

          measures: {
            count: {
              type: \`count\`,
            },
          },

          dimensions: {
            id: {
              sql: \`id\`,
              type: \`string\`,
              primaryKey: true,
            },

            name: {
              sql: \`name\`,
              type: \`string\`,
            },
          },
        });

        cube('Orders', {
          sql: \`SELECT * FROM orders\`,

          preAggregations: {
            ordersRollup: {
              measures: [CUBE.count],
              dimensions: [CUBE.status],
            },
            // Here we add a new pre-aggregation of type \`rollupJoin\`
            ordersRollupJoin: {
              type: \`rollupJoin\`,
              measures: [CUBE.count],
              dimensions: [Users.name],
              rollups: [Users.usersRollup, CUBE.ordersRollup],
            },
          },

          joins: {
            Users: {
              relationship: \`belongsTo\`,
              sql: \`\${CUBE.userId} = \${Users.id}\`,
            },
          },

          measures: {
            count: {
              type: \`count\`,
            },
          },

          dimensions: {
            id: {
              sql: \`id\`,
              type: \`number\`,
              primaryKey: true,
            },
            userId: {
              sql: \`user_id\`,
              type: \`number\`,
            },
            status: {
              sql: \`status\`,
              type: \`string\`,
            },
          },
        });
      `
    );

    await compilers.compile();

    expect(compilers.cubeEvaluator.cubeFromPath('Users').preAggregations.usersRollup.scheduledRefresh).toEqual(true);
    expect(compilers.cubeEvaluator.cubeFromPath('Orders').preAggregations.ordersRollup.scheduledRefresh).toEqual(true);
    expect(compilers.cubeEvaluator.cubeFromPath('Orders').preAggregations.ordersRollupJoin.scheduledRefresh).toEqual(undefined);
  });

  it('query rollupLambda', async () => {
    const compilers = prepareJsCompiler(
      `
        cube(\`Users\`, {
          sql: \`SELECT * FROM public.users\`,

          preAggregations: {
            usersRollup: {
              dimensions: [CUBE.id],
            },
          },

          measures: {
            count: {
              type: \`count\`,
            },
          },

          dimensions: {
            id: {
              sql: \`id\`,
              type: \`string\`,
              primaryKey: true,
            },

            name: {
              sql: \`name\`,
              type: \`string\`,
            },
          },
        });

        cube('Orders', {
          sql: \`SELECT * FROM orders\`,

          preAggregations: {
            ordersRollupLambda: {
              type: \`rollupLambda\`,
              rollups: [simple1, simple2],
            },
            simple1: {
              measures: [CUBE.count],
              dimensions: [CUBE.status, Users.name],
              timeDimension: CUBE.created_at,
              granularity: 'day',
              partitionGranularity: 'day',
              buildRangeStart: {
                sql: \`SELECT NOW() - INTERVAL '1000 day'\`,
              },
              buildRangeEnd: {
                sql: \`SELECT NOW()\`
              },
            },
            simple2: {
              measures: [CUBE.count],
              dimensions: [CUBE.status, Users.name],
              timeDimension: CUBE.created_at,
              granularity: 'day',
              partitionGranularity: 'day',
              buildRangeStart: {
                sql: \`SELECT NOW() - INTERVAL '1000 day'\`,
              },
              buildRangeEnd: {
                sql: \`SELECT NOW()\`
              },
            },
          },

          joins: {
            Users: {
              relationship: \`belongsTo\`,
              sql: \`\${CUBE.userId} = \${Users.id}\`,
            },
          },

          measures: {
            count: {
              type: \`count\`,
            },
          },

          dimensions: {
            id: {
              sql: \`id\`,
              type: \`number\`,
              primaryKey: true,
            },
            userId: {
              sql: \`user_id\`,
              type: \`number\`,
            },
            status: {
              sql: \`status\`,
              type: \`string\`,
            },
            created_at: {
              sql: \`created_at\`,
              type: \`time\`,
            },
          },
        });
      `
    );

    await compilers.compile();

    const query = compilers.createQuery(PostgresQuery, {
      measures: [
        'Orders.count'
      ],
    });

    const queryAndParams = query.buildSqlAndParams();
    console.log(queryAndParams);
    expect(queryAndParams[0].includes('undefined')).toBeFalsy();
    expect(queryAndParams[0].includes('"orders__status" "orders__status"')).toBeTruthy();
    expect(queryAndParams[0].includes('"users__name" "users__name"')).toBeTruthy();
    expect(queryAndParams[0].includes('"orders__created_at_day" "orders__created_at_day"')).toBeTruthy();
    expect(queryAndParams[0].includes('"orders__count" "orders__count"')).toBeTruthy();
    expect(queryAndParams[0].includes('UNION ALL')).toBeTruthy();

    const preAggregationsDescription: any = query.preAggregations?.preAggregationsDescription();
    console.log(JSON.stringify(preAggregationsDescription, null, 2));

    expect(preAggregationsDescription.length).toEqual(2);
    expect(preAggregationsDescription[0].preAggregationId).toEqual('Orders.simple1');
    expect(preAggregationsDescription[1].preAggregationId).toEqual('Orders.simple2');
  });

  // The SQL API asks for output aliases through `memberToAlias`. A rollup table was built
  // by a query asking for none, so its columns keep their own names: the aliases apply
  // to the query's output only, never to the columns it reads from the rollup.
  it.each([
    ['tesseract', true],
    ['legacy planner', false],
  ])('rollup query with memberToAlias reads rollup columns by their own names (%s)', async (_, useNativeSqlPlanner) => {
    const compilers = prepareJsCompiler(
      `
        cube('Orders', {
          sql: 'SELECT * FROM orders',

          preAggregations: {
            main: {
              measures: [CUBE.count],
              dimensions: [CUBE.status],
            },
          },

          measures: {
            count: {
              type: 'count',
            },
          },

          dimensions: {
            id: {
              sql: 'id',
              type: 'number',
              primaryKey: true,
            },
            status: {
              sql: 'status',
              type: 'string',
            },
          },
        });
      `
    );

    await compilers.compile();

    const query = compilers.createQuery(PostgresQuery, {
      measures: ['Orders.count'],
      dimensions: ['Orders.status'],
      memberToAlias: {
        'Orders.status': 'status',
        'Orders.count': 'cnt',
      },
      useNativeSqlPlanner,
    });

    const [sql] = query.buildSqlAndParams();
    expect(sql).toContain('orders_main');
    expect(sql).toMatch(/"orders__status"[^,]* "status"/);
    expect(sql).toMatch(/sum\("[^"]*orders__count"\) "cnt"/);
    expect(sql).not.toMatch(/sum\("cnt"\)/);
  });

  // @link https://github.com/cube-js/cube/issues/11682
  describe('rollupLambda unionWithSourceData source query', () => {
    const compileEvents = () => prepareJsCompiler(
      `
        cube('Events', {
          sql: \`SELECT * FROM public.events\`,

          preAggregations: {
            eventsLambda: {
              type: \`rollupLambda\`,
              unionWithSourceData: true,
              rollups: [CUBE.eventsRollup],
            },
            eventsRollup: {
              measures: [CUBE.count],
              timeDimension: CUBE.ts,
              granularity: \`day\`,
              partitionGranularity: \`month\`,
              buildRangeStart: {
                sql: \`SELECT DATE '2024-01-01'\`,
              },
              buildRangeEnd: {
                sql: \`SELECT CURRENT_DATE\`,
              },
            },
          },

          measures: {
            count: {
              type: \`count\`,
            },
          },

          dimensions: {
            id: {
              sql: \`id\`,
              type: \`number\`,
              primaryKey: true,
            },
            ts: {
              sql: \`ts\`,
              type: \`time\`,
            },
          },
        });
      `
    );

    const lambdaQueryFor = async (timeDimensions: any[], timezone: string = 'UTC') => {
      const compilers = compileEvents();
      await compilers.compile();

      const query = compilers.createQuery(PostgresQuery, {
        measures: ['Events.count'],
        timeDimensions,
        timezone,
      });

      const lambdaQueries: any = query.buildLambdaQuery();
      const [lambdaQuery] = Object.values<any>(lambdaQueries);
      expect(lambdaQuery).toBeDefined();

      return lambdaQuery;
    };

    it('is bounded by the requested date range', async () => {
      const { sqlAndParams: [lambdaSql, lambdaParams] } = await lambdaQueryFor([{
        dimension: 'Events.ts',
        dateRange: ['2024-02-01', '2024-02-29'],
      }]);

      expect(lambdaParams).toContain(FROM_PARTITION_RANGE);
      expect(lambdaParams).toContain('2024-02-29T23:59:59.999Z');
      expect(lambdaParams).toContain('2024-02-01T00:00:00.000Z');
      expect(lambdaSql).toMatch(/<=/);
    });

    it('converts the bound out of the query timezone', async () => {
      const { sqlAndParams: [, lambdaParams] } = await lambdaQueryFor([{
        dimension: 'Events.ts',
        dateRange: ['2024-02-01', '2024-02-29'],
      }], 'America/Los_Angeles');

      // matchedTimeDimensionDateRange is local and offset-free, so an unconverted bound would
      // cut the source query off 8 hours early. February is still PST, DST starts March 10.
      expect(lambdaParams).toContain('2024-03-01T07:59:59.999Z');
      expect(lambdaParams).toContain('2024-02-01T08:00:00.000Z');
    });

    it('stays unbounded above without a requested date range', async () => {
      const { sqlAndParams: [lambdaSql, lambdaParams] } = await lambdaQueryFor([{
        dimension: 'Events.ts',
        granularity: 'day',
      }]);

      // With lambda-view we observe all 'fresh' data, with no partition/buildRange limit.
      expect(lambdaParams).toEqual([FROM_PARTITION_RANGE, MAX_SOURCE_ROW_LIMIT]);
      expect(lambdaSql).not.toMatch(/<=/);
    });

    it('exposes the source bound for the orchestrator to skip on', async () => {
      const { sourceDateRange } = await lambdaQueryFor([{
        dimension: 'Events.ts',
        dateRange: ['2024-02-01', '2024-02-29'],
      }]);

      expect(sourceDateRange).toEqual(['2024-02-01T00:00:00.000', '2024-02-29T23:59:59.999']);
    });

    describe('lambdaSourceDateRange', () => {
      const requestedRange = [{
        dimension: 'Events.ts',
        dateRange: ['2024-02-01', '2024-02-29'],
      }];
      const requestedBounds = ['2024-02-01T00:00:00.000', '2024-02-29T23:59:59.999'];

      const usageInfo = (overrides: any = {}) => ({
        cubeName: 'Events',
        preAggregationName: 'eventsLambda',
        external: true,
        usages: {},
        ...overrides,
      });

      const sourceDateRangeFor = async (timeDimensions: any[], usageInfos?: any[]) => {
        const compilers = compileEvents();
        await compilers.compile();

        const query = compilers.createQuery(OpenedPostgresQuery, {
          measures: ['Events.count'],
          timeDimensions,
          timezone: 'UTC',
        });

        const { preAggregations } = query;
        const rollupLambda: any = preAggregations.findPreAggregationForQuery();
        expect(rollupLambda).toBeDefined();
        const [lambdaPreAgg] = rollupLambda.referencedPreAggregations.slice(-1);

        // findPreAggregationForQuery() fills these on the native path, so override afterwards.
        if (usageInfos) {
          preAggregations.preAggregationUsageInfos = usageInfos;
        }

        return preAggregations.lambdaSourceDateRange(lambdaPreAgg, rollupLambda);
      };

      it('is the requested range when the query has no usages', async () => {
        expect(await sourceDateRangeFor(requestedRange)).toEqual(requestedBounds);
      });

      it('is undefined when nothing bounds the request', async () => {
        expect(await sourceDateRangeFor([{ dimension: 'Events.ts', granularity: 'day' }])).toBeUndefined();
      });

      it('widens to a usage reaching past the request', async () => {
        // A forward time_shift usage reads partitions past the requested range, so bounding the
        // source query by the request alone would drop the rows that usage needs.
        const range = await sourceDateRangeFor(requestedRange, [
          usageInfo({ usages: { main: { dateRange: ['2024-02-01T00:00:00.000', '2024-03-31T23:59:59.999'] } } }),
        ]);

        expect(range).toEqual(['2024-02-01T00:00:00.000', '2024-03-31T23:59:59.999']);
      });

      it('unions every usage of the same rollupLambda', async () => {
        const range = await sourceDateRangeFor(requestedRange, [
          usageInfo({ usages: { main: { dateRange: ['2024-02-01T00:00:00.000', '2024-02-29T23:59:59.999'] } } }),
          usageInfo({ usages: { shifted: { dateRange: ['2024-01-01T00:00:00.000', '2024-03-31T23:59:59.999'] } } }),
        ]);

        expect(range).toEqual(['2024-01-01T00:00:00.000', '2024-03-31T23:59:59.999']);
      });

      it('ignores usages of another pre-aggregation', async () => {
        const range = await sourceDateRangeFor(requestedRange, [
          usageInfo({
            preAggregationName: 'otherLambda',
            usages: { main: { dateRange: ['2024-01-01T00:00:00.000', '2024-03-31T23:59:59.999'] } },
          }),
        ]);

        expect(range).toEqual(requestedBounds);
      });

      it('bounds nothing when a usage range is unknown', async () => {
        const range = await sourceDateRangeFor(requestedRange, [
          usageInfo({ usages: { main: {} } }),
        ]);

        expect(range).toBeUndefined();
      });

      it('bounds nothing when a usage is unbounded', async () => {
        const range = await sourceDateRangeFor(requestedRange, [
          usageInfo({ usages: { main: { unbounded: true } } }),
        ]);

        expect(range).toBeUndefined();
      });

      it('bounds nothing when one of several usages has an unknown range', async () => {
        const range = await sourceDateRangeFor(requestedRange, [
          usageInfo({ usages: { main: { dateRange: requestedBounds }, undated: {} } }),
        ]);

        expect(range).toBeUndefined();
      });
    });
  });

  describe('rollupLambda over rollups with a time dimension of a joined cube', () => {
    const customers = (joins = '') => `
  - name: customers
    sql: SELECT * FROM customers
    ${joins}
    dimensions:
      - name: id
        type: number
        sql: id
        primary_key: true
      - name: tier
        type: string
        sql: tier
      - name: signed_up_at
        type: time
        sql: signed_up_at
`;

    const orders = (name: string, preAggregations: string) => `
  - name: ${name}
    sql: SELECT * FROM ${name}
    joins:
      - name: customers
        relationship: many_to_one
        sql: "{CUBE}.customer_id = {customers.id}"
    dimensions:
      - name: id
        type: number
        sql: id
        primary_key: true
      - name: created_at
        type: time
        sql: created_at
    measures:
      - name: count
        type: count
    pre_aggregations:
${preAggregations}
`;

    const lambda = (rollups: string, unionWithSourceData: boolean) => `
      - name: lambda
        type: rollup_lambda
        union_with_source_data: ${unionWithSourceData}
        rollups: [${rollups}]
`;

    const rollup = (name: string, timeDimension: string, measures = '[count]') => `
      - name: ${name}
        type: rollup
        measures: ${measures}
        dimensions: [customers.tier]
        time_dimension: ${timeDimension}
        granularity: day
        partition_granularity: month
`;

    const build = async (model: string, timeDimension: string, measures: string[], useNativeSqlPlanner: boolean) => {
      const compilers = prepareYamlCompiler(`cubes:${model}`);
      await compilers.compiler.compile();

      const query = compilers.createQuery(PostgresQuery, {
        measures,
        dimensions: ['customers.tier'],
        timeDimensions: [{
          dimension: timeDimension,
          granularity: 'day',
          dateRange: ['2024-01-01', '2024-02-29'],
        }],
        timezone: 'UTC',
        preAggregationsSchema: '',
        useNativeSqlPlanner,
      });
      const [sql] = query.buildSqlAndParams();

      return {
        sql,
        rollups: query.preAggregations.preAggregationsDescription()
          .map((d: FullPreAggregationDescription) => [d.preAggregationId, d.rollupLambdaId]),
        sourceQueries: query.buildLambdaQuery() as Record<string, any>,
      };
    };

    for (const useNativeSqlPlanner of [true, false]) {
      const planner = useNativeSqlPlanner ? 'tesseract' : 'legacy';

      it(`[${planner}] serves the query and reads the source`, async () => {
        const { sql, rollups, sourceQueries } = await build(
          customers() + orders('orders', lambda('batch', true) + rollup('batch', 'customers.signed_up_at')),
          'customers.signed_up_at',
          ['orders.count'],
          useNativeSqlPlanner
        );

        expect(rollups).toEqual([['orders.batch', 'orders.lambda']]);
        expect(sql).toContain('orders_batch');
        expect(Object.keys(sourceQueries)).toEqual(['orders.batch']);
        const [sourceSql, sourceParams] = sourceQueries['orders.batch'].sqlAndParams;
        expect(sourceSql).toContain('"customers".signed_up_at >');
        expect(sourceParams).toContain(FROM_PARTITION_RANGE);
      });

      // Without measures the build query starts from `customers`, the first cube by name, so
      // the lambda's own cube is the joined one
      it(`[${planner}] serves the query when the cubes join each other`, async () => {
        const { sql, rollups, sourceQueries } = await build(
          customers(`joins:
      - name: orders
        relationship: one_to_many
        sql: "{CUBE.id} = {orders}.customer_id"`) +
            orders('orders', lambda('batch', true) + rollup('batch', 'created_at', '[]')),
          'orders.created_at',
          [],
          useNativeSqlPlanner
        );

        expect(rollups).toEqual([['orders.batch', 'orders.lambda']]);
        expect(sql).toContain('orders_batch');
        expect(Object.keys(sourceQueries)).toEqual(['orders.batch']);
      });

      it(`[${planner}] serves the query from rollups of different cubes`, async () => {
        const { sql, rollups } = await build(
          customers() +
            orders('orders', lambda('batch, orders_stream.stream', false) + rollup('batch', 'customers.signed_up_at')) +
            orders('orders_stream', rollup('stream', 'customers.signed_up_at')),
          'customers.signed_up_at',
          ['orders.count'],
          useNativeSqlPlanner
        );

        expect(rollups).toEqual([['orders.batch', 'orders.lambda'], ['orders_stream.stream', 'orders.lambda']]);
        expect(sql).toMatch(/orders_batch.* UNION ALL .*orders_stream_stream/s);
      });

      it(`[${planner}] rejects rollups with different time dimensions`, async () => {
        await expect(build(
          customers() +
            orders('orders', lambda('batch, orders_stream.stream', false) + rollup('batch', 'customers.signed_up_at')) +
            orders('orders_stream', rollup('stream', 'created_at')),
          'customers.signed_up_at',
          ['orders.count'],
          useNativeSqlPlanner
        )).rejects.toThrow('["signed_up_at.day"] does not equal to ["created_at.day"]');
      });
    }
  });

  // @link https://github.com/cube-js/cube/issues/6623
  it('view and pre-aggregation granularity', async () => {
    const compilers = prepareYamlCompiler(
      createSchemaYaml(createECommerceSchema())
    );

    await compilers.compile();

    const query = compilers.createQuery(PostgresQuery, {
      measures: [
        'orders_view.count'
      ],
      timeDimensions: [{
        dimension: 'orders_view.created_at',
        granularity: 'day',
        dateRange: ['2023-01-01', '2023-01-10']
      }],
      timezone: 'America/Los_Angeles'
    });

    const queryAndParams = query.buildSqlAndParams();
    console.log(queryAndParams);

    const preAggregationsDescription: any = query.preAggregations?.preAggregationsDescription();
    console.log(JSON.stringify(preAggregationsDescription, null, 2));

    expect(preAggregationsDescription[0].preAggregationId).toEqual('orders.orders_by_day_with_day');
    expect(preAggregationsDescription[0].matchedTimeDimensionDateRange).toEqual([
      '2023-01-01T00:00:00.000',
      '2023-01-10T23:59:59.999'
    ]);
  });

  it('view and pre-aggregation granularity two level', async () => {
    const compilers = prepareYamlCompiler(
      createSchemaYaml(createECommerceSchema())
    );

    await compilers.compile();

    const query = compilers.createQuery(PostgresQuery, {
      measures: [
        'orders_view.count'
      ],
      timeDimensions: [{
        dimension: 'orders_view.updated_at',
        granularity: 'day',
        dateRange: ['2023-01-01', '2023-01-10']
      }],
      timezone: 'America/Los_Angeles'
    });

    const queryAndParams = query.buildSqlAndParams();
    console.log(queryAndParams);

    const preAggregationsDescription: any = query.preAggregations?.preAggregationsDescription();
    console.log(JSON.stringify(preAggregationsDescription, null, 2));

    expect(preAggregationsDescription[0].preAggregationId).toEqual('orders.orders_by_day_with_day');
    expect(preAggregationsDescription[0].matchedTimeDimensionDateRange).toEqual([
      '2023-01-01T00:00:00.000',
      '2023-01-10T23:59:59.999'
    ]);
  });

  it('view and pre-aggregation granularity with additional filters test', async () => {
    const compilers = prepareYamlCompiler(
      createSchemaYaml(createECommerceSchema())
    );

    await compilers.compile();

    const query = compilers.createQuery(PostgresQuery, {
      measures: [
        'orders_view.count'
      ],
      timeDimensions: [{
        dimension: 'orders_view.created_at',
        granularity: 'day',
        dateRange: ['2023-01-01', '2023-01-10']
      }],
      filters: [{
        or: [
          {
            member: 'orders_view.status',
            operator: 'equals',
            values: [
              'finished'
            ]
          },
          {
            member: 'orders_view.status',
            operator: 'equals',
            values: [
              'pending'
            ]
          },
        ]
      }],
      timezone: 'America/Los_Angeles'
    });

    const queryAndParams = query.buildSqlAndParams();
    console.log(queryAndParams);

    const preAggregationsDescription: any = query.preAggregations?.preAggregationsDescription();
    console.log(JSON.stringify(preAggregationsDescription, null, 2));

    expect(preAggregationsDescription[0].preAggregationId).toEqual('orders.orders_by_day_with_day_by_status');
    expect(preAggregationsDescription[0].matchedTimeDimensionDateRange).toEqual([
      '2023-01-01T00:00:00.000',
      '2023-01-10T23:59:59.999'
    ]);
  });

  it('pre-aggregation with indexes descriptions', async () => {
    const compilers = prepareYamlCompiler(
      createSchemaYaml(createECommerceSchema())
    );

    await compilers.compile();

    const query = compilers.createQuery(PostgresQuery, {
      measures: [
        'orders_indexes.count'
      ],
      timeDimensions: [{
        dimension: 'orders_indexes.created_at',
        granularity: 'day',
        dateRange: ['2023-01-01', '2023-01-10']
      }],
      dimensions: ['orders_indexes.status']
    });

    const preAggregationsDescription: any = query.preAggregations?.preAggregationsDescription();
    const { indexesSql } = preAggregationsDescription[0];
    expect(indexesSql.length).toEqual(2);
    expect(indexesSql[0].indexName).toEqual('orders_indexes_orders_by_day_with_day_by_status_regular_index');
    expect(indexesSql[1].indexName).toEqual('orders_indexes_orders_by_day_with_day_by_status_agg_index');
  });

  it('pre-aggregation index with time dimension granularity column', async () => {
    const compilers = prepareJsCompiler(
      `
        cube('Orders', {
          sql: \`SELECT * FROM orders\`,

          measures: {
            count: {
              type: 'count',
            },
          },

          dimensions: {
            created_at: {
              sql: \`created_at\`,
              type: 'time',
            },
            status: {
              sql: \`status\`,
              type: 'string',
            },
          },

          preAggregations: {
            ordersByHour: {
              measures: [CUBE.count],
              dimensions: [CUBE.status],
              timeDimension: CUBE.created_at,
              granularity: 'hour',
              indexes: {
                time_index: {
                  columns: [CUBE.created_at.hour],
                },
                time_and_status_index: {
                  columns: [CUBE.created_at.hour, CUBE.status],
                },
              },
            },
          },
        });
      `
    );

    await compilers.compile();

    const query = compilers.createQuery(PostgresQuery, {
      measures: ['Orders.count'],
      timeDimensions: [{
        dimension: 'Orders.created_at',
        granularity: 'hour',
        dateRange: ['2023-01-01', '2023-01-10']
      }],
      dimensions: ['Orders.status']
    });

    const preAggregationsDescription: any = query.preAggregations?.preAggregationsDescription();
    expect(preAggregationsDescription.length).toBeGreaterThan(0);

    const { indexesSql, createTableIndexes } = preAggregationsDescription[0];
    expect(indexesSql.length).toEqual(2);

    const [timeIndexSql] = indexesSql[0].sql;
    expect(timeIndexSql).toContain('"orders__created_at_hour"');
    expect(timeIndexSql).not.toContain('"orders__created_at__hour"');

    const [timeAndStatusIndexSql] = indexesSql[1].sql;
    expect(timeAndStatusIndexSql).toContain('"orders__created_at_hour"');
    expect(timeAndStatusIndexSql).toContain('"orders__status"');

    expect(createTableIndexes[0].columns).toContain('"orders__created_at_hour"');
    expect(createTableIndexes[1].columns).toContain('"orders__created_at_hour"');
    expect(createTableIndexes[1].columns).toContain('"orders__status"');
  });

  it('pre-aggregation index with time dimension granularity column (YAML)', async () => {
    const compilers = prepareYamlCompiler(
      createSchemaYaml({
        cubes: [
          {
            name: 'orders',
            sql_table: 'orders',
            measures: [{
              name: 'count',
              type: 'count',
            }],
            dimensions: [
              {
                name: 'created_at',
                sql: 'created_at',
                type: 'time',
              },
              {
                name: 'status',
                sql: 'status',
                type: 'string',
              }
            ],
            preAggregations: [
              {
                name: 'orders_by_hour',
                measures: ['count'],
                dimensions: ['status'],
                timeDimension: 'created_at',
                granularity: 'hour',
                indexes: [
                  {
                    name: 'time_granularity_index',
                    columns: ['created_at.hour', 'status']
                  }
                ]
              }
            ]
          },
        ]
      })
    );

    await compilers.compile();

    const query = compilers.createQuery(PostgresQuery, {
      measures: ['orders.count'],
      timeDimensions: [{
        dimension: 'orders.created_at',
        granularity: 'hour',
        dateRange: ['2023-01-01', '2023-01-10']
      }],
      dimensions: ['orders.status']
    });

    const preAggregationsDescription: any = query.preAggregations?.preAggregationsDescription();
    expect(preAggregationsDescription.length).toBeGreaterThan(0);

    const { indexesSql, createTableIndexes } = preAggregationsDescription[0];
    expect(indexesSql.length).toEqual(1);

    const [indexSql] = indexesSql[0].sql;
    expect(indexSql).toContain('"orders__created_at_hour"');
    expect(indexSql).not.toContain('"orders__created_at__hour"');
    expect(indexSql).toContain('"orders__status"');

    expect(createTableIndexes[0].columns).toContain('"orders__created_at_hour"');
    expect(createTableIndexes[0].columns).toContain('"orders__status"');
  });

  it('pre-aggregation with FILTER_PARAMS', async () => {
    const compilers = prepareYamlCompiler(
      createSchemaYaml({
        cubes: [
          {
            name: 'orders',
            sql_table: 'orders',
            measures: [{
              name: 'count',
              type: 'count',
            }],
            dimensions: [
              {
                name: 'created_at',
                sql: 'created_at',
                type: 'time',
              },
              {
                name: 'updated_at',
                sql: '{created_at}',
                type: 'time',
              },
              {
                name: 'status',
                sql: 'status',
                type: 'string',
              }
            ],
            preAggregations: [
              {
                name: 'orders_by_day_with_day',
                measures: ['count'],
                dimensions: ['status'],
                timeDimension: 'CUBE.created_at',
                granularity: 'day',
                partition_granularity: 'month',
                build_range_start: {
                  sql: 'SELECT \'2022-01-01\'::timestamp',
                },
                build_range_end: {
                  sql: 'SELECT \'2024-01-01\'::timestamp'
                },
                refresh_key: {
                  every: '4 hours',
                  sql: `
                    SELECT max(created_at) as max_created_at
                    FROM orders
                    WHERE {FILTER_PARAMS.orders.created_at.filter('date(created_at)')}`,
                },
              },
            ]
          }
        ]
      })
    );

    await compilers.compile();

    // It's important to provide a queryFactory, as it triggers flow
    // with paramAllocator reset in BaseQuery->newSubQueryForCube()
    const queryFactory = new QueryFactory(
      {
        default: PostgresQuery
      }
    );

    const query = compilers.createQuery(PostgresQuery, {
      measures: [
        'orders.count'
      ],
      timeDimensions: [{
        dimension: 'orders.created_at',
        granularity: 'day',
        dateRange: ['2023-01-01', '2023-01-10']
      }],
      dimensions: ['orders.status'],
      queryFactory
    });

    const preAggregationsDescription: any = query.preAggregations?.preAggregationsDescription();
    expect(preAggregationsDescription[0].loadSql[0].includes('WHERE ("orders".created_at >= $1::timestamptz AND "orders".created_at <= $2::timestamptz)')).toBeTruthy();
    expect(preAggregationsDescription[0].loadSql[1]).toEqual(['__FROM_PARTITION_RANGE', '__TO_PARTITION_RANGE']);
    expect(preAggregationsDescription[0].invalidateKeyQueries[0][0].includes('WHERE ((date(created_at) >= $1::timestamptz AND date(created_at) <= $2::timestamptz))')).toBeTruthy();
    expect(preAggregationsDescription[0].invalidateKeyQueries[0][1]).toEqual(['__FROM_PARTITION_RANGE', '__TO_PARTITION_RANGE']);
  });

  it('keeps the refresh keys of pre-aggregations that differ only in refresh_key.sql apart', async () => {
    const rollup = (name: string, refreshKey: Record<string, string>) => ({
      name,
      measures: ['count'],
      timeDimension: 'CUBE.created_at',
      granularity: 'day',
      refresh_key: refreshKey,
    });
    const compilers = prepareYamlCompiler(
      createSchemaYaml({
        cubes: [
          {
            name: 'orders',
            sql_table: 'orders',
            measures: [{
              name: 'count',
              type: 'count',
            }],
            dimensions: [
              {
                name: 'id',
                sql: 'id',
                type: 'number',
                primary_key: true,
              },
              {
                name: 'created_at',
                sql: 'created_at',
                type: 'time',
              },
            ],
            preAggregations: [
              rollup('every_only', { every: '1 hour' }),
              rollup('first', { every: '1 hour', sql: 'SELECT 111 AS k' }),
              rollup('second', { every: '1 hour', sql: 'SELECT 222 AS k' }),
            ],
          },
        ],
      })
    );

    await compilers.compile();

    // One compiler cache serves all three, as it does in the refresh worker
    const refreshKeySql = (preAggregationId: string) => {
      const query = compilers.createQuery(PostgresQuery, {
        measures: ['orders.count'],
        timeDimensions: [{
          dimension: 'orders.created_at',
          granularity: 'day',
          dateRange: ['2023-01-01', '2023-01-10'],
        }],
        preAggregationId,
        timezone: 'UTC',
      });
      const [description]: any = query.preAggregations?.preAggregationsDescription();
      expect(description.preAggregationId).toEqual(preAggregationId);

      return description.invalidateKeyQueries.map(([sql]: [string]) => sql);
    };

    expect(refreshKeySql('orders.every_only')).toEqual([expect.stringContaining('EXTRACT(EPOCH')]);
    expect(refreshKeySql('orders.first')).toEqual(['SELECT 111 AS k']);
    expect(refreshKeySql('orders.second')).toEqual(['SELECT 222 AS k']);
  });

  it('pre-aggregation match for only td query', async () => {
    const compilers = prepareYamlCompiler(
      createSchemaYaml({
        cubes: [
          {
            name: 'orders',
            sql_table: 'orders',
            measures: [{
              name: 'count',
              type: 'count',
            }],
            dimensions: [
              {
                name: 'created_at',
                sql: 'created_at',
                type: 'time',
              },
              {
                name: 'status',
                sql: 'status',
                type: 'string',
              }
            ],
            preAggregations: [
              {
                name: 'simple',
                measures: ['count'],
                dimensions: ['status'],
                timeDimension: 'CUBE.created_at',
                granularity: 'day',
              },
            ]
          }
        ]
      })
    );

    await compilers.compile();

    // It's important to provide a queryFactory, as it triggers flow
    // with paramAllocator reset in BaseQuery->newSubQueryForCube()
    const queryFactory = new QueryFactory({ default: PostgresQuery });

    const query = compilers.createQuery(PostgresQuery, {
      timeDimensions: [{
        dimension: 'orders.created_at',
        granularity: 'day',
      }],
      queryFactory
    });

    const preAggregationsDescription: any = query.preAggregations?.preAggregationsDescription();
    expect(preAggregationsDescription.length).toEqual(1);
    expect(preAggregationsDescription[0].preAggregationId).toEqual('orders.simple');
  });

  it('no-cache should still match pre-aggregations', async () => {
    const compilers = prepareYamlCompiler(
      createSchemaYaml(createECommerceSchema())
    );

    await compilers.compile();

    const query = compilers.createQuery(PostgresQuery, {
      measures: [
        'orders_view.count'
      ],
      timeDimensions: [{
        dimension: 'orders_view.created_at',
        granularity: 'day',
        dateRange: ['2023-01-01', '2023-01-10']
      }],
      timezone: 'America/Los_Angeles',
    });

    const queryPreAggs: any = query.preAggregations?.preAggregationsDescription();
    expect(queryPreAggs.length).toBeGreaterThan(0);
    expect(queryPreAggs[0].preAggregationId).toEqual('orders.orders_by_day_with_day');
  });

  it('no-cache should still use external pre-aggregations', async () => {
    const compilers = prepareYamlCompiler(
      createSchemaYaml({
        cubes: [
          {
            name: 'orders',
            sql_table: 'orders',
            measures: [{
              name: 'count',
              type: 'count',
            }],
            dimensions: [
              {
                name: 'created_at',
                sql: 'created_at',
                type: 'time',
              },
              {
                name: 'status',
                sql: 'status',
                type: 'string',
              }
            ],
            preAggregations: [
              {
                name: 'orders_external',
                measures: ['count'],
                dimensions: ['status'],
                timeDimension: 'CUBE.created_at',
                granularity: 'day',
                external: true,
              },
            ]
          }
        ]
      })
    );

    await compilers.compile();

    const query = compilers.createQuery(PostgresQuery, {
      measures: ['orders.count'],
      dimensions: ['orders.status'],
      timeDimensions: [{
        dimension: 'orders.created_at',
        granularity: 'day',
        dateRange: ['2023-01-01', '2023-01-10']
      }],
      externalQueryClass: PostgresQuery,
    });

    expect(query.externalPreAggregationQuery()).toBe(true);

    const preAggregationsDescription: any = query.preAggregations?.preAggregationsDescription();
    expect(preAggregationsDescription.length).toBeGreaterThan(0);
    expect(preAggregationsDescription[0].preAggregationId).toEqual('orders.orders_external');
  });

  // The SQL API pushes queries down to Cube Store as member expressions, which only
  // Tesseract reads from a rollup: the legacy planner must not report a match for them
  it.each([
    ['tesseract', true, true],
    ['legacy planner', false, false],
  ])('member expression query over an external rollup (%s)', async (_, useNativeSqlPlanner, external) => {
    const compilers = prepareYamlCompiler(
      createSchemaYaml({
        cubes: [
          {
            name: 'orders',
            sql_table: 'orders',
            measures: [{
              name: 'count',
              type: 'count',
            }],
            dimensions: [
              {
                name: 'status',
                sql: 'status',
                type: 'string',
              }
            ],
            preAggregations: [
              {
                name: 'orders_external',
                measures: ['count'],
                dimensions: ['status'],
                external: true,
              },
            ]
          }
        ]
      })
    );

    await compilers.compile();

    const query = compilers.createQuery(PostgresQuery, {
      measures: [{
        // eslint-disable-next-line no-new-func
        expression: new Function(
          'orders',
          // eslint-disable-next-line no-template-curly-in-string
          'return `${orders.count}`'
        ),
        // eslint-disable-next-line no-template-curly-in-string
        definition: '${orders.count}',
        expressionName: 'count',
        cubeName: 'orders',
      }],
      dimensions: ['orders.status'],
      externalQueryClass: PostgresQuery,
      useNativeSqlPlanner,
    });

    expect(query.externalPreAggregationQuery()).toBe(external);
  });

  // https://github.com/cube-js/cube/issues/12571
  it('cross data source join over external originalSql pre-aggregations', async () => {
    const compilers = prepareJsCompiler(
      `
        cube(\`employees\`, {
          dataSource: \`mysql\`,
          sql: \`SELECT * FROM employees\`,

          preAggregations: {
            main: {
              type: \`originalSql\`,
              external: true,
            },
          },

          joins: {
            department_map: {
              relationship: \`many_to_one\`,
              sql: \`\${CUBE}.department = \${department_map.source_value}\`,
            },
          },

          measures: {
            count: {
              type: \`count\`,
            },
          },

          dimensions: {
            id: {
              sql: \`id\`,
              type: \`string\`,
              primaryKey: true,
            },
            department: {
              sql: \`COALESCE(\${department_map.value}, \${CUBE}.department)\`,
              type: \`string\`,
            },
          },
        });

        cube(\`department_map\`, {
          sql: \`SELECT existing_value AS source_value, new_value AS value FROM mapping WHERE \${SECURITY_CONTEXT.tenantId.filter('tenant_id')}\`,

          preAggregations: {
            main: {
              type: \`originalSql\`,
              external: true,
            },
          },

          dimensions: {
            source_value: {
              sql: \`source_value\`,
              type: \`string\`,
              primaryKey: true,
            },
            value: {
              sql: \`value\`,
              type: \`string\`,
            },
          },
        });
      `
    );

    await compilers.compiler.compile();

    const queryOptions = {
      externalQueryClass: PostgresQuery,
      queryFactory: new QueryFactory({ default: PostgresQuery, mysql: MysqlQuery }),
      contextSymbols: { securityContext: { tenantId: 'tenant_1' } },
    };
    // The user query takes the dialect of its first data source
    const query = new MysqlQuery(compilers, {
      ...queryOptions,
      measures: ['employees.count'],
      dimensions: ['employees.department'],
    });

    expect(query.externalPreAggregationQuery()).toBe(true);

    const descriptions = query.preAggregations.preAggregationsDescription();
    expect(descriptions.map(p => [p.preAggregationId, p.dataSource]).sort()).toEqual([
      ['department_map.main', 'default'],
      ['employees.main', 'mysql'],
    ]);

    // Same SQL as the refresh scheduler builds from a query of the cube's own dialect
    const ownQuery = new PostgresQuery(compilers, {
      ...queryOptions,
      dimensions: ['department_map.value'],
    });
    const [ownDescription] = ownQuery.preAggregations.preAggregationsDescription();
    const description = descriptions.find(p => p.preAggregationId === 'department_map.main');
    expect(description).toEqual(ownDescription);
    expect(description?.loadSql[0]).toContain('tenant_id = $1');
    expect(description?.loadSql[1]).toEqual(['tenant_1']);
  });

  describe('external originalSql pre-aggregation joined to a cube read from the source database', () => {
    const compilers = prepareJsCompiler(`
      cube('t1', {
        sql: 'SELECT * FROM analytics_db.t1',
        joins: {
          companies: {
            relationship: 'many_to_one',
            sql: \`\${CUBE}.company_id = \${companies}.id\`,
          },
          regions: {
            relationship: 'many_to_one',
            sql: \`\${CUBE}.region_id = \${regions}.id\`,
          },
        },
        measures: {
          sales: { sql: 'sales', type: 'sum' },
        },
        dimensions: {
          id: { sql: 'id', type: 'number', primaryKey: true },
          report_date: { sql: 'report_date', type: 'time' },
        },
      });

      cube('companies', {
        sql: 'SELECT * FROM analytics_db.companies',
        joins: {
          countries: {
            relationship: 'many_to_one',
            sql: \`\${CUBE}.country_id = \${countries}.id\`,
          },
        },
        measures: {
          count: { type: 'count' },
        },
        dimensions: {
          id: { sql: 'id', type: 'number', primaryKey: true },
          company_id: { sql: 'company_id', type: 'string' },
        },
        preAggregations: {
          main: {
            type: 'originalSql',
            external: true,
          },
        },
      });

      cube('countries', {
        sql: 'SELECT * FROM analytics_db.countries',
        dimensions: {
          id: { sql: 'id', type: 'number', primaryKey: true },
          name: { sql: 'name', type: 'string' },
        },
        preAggregations: {
          main: {
            type: 'originalSql',
            external: true,
          },
        },
      });

      cube('regions', {
        sql: 'SELECT * FROM analytics_db.regions',
        dimensions: {
          id: { sql: 'id', type: 'number', primaryKey: true },
          name: { sql: 'name', type: 'string' },
        },
        preAggregations: {
          main: {
            type: 'originalSql',
          },
        },
      });
    `);

    const buildQuery = (query: Record<string, unknown>) => new PostgresQuery(compilers, {
      externalQueryClass: PostgresQuery,
      timezone: 'UTC',
      ...query,
    });

    beforeAll(() => compilers.compiler.compile());

    it('reads the joined cube from the source database', () => {
      const query = buildQuery({
        measures: ['t1.sales'],
        timeDimensions: [{ dimension: 't1.report_date', granularity: 'day', dateRange: ['2020-01-01', '2020-01-31'] }],
        filters: [{ member: 'companies.company_id', operator: 'equals', values: ['1'] }],
      });

      expect(query.externalPreAggregationQuery()).toBe(false);
      expect(query.preAggregations.preAggregationsDescription()).toEqual([]);

      const [sql] = query.buildSqlAndParams();
      expect(sql).not.toContain('companies_main');
      expect(sql).toContain('analytics_db.companies');
      expect(sql).toContain('analytics_db.t1');
    });

    it('keeps a source-database originalSql pre-aggregation next to a raw cube', () => {
      const query = buildQuery({
        measures: ['t1.sales'],
        dimensions: ['regions.name', 'companies.company_id'],
      });

      expect(query.externalPreAggregationQuery()).toBe(false);
      expect(query.preAggregations.preAggregationsDescription().map(p => p.preAggregationId)).toEqual(['regions.main']);

      const [sql] = query.buildSqlAndParams();
      expect(sql).toContain('regions_main');
      expect(sql).not.toContain('companies_main');
      expect(sql).toContain('analytics_db.companies');
    });

    it('reads a cube on its own from its external originalSql pre-aggregation', () => {
      const query = buildQuery({
        measures: ['companies.count'],
        dimensions: ['companies.company_id'],
      });

      expect(query.externalPreAggregationQuery()).toBe(true);
      expect(query.preAggregations.preAggregationsDescription().map(p => p.preAggregationId)).toEqual(['companies.main']);

      const [sql] = query.buildSqlAndParams();
      expect(sql).toContain('companies_main');
      expect(sql).not.toContain('analytics_db.companies');
    });

    it('joins two cubes that both read their external originalSql pre-aggregations', () => {
      const query = buildQuery({
        measures: ['companies.count'],
        dimensions: ['countries.name'],
      });

      expect(query.externalPreAggregationQuery()).toBe(true);
      expect(query.preAggregations.preAggregationsDescription().map(p => p.preAggregationId).sort())
        .toEqual(['companies.main', 'countries.main']);

      const [sql] = query.buildSqlAndParams();
      expect(sql).toContain('companies_main');
      expect(sql).toContain('countries_main');
      expect(sql).not.toContain('analytics_db.');
    });
  });

  describe('pre-aggregation time dimension date range', () => {
    const compileEvents = () => prepareJsCompiler(
      `
        cube('Events', {
          sql: \`SELECT * FROM public.events\`,

          joins: {
            Users: {
              relationship: \`many_to_one\`,
              sql: \`\${CUBE}.user_id = \${Users}.id\`,
            },
          },

          preAggregations: {
            partitioned: {
              measures: [CUBE.count],
              dimensions: [CUBE.status],
              timeDimension: CUBE.ts,
              granularity: \`day\`,
              partitionGranularity: \`month\`,
            },
            unpartitioned: {
              measures: [CUBE.count],
              dimensions: [CUBE.status],
              timeDimension: CUBE.ts,
              granularity: \`day\`,
            },
            byUserSignup: {
              measures: [CUBE.count],
              timeDimension: CUBE.Users.signedUpAt,
              granularity: \`day\`,
              partitionGranularity: \`month\`,
            },
          },

          measures: {
            count: {
              type: \`count\`,
            },
            runningCount: {
              type: \`count\`,
              rollingWindow: {
                trailing: \`unbounded\`,
              },
            },
          },

          dimensions: {
            id: {
              sql: \`id\`,
              type: \`number\`,
              primaryKey: true,
            },
            status: {
              sql: \`status\`,
              type: \`string\`,
            },
            ts: {
              sql: \`ts\`,
              type: \`time\`,
            },
            createdAt: {
              sql: \`created_at\`,
              type: \`time\`,
            },
          },
        });

        cube('Users', {
          sql: \`SELECT * FROM public.users\`,

          dimensions: {
            id: {
              sql: \`id\`,
              type: \`number\`,
              primaryKey: true,
            },
            signedUpAt: {
              sql: \`signed_up_at\`,
              type: \`time\`,
            },
          },
        });

        view('events_view', {
          cubes: [{
            join_path: Events,
            includes: '*',
          }],
        });
      `
    );

    const preAggregationsFor = async (query: Record<string, any>, preAggregationName: string) => {
      const compilers = compileEvents();
      await compilers.compile();

      const { preAggregations } = compilers.createQuery(PostgresQuery, {
        measures: ['Events.count'],
        timezone: 'UTC',
        ...query,
      });
      const foundPreAggregation: any = preAggregations.getRollupPreAggregationByName('Events', preAggregationName);

      return { preAggregations, foundPreAggregation };
    };

    const inDateRange = (member: string, values: string[]) => ({ member, operator: 'inDateRange', values });

    const january = ['2024-01-01T00:00:00.000', '2024-01-31T23:59:59.999'];
    const february = ['2024-02-01T00:00:00.000', '2024-02-29T23:59:59.999'];

    describe('dateRangeFiltersFor', () => {
      const dateRangesOf = async (filters: any[], preAggregationName: string = 'partitioned') => {
        const { preAggregations, foundPreAggregation } = await preAggregationsFor({ filters }, preAggregationName);

        return preAggregations.dateRangeFiltersFor(foundPreAggregation).map(f => f.formattedDateRange());
      };

      it('finds nothing without filters', async () => {
        expect(await dateRangesOf([])).toEqual([]);
      });

      it('finds a single inDateRange filter', async () => {
        expect(await dateRangesOf([
          inDateRange('Events.ts', ['2024-01-01', '2024-01-31']),
        ])).toEqual([january]);
      });

      it('finds every inDateRange filter in query order', async () => {
        expect(await dateRangesOf([
          inDateRange('Events.ts', ['2024-02-01', '2024-02-29']),
          { member: 'Events.status', operator: 'equals', values: ['active'] },
          inDateRange('Events.ts', ['2024-01-01', '2024-01-31']),
        ])).toEqual([february, january]);
      });

      it('skips inDateRange filters on other dimensions', async () => {
        expect(await dateRangesOf([
          inDateRange('Events.createdAt', ['2024-02-01', '2024-02-29']),
          inDateRange('Events.ts', ['2024-01-01', '2024-01-31']),
        ])).toEqual([january]);
      });

      it('skips date operators other than inDateRange', async () => {
        expect(await dateRangesOf([
          { member: 'Events.ts', operator: 'afterDate', values: ['2024-01-01'] },
          { member: 'Events.ts', operator: 'beforeDate', values: ['2024-01-31'] },
          { member: 'Events.ts', operator: 'notInDateRange', values: ['2024-01-01', '2024-01-31'] },
        ])).toEqual([]);
      });

      it('skips inDateRange filters nested in a logical group', async () => {
        expect(await dateRangesOf([{
          or: [
            inDateRange('Events.ts', ['2024-01-01', '2024-01-31']),
            { member: 'Events.status', operator: 'equals', values: ['active'] },
          ],
        }])).toEqual([]);
      });

      it('resolves view members', async () => {
        expect(await dateRangesOf([
          inDateRange('events_view.ts', ['2024-01-01', '2024-01-31']),
        ])).toEqual([january]);
      });

      it('matches a time dimension referenced through a join path', async () => {
        expect(await dateRangesOf([
          inDateRange('Users.signedUpAt', ['2024-01-01', '2024-01-31']),
        ], 'byUserSignup')).toEqual([january]);
      });
    });

    describe('matchedTimeDimensionDateRangeFor', () => {
      const dateRangeFor = async (query: Record<string, any>, preAggregationName: string = 'partitioned') => {
        const { preAggregations, foundPreAggregation } = await preAggregationsFor(query, preAggregationName);

        return preAggregations.matchedTimeDimensionDateRangeFor(foundPreAggregation);
      };

      it('is undefined with no time dimension and no filters', async () => {
        expect(await dateRangeFor({})).toBeUndefined();
      });

      it('is undefined for a pre-aggregation without partitions', async () => {
        expect(await dateRangeFor({
          filters: [inDateRange('Events.ts', ['2024-01-01', '2024-01-31'])],
        }, 'unpartitioned')).toBeUndefined();
      });

      it('takes the requested time dimension range', async () => {
        expect(await dateRangeFor({
          timeDimensions: [{ dimension: 'Events.ts', granularity: 'day', dateRange: ['2024-01-01', '2024-01-31'] }],
        })).toEqual(january);
      });

      it('ignores a time dimension without a date range', async () => {
        expect(await dateRangeFor({
          timeDimensions: [{ dimension: 'Events.ts', granularity: 'day' }],
        })).toBeUndefined();
      });

      it('ignores a time dimension range on another dimension', async () => {
        expect(await dateRangeFor({
          timeDimensions: [{ dimension: 'Events.createdAt', dateRange: ['2024-01-01', '2024-01-31'] }],
        })).toBeUndefined();
      });

      it('takes the first of several inDateRange filters', async () => {
        // Not intersected yet, see the TODO in matchedTimeDimensionDateRangeFor().
        expect(await dateRangeFor({
          filters: [
            inDateRange('Events.ts', ['2024-02-01', '2024-02-29']),
            inDateRange('Events.ts', ['2024-01-01', '2024-01-31']),
          ],
        })).toEqual(february);
      });

      it('prefers the time dimension range over a filter', async () => {
        expect(await dateRangeFor({
          timeDimensions: [{ dimension: 'Events.ts', granularity: 'day', dateRange: ['2024-01-01', '2024-01-31'] }],
          filters: [inDateRange('Events.ts', ['2024-02-01', '2024-02-29'])],
        })).toEqual(january);
      });

      it('falls back to a filter when cumulative measures make the time dimension range unusable', async () => {
        expect(await dateRangeFor({
          measures: ['Events.runningCount'],
          timeDimensions: [{ dimension: 'Events.ts', granularity: 'day', dateRange: ['2024-01-01', '2024-01-31'] }],
          filters: [inDateRange('Events.ts', ['2024-02-01', '2024-02-29'])],
        })).toEqual(february);
      });

      it('resolves view members', async () => {
        expect(await dateRangeFor({
          measures: ['events_view.count'],
          timeDimensions: [{ dimension: 'events_view.ts', granularity: 'day', dateRange: ['2024-01-01', '2024-01-31'] }],
        })).toEqual(january);
      });

      it('matches a time dimension referenced through a join path', async () => {
        expect(await dateRangeFor({
          timeDimensions: [{ dimension: 'Users.signedUpAt', granularity: 'day', dateRange: ['2024-01-01', '2024-01-31'] }],
        }, 'byUserSignup')).toEqual(january);

        expect(await dateRangeFor({
          filters: [inDateRange('Users.signedUpAt', ['2024-01-01', '2024-01-31'])],
        }, 'byUserSignup')).toEqual(january);
      });
    });
  });

  describe('rollup with multiplied measure', () => {
    let compilers: Compilers;

    beforeAll(async () => {
      const modelContent = fs.readFileSync(
        path.join(process.cwd(), '/test/unit/fixtures/orders_and_items_multiplied_pre_agg.yml'),
        'utf8'
      );
      compilers = prepareYamlCompiler(modelContent);
      await compilers.compile();
    });

    it('measure is unmultiplied in query but multiplied in pre-agg', async () => {
      const query = compilers.createQuery(PostgresQuery, {
        measures: [
          'orders.total_qty'
        ],
        dimensions: [],
        timeDimensions: [
          {
            dimension: 'orders.created_at',
            dateRange: [
              '2017-05-01',
              '2025-05-01'
            ]
          }
        ]
      });

      const preAggregationsDescription: any = query.preAggregations?.preAggregationsDescription();
      // Pre-agg should not match
      expect(preAggregationsDescription).toEqual([]);
    });

    it('measure is unmultiplied in query but multiplied in pre-agg + granularity', async () => {
      const query = compilers.createQuery(PostgresQuery, {
        measures: [
          'orders.total_qty'
        ],
        dimensions: [],
        timeDimensions: [
          {
            dimension: 'orders.created_at',
            dateRange: [
              '2017-05-01',
              '2025-05-01'
            ],
            granularity: 'month'
          }
        ]
      });

      const preAggregationsDescription: any = query.preAggregations?.preAggregationsDescription();
      // Pre-agg should not match
      expect(preAggregationsDescription).toEqual([]);
    });

    it('measure is unmultiplied in query but multiplied in pre-agg + granularity + local dimension', async () => {
      const query = compilers.createQuery(PostgresQuery, {
        measures: [
          'orders.total_qty'
        ],
        dimensions: [
          'orders.status'
        ],
        timeDimensions: [
          {
            dimension: 'orders.created_at',
            dateRange: [
              '2017-05-01',
              '2025-05-01'
            ],
            granularity: 'month'
          }
        ]
      });

      const preAggregationsDescription: any = query.preAggregations?.preAggregationsDescription();
      // Pre-agg should not match
      expect(preAggregationsDescription).toEqual([]);
    });

    it('measure is unmultiplied in query but multiplied in pre-agg + granularity + external dimension', async () => {
      const query = compilers.createQuery(PostgresQuery, {
        measures: [
          'orders.total_qty'
        ],
        dimensions: [
          'line_items.product_id'
        ],
        timeDimensions: [
          {
            dimension: 'orders.created_at',
            dateRange: [
              '2017-05-01',
              '2025-05-01'
            ],
            granularity: 'month'
          }
        ]
      });

      const preAggregationsDescription: any = query.preAggregations?.preAggregationsDescription();
      // Pre-agg should not match
      expect(preAggregationsDescription).toEqual([]);
    });

    it('partial-match of query with pre-agg: 1 measure + all dimensions, no granularity', async () => {
      const query = compilers.createQuery(PostgresQuery, {
        measures: [
          'orders.total_qty'
        ],
        dimensions: [
          'orders.status',
          'line_items.product_id'
        ],
        timeDimensions: [
          {
            dimension: 'orders.created_at',
            dateRange: [
              '2017-05-01',
              '2025-05-01'
            ]
          }
        ]
      });

      const preAggregationsDescription: any = query.preAggregations?.preAggregationsDescription();
      // Pre-agg should not match
      expect(preAggregationsDescription).toEqual([]);
    });

    it('full-match of query with pre-agg: 1 measure + granularity + all dimensions', async () => {
      const query = compilers.createQuery(PostgresQuery, {
        measures: [
          'orders.total_qty'
        ],
        dimensions: [
          'orders.status',
          'line_items.product_id'
        ],
        timeDimensions: [
          {
            dimension: 'orders.created_at',
            dateRange: [
              '2017-05-01',
              '2025-05-01'
            ],
            granularity: 'month'
          }
        ]
      });

      const preAggregationsDescription: any = query.preAggregations?.preAggregationsDescription();
      expect(preAggregationsDescription.length).toEqual(1);
      expect(preAggregationsDescription[0].preAggregationId).toEqual('orders.pre_agg_with_multiplied_measures');
    });
  });

  describe('originalSql pre-aggregation with sqlTable', () => {
    const compilers = prepareJsCompiler(`
      cube(\`orders\`, {
        sqlTable: \`public.orders\`,

        measures: {
          count: {
            type: \`count\`,
          },
        },

        dimensions: {
          id: {
            sql: \`id\`,
            type: \`number\`,
            primaryKey: true,
          },
          status: {
            sql: \`status\`,
            type: \`string\`,
          },
          created_at: {
            sql: \`created_at\`,
            type: \`time\`,
          },
        },

        preAggregations: {
          main: {
            type: \`originalSql\`,
          },
          partitioned: {
            type: \`originalSql\`,
            partitionGranularity: \`month\`,
            timeDimension: CUBE.created_at,
          },
        },
      });
    `);

    beforeAll(async () => {
      await compilers.compile();
    });

    it('generates sql and loadSql for non-partitioned originalSql pre-aggregation', async () => {
      const query = compilers.createQuery(PostgresQuery, {
        measures: ['orders.count'],
        dimensions: ['orders.status'],
        preAggregationsSchema: '',
      });

      const preAggregationsDescription: any = query.preAggregations?.preAggregationsDescription();
      expect(preAggregationsDescription.length).toBeGreaterThanOrEqual(1);
      const originalSqlDesc = preAggregationsDescription.find((d: any) => d.type === 'originalSql');
      expect(originalSqlDesc).toBeDefined();

      // preAggregationSql() must produce a valid SELECT from the sqlTable
      expect(originalSqlDesc.sql[0]).toMatch(/SELECT \* FROM public\.orders/);
      expect(originalSqlDesc.loadSql[0]).toMatch(/CREATE TABLE/);
      expect(originalSqlDesc.loadSql[0]).toMatch(/SELECT \* FROM public\.orders/);
    });

    it('generates sql and loadSql for partitioned originalSql pre-aggregation', async () => {
      const query = compilers.createQuery(PostgresQuery, {
        measures: ['orders.count'],
        timeDimensions: [{
          dimension: 'orders.created_at',
          granularity: 'month',
          dateRange: ['2017-01-01', '2017-03-31'],
        }],
        preAggregationsSchema: '',
      });

      const preAggregationsDescription: any = query.preAggregations?.preAggregationsDescription();
      expect(preAggregationsDescription.length).toBeGreaterThanOrEqual(1);
      const originalSqlDesc = preAggregationsDescription.find((d: any) => d.type === 'originalSql');
      expect(originalSqlDesc).toBeDefined();

      // preAggregationSql() must produce a valid SELECT from the sqlTable
      expect(originalSqlDesc.sql[0]).toMatch(/SELECT \* FROM public\.orders/);
      expect(originalSqlDesc.loadSql[0]).toMatch(/CREATE TABLE/);
      expect(originalSqlDesc.loadSql[0]).toMatch(/SELECT \* FROM public\.orders/);
    });
  });

  // Regression for the pre-aggregation refresh/metadata path: it builds a query from a
  // rolling pre-agg's references (rolling measure + a time dimension with granularity, but
  // NO date range) just to find the matching pre-aggregation. Matching must succeed without
  // building the outer query's rolling-window time series — which can't render without a date
  // range on dialects that lack generated time series (e.g. Redshift). Pure matching, no DB.
  describe('rolling pre-aggregation matching without a date range', () => {
    const compilers = prepareJsCompiler(`
      cube(\`visitors\`, {
        sql: \`SELECT * FROM visitors\`,

        measures: {
          count: {
            type: \`count\`,
          },
          rollingCount: {
            type: \`count\`,
            rollingWindow: {
              trailing: \`unbounded\`,
            },
          },
        },

        dimensions: {
          id: {
            sql: \`id\`,
            type: \`number\`,
            primaryKey: true,
          },
          source: {
            sql: \`source\`,
            type: \`string\`,
          },
          createdAt: {
            sql: \`created_at\`,
            type: \`time\`,
          },
        },

        preAggregations: {
          partitionedRolling: {
            type: \`rollup\`,
            measures: [CUBE.rollingCount],
            dimensions: [CUBE.source],
            timeDimension: CUBE.createdAt,
            granularity: \`hour\`,
            partitionGranularity: \`month\`,
          },
        },
      });
    `);

    beforeAll(async () => {
      await compilers.compile();
    });

    [PostgresQuery, RedshiftQuery].forEach((QueryClass) => {
      it(`matches the rolling pre-aggregation (${QueryClass.name})`, async () => {
        const query = compilers.createQuery(QueryClass, {
          measures: ['visitors.rollingCount'],
          dimensions: ['visitors.source'],
          timeDimensions: [{
            dimension: 'visitors.createdAt',
            granularity: 'day',
            // no dateRange — the shape the refresh/metadata path builds
          }],
          timezone: 'UTC',
          preAggregationsSchema: '',
        });

        // Must not throw while determining the matching pre-aggregation.
        const preAggregationsDescription: any = query.preAggregations?.preAggregationsDescription();
        const ids = (preAggregationsDescription || []).map((d: any) => d.preAggregationId);
        expect(ids).toContain('visitors.partitionedRolling');
        expect(query.preAggregations?.findPreAggregationForQuery()?.canUsePreAggregation).toEqual(true);
      });
    });
  });

  // Regression: the SQL API sends query-level joinHints when the queried members alone
  // don't determine the join root (e.g. dimensions from `products` and a filter on
  // `customers`, both reachable only through `orders`). Native pre-aggregation matching
  // re-plans the query and must receive those hints too — without them it fails with
  // "Can't find join path to join 'products', 'customers'".
  describe('pre-aggregation matching with query-level join hints', () => {
    const compilers = prepareJsCompiler(`
      cube(\`orders\`, {
        sql: \`SELECT * FROM orders\`,

        joins: {
          customers: {
            relationship: \`many_to_one\`,
            sql: \`\${CUBE.customerId} = \${customers.id}\`,
          },
          products: {
            relationship: \`many_to_one\`,
            sql: \`\${CUBE.productId} = \${products.id}\`,
          },
        },

        dimensions: {
          id: {
            sql: \`id\`,
            type: \`number\`,
            primaryKey: true,
          },
          customerId: {
            sql: \`customer_id\`,
            type: \`number\`,
          },
          productId: {
            sql: \`product_id\`,
            type: \`number\`,
          },
        },
      });

      cube(\`customers\`, {
        sql: \`SELECT * FROM customers\`,

        dimensions: {
          id: {
            sql: \`id\`,
            type: \`number\`,
            primaryKey: true,
          },
          state: {
            sql: \`state\`,
            type: \`string\`,
          },
        },
      });

      cube(\`products\`, {
        sql: \`SELECT * FROM products\`,

        dimensions: {
          id: {
            sql: \`id\`,
            type: \`number\`,
            primaryKey: true,
          },
          name: {
            sql: \`name\`,
            type: \`string\`,
          },
        },
      });
    `);

    beforeAll(async () => {
      await compilers.compile();
    });

    it('matching does not lose query-level join hints', async () => {
      const query = compilers.createQuery(PostgresQuery, {
        measures: [],
        dimensions: ['products.name'],
        filters: [{
          member: 'customers.state',
          operator: 'set',
        }],
        joinHints: [
          ['orders', 'products'],
          ['orders', 'customers'],
        ],
        timezone: 'UTC',
        preAggregationsSchema: '',
      });

      // Must not throw while determining the matching pre-aggregation.
      expect(query.preAggregations?.preAggregationsDescription()).toEqual([]);
      expect(query.buildSqlAndParams()[0]).toMatch(/orders/);
    });
  });
  // `users` and `line_items` have no join between them — only `base_orders` joins both —
  // so the query's joinHints are the only thing naming a root; dropping them while
  // matching throws "Can't find join path to join 'users', 'line_items'".
  describe('a rollup that cannot serve the query does not change how it is planned', () => {
    const compilers = prepareYamlCompiler(`
cubes:
  - name: base_orders
    sql: SELECT * FROM orders
    joins:
      - name: line_items
        sql: "{CUBE.id} = {line_items.order_id}"
        relationship: one_to_many
      - name: users
        sql: "{CUBE.user_id} = {users.id}"
        relationship: many_to_one
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: user_id
        sql: user_id
        type: number
    measures:
      - name: count
        type: count
    pre_aggregations:
      - name: orders_and_line_items_of_users
        measures:
          - count
          - base_orders.line_items.count
          - base_orders.line_items.sum_price
        dimensions:
          - base_orders.users.gender
          - base_orders.users.state

  - name: line_items
    sql: SELECT * FROM line_items
    joins:
      - name: products
        sql: "{CUBE.product_id} = {products.id}"
        relationship: many_to_one
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: order_id
        sql: order_id
        type: number
      - name: product_id
        sql: product_id
        type: number
    measures:
      - name: count
        type: count
      - name: sum_price
        sql: price
        type: sum

  - name: users
    sql: SELECT * FROM users
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: gender
        sql: gender
        type: string
      - name: state
        sql: state
        type: string

  - name: products
    sql: SELECT * FROM products
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: name
        sql: name
        type: string
`);

    beforeAll(async () => {
      await compilers.compile();
    });

    describe.each([
      ['legacy planner', false],
      ['native planner', true],
    ])('%s', (_name, useNativeSqlPlanner) => {
      it('plans a multi-cube query along its own join hints', async () => {
        const query = compilers.createQuery(OpenedPostgresQuery, {
          measures: ['base_orders.count', 'line_items.count'],
          dimensions: ['users.state'],
          joinHints: [
            ['base_orders', 'users'],
            ['base_orders', 'line_items'],
          ],
          timezone: 'UTC',
          preAggregationsSchema: '',
          useNativeSqlPlanner,
        });

        const [sql] = query.buildSqlAndParams();

        expect(query.preAggregations.preAggregationMatch).toBeNull();
        expect(sql).toMatch(/FROM\s+orders\s+AS/);
        expect(sql).toMatch(/LEFT JOIN\s+line_items/);
      });
    });
  });

  // A rollupJoin resolves hop by hop, and each hop needs a leg rollup carrying that hop's key
  // on each side. That is a requirement on every leg rollup, not a limit on how many cubes the
  // chain spans — an interior rollup needs the upstream hop's key too, which no query selects.
  describe('rollupJoin over a join chain', () => {
    const chainSchema = (interiorRollupDimensions: string) => `
      cube('cube_w', {
        sql: \`SELECT 0 as id, 'a' as dim_w\`,
        joins: { cube_x: { relationship: 'many_to_one', sql: \`\${CUBE.dim_w} = \${cube_x.dim_w}\` } },
        dimensions: {
          id: { sql: 'id', type: 'string', primary_key: true },
          dim_w: { sql: 'dim_w', type: 'string' },
        },
        pre_aggregations: {
          www: { dimensions: [dim_w] },
          chainRollupJoin: {
            type: 'rollupJoin',
            dimensions: [dim_w, cube_x.dim_x, cube_y.dim_y, cube_z.dim_z],
            rollups: [www, cube_x.xxx, cube_y.yyy, cube_z.zzz]
          }
        }
      });
      cube('cube_x', {
        sql: \`SELECT 1 as id, 'a' as dim_w, 'b' as dim_x\`,
        joins: { cube_y: { relationship: 'many_to_one', sql: \`\${CUBE.dim_x} = \${cube_y.dim_x}\` } },
        dimensions: {
          id: { sql: 'id', type: 'string', primary_key: true },
          dim_w: { sql: 'dim_w', type: 'string' },
          dim_x: { sql: 'dim_x', type: 'string' },
        },
        pre_aggregations: { xxx: { dimensions: [${interiorRollupDimensions}] } }
      });
      cube('cube_y', {
        sql: \`SELECT 2 as id, 'b' as dim_x, 'c' as dim_y\`,
        joins: { cube_z: { relationship: 'many_to_one', sql: \`\${CUBE.dim_y} = \${cube_z.dim_y}\` } },
        dimensions: {
          id: { sql: 'id', type: 'string', primary_key: true },
          dim_x: { sql: 'dim_x', type: 'string' },
          dim_y: { sql: 'dim_y', type: 'string' },
        },
        pre_aggregations: { yyy: { dimensions: [dim_x, dim_y] } }
      });
      cube('cube_z', {
        sql: \`SELECT 3 as id, 'c' as dim_y, 'd' as dim_z\`,
        dimensions: {
          id: { sql: 'id', type: 'string', primary_key: true },
          dim_y: { sql: 'dim_y', type: 'string' },
          dim_z: { sql: 'dim_z', type: 'string' },
        },
        pre_aggregations: { zzz: { dimensions: [dim_y, dim_z] } }
      });
    `;

    const chainQuery = async (schema: string) => {
      const compilers = prepareJsCompiler(schema);
      await compilers.compile();
      return compilers.createQuery(OpenedPostgresQuery, {
        measures: [],
        dimensions: ['cube_w.dim_w', 'cube_x.dim_x', 'cube_y.dim_y', 'cube_z.dim_z'],
        timezone: 'UTC',
        preAggregationsSchema: '',
        useNativeSqlPlanner: true,
      } as any);
    };

    it('matches a four-cube chain when every leg rollup declares its own keys', async () => {
      const query = await chainQuery(chainSchema('dim_w, dim_x'));

      // A matched rollupJoin is described by its leg rollups, which are what get built; the
      // join itself is named on the match.
      const description: any = query.preAggregations?.preAggregationsDescription();
      expect(description.map((p: any) => p.preAggregationId).sort()).toEqual(
        ['cube_w.www', 'cube_x.xxx', 'cube_y.yyy', 'cube_z.zzz']
      );
      expect(query.preAggregations.preAggregationMatch?.preAggregationName).toEqual('chainRollupJoin');
      expect(query.buildSqlAndParams()[0]).toMatch(/"cube_w__dim_w" = "cube_x__dim_w"/);
    });

    it('names the hop an interior rollup has no key for', async () => {
      const query = await chainQuery(chainSchema('dim_x'));

      // Without the hop, the member and the rollupJoin, the author has nothing to act on —
      // which is what makes this look like a chain-depth limitation.
      for (const expected of [/from "cube_w"/, /to "cube_x"/, /cube_x\.dim_w/, /chainRollupJoin/]) {
        expect(() => query.preAggregations?.preAggregationsDescription()).toThrow(expected);
      }
    });
  });

  // A rollup stores a time dimension truncated to its granularity, so two legs that declare
  // the join key at different granularities hold values that can't be compared.
  describe('rollupJoin whose legs truncate the join key differently', () => {
    const compilers = prepareJsCompiler(
      `
        cube('td_dates', {
          sql: \`SELECT '2026-01-01'::timestamp as day, 'Q1' as quarter_label\`,
          joins: { td_facts: { relationship: 'one_to_many', sql: \`\${CUBE.day} = \${td_facts.day}\` } },
          dimensions: {
            day: { sql: 'day', type: 'time', primary_key: true },
            quarter_label: { sql: 'quarter_label', type: 'string' },
          },
          pre_aggregations: {
            td_dates_rollup: { dimensions: [quarter_label], timeDimension: day, granularity: 'month' },
            td_rollup_join: {
              type: 'rollupJoin',
              measures: [td_facts.total_amount],
              dimensions: [quarter_label],
              timeDimension: td_facts.day,
              granularity: 'day',
              rollups: [td_dates_rollup, td_facts.td_facts_rollup]
            }
          }
        });
        cube('td_facts', {
          sql: \`SELECT 1 as id, '2026-01-01'::timestamp as day, 10 as amount\`,
          dimensions: {
            id: { sql: 'id', type: 'number', primary_key: true },
            day: { sql: 'day', type: 'time' },
          },
          measures: { total_amount: { sql: 'amount', type: 'sum' } },
          pre_aggregations: {
            td_facts_rollup: { measures: [total_amount], timeDimension: day, granularity: 'day' }
          }
        });
      `
    );

    beforeAll(async () => {
      await compilers.compile();
    });

    it('rejects the join instead of comparing differently truncated columns', async () => {
      const query = compilers.createQuery(PostgresQuery, {
        measures: ['td_facts.total_amount'],
        dimensions: ['td_dates.quarter_label'],
        timeDimensions: [{ dimension: 'td_facts.day', granularity: 'day' }],
        timezone: 'UTC',
        preAggregationsSchema: '',
        useNativeSqlPlanner: true,
      } as any);

      for (const expected of [
        /td_dates\.td_dates_rollup stores td_dates\.day truncated to month/,
        /td_facts\.td_facts_rollup stores td_facts\.day truncated to day/,
        /td_rollup_join/,
      ]) {
        expect(() => query.preAggregations?.preAggregationsDescription()).toThrow(expected);
      }
    });
  });

  describe('cubes joined only through a hub', () => {
    // `entities` is reachable only through `hub`, so the members of `ledger`, `categories` and
    // `entities` have no join root on their own.
    const compilers = prepareYamlCompiler(`
cubes:
  - name: hub
    sql: "SELECT 1 AS id, 'o1' AS org_id, 'e1' AS entity_id, 'm1' AS management_id"
    joins:
      - name: ledger
        relationship: one_to_many
        sql: "{CUBE.management_id} = {ledger.management_id}"
      - name: entities
        relationship: many_to_one
        sql: "{CUBE.entity_id} = {entities.id}"
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: org_id
        sql: org_id
        type: string
      - name: entity_id
        sql: entity_id
        type: string
      - name: management_id
        sql: management_id
        type: string
    measures:
      - name: count
        type: count
    pre_aggregations:
      - name: hub_rollup
        dimensions:
          - id
          - org_id
          - entity_id
          - management_id
      - name: income_by_category
        measures:
          - count
          - ledger.amount
        dimensions:
          - ledger.category_id
          - categories.name
          - entities.name
      - name: spoke_only_join
        type: rollup_join
        measures:
          - ledger.amount
        dimensions:
          - ledger.category_id
          - categories.name
          - entities.name
        rollups:
          - hub.hub_rollup
          - ledger.ledger_rollup
          - categories.categories_rollup
          - entities.entities_rollup

  - name: ledger
    sql: "SELECT 1 AS id, 'm1' AS management_id, 'c1' AS category_id, 10 AS amount"
    joins:
      - name: categories
        relationship: many_to_one
        sql: "{CUBE.category_id} = {categories.id}"
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: management_id
        sql: management_id
        type: string
      - name: category_id
        sql: category_id
        type: string
    measures:
      - name: amount
        sql: amount
        type: sum
    pre_aggregations:
      - name: ledger_rollup
        measures:
          - amount
        dimensions:
          - management_id
          - category_id

  - name: categories
    sql: "SELECT 'c1' AS id, 'Fees' AS name"
    dimensions:
      - name: id
        sql: id
        type: string
        primary_key: true
      - name: name
        sql: name
        type: string
    pre_aggregations:
      - name: categories_rollup
        dimensions:
          - id
          - name

  - name: entities
    sql: "SELECT 'e1' AS id, 'Entity' AS name"
    dimensions:
      - name: id
        sql: id
        type: string
        primary_key: true
      - name: name
        sql: name
        type: string
    pre_aggregations:
      - name: entities_rollup
        dimensions:
          - id
          - name
`);

    beforeAll(async () => {
      await compilers.compile();
    });

    const sqlFor = (useNativeSqlPlanner: boolean, query: Record<string, unknown>) => compilers.createQuery(PostgresQuery, { ...query, timezone: 'UTC', preAggregationsSchema: '', useNativeSqlPlanner } as any).buildSqlAndParams()[0];

    for (const useNativeSqlPlanner of [true, false]) {
      const planner = useNativeSqlPlanner ? 'tesseract' : 'legacy';

      it(`[${planner}] serves a rollup whose only hub member is a measure`, () => {
        const sql = sqlFor(useNativeSqlPlanner, {
          measures: ['hub.count', 'ledger.amount'],
          dimensions: ['ledger.category_id', 'categories.name', 'entities.name'],
        });
        expect(sql).toMatch(/hub_income_by_category/);
      });

      it(`[${planner}] is not failed by a pre-aggregation whose members can't be joined`, () => {
        const sql = sqlFor(useNativeSqlPlanner, { dimensions: ['hub.org_id'] });
        expect(sql).toMatch(/hub_hub_rollup/);
      });
    }

    it('[tesseract] reports a pre-aggregation that can\'t be joined when it is asked for by id', () => {
      expect(() => sqlFor(true, {
        measures: ['ledger.amount'],
        dimensions: ['ledger.category_id', 'categories.name', 'entities.name'],
        preAggregationId: 'hub.spoke_only_join',
      })).toThrow(/Can't find join path to join 'ledger', 'categories', 'entities'/);
    });
  });

  // The native build already matches pre-aggregations, so asking for the match after it
  // must not run the planner again. The call order in `getSql` is covered by CompilerApi.test.
  describe('native planner reuses the build\'s pre-aggregation match', () => {
    const compilers = prepareJsCompiler(`
      cube('visits', {
        sql: \`SELECT 1 AS id, 'a' AS source, 'b' AS browser\`,
        measures: { count: { type: 'count' } },
        dimensions: {
          id: { sql: 'id', type: 'number', primaryKey: true },
          source: { sql: 'source', type: 'string' },
          browser: { sql: 'browser', type: 'string' },
        },
        preAggregations: {
          bySource: { measures: [CUBE.count], dimensions: [CUBE.source], external: true },
        },
      });
    `);

    beforeAll(async () => {
      await compilers.compile();
    });

    const buildThenMatch = (dimension: string) => {
      const query = compilers.createQuery(PostgresQuery, {
        measures: ['visits.count'],
        dimensions: [dimension],
        timezone: 'UTC',
        preAggregationsSchema: '',
        externalQueryClass: PostgresQuery,
        useNativeSqlPlanner: true,
      } as any);
      const matchOnlyRun = jest.spyOn(query, 'findPreAggregationForQueryRust');

      const [sql] = query.buildSqlAndParams();

      return {
        sql,
        match: query.preAggregations.findPreAggregationForQuery(),
        external: query.externalPreAggregationQuery(),
        matchOnlyRuns: matchOnlyRun.mock.calls.length,
      };
    };

    it('on a hit', () => {
      const { sql, match, external, matchOnlyRuns } = buildThenMatch('visits.source');

      expect(sql).toContain('visits_by_source');
      expect(match?.preAggregationId).toEqual('visits.bySource');
      expect(external).toEqual(true);
      expect(matchOnlyRuns).toEqual(0);
    });

    it('on a miss', () => {
      const { sql, match, external, matchOnlyRuns } = buildThenMatch('visits.browser');

      expect(sql).not.toContain('visits_by_source');
      expect(match).toBeUndefined();
      expect(external).toEqual(false);
      expect(matchOnlyRuns).toEqual(0);
    });
  });

  // A streamed query compiles with external pre-aggregations disabled: Cube Store can't stream
  describe('disableExternalPreAggregations', () => {
    const compilers = prepareJsCompiler(`
      cube('visits', {
        sql: \`SELECT 1 AS id, 'a' AS source, 'b' AS browser\`,
        measures: { count: { type: 'count' } },
        dimensions: {
          id: { sql: 'id', type: 'number', primaryKey: true },
          source: { sql: 'source', type: 'string' },
          browser: { sql: 'browser', type: 'string' },
        },
        preAggregations: {
          bySource: { measures: [CUBE.count], dimensions: [CUBE.source], external: true },
          byBrowser: { measures: [CUBE.count], dimensions: [CUBE.browser], external: false },
        },
      });
    `);

    beforeAll(async () => {
      await compilers.compile();
    });

    const build = (useNativeSqlPlanner: boolean, dimension: string, disableExternalPreAggregations: boolean) => {
      const query = compilers.createQuery(PostgresQuery, {
        measures: ['visits.count'],
        dimensions: [dimension],
        timezone: 'UTC',
        preAggregationsSchema: '',
        externalQueryClass: PostgresQuery,
        useNativeSqlPlanner,
        disableExternalPreAggregations,
      } as any);
      const [sql] = query.buildSqlAndParams();
      return {
        sql,
        external: query.externalPreAggregationQuery(),
        preAggregations: query.preAggregations.preAggregationsDescription().map(p => p.tableName),
      };
    };

    for (const useNativeSqlPlanner of [true, false]) {
      const planner = useNativeSqlPlanner ? 'tesseract' : 'legacy';

      it(`[${planner}] reads the source instead of a Cube Store pre-aggregation`, () => {
        const { sql, external, preAggregations } = build(useNativeSqlPlanner, 'visits.source', true);

        expect(sql).not.toContain('visits_by_source');
        expect(external).toEqual(false);
        expect(preAggregations).toEqual([]);
      });

      it(`[${planner}] still reads a Cube Store pre-aggregation when allowed`, () => {
        const { sql, external } = build(useNativeSqlPlanner, 'visits.source', false);

        expect(sql).toContain('visits_by_source');
        expect(external).toEqual(true);
      });

      it(`[${planner}] still reads a pre-aggregation in the data source`, () => {
        const { sql, external } = build(useNativeSqlPlanner, 'visits.browser', true);

        expect(sql).toContain('visits_by_browser');
        expect(external).toEqual(false);
      });
    }
  });

  describe('fallback_to_source_outside_build_range', () => {
    const schema = (preAggregation: string) => `
      cubes:
        - name: visits
          sql: SELECT * FROM visits
          measures:
            - name: count
              type: count
            - name: running_count
              type: count
              rolling_window:
                trailing: unbounded
          dimensions:
            - name: id
              sql: id
              type: number
              primary_key: true
            - name: source
              sql: source
              type: string
            - name: created_at
              sql: created_at
              type: time
          pre_aggregations:
            - name: source_table
              type: original_sql
              external: false
${preAggregation}
    `;
    const compilers = prepareYamlCompiler(schema(`
            - name: daily
              measures:
                - count
                - running_count
              dimensions:
                - source
              time_dimension: created_at
              granularity: day
              partition_granularity: month
              fallback_to_source_outside_build_range: true
    `));

    beforeAll(async () => {
      await compilers.compile();
    });

    const build = (useNativeSqlPlanner: boolean, disableRollupPreAggregations: boolean) => {
      const query = compilers.createQuery(PostgresQuery, {
        measures: ['visits.count'],
        dimensions: ['visits.source'],
        timeDimensions: [{
          dimension: 'visits.created_at',
          granularity: 'day',
          dateRange: ['2024-01-01', '2024-01-31'],
        }],
        timezone: 'UTC',
        preAggregationsSchema: '',
        useNativeSqlPlanner,
        disableRollupPreAggregations,
      });
      const [sql] = query.buildSqlAndParams();
      return { sql, preAggregations: query.preAggregations.preAggregationsDescription() };
    };

    for (const useNativeSqlPlanner of [true, false]) {
      const planner = useNativeSqlPlanner ? 'tesseract' : 'legacy';

      it(`[${planner}] the rollup's description carries the option`, () => {
        const { sql, preAggregations } = build(useNativeSqlPlanner, false);

        expect(sql).toContain('visits_daily');
        expect(preAggregations.map(p => [p.tableName, p.fallbackToSourceOutsideBuildRange]))
          .toEqual([['visits_daily', true]]);
        expect(preAggregations[0].matchedTimeDimensionDateRange)
          .toEqual(['2024-01-01T00:00:00.000', '2024-01-31T23:59:59.999']);
      });

      it(`[${planner}] the query without rollups reads the cube's original_sql pre-aggregation`, () => {
        const { sql, preAggregations } = build(useNativeSqlPlanner, true);

        expect(sql).not.toContain('visits_daily');
        expect(sql).toContain('visits_source_table');
        expect(preAggregations.map(p => p.tableName)).toEqual(['visits_source_table']);
      });

      it(`[${planner}] a date filter the rollup has no range for leaves the date range unresolved`, () => {
        const query = compilers.createQuery(PostgresQuery, {
          measures: ['visits.count'],
          dimensions: ['visits.source'],
          timeDimensions: [{ dimension: 'visits.created_at', granularity: 'day' }],
          filters: [{ member: 'visits.created_at', operator: 'afterDate', values: ['2024-01-01'] }],
          timezone: 'UTC',
          preAggregationsSchema: '',
          useNativeSqlPlanner,
        });
        query.buildSqlAndParams();
        const description = query.preAggregations.preAggregationsDescription()
          .find(p => p.tableName === 'visits_daily');

        if (!useNativeSqlPlanner) {
          // The legacy planner doesn't match the rollup to a date filter other than inDateRange
          expect(description).toBeUndefined();
          return;
        }
        expect(description.matchedTimeDimensionDateRange).toBeUndefined();
        expect(description.dateRangeUnresolved).toBe(true);
      });

      it.each([
        { operator: 'gt', values: ['2024-01-01'] },
        { operator: 'gte', values: ['2024-01-01'] },
        { operator: 'lt', values: ['2024-01-31'] },
        { operator: 'equals', values: ['2024-01-15T00:00:00.000'] },
      ])(`[${planner}] a query with a $operator filter on the time dimension doesn't read the rollup`, (filter) => {
        const query = compilers.createQuery(PostgresQuery, {
          measures: ['visits.count'],
          dimensions: ['visits.source'],
          timeDimensions: [{ dimension: 'visits.created_at', granularity: 'day' }],
          filters: [{ member: 'visits.created_at', ...filter }],
          timezone: 'UTC',
          preAggregationsSchema: '',
          useNativeSqlPlanner,
        });
        query.buildSqlAndParams();
        const description = query.preAggregations.preAggregationsDescription()
          .find(p => p.tableName === 'visits_daily');

        // Only date operators mark the range unresolved: a planner that matches the rollup to such a
        // filter has to extend limitsTimeDimension() first
        expect(description).toBeUndefined();
      });

      it(`[${planner}] a rolling window over the date range leaves the date range unresolved`, () => {
        const query = compilers.createQuery(PostgresQuery, {
          measures: ['visits.running_count'],
          timeDimensions: [{
            dimension: 'visits.created_at',
            granularity: 'day',
            dateRange: ['2024-01-01', '2024-01-31'],
          }],
          timezone: 'UTC',
          preAggregationsSchema: '',
          useNativeSqlPlanner,
        });
        query.buildSqlAndParams();
        const description = query.preAggregations.preAggregationsDescription()
          .find(p => p.tableName === 'visits_daily');

        // The window reads every date before the range
        expect(description.matchedTimeDimensionDateRange).toBeUndefined();
        expect(description.dateRangeUnresolved).toBe(true);
      });

      it(`[${planner}] a date range inside a group filter leaves the date range unresolved`, () => {
        const query = compilers.createQuery(PostgresQuery, {
          measures: ['visits.count'],
          dimensions: ['visits.source'],
          timeDimensions: [{ dimension: 'visits.created_at', granularity: 'day' }],
          filters: [{
            or: [
              { member: 'visits.created_at', operator: 'inDateRange', values: ['2024-01-01', '2024-01-31'] },
              { member: 'visits.source', operator: 'equals', values: ['google'] },
            ],
          }],
          timezone: 'UTC',
          preAggregationsSchema: '',
          useNativeSqlPlanner,
        });
        query.buildSqlAndParams();
        const description = query.preAggregations.preAggregationsDescription()
          .find(p => p.tableName === 'visits_daily');

        if (!useNativeSqlPlanner) {
          // The legacy planner doesn't match the rollup to a group filter
          expect(description).toBeUndefined();
          return;
        }
        expect(description.matchedTimeDimensionDateRange).toBeUndefined();
        expect(description.dateRangeUnresolved).toBe(true);
      });

      it(`[${planner}] a query without a date range reads the rollup`, () => {
        const query = compilers.createQuery(PostgresQuery, {
          measures: ['visits.count'],
          dimensions: ['visits.source'],
          timezone: 'UTC',
          preAggregationsSchema: '',
          useNativeSqlPlanner,
        });
        query.buildSqlAndParams();
        const [description] = query.preAggregations.preAggregationsDescription();

        expect(description.tableName).toEqual('visits_daily');
        expect(description.dateRangeUnresolved).toBeUndefined();
      });

      it(`[${planner}] a rollup read through a rollup_lambda doesn't fall back`, async () => {
        const lambdaCompilers = prepareYamlCompiler(schema(`
            - name: lambda
              type: rollup_lambda
              rollups:
                - daily
            - name: daily
              measures:
                - count
              dimensions:
                - source
              time_dimension: created_at
              granularity: day
              partition_granularity: month
              fallback_to_source_outside_build_range: true
        `));
        await lambdaCompilers.compiler.compile();
        const query = lambdaCompilers.createQuery(PostgresQuery, {
          measures: ['visits.count'],
          dimensions: ['visits.source'],
          timeDimensions: [{
            dimension: 'visits.created_at',
            granularity: 'day',
            dateRange: ['2024-01-01', '2024-01-31'],
          }],
          timezone: 'UTC',
          preAggregationsSchema: '',
          useNativeSqlPlanner,
        });
        query.buildSqlAndParams();
        const [description] = query.preAggregations.preAggregationsDescription();

        expect(description.tableName).toEqual('visits_daily');
        expect(description.rollupLambdaId).toEqual('visits.lambda');
        expect(description.fallbackToSourceOutsideBuildRange).toBeUndefined();
      });
    }

    describe('usages of the rollup in a Tesseract query', () => {
      // The usages Tesseract reports for a multi-stage query, set after matching as it fills them
      const descriptionFor = (usages: Record<string, unknown>) => {
        const query = compilers.createQuery(OpenedPostgresQuery, {
          measures: ['visits.count'],
          timeDimensions: [{
            dimension: 'visits.created_at',
            granularity: 'day',
            dateRange: ['2024-01-01', '2024-01-31'],
          }],
          timezone: 'UTC',
          preAggregationsSchema: '',
          useNativeSqlPlanner: true,
        });
        const { preAggregations } = query;
        expect(preAggregations.findPreAggregationForQuery()).toBeDefined();
        preAggregations.preAggregationUsageInfos = [{
          cubeName: 'visits',
          preAggregationName: 'daily',
          external: false,
          usages,
        } as unknown as PreAggregationUsageInfo];
        return preAggregations.preAggregationsDescription().find(p => p.tableName === 'visits_daily');
      };
      const queryRange: [string, string] = ['2024-01-01T00:00:00.000', '2024-01-31T23:59:59.999'];

      it('compares the range a time shift reads with the build range', () => {
        const description = descriptionFor({
          main: { dateRange: queryRange },
          prior_year: { dateRange: ['2023-01-01T00:00:00.000', '2023-01-31T23:59:59.999'] },
        });

        expect(description.matchedTimeDimensionDateRange)
          .toEqual(['2023-01-01T00:00:00.000', '2024-01-31T23:59:59.999']);
        expect(description.dateRangeUnresolved).toBeUndefined();
      });

      it('leaves the date range unresolved for an unbounded usage', () => {
        const description = descriptionFor({
          main: { dateRange: queryRange },
          running: { unbounded: true },
        });

        expect(description.matchedTimeDimensionDateRange).toBeUndefined();
        expect(description.dateRangeUnresolved).toBe(true);
      });
    });

    describe('merging the descriptions of one table across usages', () => {
      const description = (fallback: boolean, matchedTimeDimensionDateRange?: [string, string]) => ({
        tableName: 'visits_daily',
        usageMapping: {},
        fallbackToSourceOutsideBuildRange: fallback || undefined,
        matchedTimeDimensionDateRange,
      });
      const range: [string, string] = ['2024-01-01T00:00:00.000', '2024-01-31T23:59:59.999'];

      it('doesn\'t fall back when a rollup join or lambda leg reads the table, in either order', () => {
        for (const descriptions of [
          [description(true, range), description(false, range)],
          [description(false, range), description(true, range)],
        ]) {
          const [merged] = OpenedPreAggregations.mergeDescriptionsByTable(descriptions);
          expect(merged.fallbackToSourceOutsideBuildRange).toBeUndefined();
          expect(merged.dateRangeUnresolved).toBeUndefined();
        }
      });

      it('leaves the date range unresolved when only one usage has one', () => {
        for (const descriptions of [
          [description(true, range), description(true)],
          [description(true), description(true, range)],
        ]) {
          const [merged] = OpenedPreAggregations.mergeDescriptionsByTable(descriptions);
          expect(merged.fallbackToSourceOutsideBuildRange).toBe(true);
          expect(merged.matchedTimeDimensionDateRange).toBeUndefined();
          expect(merged.dateRangeUnresolved).toBe(true);
        }
      });
    });

    it('takes effect only with partition_granularity', async () => {
      const { compiler } = prepareYamlCompiler(schema(`
            - name: daily
              measures:
                - count
              time_dimension: created_at
              granularity: day
              fallback_to_source_outside_build_range: true
      `));

      await expect(compiler.compile()).rejects.toThrow(
        /Pre-aggregation 'visits.daily' sets fallback_to_source_outside_build_range, which takes effect only with partition_granularity/
      );
    });
  });

  describe('rollupJoin leg read on its own by another part of the query', () => {
    const compilers = prepareYamlCompiler(`
cubes:
  - name: PrimaryCube
    sql: "SELECT 1 AS id, 1 AS secondary_id, 'done' AS action_status"
    data_source: default
    joins:
      - name: SecondaryCube
        relationship: many_to_one
        sql: "{CUBE.secondary_id} = {SecondaryCube.id}"
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: secondary_id
        sql: secondary_id
        type: number
      - name: action_status
        sql: action_status
        type: string
    measures:
      - name: total_count
        type: count
        filters:
          - sql: "{CUBE}.action_status = 'done'"
    pre_aggregations:
      - name: primary_rollup
        measures:
          - total_count
        dimensions:
          - secondary_id
          - action_status
      - name: joined_rollup
        type: rollup_join
        measures:
          - PrimaryCube.total_count
          - SecondaryCube.total_contract_value
        dimensions:
          - PrimaryCube.secondary_id
          - SecondaryCube.location_id
        rollups:
          - PrimaryCube.primary_rollup
          - SecondaryCube.main

  - name: SecondaryCube
    sql: "SELECT 1 AS id, 10 AS location_id, 100 AS contract_value"
    data_source: secondary
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: location_id
        sql: location_id
        type: number
    measures:
      - name: total_contract_value
        sql: contract_value
        type: sum
    pre_aggregations:
      - name: main
        measures:
          - total_contract_value
        dimensions:
          - id
          - location_id
`);

    beforeAll(async () => {
      await compilers.compile();
    });

    // Every pre-aggregation table the SQL reads must be one the orchestrator is told to load.
    const expectEveryReadTableLoaded = (measures: string[]) => {
      const query = compilers.createQuery(PostgresQuery, {
        measures,
        dimensions: ['SecondaryCube.location_id'],
        timezone: 'UTC',
        preAggregationsSchema: '',
        useNativeSqlPlanner: true,
      } as any);
      const [sql] = query.buildSqlAndParams();

      expect(query.preAggregations?.findPreAggregationForQuery()?.preAggregationId).toEqual('PrimaryCube.joined_rollup');

      const loadedTables = (query.preAggregations?.preAggregationsDescription() as any[]).flatMap(
        d => [d.tableName, ...Object.keys(d.usageMapping ?? {}).map(suffix => `${d.tableName}${suffix}`)]
      );
      const readTables = [...sql.matchAll(/(?:FROM|JOIN)\s+(\w+)\s+AS/g)]
        .map(([, table]) => table)
        .filter(table => !table.startsWith('cte_'));
      expect(readTables.length).toBeGreaterThan(0);
      expect(loadedTables).toEqual(expect.arrayContaining(readTables));
    };

    it('serves a measure of the base cube by a dimension of the joined cube', () => {
      expectEveryReadTableLoaded(['PrimaryCube.total_count']);
    });

    // The joined cube's measure reads SecondaryCube.main on its own, next to the rollupJoin.
    it('loads a leg rollup for each usage that reads it', () => {
      expectEveryReadTableLoaded(['PrimaryCube.total_count', 'SecondaryCube.total_contract_value']);
    });

    describe('descriptions of one table from several usages', () => {
      const description = (usageMapping: Record<string, unknown>, matchedTimeDimensionDateRange?: [string, string]) => ({
        tableName: 'secondary_cube_main',
        usageMapping,
        matchedTimeDimensionDateRange,
      });

      it('keep the usages of all of them', () => {
        const merged = OpenedPreAggregations.mergeDescriptionsByTable([
          description({ __usage_1: {} }),
          description({ __usage_0: {} }),
        ]);
        expect(merged.length).toEqual(1);
        expect(Object.keys(merged[0].usageMapping).sort()).toEqual(['__usage_0', '__usage_1']);
      });

      it('read partitions spanning every matched date range', () => {
        const [merged] = OpenedPreAggregations.mergeDescriptionsByTable([
          description({ __usage_0: {} }, ['2024-02-01T00:00:00.000', '2024-02-28T23:59:59.999']),
          description({ __usage_1: {} }, ['2024-01-01T00:00:00.000', '2024-01-31T23:59:59.999']),
        ]);
        expect(merged.matchedTimeDimensionDateRange).toEqual(['2024-01-01T00:00:00.000', '2024-02-28T23:59:59.999']);
      });

      it('read every partition when one of them does', () => {
        const [merged] = OpenedPreAggregations.mergeDescriptionsByTable([
          description({ __usage_0: {} }, ['2024-01-01T00:00:00.000', '2024-01-31T23:59:59.999']),
          description({ __usage_1: {} }),
        ]);
        expect(merged.matchedTimeDimensionDateRange).toBeUndefined();
      });
    });
  });
});

describe('cubeStorePreAggregationsSchema', () => {
  const schema = `
    cube(\`orders\`, {
      sql: \`SELECT * FROM orders\`,

      measures: {
        count: {
          type: \`count\`,
        },
      },

      dimensions: {
        id: {
          sql: \`id\`,
          type: \`number\`,
          primaryKey: true,
        },
        status: {
          sql: \`status\`,
          type: \`string\`,
        },
      },

      preAggregations: {
        inSource: {
          measures: [CUBE.count],
          external: false,
        },
        inCubeStore: {
          measures: [CUBE.count],
          dimensions: [CUBE.status],
          external: true,
        },
        aliased: {
          sqlAlias: \`al\`,
          measures: [CUBE.count],
          dimensions: [CUBE.id],
          external: true,
        },
      },
    });
  `;

  const build = async (
    query: Record<string, unknown>,
    cubeStorePreAggregationsSchema?: string,
    { queryClass: QueryClass = PostgresQuery, preAggregationsSchema = 'src_pre_aggs' }: {
      queryClass?: typeof PostgresQuery | typeof MysqlQuery,
      preAggregationsSchema?: string,
    } = {},
  ) => {
    const compilers = prepareJsCompiler(schema);
    await compilers.compiler.compile();
    const q = compilers.createQuery(QueryClass, {
      ...query,
      preAggregationsSchema,
      cubeStorePreAggregationsSchema,
      externalQueryClass: CubeStoreQuery,
    });
    const [sql] = q.buildSqlAndParams();
    const [description]: FullPreAggregationDescription[] = q.preAggregations.preAggregationsDescription();
    return { sql, description };
  };

  it('puts the tables of external pre-aggregations in the Cube Store schema', async () => {
    const { sql, description } = await build(
      { measures: ['orders.count'], dimensions: ['orders.status'] },
      'cs_pre_aggs',
    );

    expect(description.tableName).toEqual('cs_pre_aggs.orders_in_cube_store');
    expect(description.preAggregationsSchema).toEqual('cs_pre_aggs');
    expect(description.sourcePreAggregationsSchema).toEqual('src_pre_aggs');
    expect(description.cubeStorePreAggregationsSchema).toEqual('cs_pre_aggs');
    // The loader swaps the name for the data source's before running it there
    expect(description.loadSql[0]).toContain('CREATE TABLE cs_pre_aggs.orders_in_cube_store AS');
    expect(sql).toContain('cs_pre_aggs.orders_in_cube_store');
    expect(sql).not.toContain('src_pre_aggs');
  });

  it('resolves the schema of a pre-aggregation named by its sqlAlias', async () => {
    const { sql, description } = await build(
      { measures: ['orders.count'], dimensions: ['orders.id'] },
      'cs_pre_aggs',
    );

    expect(description.tableName).toEqual('cs_pre_aggs.orders_al');
    expect(sql).toContain('cs_pre_aggs.orders_al');
  });

  it('keeps the tables of pre-aggregations in the data source in its schema', async () => {
    const { sql, description } = await build({ measures: ['orders.count'] }, 'cs_pre_aggs');

    expect(description.tableName).toEqual('src_pre_aggs.orders_in_source');
    expect(description.preAggregationsSchema).toEqual('src_pre_aggs');
    expect(sql).toContain('src_pre_aggs.orders_in_source');
    expect(sql).not.toContain('cs_pre_aggs');
  });

  it('puts every table in the pre-aggregations schema when unset', async () => {
    const { sql, description } = await build({ measures: ['orders.count'], dimensions: ['orders.status'] });

    expect(description.tableName).toEqual('src_pre_aggs.orders_in_cube_store');
    expect(description.preAggregationsSchema).toEqual('src_pre_aggs');
    expect(description.cubeStorePreAggregationsSchema).toBeUndefined();
    expect(sql).toContain('src_pre_aggs.orders_in_cube_store');
  });

  // MySQL's 64-symbol limit is on the names of the temp tables it builds, in the
  // pre-aggregations schema, not on the names the tables get in Cube Store
  it('checks the MySQL table name length on the name in the data source', async () => {
    const query = { measures: ['orders.count'], dimensions: ['orders.status'] };
    const long = 'a_schema_name_long_enough_to_exceed_the_limit';

    const { description } = await build(query, long, { queryClass: MysqlQuery });
    expect(description.tableName).toEqual(`${long}.orders_in_cube_store`);

    await expect(build(query, 'cs_pre_aggs', { queryClass: MysqlQuery, preAggregationsSchema: long }))
      .rejects.toThrow(`longer than 64 symbols. Consider using the 'sqlAlias' attribute in your cube and in your pre-aggregation definition for ${long}.orders_in_cube_store`);
  });
});
