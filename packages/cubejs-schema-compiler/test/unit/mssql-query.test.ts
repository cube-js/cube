import booleanFixture from '../fixtures/mssql-boolean-contexts';
import { QueryAlias } from '@cubejs-backend/shared';
import { NativeInstance } from '@cubejs-backend/native';
import { MssqlQuery } from '../../src/adapter/MssqlQuery';
import { prepareJsCompiler } from './PrepareCompiler';
import { createJoinedCubesSchema } from './utils';

describe('MssqlQuery', () => {
  it('provides NULL-preserving SQL API boolean context templates', () => {
    const templates = MssqlQuery.prototype.sqlTemplates();

    for (const [path, expected] of Object.entries(booleanFixture.templates)) {
      const [section, name] = path.split('/');
      expect(templates[section][name]).toBe(expected);
    }
  });

  it('renders SQL API EXTRACT through DATEPART, leaving unsupported date parts to fail', async () => {
    const engine = new NativeInstance().newJinjaEngine({ debugInfo: false, filters: {}, workers: 1 });
    // The engine renders model files: variables arrive in COMPILE_CONTEXT and are JSON escaped unless safe
    const variables = '{% set date_part = COMPILE_CONTEXT.date_part|safe %}{% set expr = COMPILE_CONTEXT.expr|safe %}';
    engine.loadTemplate('extract', `${variables}${MssqlQuery.prototype.sqlTemplates().expressions.extract}`);
    const render = (datePart: string) => engine.renderTemplate('extract', { date_part: datePart, expr: 'd' }, null);

    expect(await render('month')).toBe('CAST(DATEPART(month, d) AS DECIMAL(10, 0))');
    expect(await render('week')).toBe('CAST(DATEPART(ISO_WEEK, d) AS DECIMAL(10, 0))');
    expect(await render('doy')).toBe('CAST(DATEPART(DAYOFYEAR, d) AS DECIMAL(10, 0))');
    expect(await render('hour')).toBe('CAST(DATEPART(hour, CAST(d AS DATETIME2)) AS DECIMAL(10, 0))');
    expect(await render('dow')).toBe('CAST((DATEPART(WEEKDAY, d) + @@DATEFIRST - 1) % 7 AS DECIMAL(10, 0))');
    // DATEPART(MILLISECOND) is not PostgreSQL's MILLISECONDS, which includes the seconds
    expect(await render('milliseconds')).toBe('EXTRACT(milliseconds FROM d)');
  });

  const compilers = prepareJsCompiler(`
    cube(\`visitors\`, {
      sql: \`
      select * from visitors
      \`,

      measures: {
        count: {
          type: 'count'
        },

        unboundedCount: {
          type: 'count',
          rollingWindow: {
            trailing: 'unbounded'
          }
        }
      },

      dimensions: {
        id: {
          sql: 'id',
          type: 'number',
          primaryKey: true,
        },

        createdAt: {
          type: 'time',
          sql: 'created_at'
        },

        source: {
          type: 'string',
          sql: 'source'
        },
      }
    })

    cube(\`Deals\`, {
      sql: \`select * from deals\`,

      measures: {
        amount: {
          sql: \`amount\`,
          type: \`sum\`
        }
      },

      dimensions: {
        salesManagerId: {
          sql: \`sales_manager_id\`,
          type: 'string',
          primaryKey: true
        }
      }
    })

    cube(\`SalesManagers\`, {
      sql: \`select * from sales_managers\`,

      joins: {
        Deals: {
          relationship: \`hasMany\`,
          sql: \`\${SalesManagers}.id = \${Deals}.sales_manager_id\`
        }
      },

      measures: {
        averageDealAmount: {
          sql: \`\${dealsAmount}\`,
          type: \`avg\`
        }
      },

      dimensions: {
        id: {
          sql: \`id\`,
          type: \`string\`,
          primaryKey: true
        },

        dealsAmount: {
          sql: \`\${Deals.amount}\`,
          type: \`number\`,
          subQuery: true
        }
      }
    });
    `);

  const joinedSchemaCompilers = prepareJsCompiler(createJoinedCubesSchema());

  it('renders a scalar null discriminator for SQL API pushdown sorting', async () => {
    await compilers.compile();

    const query = compilers.createQuery(MssqlQuery, {
      measures: ['visitors.count'],
      dimensions: ['visitors.source'],
    });

    // SQL API pushdown uses expressions.sort, rather than the regular query's
    // order_by template. T-SQL rejects a bare IS NULL predicate in ORDER BY and
    // can report the subsequent FETCH NEXT clause as the failing syntax.
    const { sort } = query.sqlTemplates().expressions;
    expect(sort).toContain('CASE WHEN {{ expr }} IS NULL THEN 1 ELSE 0 END');
    // The discriminator's direction depends on null placement, independently
    // of the value's direction. NULL maps to 1, so DESC puts NULLs first.
    expect(sort).toContain('END {% if nulls_first %}DESC{% else %}ASC{% endif %},');
    expect(sort).toContain('{{ expr }} {% if asc %}ASC{% else %}DESC{% endif %}');
  });

  it('should group by the created_at field on the calculated granularity for unbounded trailing windows',
    () => compilers.compile().then(() => {
      const query = compilers.createQuery(MssqlQuery, {
        measures: ['visitors.count', 'visitors.unboundedCount'],
        timeDimensions: [
          {
            dimension: 'visitors.createdAt',
            granularity: 'week',
            dateRange: ['2017-01-01', '2017-01-30'],
          },
        ],
        timezone: 'America/Los_Angeles',
        order: [
          {
            id: 'visitors.createdAt',
          },
        ],
      });

      const queryAndParams = query.buildSqlAndParams();

      const queryString = queryAndParams[0];
      // The native planner groups by the calculated-granularity expression
      // directly (the legacy planner grouped by a time-series CTE alias).
      expect(queryString).toContain('GROUP BY dateadd(day, DATEDIFF(day, \'17530101\', CAST("visitors".created_at AT TIME ZONE \'UTC\' AT TIME ZONE \'Pacific Standard Time\' AS DATETIME2)) / 7 * 7, \'17530101\')');
    }));

  it('should group by both time and regular dimensions on rolling windows',
    () => compilers.compile().then(() => {
      const query = compilers.createQuery(MssqlQuery, {
        measures: ['visitors.count', 'visitors.unboundedCount'],
        dimensions: ['visitors.source'],
        timeDimensions: [
          {
            dimension: 'visitors.createdAt',
            granularity: 'week',
            dateRange: ['2017-01-01', '2017-01-30'],
          },
        ],
        timezone: 'America/Los_Angeles',
        order: [
          {
            id: 'visitors.createdAt',
          },
        ],
      });

      const queryAndParams = query.buildSqlAndParams();

      const queryString = queryAndParams[0];
      // The native planner groups by the regular dimension and the
      // calculated-granularity expression (legacy used a time-series CTE alias).
      expect(queryString).toContain('GROUP BY "visitors".source, dateadd(day, DATEDIFF(day, \'17530101\', CAST("visitors".created_at AT TIME ZONE \'UTC\' AT TIME ZONE \'Pacific Standard Time\' AS DATETIME2)) / 7 * 7, \'17530101\')');
    }));

  it('should not include order by clauses in subqueries',
    () => compilers.compile().then(() => {
      const query = compilers.createQuery(MssqlQuery, {
        dimensions: ['SalesManagers.id', 'SalesManagers.dealsAmount'],
      });

      const subQueryDimensions = query.collectFromMembers(
        false,
        query.collectSubQueryDimensionsFor.bind(query),
        'collectSubQueryDimensionsFor'
      );

      const queryAndParams = query.buildSqlAndParams();
      const subQuery: any = query.subQueryJoin(subQueryDimensions[0]);

      expect(/ORDER BY/.test(subQuery.sql)).toEqual(false);
      expect(queryAndParams[0]).toMatch(/ORDER BY/);
    }));

  it('should not include group by clauses if ungrouped is set to true in query',
    () => compilers.compile().then(() => {
      const query = compilers.createQuery(MssqlQuery, {
        dimensions: ['visitors.createdAt', 'visitors.source'],
        ungrouped: true,
        allowUngroupedWithoutPrimaryKey: true,
      });

      const queryAndParams = query.buildSqlAndParams();
      const queryString = queryAndParams[0];

      expect(/GROUP BY/.test(queryString)).toEqual(false);
    }));

  it('renders rowLimit: 0 as TOP 0 without an invalid FETCH NEXT 0', async () => {
    await compilers.compile();

    // With an ORDER BY the template would normally emit OFFSET/FETCH NEXT, but T-SQL
    // rejects `FETCH NEXT 0 ROWS ONLY`, so a zero limit has to go through TOP
    const query = compilers.createQuery(MssqlQuery, {
      measures: ['visitors.count'],
      dimensions: ['visitors.source'],
      order: [{ id: 'visitors.source', desc: false }],
      timezone: 'UTC',
      rowLimit: 0,
    });

    const sql = query.buildSqlAndParams()[0];

    expect(sql).toContain('TOP 0');
    expect(sql).not.toContain('FETCH NEXT');
  });

  it('renders rowLimit: 0 with an offset as TOP 0 and no OFFSET tail', async () => {
    await compilers.compile();

    // T-SQL forbids TOP together with OFFSET/FETCH, and a zero limit yields no rows
    // whatever the offset is, so the whole OFFSET/FETCH tail has to go
    const query = compilers.createQuery(MssqlQuery, {
      measures: ['visitors.count'],
      dimensions: ['visitors.source'],
      order: [{ id: 'visitors.source', desc: false }],
      timezone: 'UTC',
      rowLimit: 0,
      offset: 10,
    });

    const sql = query.buildSqlAndParams()[0];

    expect(sql).toContain('TOP 0');
    expect(sql).not.toContain('FETCH NEXT');
    expect(sql).not.toContain('OFFSET');
  });

  it('still renders OFFSET/FETCH NEXT for a non-zero rowLimit with an offset', async () => {
    await compilers.compile();

    const query = compilers.createQuery(MssqlQuery, {
      measures: ['visitors.count'],
      dimensions: ['visitors.source'],
      order: [{ id: 'visitors.source', desc: false }],
      timezone: 'UTC',
      rowLimit: 5,
      offset: 10,
    });

    const sql = query.buildSqlAndParams()[0];

    expect(sql).toContain('OFFSET 10 ROWS');
    expect(sql).toContain('FETCH NEXT 5 ROWS ONLY');
    expect(sql).not.toContain('TOP');
  });

  it('renders DISTINCT before TOP in the select template', async () => {
    await compilers.compile();

    const query = compilers.createQuery(MssqlQuery, {
      measures: ['visitors.count'],
      timezone: 'UTC',
      rowLimit: 0,
    });

    // T-SQL clause order is SELECT [ALL | DISTINCT] [TOP (expr)], so `SELECT TOP 0 DISTINCT`
    // is a syntax error. A single select carrying both is reachable through the cubesql
    // wrapper (`SELECT DISTINCT ... LIMIT 0`), which can't be built from here, so the
    // template itself is what gets pinned
    const { select } = query.sqlTemplates().statements;

    expect(select).toContain('DISTINCT');
    expect(select).toContain('TOP');
    expect(select.indexOf('DISTINCT')).toBeLessThan(select.indexOf('TOP'));
  });

  it('keeps rowLimit: 0 out of the legacy limit clauses', async () => {
    await compilers.compile();

    const query = compilers.createQuery(MssqlQuery, {
      measures: ['visitors.count'],
      timezone: 'UTC',
      rowLimit: 0,
      offset: 10,
    });

    expect(query.topLimit()).toEqual(' TOP 0');
    expect(query.groupByDimensionLimit()).toEqual('');
    // The legacy rollup query in PreAggregations renders no topLimit(), so the zero limit
    // has to come from this hook or that statement would scan the whole rollup
    expect(query.zeroRowLimitTopClause()).toEqual(' TOP 0');
  });

  it('renders no leading zero-limit clause for a non-zero rowLimit', async () => {
    await compilers.compile();

    const query = compilers.createQuery(MssqlQuery, {
      measures: ['visitors.count'],
      timezone: 'UTC',
      rowLimit: 5,
    });

    expect(query.zeroRowLimitTopClause()).toEqual('');
  });

  it('renders TOP 0 in the legacy-planner pre-aggregation rollup query', async () => {
    // The rollup statement in PreAggregations renders no topLimit(), and T-SQL cannot put a
    // zero limit in a trailing clause, so without zeroRowLimitTopClause() a `rowLimit: 0`
    // query served from a pre-aggregation would scan the whole rollup
    const preAggCompilers = prepareJsCompiler(`
      cube('visits', {
        sql: 'SELECT * FROM visits',

        preAggregations: {
          bySource: {
            measures: [CUBE.count],
            dimensions: [CUBE.source],
          },
        },

        measures: {
          count: { type: 'count' },
        },

        dimensions: {
          id: { sql: 'id', type: 'number', primaryKey: true },
          source: { sql: 'source', type: 'string' },
        },
      });
    `);
    await preAggCompilers.compile();

    const queryOptions = {
      measures: ['visits.count'],
      dimensions: ['visits.source'],
      timezone: 'UTC',
      useNativeSqlPlanner: false,
      preAggregationsSchema: '',
    };

    const zeroLimit = preAggCompilers.createQuery(MssqlQuery, { ...queryOptions, rowLimit: 0 });

    const zeroLimitSql = zeroLimit.buildSqlAndParams()[0];

    expect(zeroLimit.preAggregations.findPreAggregationForQuery()).toBeDefined();
    expect(zeroLimitSql).toContain('TOP 0');

    const nonZeroLimit = preAggCompilers.createQuery(MssqlQuery, { ...queryOptions, rowLimit: 5 });

    // Non-zero limits keep their existing rendering on this path
    expect(nonZeroLimit.buildSqlAndParams()[0]).not.toContain('TOP 0');
  });

  it('keeps DISTINCT and TOP 0 in a valid order for a multiplied-measure query', async () => {
    await joinedSchemaCompilers.compile();

    // Multiplied measures make the full-key-aggregate path emit DISTINCT keys sub-selects
    // alongside the TOP 0 outer select
    const query = joinedSchemaCompilers.createQuery(MssqlQuery, {
      measures: ['B.bval_sum', 'C.count'],
      dimensions: ['B.bid'],
      order: [{ id: 'B.bid', desc: false }],
      timezone: 'UTC',
      rowLimit: 0,
    });

    const sql = query.buildSqlAndParams()[0];

    expect(sql).toContain('TOP 0');
    expect(sql).toContain('DISTINCT');
    expect(sql).not.toMatch(/TOP\s+0\s+DISTINCT/);
  });

  it('aggregating on top of sub-queries', async () => {
    await joinedSchemaCompilers.compile();
    const query = joinedSchemaCompilers.createQuery(MssqlQuery, {
      dimensions: ['E.eval'],
      measures: ['B.bval_sum'],
      order: [{ id: 'B.bval_sum' }],
    });
    const sql = query.buildSqlAndParams();
    // eslint-disable-next-line no-useless-escape
    const re = new RegExp(`(GROUP BY)(\n|.)+("${QueryAlias.AGG_SUB_QUERY_KEYS}"\."e__eval")`);
    expect(re.test(sql[0])).toBeTruthy();
  });
});
