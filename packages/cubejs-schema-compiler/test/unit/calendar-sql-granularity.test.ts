import { PostgresQuery } from '../../src/adapter/PostgresQuery';
import { prepareYamlCompiler } from './PrepareCompiler';

describe('Calendar cube granularities defined with sql', () => {
  // language=YAML
  const modelWith = (granularity: string) => `
cubes:
  - name: fiscal_calendar
    calendar: true
    sql: >
      SELECT '2023-12-17'::DATE AS cal_date, '2023-12-17'::DATE AS wk_start_dt UNION ALL
      SELECT '2023-12-24'::DATE, '2023-12-24'::DATE
    dimensions:
      - name: date_key
        sql: cal_date
        type: time
        primary_key: true
      - name: date
        sql: cal_date
        type: time
        granularities:
${granularity}

  - name: sales
    sql: >
      SELECT 1 AS id, '2023-12-24'::DATE AS date, 100 AS amount
    joins:
      - name: fiscal_calendar
        sql: "{CUBE}.date = {fiscal_calendar.date_key}"
        relationship: many_to_one
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
    measures:
      - name: total_amount
        sql: amount
        type: sum

views:
  - name: sales_view
    cubes:
      - join_path: sales
        includes:
          - total_amount
      - join_path: sales.fiscal_calendar
        includes:
          - date
`;

  const sqlOverride = (name: string) => `          - name: ${name}
            sql: "{CUBE}.wk_start_dt"`;

  const expectCalendarSql = (compilers: any, dimension: string, granularity: string) => {
    const query = compilers.createQuery(PostgresQuery, {
      measures: ['sales.total_amount'],
      timeDimensions: [{ dimension, granularity }],
      timezone: 'UTC',
      useNativeSqlPlanner: true,
    });
    const sql = query.buildSqlAndParams()[0].replace(/\s+/g, ' ');

    expect(sql).toMatch(new RegExp(`"fiscal_calendar"\\.wk_start_dt "${dimension.replace('.', '__')}_${granularity}"`));
    expect(sql).not.toMatch(/date_trunc/i);
  };

  const compile = async (granularity: string) => {
    const compilers = prepareYamlCompiler(modelWith(granularity));
    await compilers.compile();
    return compilers;
  };

  it('rejects a sql override named after a non-predefined granularity', async () => {
    await expect(compile(sqlOverride('fiscal_week'))).rejects.toThrow(
      /granularity defined with 'sql' must be named after one of the predefined granularities/
    );
  });

  it('reports two sql overrides on the cube that defines them, also when another cube extends it', async () => {
    const model = modelWith(`${sqlOverride('week')}\n${sqlOverride('Week')}`)
      .replace('cubes:\n', 'cubes:\n  - name: a_child\n    extends: fiscal_calendar\n\n');
    const compilers = prepareYamlCompiler(model);

    await expect(compilers.compile()).rejects.toThrow(
      /fiscal_calendar cube: Dimension 'fiscal_calendar\.date' defines granularities 'week' and 'Week', which name the same predefined granularity 'week'/
    );
  });

  it('keeps a custom granularity named like an Object.prototype member', async () => {
    const compilers = await compile(`${sqlOverride('Week')}
          - name: constructor
            interval: 2 week
            origin: "2025-01-01"`);
    const { granularities } = (compilers.cubeEvaluator.getCubeDefinition('fiscal_calendar').dimensions as any).date;

    expect(Object.keys(granularities)).toEqual(['week', 'constructor']);
  });

  describe.each([
    ['week', 'week'],
    ['Week', 'week'],
    ['MONTH', 'month'],
  ])('a sql override named %s', (name, canonical) => {
    it(`is applied to queries by ${canonical}`, async () => {
      const compilers = await compile(sqlOverride(name));

      expectCalendarSql(compilers, 'fiscal_calendar.date', canonical);
    });

    it(`is applied to queries through a view by ${canonical}`, async () => {
      const compilers = await compile(sqlOverride(name));

      expectCalendarSql(compilers, 'sales_view.date', canonical);
    });

    it(`is listed in the meta as ${canonical}`, async () => {
      const compilers = await compile(sqlOverride(name));
      const granularityNames = (cube: string) => compilers.metaTransformer.cubes
        .map((def: any) => def.config)
        .find((def: any) => def.name === cube)
        .dimensions.find((d: any) => d.name === `${cube}.date`)
        .granularities.map((g: any) => g.name);

      expect(granularityNames('fiscal_calendar')).toEqual([canonical]);
      expect(granularityNames('sales_view')).toEqual([canonical]);
    });
  });

  describe.each([
    ['legacy planner', false],
    ['native planner', true],
  ])('%s', (_name, useNativeSqlPlanner) => {
    const newQuery = (compilers: any, query: any) => compilers.createQuery(PostgresQuery, { ...query, timezone: 'UTC', useNativeSqlPlanner });

    it('keeps queries that do not touch the calendar cube working', async () => {
      const compilers = await compile(sqlOverride('week'));
      const query = newQuery(compilers, { measures: ['sales.total_amount'] });

      expect(() => query.preAggregations.canUseTransformedQuery()).not.toThrow();
      expect(() => query.buildSqlAndParams()).not.toThrow();
    });

    it('keeps queries using the overridden granularity working', async () => {
      const compilers = await compile(sqlOverride('week'));
      const query = newQuery(compilers, {
        measures: ['sales.total_amount'],
        timeDimensions: [{ dimension: 'fiscal_calendar.date', granularity: 'week' }],
      });

      expect(() => query.preAggregations.canUseTransformedQuery()).not.toThrow();
      expect(() => query.buildSqlAndParams()).not.toThrow();
    });

    it('keeps hierarchies of interval based granularities', async () => {
      const compilers = await compile(`          - name: fortnight
            interval: 2 week
            origin: "2025-01-01"`);
      const query = newQuery(compilers, { measures: ['sales.total_amount'] });

      expect(query.granularityHierarchies()['fiscal_calendar.date.fortnight'])
        .toEqual(['fortnight', 'day', 'hour', 'minute', 'second']);
    });
  });

  describe('granularity without an interval reaching the query', () => {
    // Validation rejects such a granularity, so it is injected into the compiled
    // model to check that it stays contained to the queries that ask for it.
    const compileWithInjected = async () => {
      const compilers = await compile(sqlOverride('week'));
      const dimension: any = compilers.cubeEvaluator.symbols.fiscal_calendar.date;
      dimension.granularities.fiscal_week = { sql: () => 'wk_start_dt' };
      return compilers;
    };

    it('does not affect queries that do not use it', async () => {
      const compilers = await compileWithInjected();
      const query = compilers.createQuery(PostgresQuery, {
        measures: ['sales.total_amount'],
        timezone: 'UTC',
      });

      expect(() => query.preAggregations.canUseTransformedQuery()).not.toThrow();
      expect(query.granularityHierarchies()['fiscal_calendar.date.fiscal_week']).toBeUndefined();
    });

    it('fails with a readable error when a query uses it', async () => {
      const compilers = await compileWithInjected();

      expect(() => compilers.createQuery(PostgresQuery, {
        measures: ['sales.total_amount'],
        timeDimensions: [{ dimension: 'fiscal_calendar.date', granularity: 'fiscal_week' }],
        timezone: 'UTC',
      })).toThrow(/is defined with 'sql', which is only supported for predefined granularities/);
    });
  });
});
