import { PostgresQuery } from '../../src';
import { prepareJsCompiler, prepareYamlCompiler } from './PrepareCompiler';

const cubes = `
cubes:
  - name: calendar
    sql_table: calendar
    dimensions:
      - name: dt_ts
        sql: dt_ts
        type: time
        primary_key: true
        granularities:
          - name: fiscal_year
            interval: 1 year
            offset: 3 months
      - name: dt_year
        sql: dt_year
        type: string
      - name: dt_year_month
        sql: dt_year_month
        type: string

  - name: subscriptions
    sql_table: subscriptions
    joins:
      - name: calendar
        alias: purchase_cal
        sql: "{CUBE}.purchase_date = {purchase_cal.dt_ts}"
        relationship: many_to_one
      - name: calendar
        alias: cancel_cal
        sql: "{CUBE}.cancel_date = {cancel_cal.dt_ts}"
        relationship: many_to_one
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: cancel_year
        sql: "to_char(cancel_date, 'YYYY')"
        type: string
      - name: cancel_date
        sql: cancel_date
        type: time
    measures:
      - name: count
        type: count

  - name: carts
    sql_table: carts
    joins:
      - name: calendar
        sql: "{CUBE}.created_date = {calendar.dt_ts}"
        relationship: many_to_one
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
    measures:
      - name: count
        type: count
`;

const view = (cancellationsRemap: string) => `
views:
  - name: biz
    dimensions:
      - name: date
        shared: true
        title: Date
      - name: year
        shared: true
    cubes:
      - join_path: calendar
        includes: [dt_year_month]
        dimension_remap:
          date: calendar.dt_ts
          year: calendar.dt_year
      - join_path: subscriptions
        alias: purchases
        prefix: true
        includes: [count]
        dimension_remap:
          date: subscriptions.purchase_cal.dt_ts
          year: subscriptions.purchase_cal.dt_year
      - join_path: subscriptions
        alias: cancellations
        prefix: true
        includes: [count]
        dimension_remap:
${cancellationsRemap}
      - join_path: carts
        prefix: true
        includes: [count]
        dimension_remap:
          date: carts.calendar.dt_ts
          year: carts.calendar.dt_year
`;

const cancelCalendar = `
          date: subscriptions.cancel_cal.dt_ts
          year: subscriptions.cancel_cal.dt_year`;

describe('View shared dimensions', () => {
  it('takes the type of its remaps and the granularities all of them have', async () => {
    const { compiler, cubeEvaluator } = prepareYamlCompiler(cubes + view(cancelCalendar));
    await compiler.compile();

    const { dimensions } = cubeEvaluator.cubeFromPath('biz');
    expect(dimensions.date).toMatchObject({ type: 'time', shared: true, title: 'Date' });
    expect(Object.keys(dimensions.date.granularities || {})).toEqual(['fiscal_year']);
    expect(dimensions.year).toMatchObject({ type: 'string', shared: true });
  });

  it('gives a shared dimension no SQL, so it aliases no member', async () => {
    const { compiler, cubeEvaluator } = prepareYamlCompiler(cubes + view(cancelCalendar));
    await compiler.compile();

    const { dimensions } = cubeEvaluator.cubeFromPath('biz');
    expect(dimensions.year.sql).toBeUndefined();
    expect(dimensions.year.aliasMember).toBeUndefined();
    expect(dimensions.year.ownedByCube).toBe(false);
    expect(dimensions.dt_year_month.aliasMember).toBe('calendar.dt_year_month');
  });

  it('keeps only the granularities every remap has', async () => {
    const { compiler, cubeEvaluator } = prepareYamlCompiler(cubes + view(`
          date: subscriptions.cancel_date
          year: subscriptions.cancel_year`));
    await compiler.compile();

    expect(cubeEvaluator.cubeFromPath('biz').dimensions.date.granularities).toBeUndefined();
  });

  it('drops a granularity the remaps define differently', async () => {
    const { compiler, cubeEvaluator } = prepareYamlCompiler(cubes.replace(`      - name: cancel_date
        sql: cancel_date
        type: time`, `      - name: cancel_date
        sql: cancel_date
        type: time
        granularities:
          - name: fiscal_year
            interval: 1 year
            offset: 6 months`) + view(`
          date: subscriptions.cancel_date
          year: subscriptions.cancel_year`));
    await compiler.compile();

    expect(cubeEvaluator.cubeFromPath('biz').dimensions.date.granularities).toBeUndefined();
  });

  it('attaches the remap of an include to its members', async () => {
    const { compiler, cubeEvaluator } = prepareYamlCompiler(cubes + view(cancelCalendar));
    await compiler.compile();

    const { measures, dimensions } = cubeEvaluator.cubeFromPath('biz');
    expect(measures.cancellations_count.dimensionRemap).toEqual({
      date: 'subscriptions.cancel_cal.dt_ts',
      year: 'subscriptions.cancel_cal.dt_year',
    });
    expect(dimensions.dt_year_month.dimensionRemap).toEqual({
      date: 'calendar.dt_ts',
      year: 'calendar.dt_year',
    });
  });

  it('plans a shared dimension under the SQL planner', async () => {
    const compilers = prepareYamlCompiler(cubes + view(cancelCalendar));
    await compilers.compiler.compile();

    const [sql] = compilers.createQuery(PostgresQuery, {
      measures: ['biz.cancellations_count'],
      dimensions: ['biz.year'],
      timezone: 'UTC',
    }).buildSqlAndParams();
    expect(sql).toMatch(/cancel_date/);
  });

  it.each([
    ['the remap of its measures', {
      measures: ['biz.cancellations_count'], dimensions: ['biz.year'],
    }, ['subscriptions'], ['calendar']],
    ['the remaps of measures of different includes', {
      measures: ['biz.cancellations_count', 'biz.carts_count'], dimensions: ['biz.year'],
    }, ['subscriptions', 'carts', 'calendar'], []],
    ['the remap of its dimensions without measures', {
      dimensions: ['biz.year', 'biz.dt_year_month'],
    }, ['calendar'], ['subscriptions']],
    ['the remaps of the measures a view measure is built on', {
      measures: ['biz.cancellation_rate'], dimensions: ['biz.year'],
    }, ['subscriptions', 'calendar'], ['carts']],
    ['a view measure next to another remapped measure', {
      measures: ['biz.carts_count', 'biz.cancellation_rate'], dimensions: ['biz.year'],
    }, ['subscriptions', 'carts', 'calendar'], []],
  ])('collects the cubes of %s', async (_name, query, cubeNames, otherCubeNames) => {
    const compilers = prepareYamlCompiler(`${cubes + view(`
          date: subscriptions.cancel_date
          year: subscriptions.cancel_year`)}    measures:
      - name: cancellation_rate
        sql: "{CUBE.cancellations_count} / NULLIF({CUBE.purchases_count}, 0)"
        type: number
`);
    await compilers.compiler.compile();

    const { allCubeNames } = compilers.createQuery(PostgresQuery, { ...query, timezone: 'UTC' });
    expect(allCubeNames).toEqual(expect.arrayContaining(cubeNames));
    otherCubeNames.forEach(cube => expect(allCubeNames).not.toContain(cube));
  });

  it('collects the cubes of each query\'s own remap on one compiled model', async () => {
    const compilers = prepareYamlCompiler(cubes + view(`
          date: subscriptions.cancel_date
          year: subscriptions.cancel_year`));
    await compilers.compiler.compile();
    const cubeNames = (measure: string) => compilers.createQuery(PostgresQuery, {
      measures: [measure], dimensions: ['biz.year'], timezone: 'UTC',
    }).allCubeNames;

    expect(cubeNames('biz.cancellations_count')).not.toContain('calendar');
    expect(cubeNames('biz.carts_count')).toContain('calendar');
    expect(cubeNames('biz.cancellations_count')).not.toContain('calendar');
  });

  it('rejects a shared dimension under the legacy planner', async () => {
    const compilers = prepareYamlCompiler(cubes + view(cancelCalendar));
    await compilers.compiler.compile();

    expect(() => compilers.createQuery(PostgresQuery, {
      measures: ['biz.cancellations_count'],
      filters: [{
        or: [
          { member: 'biz.year', operator: 'equals', values: ['2026'] },
          { member: 'biz.dt_year_month', operator: 'equals', values: ['2025-09'] },
        ],
      }],
      timezone: 'UTC',
      useNativeSqlPlanner: false,
    }).buildSqlAndParams()).toThrow(
      /Dimension 'biz.year' is shared, which requires the Tesseract SQL planner/
    );
  });

  it('plans a query without shared dimensions under the legacy planner', async () => {
    const compilers = prepareYamlCompiler(cubes + view(cancelCalendar));
    await compilers.compiler.compile();

    const [sql] = compilers.createQuery(PostgresQuery, {
      measures: ['biz.cancellations_count'],
      timezone: 'UTC',
      useNativeSqlPlanner: false,
    }).buildSqlAndParams();
    expect(sql).toMatch(/FROM\s+subscriptions/);
  });

  it('reads shared dimensions of a JS model', async () => {
    const { compiler, cubeEvaluator } = prepareJsCompiler(`
      cube('calendar', {
        sql_table: 'calendar',
        dimensions: {
          dt_ts: { sql: 'dt_ts', type: 'time', primary_key: true },
          dt_year: { sql: 'dt_year', type: 'string' },
        },
      });

      cube('subscriptions', {
        sql_table: 'subscriptions',
        joins: {
          calendar: { alias: 'cancel_cal', relationship: 'many_to_one', sql: \`\${CUBE}.cancel_date = \${cancel_cal.dt_ts}\` },
        },
        dimensions: { id: { sql: 'id', type: 'number', primary_key: true } },
        measures: { count: { type: 'count' } },
      });

      view('biz', {
        dimensions: { year: { shared: true } },
        cubes: [
          { join_path: calendar, includes: ['dt_ts'], dimension_remap: { year: 'calendar.dt_year' } },
          {
            join_path: subscriptions,
            includes: ['count'],
            dimension_remap: { year: 'subscriptions.cancel_cal.dt_year' },
          },
        ],
      });
    `);
    await compiler.compile();

    const biz = cubeEvaluator.cubeFromPath('biz');
    expect(biz.dimensions.year).toMatchObject({ type: 'string', shared: true });
    expect(biz.measures.count.dimensionRemap).toEqual({ year: 'subscriptions.cancel_cal.dt_year' });
  });

  it.each([
    [
      'a name that is no shared dimension of the view',
      `${cancelCalendar}
          dt_year_month: subscriptions.cancel_cal.dt_year_month`,
      /Dimension remap 'dt_year_month' of 'subscriptions' names no shared dimension of view 'biz'/,
    ],
    [
      'an include that leaves a shared dimension out',
      '          date: subscriptions.cancel_cal.dt_ts',
      /'subscriptions' doesn't remap the shared dimensions 'biz.year'/,
    ],
    [
      'a path outside the join path',
      `          date: subscriptions.cancel_cal.dt_ts
          year: calendar.dt_year`,
      /Dimension remap 'year' of 'subscriptions': 'calendar.dt_year' must start with the join path 'subscriptions'/,
    ],
    [
      'a step that is no join',
      `          date: subscriptions.cancel_cal.dt_ts
          year: subscriptions.refund_cal.dt_year`,
      /Dimension remap 'year' of 'subscriptions': 'subscriptions' has no join 'refund_cal' in 'subscriptions.refund_cal.dt_year'/,
    ],
    [
      'a member that is no dimension',
      `          date: subscriptions.cancel_cal.dt_ts
          year: subscriptions.cancel_cal.dt_week`,
      /Dimension remap 'year' of 'subscriptions': 'subscriptions.cancel_cal.dt_week' names no dimension of 'calendar'/,
    ],
    [
      'remaps of different types',
      `          date: subscriptions.cancel_cal.dt_ts
          year: subscriptions.cancel_date`,
      /Shared dimension 'biz.year' is remapped to dimensions of different types: 'calendar.dt_year' \(string\), 'subscriptions.purchase_cal.dt_year' \(string\), 'subscriptions.cancel_date' \(time\)/,
    ],
  ])('rejects %s', async (_name, remap, error) => {
    const { compiler } = prepareYamlCompiler(cubes + view(remap));
    await expect(compiler.compile()).rejects.toThrow(error);
  });

  it('accepts a declared type the remaps have', async () => {
    const { compiler, cubeEvaluator } = prepareYamlCompiler(
      (cubes + view(cancelCalendar)).replace('      - name: year\n        shared: true', '      - name: year\n        shared: true\n        type: string')
    );
    await compiler.compile();

    expect(cubeEvaluator.cubeFromPath('biz').dimensions.year).toMatchObject({ type: 'string', shared: true });
  });

  it('rejects remaps of another type than the declared one', async () => {
    const { compiler } = prepareYamlCompiler(
      (cubes + view(cancelCalendar)).replace('      - name: year\n        shared: true', '      - name: year\n        shared: true\n        type: number')
    );
    await expect(compiler.compile()).rejects.toThrow(
      /Shared dimension 'biz.year' is of type 'number' but is remapped to 'calendar.dt_year' \(string\), 'subscriptions.purchase_cal.dt_year' \(string\)/
    );
  });

  it('rejects a shared dimension declared by a cube', async () => {
    const { compiler } = prepareYamlCompiler(`${cubes}
  - name: other
    sql_table: other
    dimensions:
      - name: date
        shared: true
`);
    await expect(compiler.compile()).rejects.toThrow(/Dimension 'other.date' is shared, which only views can declare/);
  });

  it('rejects a shared dimension with SQL', async () => {
    const { compiler } = prepareYamlCompiler(`${cubes}
views:
  - name: biz
    dimensions:
      - name: year
        shared: true
        sql: "{calendar.dt_year}"
    cubes:
      - join_path: calendar
        includes: [dt_ts]
        dimension_remap:
          year: calendar.dt_year
`);
    await expect(compiler.compile()).rejects.toThrow(/dimensions.year.sql = .* is not allowed/);
  });

  it('rejects a remap on a split include', async () => {
    const { compiler } = prepareYamlCompiler(`${cubes}
views:
  - name: biz
    dimensions:
      - name: year
        shared: true
    cubes:
      - join_path: calendar
        includes: [dt_ts]
        dimension_remap:
          year: calendar.dt_year
      - join_path: subscriptions
        split: true
        includes: [count]
        dimension_remap:
          year: subscriptions.cancel_cal.dt_year
`);
    await expect(compiler.compile()).rejects.toThrow(/The dimension remap of 'subscriptions' can't be used together with split/);
  });

  it.each([
    ['in its SQL', `
      - name: years
        sql: "{CUBE.year}"
        type: count_distinct`, 'biz.year'],
    ['in its filters', `
      - name: count_in_2026
        sql: "{CUBE.carts_count}"
        type: number
        filters:
          - sql: "{CUBE.year} = '2026'"`, 'biz.year'],
    ['through a view dimension built on it', `
      - name: year_labels
        sql: "{CUBE.year_label}"
        type: count_distinct`, 'biz.year_label'],
    ['through a case dimension built on it', `
      - name: eras
        sql: "{CUBE.era}"
        type: count_distinct`, 'biz.era'],
    ['in its order', `
      - name: carts_rank
        multi_stage: true
        type: rank
        order_by:
          - sql: "{CUBE.year}"
            dir: asc`, 'biz.year'],
    ['in its grain', `
      - name: carts_by_year
        multi_stage: true
        sql: "{CUBE.carts_count}"
        type: number
        reduce_by: [year]`, 'biz.year'],
    ['through a segment built on it', `
      - name: count_this_year
        sql: "{CUBE.carts_count}"
        type: number
        filters:
          - sql: "{CUBE.this_year}"`, 'biz.this_year'],
  ])('rejects a view\'s own measure reading a shared dimension %s', async (_name, measure, dimension) => {
    const { compiler } = prepareYamlCompiler(`${cubes + view(cancelCalendar).replace(`      - name: year
        shared: true
`, `      - name: year
        shared: true
      - name: year_label
        sql: "'FY' || {CUBE.year}"
        type: string
      - name: era
        type: string
        case:
          when:
            - sql: "{CUBE.year} < '2000'"
              label: old
          else:
            label: new
`)}    segments:
      - name: this_year
        sql: "{CUBE.year} = '2026'"
    measures:${measure}
`);
    await expect(compiler.compile()).rejects.toThrow(
      new RegExp(`references '${dimension}', which reads a shared dimension`)
    );
  });

  it('accepts a view dimension built on a shared dimension', async () => {
    const { compiler } = prepareYamlCompiler(cubes + view(cancelCalendar).replace(`      - name: year
        shared: true
`, `      - name: year
        shared: true
      - name: year_label
        sql: "'FY' || {CUBE.year}"
        type: string
`));
    await compiler.compile();
  });

  it.each([
    ['by its name', 'year', ['year']],
    ['by its path', 'biz.year', ['biz.year']],
    ['through a view dimension built on it', 'year_label', ['year']],
  ])('accepts a default filter on a shared dimension %s', async (_name, member, unless) => {
    const { compiler, cubeEvaluator } = prepareYamlCompiler(`${cubes + view(cancelCalendar).replace(`      - name: year
        shared: true
`, `      - name: year
        shared: true
      - name: year_label
        sql: "'FY' || {CUBE.year}"
        type: string
`)}    default_filters:
      - member: ${member}
        operator: equals
        values: ['2026']
        unless: [${unless.join(', ')}]
`);
    await compiler.compile();

    const [filter] = cubeEvaluator.cubeFromPath('biz').defaultFilters as any[];
    expect(filter.memberReference).toBe(`biz.${member.replace('biz.', '')}`);
    expect(filter.unlessReferences).toEqual(['biz.year']);
  });

  it('rejects a default filter on a member the view does not have', async () => {
    const { compiler } = prepareYamlCompiler(`${cubes + view(cancelCalendar)}    default_filters:
      - member: decade
        operator: equals
        values: ['2020']
`);
    await expect(compiler.compile()).rejects.toThrow(
      /Member 'decade' used as member in default value filter is not included in view 'biz'/
    );
  });

  it('plans a default filter on a shared dimension on the date of each measure', async () => {
    const compilers = prepareYamlCompiler(`${cubes + view(cancelCalendar)}    default_filters:
      - member: year
        operator: equals
        values: ['2026']
`);
    await compilers.compiler.compile();

    const [sql, params] = compilers.createQuery(PostgresQuery, {
      measures: ['biz.purchases_count', 'biz.cancellations_count'],
      timezone: 'UTC',
    }).buildSqlAndParams();
    expect(sql).toMatch(/purchase_cal"\.dt_year = \$\d/);
    expect(sql).toMatch(/cancel_cal"\.dt_year = \$\d/);
    expect(params).toEqual(['2026', '2026']);
  });

  it('rejects a shared dimension remapped to a geo dimension', async () => {
    const { compiler } = prepareYamlCompiler(`
cubes:
  - name: stores
    sql_table: stores
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: location
        type: geo
        latitude:
          sql: lat
        longitude:
          sql: lng
    measures:
      - name: count
        type: count

views:
  - name: shops
    dimensions:
      - name: place
        shared: true
    cubes:
      - join_path: stores
        includes: [count]
        dimension_remap:
          place: stores.location
`);
    await expect(compiler.compile()).rejects.toThrow(
      /Shared dimension 'shops.place' is remapped to 'stores.location' \(geo\), but only string, number, boolean, time dimensions can be shared/
    );
  });

  it('rejects a shared dimension no include remaps', async () => {
    const { compiler } = prepareYamlCompiler(`${cubes}
views:
  - name: biz
    dimensions:
      - name: year
        shared: true
    cubes:
      - join_path: subscriptions
        split: true
        includes: [count]
`);
    await expect(compiler.compile()).rejects.toThrow(/Shared dimension 'biz.year' is remapped by no include/);
  });

  it('leaves a split include, which is a view of its own, out of a default filter on a shared dimension', async () => {
    const compilers = prepareYamlCompiler(`${cubes}
views:
  - name: biz
    dimensions:
      - name: year
        shared: true
    default_filters:
      - member: year
        operator: equals
        values: ['2026']
    cubes:
      - join_path: subscriptions
        prefix: true
        includes: [count]
        dimension_remap:
          year: subscriptions.purchase_cal.dt_year
      - join_path: carts
        split: true
        includes:
          - {name: count, alias: carts_count}
`);
    await compilers.compiler.compile();

    const [, params] = compilers.createQuery(PostgresQuery, {
      measures: ['biz_carts.carts_count'],
      timezone: 'UTC',
    }).buildSqlAndParams();
    expect(params).toEqual([]);
  });

  it('plans a default filter on a view dimension built on included members', async () => {
    const compilers = prepareYamlCompiler(`${cubes + view(cancelCalendar).replace(`      - name: year
        shared: true
`, `      - name: year
        shared: true
      - name: month_label
        sql: "'M' || {CUBE.dt_year_month}"
        type: string
`)}    default_filters:
      - member: month_label
        operator: equals
        values: ['M2026-02']
`);
    await compilers.compiler.compile();

    const [sql, params] = compilers.createQuery(PostgresQuery, {
      measures: ['biz.carts_count'],
      timezone: 'UTC',
    }).buildSqlAndParams();
    expect(sql).toMatch(/'M' \|\| "calendar"\.dt_year_month/);
    expect(params).toEqual(['M2026-02']);
  });

  it('accepts a default filter on a shared dimension of a JS model', async () => {
    const { compiler, cubeEvaluator } = prepareJsCompiler(`
      cube('calendar', {
        sql_table: 'calendar',
        dimensions: {
          dt_ts: { sql: 'dt_ts', type: 'time', primary_key: true },
          dt_year: { sql: 'dt_year', type: 'string' },
        },
      });

      cube('subscriptions', {
        sql_table: 'subscriptions',
        joins: {
          calendar: { alias: 'cancel_cal', relationship: 'many_to_one', sql: \`\${CUBE}.cancel_date = \${cancel_cal.dt_ts}\` },
        },
        dimensions: { id: { sql: 'id', type: 'number', primary_key: true } },
        measures: { count: { type: 'count' } },
      });

      view('biz', {
        dimensions: { year: { shared: true } },
        default_filters: [{ member: year, operator: 'equals', values: ['2026'] }],
        cubes: [
          {
            join_path: subscriptions,
            includes: ['count'],
            dimension_remap: { year: 'subscriptions.cancel_cal.dt_year' },
          },
        ],
      });
    `);
    await compiler.compile();

    expect((cubeEvaluator.cubeFromPath('biz').defaultFilters as any[])[0].memberReference).toBe('biz.year');
  });

  it('resolves an inherited default filter on a shared dimension to the extending view', async () => {
    const { compiler, cubeEvaluator } = prepareYamlCompiler(`${cubes + view(cancelCalendar)}    default_filters:
      - member: year
        operator: equals
        values: ['2026']

  - name: biz_copy
    extends: biz
`);
    await compiler.compile();

    const memberOf = (name: string) => (cubeEvaluator.cubeFromPath(name).defaultFilters as any[])[0].memberReference;
    expect(memberOf('biz')).toBe('biz.year');
    expect(memberOf('biz_copy')).toBe('biz_copy.year');
  });

  it('finds the shared dimensions a view member reads', async () => {
    const { compiler, cubeEvaluator } = prepareYamlCompiler(`${cubes + view(cancelCalendar).replace(`      - name: year
        shared: true
`, `      - name: year
        shared: true
      - name: year_label
        sql: "'FY' || {CUBE.year}"
        type: string
      - name: year_label_upper
        sql: "upper({CUBE.year_label})"
        type: string
`)}    segments:
      - name: this_year
        sql: "{CUBE.year_label_upper} = 'FY2026'"
`);
    await compiler.compile();

    expect(cubeEvaluator.sharedDimensionsReadBy('biz.year')).toEqual(['biz.year']);
    expect(cubeEvaluator.sharedDimensionsReadBy('biz.year_label_upper')).toEqual(['biz.year']);
    expect(cubeEvaluator.sharedDimensionsReadBy('biz.this_year')).toEqual(['biz.year']);
    expect(cubeEvaluator.sharedDimensionsReadBy('biz.dt_year_month')).toEqual([]);
    expect(cubeEvaluator.sharedDimensionsReadBy('calendar.dt_year')).toEqual([]);
  });
});
