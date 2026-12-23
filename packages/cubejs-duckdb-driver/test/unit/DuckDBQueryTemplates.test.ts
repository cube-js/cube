import { prepareCompiler as originalPrepareCompiler } from '@cubejs-backend/schema-compiler';
import { DuckDBDriver } from '../../src';
import { DuckDBQuery } from '../../src/DuckDBQuery';

const prepareCompiler = (content: string) => originalPrepareCompiler({
  localPath: () => __dirname,
  dataSchemaFiles: () => Promise.resolve([
    { fileName: 'main.js', content }
  ])
}, { adapter: 'postgres' });

describe('DuckDBQuery SQL templates', () => {
  // DuckDB has no default LIKE escape character - the `default_escape` gate on
  // its `expressions.like`/`ilike` templates is the repo's own record of that.
  // The native planner escapes `%`, `_` and `\` in the filter value (BaseQuery's
  // `like_escape_char`), so the statement has to carry the clause that
  // interprets that escaping; without one a user searching for a literal `%`
  // matches nothing instead of the rows containing a percent sign.
  it.each([['legacy', false], ['tesseract', true]])(
    'escapes LIKE wildcards in filter values on the %s planner',
    async (_name, useNativeSqlPlanner) => {
      const compilers = prepareCompiler(`
        cube('orders', {
          sql_table: 'orders',

          measures: {
            count: {
              type: 'count',
            },
          },

          dimensions: {
            id: {
              sql: 'id',
              type: 'number',
              primary_key: true,
            },
            status: {
              sql: 'status',
              type: 'string',
            },
          },
        });
      `);

      await compilers.compile();

      const query = compilers.createQuery(DuckDBQuery, {
        measures: ['orders.count'],
        filters: [{ member: 'orders.status', operator: 'contains', values: ['%'] }],
        useNativeSqlPlanner,
      });

      const [sql, params] = query.buildSqlAndParams();

      expect(params).toEqual(['\\%']);

      // Only the native planner emits the clause: the legacy path relies on
      // DuckDB reading a bare backslash as the escape character, which is the
      // behaviour it has always had here.
      if (useNativeSqlPlanner) {
        // eslint-disable-next-line quotes -- double quotes keep the SQL readable
        expect(sql).toContain("ESCAPE '\\'");
      } else {
        expect(sql).not.toContain('ESCAPE');
      }
    }
  );

  // A custom granularity bucket starts at the last origin-aligned step at or before
  // the row, so its label is never later than the rows it holds, rows before the origin
  // included. Each origin sits later within its unit than some rows.
  it.each([
    ['month_from_31st', ['1999-11-30 00', '2026-01-31 00', '2026-02-28 00', '2026-02-28 00', '2026-02-28 00']],
    ['two_years', ['1998-05-01 00', '2024-05-01 00', '2024-05-01 00', '2024-05-01 00', '2024-05-01 00']],
    ['two_days', ['1999-12-14 12', '2026-01-30 12', '2026-02-27 12', '2026-03-03 12', '2026-03-19 12']],
  ])(
    'bins rows into %s buckets that start at or before them',
    async (granularity, expected) => {
      const compilers = prepareCompiler(`
        cube('orders', {
          sql: \`SELECT * FROM (VALUES
            (0, TIMESTAMP '1999-12-15 00:00:00'),
            (1, TIMESTAMP '2026-01-31 00:00:00'),
            (2, TIMESTAMP '2026-03-01 00:00:00'),
            (3, TIMESTAMP '2026-03-05 00:00:00'),
            (4, TIMESTAMP '2026-03-20 18:00:00')
          ) AS t(id, created_at)\`,

          measures: {
            count: { type: 'count' },
          },

          dimensions: {
            id: { sql: 'id', type: 'number', primary_key: true, public: true },
            created_at: {
              sql: 'created_at',
              type: 'time',
              granularities: {
                month_from_31st: { interval: '1 month', origin: '2000-01-31' },
                two_years: { interval: '2 years', origin: '2000-05-01' },
                two_days: { interval: '2 days', origin: '2000-01-01 12:00:00' },
              },
            },
          },
        });
      `);
      await compilers.compile();

      const query = compilers.createQuery(DuckDBQuery, {
        measures: ['orders.count'],
        dimensions: ['orders.id'],
        timeDimensions: [{ dimension: 'orders.created_at', granularity }],
        order: [{ id: 'orders.id', desc: false }],
        timezone: 'UTC',
        useNativeSqlPlanner: true,
      });
      const [sql, params] = query.buildSqlAndParams();

      const driver = new DuckDBDriver({});

      try {
        const rows = await driver.query<Record<string, unknown>>(sql, params);
        const buckets = rows.map(row => String(row[`orders__created_at_${granularity}`]).replace('T', ' '));

        expect(buckets.map(bucket => bucket.slice(0, 13))).toEqual(expected);
      } finally {
        await driver.release();
      }
    }
  );

  it('counts unit boundaries crossed in DATEDIFF', async () => {
    const compilers = prepareCompiler(`
      cube('orders', {
        sql_table: 'orders',
        measures: { count: { type: 'count' } },
      });
    `);
    await compilers.compile();

    const template = compilers.createQuery(DuckDBQuery, { measures: ['orders.count'] })
      .sqlTemplates().functions.DATEDIFF;
    const datediff = (part: string, start: string, end: string) => template
      .replaceAll('{{ date_part }}', part)
      .replace('{{ args[1] }}', `TIMESTAMP '${start}'`)
      .replace('{{ args[2] }}', `TIMESTAMP '${end}'`);

    const driver = new DuckDBDriver({});

    try {
      const [row] = await driver.query(`SELECT
        ${datediff('day', '2024-01-01 23:59:00', '2024-01-02 00:01:00')} AS day,
        ${datediff('week', '2024-01-07 23:00:00', '2024-01-08 01:00:00')} AS week,
        ${datediff('week', '2024-01-08 00:00:00', '2024-01-07 23:00:00')} AS week_back,
        ${datediff('month', '2024-01-04 00:00:00', '2024-02-02 00:00:00')} AS month
      `, []);

      expect(row).toEqual({ day: '1', week: '1', week_back: '-1', month: '1' });
    } finally {
      await driver.release();
    }
  });

  it('keeps microseconds in the bounds of partitions', async () => {
    const compilers = prepareCompiler('cube(\'orders\', { sql_table: \'orders\', measures: { count: { type: \'count\' } } });');
    await compilers.compile();
    const query = compilers.createQuery(DuckDBQuery, { measures: ['orders.count'], timezone: 'UTC' });
    expect(query.partitionBoundPrecision()).toBe(6);

    const driver = new DuckDBDriver({});

    try {
      const bound = query.timeStampCast('\'2024-03-31T23:59:59.999999Z\'');
      expect(await driver.query(`
        SELECT
          TIMESTAMPTZ '2024-03-31 23:59:59.9995+00' <= ${bound} AS last_millisecond,
          TIMESTAMPTZ '2024-04-01 00:00:00+00' <= ${bound} AS next_partition
      `, [])).toEqual([{ last_millisecond: true, next_partition: false }]);
    } finally {
      await driver.release();
    }
  });
});
