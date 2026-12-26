import { QuestQuery } from '../src/QuestQuery';
import { prepareCompiler as originalPrepareCompiler } from '@cubejs-backend/schema-compiler';

const prepareCompiler = (content: string, options: any[]) => originalPrepareCompiler({
  localPath: () => __dirname,
  dataSchemaFiles: () => Promise.resolve([
    { fileName: 'main.js', content }
  ])
}, { adapter: 'postgres', ...options });

describe('QuestQuery', () => {
  const compilers = prepareCompiler(`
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
        createdAt: {
          type: 'time',
          sql: 'created_at'
        },
        name: {
          type: 'string',
          sql: 'name'
        }
      }
    });
    `, []);

  it('keeps microseconds in the bounds of partitions', async () => {
    await compilers.compile();

    const query = compilers.createQuery(QuestQuery, { measures: ['visitors.count'], timezone: 'UTC' });
    expect(query.partitionBoundPrecision()).toBe(6);
  });

  it('test equal filters', async () => {
    await compilers.compile();

    const filterValuesVariants = [
      [[true], 'WHERE ("visitors".name = $1)'],
      [[false], 'WHERE ("visitors".name = $1)'],
      [[''], 'WHERE ("visitors".name = $1)'],
      [[null], 'WHERE ("visitors".name = NULL)'],
    ];

    for (const [values, expected] of filterValuesVariants) {
      const query = compilers.createQuery(QuestQuery, {
        measures: [
          'visitors.count'
        ],
        timeDimensions: [],
        filters: [{
          member: 'visitors.name',
          operator: 'equals',
          values
        }],
        timezone: 'America/Los_Angeles'
      });

      const queryAndParams = query.buildSqlAndParams();

      expect(queryAndParams[0]).toContain(expected);
    }
  });

  it('test non-positional order by',
    () => compilers.compile().then(() => {
      const query = compilers.createQuery(QuestQuery, {
        measures: ['visitors.count'],
        timeDimensions: [
          {
            dimension: 'visitors.createdAt',
            granularity: 'day',
            dateRange: ['2017-01-01', '2017-01-02'],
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

      expect(queryAndParams[0]).toContain('ORDER BY "visitors__created_at_day"');
    }));

  it('test non-positional group by',
    () => compilers.compile().then(() => {
      const query = compilers.createQuery(QuestQuery, {
        measures: ['visitors.count'],
        timeDimensions: [
          {
            dimension: 'visitors.createdAt',
            granularity: 'day',
            dateRange: ['2017-01-01', '2017-01-02'],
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

      expect(queryAndParams[0]).toContain('GROUP BY "visitors__created_at_day"');
    }));

  it('test query like',
    () => compilers.compile().then(() => {
      const query = compilers.createQuery(QuestQuery, {
        measures: [],
        filters: [
          {
            member: 'visitors.name',
            operator: 'contains',
            values: [
              'demo',
            ],
          },
        ],
      });

      const queryAndParams = query.buildSqlAndParams();

      expect(queryAndParams[0]).toContain('ILIKE \'%\' || $1 || \'%\'');
    }));

  it('test having filter',
    () => compilers.compile().then(() => {
      const query = compilers.createQuery(QuestQuery, {
        dimensions: ['visitors.name'],
        measures: ['visitors.count'],
        filters: [
          {
            member: 'visitors.count',
            operator: 'gt',
            values: ['42']
          },
        ],
      });

      const queryAndParams = query.buildSqlAndParams();

      const expected = 'SELECT * FROM (SELECT\n' +
          '      "visitors".name "visitors__name", count(*) "visitors__count"\n' +
          '    FROM\n' +
          '      visitors AS "visitors"  GROUP BY "visitors__name") WHERE ("visitors__count" > $1) ORDER BY "visitors__count" DESC';
      expect(queryAndParams[0]).toEqual(expected);
      const expectedParams = ['42'];
      expect(queryAndParams[1]).toEqual(expectedParams);
    }));

  describe('dateBin (custom granularities)', () => {
    const buildQuery = () => compilers.createQuery(QuestQuery, {
      measures: ['visitors.count'],
    });

    beforeAll(() => compilers.compile());

    it('generates timestamp_floor with the origin shifted back whole strides', () => {
      const query = buildQuery();

      // 2024-01-01 is 374,008 days after the 1000-01-01 anchor; an even shift keeps the 2-day phase.
      expect(query.dateBin('2 days', 't', '2024-01-01T00:00:00.000')).toEqual(
        "timestamp_floor('2d', t, dateadd('d', -374008, cast('2024-01-01T00:00:00.000' as timestamp)))"
      );

      // An origin already before the anchor needs no shift.
      expect(query.dateBin('2 days', 't', '0900-06-15T00:00:00.000')).toEqual(
        "timestamp_floor('2d', t, cast('0900-06-15T00:00:00.000' as timestamp))"
      );
    });

    it('counts whole months for month-based strides', () => {
      const query = buildQuery();
      const origin = "cast('2019-12-31T00:00:00.000' as timestamp)";
      const monthsCrossed = `((year(t) - year(${origin})) * 12 + month(t) - month(${origin}))`;
      const wholeMonths = `(${monthsCrossed} - case when dateadd('M', ${monthsCrossed}, ${origin}) > t then 1 else 0 end)`;

      expect(query.dateBin('1 month', 't', '2019-12-31T00:00:00.000')).toEqual(
        `dateadd('M', cast(floor(${wholeMonths} / 1.0) * 1 as int), ${origin})`
      );
      // Quarters and years become month strides.
      expect(query.dateBin('1 quarter', 't', '2019-12-31T00:00:00.000')).toEqual(
        `dateadd('M', cast(floor(${wholeMonths} / 3.0) * 3 as int), ${origin})`
      );
      expect(query.dateBin('2 years', 't', '2019-12-31T00:00:00.000')).toEqual(
        `dateadd('M', cast(floor(${wholeMonths} / 24.0) * 24 as int), ${origin})`
      );
    });

    it('throws for granularities it cannot express', () => {
      const query = buildQuery();

      // Compound intervals have no single-unit QuestDB timestamp_floor stride
      // (parseInterval only accepts a single unit).
      expect(() => query.dateBin('3 month 3 days 3 hours', 't', '2024-01-01T00:00:00.000'))
        .toThrow(/Invalid interval/);

      // The origin must be a parseable timestamp.
      expect(() => query.dateBin('6 months', 't', 'not-a-timestamp'))
        .toThrow(/unparseable origin/);

      // A sub-hour stride over ~1000 years needs a shift beyond dateadd()'s int32 offset.
      expect(() => query.dateBin('1 second', 't', '2024-01-01T00:00:00.000'))
        .toThrow(/32-bit range/);
    });

    // A custom granularity whose origin sits off its unit's boundary is rendered as
    // `DATE_TRUNC(unit, t - offset) + offset`, and that offset can carry several units at once:
    // `1 year` from April 15 shifts by `3 month 14 day`.
    it('applies a compound interval one unit at a time', () => {
      const query = buildQuery();

      expect(query.subtractInterval('t', '3 month')).toEqual("dateadd('M', -3, t)");
      expect(query.addInterval('t', '3 month')).toEqual("dateadd('M', 3, t)");

      expect(query.subtractInterval('t', '3 month 14 day'))
        .toEqual("dateadd('d', -14, dateadd('M', -3, t))");
      expect(query.addInterval('t', '3 month 14 day'))
        .toEqual("dateadd('d', 14, dateadd('M', 3, t))");

      // A quarter is three months here, and the factor has to survive the split.
      expect(query.subtractInterval('t', '1 quarter')).toEqual("dateadd('M', -3, t)");
    });
  });
});
