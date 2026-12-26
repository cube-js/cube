import { splitSqlInterval } from '@cubejs-backend/shared';
import { allDialects, dialect } from './allDialects';
import { prepareJsCompiler } from './PrepareCompiler';

// A custom granularity whose origin sits off its unit's boundary is rendered as
// `DATE_TRUNC(unit, x - offset) + offset`, and that offset can carry several units at once —
// `1 year` from April 15 shifts by `3 month 14 day`. Dialects spell such an interval in very
// different ways, and several used to answer one of these shapes with a literal that had
// quietly lost a component.
//
// Only the interval helpers are read here, off a bare prototype rather than a query built on a
// compiled model, since none of them reads instance state on this path.
function query(QueryClass: any): any {
  return Object.create(QueryClass.prototype);
}

const COMPOUND_SHAPES = [
  '3 month 14 day',
  '3 month 6 hour',
  '14 day 6 hour',
  '30 minute 15 second',
  '3 month 14 day 6 hour 30 minute 15 second',
];

const SINGLE_SHAPES = ['3 month', '14 day', '6 hour', '30 minute', '15 second'];

describe('interval rendering across dialects', () => {
  // The invariant, rather than a per-dialect expectation: whatever spelling a dialect picks, a
  // component that went in has to come out. A dialect that drops one produces no error and no
  // wrong-looking SQL — just rows in the wrong bucket.
  it.each(allDialects())('%s keeps every component of an interval', (_name, QueryClass) => {
    const q = query(QueryClass);

    for (const interval of [...SINGLE_SHAPES, ...COMPOUND_SHAPES]) {
      const components = interval.match(/\d+/g) as string[];

      for (const rendered of [q.subtractInterval('x', interval), q.addInterval('x', interval)]) {
        const numbers: string[] = String(rendered).match(/\d+/g) ?? [];

        for (const component of components) {
          // Reported as an object so a failure names the interval, what the dialect made of it
          // and which component went missing, rather than just `false`.
          const lost = numbers.includes(component) ? null : component;
          expect({ interval, rendered, lost }).toEqual({ interval, rendered, lost: null });
        }
      }
    }
  });

  // The dialects that spell a compound interval by hand. Pinned literally, so that a change to
  // one of them shows up as a diff here rather than as a bucket that moved on a warehouse.
  describe.each([
    ['CubeStoreQuery', {
      '3 month': 'DATE_SUB(x, INTERVAL \'3 MONTH\')',
      '3 month 14 day': 'DATE_SUB(x, INTERVAL \'3 MONTH 14 DAY\')',
      '14 day 6 hour': 'DATE_SUB(x, INTERVAL \'14 DAY 6 HOUR\')',
    }],
    ['MysqlQuery', {
      '3 month': 'DATE_SUB(x, INTERVAL 3 MONTH)',
      // MySQL has no month-to-day compound unit, so the units are applied in turn
      '3 month 14 day': 'DATE_SUB(DATE_SUB(x, INTERVAL 3 MONTH), INTERVAL 14 DAY)',
      '14 day 6 hour': 'DATE_SUB(x, INTERVAL \'14 6\' DAY_HOUR)',
    }],
    ['BigqueryQuery', {
      '6 hour': 'TIMESTAMP_SUB(x, INTERVAL 6 HOUR)',
      // A range literal such as `INTERVAL '3 14' MONTH TO DAY` parses on its own, but not as an
      // argument of DATETIME_SUB
      '3 month 14 day':
        'TIMESTAMP_SUB(TIMESTAMP(DATETIME_SUB(DATETIME(x), INTERVAL 3 MONTH)), INTERVAL 14 DAY)',
    }],
    ['ClickHouseQuery', {
      '3 month': 'subDate(x, INTERVAL 3 MONTH)',
      // A sum of intervals of different units is a Tuple that subDate rejects
      '3 month 14 day': 'subDate(subDate(x, INTERVAL 3 MONTH), INTERVAL 14 DAY)',
    }],
    ['HiveQuery', {
      '3 month': '(x - INTERVAL \'3\' month)',
      '3 month 14 day': '((x - INTERVAL \'3\' month) - INTERVAL \'14\' day)',
    }],
    ['PrestodbQuery', {
      '3 month': 'x - interval \'3\' month',
      '3 month 14 day': 'x - interval \'3\' month - interval \'14\' day',
    }],
    ['SnowflakeQuery', {
      '3 month': 'x - interval \'3 month\'',
      // Snowflake separates the components with commas
      '3 month 14 day': 'x - interval \'3 month, 14 day\'',
    }],
    ['OracleQuery', {
      '3 month 14 day': 'ADD_MONTHS(x, -3) - NUMTODSINTERVAL(14, \'DAY\')',
      // NUMTODSINTERVAL has no week unit, so a week is spelled as seven days
      '1 week': 'x - NUMTODSINTERVAL(7, \'DAY\')',
      '1 week 1 day': 'x - NUMTODSINTERVAL(8, \'DAY\')',
      '2 week 1 day 6 hour': 'x - NUMTODSINTERVAL(15, \'DAY\') - NUMTODSINTERVAL(6, \'HOUR\')',
    }],
    ['SqliteQuery', {
      '3 month': 'strftime(\'%Y-%m-%dT%H:%M:%f\', x, \'-3 month\')',
      // A strftime modifier carries one unit, so each becomes its own argument
      '3 month 14 day': 'strftime(\'%Y-%m-%dT%H:%M:%f\', x, \'-3 month\', \'-14 day\')',
    }],
  ])('%s', (name, expected) => {
    it.each(Object.entries(expected))('subtracts %s', (interval, sql) => {
      expect(query(dialect(name)).subtractInterval('x', interval)).toEqual(sql);
    });
  });

  // SQLite answers a modifier with a unit it does not know with NULL, not an error.
  describe('SqliteQuery modifiers', () => {
    const SQLITE_MODIFIER_UNITS = ['year', 'month', 'day', 'hour', 'minute', 'second'];

    it.each([...SINGLE_SHAPES, ...COMPOUND_SHAPES, '2 week', '1 quarter', '1 year 1 quarter 2 week 1 day'])(
      'renders %s with units SQLite knows',
      interval => {
        const q = query(dialect('SqliteQuery'));

        for (const rendered of [q.subtractInterval('x', interval), q.addInterval('x', interval)]) {
          const units = [...rendered.matchAll(/'[-+]?\d+ (\w+)'/g)].map(m => m[1]);
          expect({ rendered, units: units.filter(u => !SQLITE_MODIFIER_UNITS.includes(u)) })
            .toEqual({ rendered, units: [] });
        }
      }
    );

    it.each([
      ['subtractInterval', '2 week', 'strftime(\'%Y-%m-%dT%H:%M:%f\', x, \'-14 day\')'],
      ['subtractInterval', '2 week 1 day', 'strftime(\'%Y-%m-%dT%H:%M:%f\', x, \'-15 day\')'],
      ['subtractInterval', '1 quarter', 'strftime(\'%Y-%m-%dT%H:%M:%f\', x, \'-3 month\')'],
      ['subtractInterval', '1 quarter 1 month', 'strftime(\'%Y-%m-%dT%H:%M:%f\', x, \'-4 month\')'],
      ['addInterval', '1 week', 'strftime(\'%Y-%m-%dT%H:%M:%f\', x, \'7 day\')'],
      // A negative offset, e.g. a custom granularity starting a day early, moves the other way
      ['subtractInterval', '-1 day', 'strftime(\'%Y-%m-%dT%H:%M:%f\', x, \'1 day\')'],
      ['addInterval', '-1 week', 'strftime(\'%Y-%m-%dT%H:%M:%f\', x, \'-7 day\')'],
      ['subtractInterval', '1 month -1 day', 'strftime(\'%Y-%m-%dT%H:%M:%f\', x, \'-1 month\', \'1 day\')'],
      ['subtractInterval', '0 week', 'strftime(\'%Y-%m-%dT%H:%M:%f\', x)'],
      ['addInterval', '1 year 2 quarter 1 week 6 hour',
        'strftime(\'%Y-%m-%dT%H:%M:%f\', x, \'1 year\', \'6 month\', \'7 day\', \'6 hour\')'],
    ])('%s %s', (method, interval, sql) => {
      expect(query(dialect('SqliteQuery'))[method]('x', interval)).toEqual(sql);
    });
  });

  // A granularity offset such as `-1 day` reaches the helpers as is. Negating it by prefixing
  // `-` gives `--1`, which most SQL dialects read as a line comment swallowing the rest of it.
  it.each(allDialects())('%s renders a negative interval without a `--`', (_name, QueryClass) => {
    const q = query(QueryClass);

    for (const interval of ['-1 day', '-3 month', '-1 year', '-3 month -14 day']) {
      for (const rendered of [q.subtractInterval('x', interval), q.addInterval('x', interval)]) {
        expect({ interval, rendered: String(rendered).includes('--') ? rendered : null })
          .toEqual({ interval, rendered: null });
      }
    }
  });

  it.each([
    ['RedshiftQuery', '-1 day', 'DATEADD(day, 1, x)'],
    ['OracleQuery', '-3 month', 'ADD_MONTHS(x, 3)'],
  ])('%s subtracts %s by adding its magnitude', (name, interval, sql) => {
    expect(query(dialect(name)).subtractInterval('x', interval)).toEqual(sql);
  });

  it.each([
    ['1 week', 'x + NUMTODSINTERVAL(7, \'DAY\')'],
    ['1 week 1 day', 'x + NUMTODSINTERVAL(8, \'DAY\')'],
    ['2 week 1 day 6 hour', 'x + NUMTODSINTERVAL(15, \'DAY\') + NUMTODSINTERVAL(6, \'HOUR\')'],
  ])('OracleQuery adds %s', (interval, sql) => {
    expect(query(dialect('OracleQuery')).addInterval('x', interval)).toEqual(sql);
  });

  // Trino and Athena take their interval handling from Presto, so the fix has to reach them too.
  it.each(['TrinoQuery', 'AthenaQuery'])('%s inherits the Presto spelling', name => {
    expect(query(dialect(name)).subtractInterval('x', '3 month 14 day'))
      .toEqual('x - interval \'3\' month - interval \'14\' day');
  });
});

describe('CubeStore DATE_BIN', () => {
  // DATE_BIN takes a month component or a day/time one, never both, unlike DATE_ADD / DATE_SUB.
  it.each(['1 month 15 days', '3 month 3 days 3 hours'])('rejects the mixed interval %s', interval => {
    expect(() => query(dialect('CubeStoreQuery')).dateBin(interval, 'src', '2024-01-01'))
      .toThrow(/Cannot transform interval expression/);
  });

  it.each(['6 months', '1 year', '2 weeks', '15 minutes', '1 week 2 day'])('bins by %s', interval => {
    expect(query(dialect('CubeStoreQuery')).dateBin(interval, 'src', '2024-01-01'))
      .toContain('DATE_BIN(INTERVAL');
  });

  it('has no spelling for a sub-second interval', () => {
    expect(() => query(dialect('CubeStoreQuery')).subtractInterval('x', '5 millisecond'))
      .toThrow(/Cannot transform interval expression/);
  });
});

// Cube Store fails to parse an interval with a quarter in it.
describe.each([true, false])('CubeStore quarter intervals, useNativeSqlPlanner: %s', useNativeSqlPlanner => {
  const cubeStoreQuery = (cubeStoreRollingWindowJoin: boolean) => Object.assign(
    query(dialect('CubeStoreQuery')),
    { cubeStoreRollingWindowJoin, useNativeSqlPlanner },
  );

  it.each([
    ['1 quarter', '3 MONTH', '1 QUARTER'],
    ['2 quarters 1 month', '7 MONTH', '2 QUARTER 1 MONTH'],
    ['1 year 1 quarter 2 week', '1 YEAR 3 MONTH 2 WEEK', '1 YEAR 1 QUARTER 2 WEEK'],
    ['3 month', '3 MONTH', '3 MONTH'],
  ])('renders %s for date functions', (interval, native, legacy) => {
    const q = cubeStoreQuery(false);
    const expected = useNativeSqlPlanner ? native : legacy;

    expect(q.subtractInterval('x', interval)).toBe(`DATE_SUB(x, INTERVAL '${expected}')`);
    expect(q.addInterval('x', interval)).toBe(`DATE_ADD(x, INTERVAL '${expected}')`);
    expect(q.dateBin(interval.replace(/ 2 week$/, ''), 'x', '2024-01-01'))
      .toContain(`DATE_BIN(INTERVAL '${expected.replace(/ 2 WEEK$/, '')}'`);
  });

  it.each([
    ['1 quarter', '3 month', '1 quarter'],
    ['1 month 2 quarter', '7 month', '1 month 2 quarter'],
    ['1 year 1 quarter', '1 year 3 month', '1 year 1 quarter'],
    ['2 weeks', '2 weeks', '2 weeks'],
  ])('renders %s for a rolling window join', (interval, native, legacy) => {
    const q = cubeStoreQuery(true);
    const expected = useNativeSqlPlanner ? native : legacy;

    expect(q.subtractInterval('x', interval)).toBe(`x - interval '${expected}'`);
    expect(q.addInterval('x', interval)).toBe(`x + interval '${expected}'`);
  });
});

describe('splitSqlInterval', () => {
  it('splits into one single-unit interval per component', () => {
    expect(splitSqlInterval('3 month 14 day 6 hour')).toEqual(['3 month', '14 day', '6 hour']);
  });

  it('orders coarsest first, whatever order the input used', () => {
    expect(splitSqlInterval('6 hour 3 month 14 day')).toEqual(['3 month', '14 day', '6 hour']);
  });

  it('leaves a single-unit interval alone, sign included', () => {
    expect(splitSqlInterval('3 months')).toEqual(['3 month']);
    expect(splitSqlInterval('-1 day')).toEqual(['-1 day']);
  });

  // Dropping a unit it does not know would hand the dialect a shorter interval than it was
  // given; keeping it lets the dialect reject what it cannot spell.
  it('keeps a unit outside the known set', () => {
    expect(splitSqlInterval('5 millisecond')).toEqual(['5 millisecond']);
    expect(splitSqlInterval('1 day 5 millisecond')).toEqual(['1 day', '5 millisecond']);
  });
});

describe('custom granularity with a negative offset', () => {
  const compilers = prepareJsCompiler(`
cube('orders', {
  sql: \`SELECT 1 AS id, DATE '2026-01-07' AS event_ts, 100 AS amount\`,
  dimensions: {
    id: { sql: 'id', type: 'number', primaryKey: true },
    event_ts: {
      sql: \`\${CUBE}.event_ts\`,
      type: 'time',
      granularities: {
        sunday_week: { interval: '1 week', offset: '-1 day' },
      },
    },
  },
  measures: {
    total: { sql: \`\${CUBE}.amount\`, type: 'sum' },
  },
});
`);

  it('renders a Redshift query with no `--` in it', async () => {
    await compilers.compiler.compile();
    const RedshiftQuery = dialect('RedshiftQuery');

    const redshiftQuery = new RedshiftQuery(compilers, {
      measures: ['orders.total'],
      timeDimensions: [{
        dimension: 'orders.event_ts',
        granularity: 'sunday_week',
        dateRange: ['2026-01-01', '2026-02-01'],
      }],
      timezone: 'UTC',
    });
    const [sql] = redshiftQuery.buildSqlAndParams();

    expect(sql).toContain('DATEADD(day, 1,');
    expect(sql).not.toContain('--');
  });
});
