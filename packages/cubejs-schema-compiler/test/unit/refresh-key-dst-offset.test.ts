import { MysqlQuery, PostgresQuery } from '../../src';
import { prepareJsCompiler, prepareYamlCompiler } from './PrepareCompiler';
import { createCubeSchema } from './utils';

const PDT_OFFSET = -25200;
const PST_OFFSET = -28800;
// DST in America/Los_Angeles ends at 2026-11-01T09:00Z
const BEFORE_DST_END = new Date('2026-10-31T12:00:00Z');
const AFTER_DST_END = new Date('2026-11-02T12:00:00Z');

// MySQL without named time zones converts to a fixed `+HH:MM` offset, inlined into the build SQL
const withFixedOffsetMysql = () => {
  let namedTimezones: string | undefined;
  beforeAll(() => {
    namedTimezones = process.env.CUBEJS_DB_MYSQL_USE_NAMED_TIMEZONES;
    process.env.CUBEJS_DB_MYSQL_USE_NAMED_TIMEZONES = 'false';
  });
  afterAll(() => {
    process.env.CUBEJS_DB_MYSQL_USE_NAMED_TIMEZONES = namedTimezones;
  });
};

describe('refresh key UTC offset across a DST switch', () => {
  const compilers = prepareJsCompiler(
    createCubeSchema({
      name: 'cards',
      preAggregations: `
        intervalKey: {
          type: 'rollup',
          measureReferences: [count],
          timeDimensionReference: createdAt,
          granularity: \`day\`,
          partitionGranularity: \`month\`,
          refreshKey: { every: '1 day' },
        },
        cronKey: {
          type: 'rollup',
          measureReferences: [sum],
          timeDimensionReference: createdAt,
          granularity: \`day\`,
          partitionGranularity: \`month\`,
          refreshKey: { every: '0 0 * * *', timezone: 'America/Los_Angeles' },
        },
      `,
    })
  );

  const invalidateSql = (measure: string, timezone: string): string => {
    const query = compilers.createQuery(PostgresQuery, {
      measures: [measure],
      timeDimensions: [{ dimension: 'cards.createdAt', granularity: 'day', dateRange: ['2026-10-01', '2026-10-31'] }],
      timezone,
      preAggregationsSchema: '',
    });
    const [description] = query.preAggregations!.preAggregationsDescription();
    return description.invalidateKeyQueries[0][0];
  };

  beforeAll(async () => {
    await compilers.compile();
  });

  afterEach(() => {
    jest.useRealTimers();
  });

  it.each([
    ['interval every', 'cards.count', 'America/Los_Angeles'],
    ['cron every with its own time zone', 'cards.sum', 'America/Los_Angeles'],
    ['cron every with its own time zone, queried in UTC', 'cards.sum', 'UTC'],
  ])('%s: a query planned after the switch uses the new offset', (_name, measure, timezone) => {
    jest.useFakeTimers({ now: BEFORE_DST_END, doNotFake: ['nextTick', 'setImmediate'] });
    expect(invalidateSql(measure, timezone)).toContain(`${PDT_OFFSET}`);

    jest.setSystemTime(AFTER_DST_END);
    expect(invalidateSql(measure, timezone)).toContain(`${PST_OFFSET}`);
  });
});

describe('refresh key UTC offset per query time zone', () => {
  const compilers = prepareJsCompiler(
    createCubeSchema({
      name: 'cards',
      preAggregations: `
        partitioned: {
          type: 'rollup',
          measureReferences: [count],
          timeDimensionReference: createdAt,
          granularity: \`day\`,
          partitionGranularity: \`month\`,
          refreshKey: { every: '1 day' },
        },
        plain: {
          type: 'rollup',
          measureReferences: [sum],
          refreshKey: { every: '1 day' },
        },
      `,
    })
  );

  const invalidateSql = (query: Record<string, unknown>): string => {
    const [description] = compilers.createQuery(PostgresQuery, { ...query, preAggregationsSchema: '' })
      .preAggregations!.preAggregationsDescription();
    return description.invalidateKeyQueries[0][0];
  };

  beforeAll(async () => {
    await compilers.compile();
  });

  afterEach(() => {
    jest.useRealTimers();
  });

  it.each([
    ['partitioned', {
      measures: ['cards.count'],
      timeDimensions: [{ dimension: 'cards.createdAt', granularity: 'day', dateRange: ['2026-10-01', '2026-10-31'] }],
    }],
    ['non-partitioned', { measures: ['cards.sum'] }],
  ])('%s: a UTC query after an LA one gets its own offset', (_name, query) => {
    jest.useFakeTimers({ now: AFTER_DST_END, doNotFake: ['nextTick', 'setImmediate'] });
    expect(invalidateSql({ ...query, timezone: 'America/Los_Angeles' })).toContain(`${PST_OFFSET}`);
    expect(invalidateSql({ ...query, timezone: 'UTC' })).not.toContain(`${PST_OFFSET}`);
  });
});

describe('refresh key time zones moment has no data for', () => {
  const compilers = prepareJsCompiler(
    createCubeSchema({
      name: 'cards',
      preAggregations: `
        fixedOffset: {
          type: 'rollup',
          measureReferences: [count],
          refreshKey: { every: '0 0 * * *', timezone: 'UTC+03:00' },
        },
      `,
    })
  );

  it('are not looked up for every query', async () => {
    await compilers.compile();
    const consoleError = jest.spyOn(console, 'error').mockImplementation(() => undefined);

    try {
      compilers.cubeEvaluator.refreshKeyUtcOffsets('UTC');
      expect(consoleError).not.toHaveBeenCalled();
    } finally {
      consoleError.mockRestore();
    }
  });
});

describe('rollup build SQL that inlines the UTC offset, across a DST switch', () => {
  const compilers = prepareJsCompiler(
    createCubeSchema({
      name: 'cards',
      preAggregations: `
        byDay: {
          type: 'rollup',
          measureReferences: [count],
          timeDimensionReference: createdAt,
          granularity: \`day\`,
          partitionGranularity: \`month\`,
          refreshKey: { sql: 'SELECT 1' },
        },
      `,
    })
  );

  withFixedOffsetMysql();

  const loadSql = (): string => {
    const query = compilers.createQuery(MysqlQuery, {
      measures: ['cards.count'],
      timeDimensions: [{ dimension: 'cards.createdAt', granularity: 'day', dateRange: ['2026-10-01', '2026-10-31'] }],
      timezone: 'America/Los_Angeles',
      preAggregationsSchema: '',
    });
    const [description] = query.preAggregations!.preAggregationsDescription();
    return description.loadSql[0];
  };

  beforeAll(async () => {
    await compilers.compile();
  });

  afterEach(() => {
    jest.useRealTimers();
  });

  it('a query planned after the switch builds with the new offset', () => {
    jest.useFakeTimers({ now: BEFORE_DST_END, doNotFake: ['nextTick', 'setImmediate'] });
    expect(loadSql()).toContain("'-07:00'");

    jest.setSystemTime(AFTER_DST_END);
    expect(loadSql()).toContain("'-08:00'");
  });
});

describe('refresh group version across a DST switch', () => {
  const compilers = prepareYamlCompiler(`
cubes:
  - name: orders
    sql_table: orders
    refresh_groups:
      - name: etl
        watermark:
          sql: SELECT MAX(loaded_at) FROM etl_runs
    measures:
      - name: count
        type: count
    dimensions:
      - name: created_at
        sql: created_at
        type: time
    pre_aggregations:
      - name: daily
        measures:
          - count
        time_dimension: created_at
        granularity: day
        refresh_group: etl
`);

  withFixedOffsetMysql();

  // The version hashes the members' build SQL
  const version = (): string => {
    const query = compilers.createQuery(MysqlQuery, {
      measures: ['orders.count'],
      timeDimensions: [{ dimension: 'orders.created_at', granularity: 'day' }],
      timezone: 'America/Los_Angeles',
    });
    return query.refreshGroupVersion('orders.etl');
  };

  beforeAll(async () => {
    await compilers.compiler.compile();
  });

  afterEach(() => {
    jest.useRealTimers();
  });

  it('changes with the offset the build SQL inlines', () => {
    jest.useFakeTimers({ now: BEFORE_DST_END, doNotFake: ['nextTick', 'setImmediate'] });
    const before = version();

    jest.setSystemTime(AFTER_DST_END);
    expect(version()).not.toEqual(before);
  });
});
