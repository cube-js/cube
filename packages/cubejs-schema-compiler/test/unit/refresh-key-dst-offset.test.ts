import { PostgresQuery } from '../../src';
import { prepareJsCompiler } from './PrepareCompiler';
import { createCubeSchema } from './utils';

const PDT_OFFSET = -25200;
const PST_OFFSET = -28800;
// DST in America/Los_Angeles ends at 2026-11-01T09:00Z
const BEFORE_DST_END = new Date('2026-10-31T12:00:00Z');
const AFTER_DST_END = new Date('2026-11-02T12:00:00Z');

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
