import { PostgresQuery } from '../../src/adapter/PostgresQuery';
import { prepareYamlCompiler } from './PrepareCompiler';

// A masked member with no `mask` of its own returns the
// CUBEJS_ACCESS_POLICY_MASK_* value for its type, on both planners.
describe('Access policy default masks', () => {
  const compilers = prepareYamlCompiler(`
cubes:
  - name: secrets
    sql_table: public.secrets
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: code
        sql: code
        type: string
      - name: score
        sql: score
        type: number
      - name: is_active
        sql: is_active
        type: boolean
      - name: created_at
        sql: created_at
        type: time
    measures:
      - name: count
        type: count

views:
  - name: secrets_view
    cubes:
      - join_path: secrets
        includes:
          - id
          - code
          - score
`);

  const envMasks = {
    CUBEJS_ACCESS_POLICY_MASK_STRING: 'hidden',
    CUBEJS_ACCESS_POLICY_MASK_NUMBER: '-1',
    CUBEJS_ACCESS_POLICY_MASK_BOOLEAN: 'true',
    CUBEJS_ACCESS_POLICY_MASK_TIME: '2000-01-01',
  };

  beforeAll(async () => {
    await compilers.compile();
  });

  const savedEnv: Record<string, string | undefined> = {};

  beforeEach(() => {
    for (const name of Object.keys(envMasks)) {
      savedEnv[name] = process.env[name];
      delete process.env[name];
    }
  });

  afterEach(() => {
    for (const [name, value] of Object.entries(savedEnv)) {
      if (value === undefined) {
        delete process.env[name];
      } else {
        process.env[name] = value;
      }
    }
  });

  const buildSql = (useNativeSqlPlanner: boolean, query: Record<string, any>, maskedMembers: string[]) => {
    const pgQuery = compilers.createQuery(PostgresQuery, {
      ...query,
      maskedMembers: maskedMembers.map(member => ({ member })),
      timezone: 'UTC',
      useNativeSqlPlanner,
    });
    return pgQuery.buildSqlAndParams();
  };

  describe.each([
    ['legacy planner', false],
    ['native planner', true],
  ])('%s', (_name, useNativeSqlPlanner) => {
    it('renders the default mask for each member type', () => {
      Object.assign(process.env, envMasks);
      const members = ['secrets.code', 'secrets.score', 'secrets.is_active', 'secrets.created_at'];

      const [sql, params] = buildSql(useNativeSqlPlanner, { dimensions: members }, members);

      expect(sql).toMatch(/\$1 "secrets__code"/);
      expect(sql).toMatch(/\(?-1\)? "secrets__score"/);
      expect(sql).toMatch(/\(?TRUE\)? "secrets__is_active"/);
      // Tesseract types the time mask so time functions can take it.
      expect(sql).toMatch(/\$2(::timestamptz)? "secrets__created_at"/);
      expect(sql).not.toContain('NULL');
      expect(params).toEqual(['hidden', '2000-01-01']);
    });

    it('renders the default mask for a view member', () => {
      Object.assign(process.env, envMasks);
      const members = ['secrets_view.code', 'secrets_view.score'];

      // The legacy planner can't build a view query whose members are all masked.
      const [sql, params] = buildSql(useNativeSqlPlanner, { dimensions: ['secrets_view.id', ...members] }, members);

      expect(sql).toMatch(/\$1 "secrets_view__code"/);
      expect(sql).toMatch(/\(?-1\)? "secrets_view__score"/);
      expect(params).toEqual(['hidden']);
    });

    it('renders the time default mask under a granularity', () => {
      Object.assign(process.env, envMasks);

      const [sql, params] = buildSql(
        useNativeSqlPlanner,
        {
          measures: ['secrets.count'],
          timeDimensions: [{ dimension: 'secrets.created_at', granularity: 'month' }],
        },
        ['secrets.created_at']
      );

      expect(sql).not.toContain('NULL');
      expect(params).toEqual(['2000-01-01']);
    });

    it('renders NULL when the variables are unset', () => {
      const members = ['secrets.code', 'secrets.score'];

      const [sql, params] = buildSql(useNativeSqlPlanner, { dimensions: members }, members);

      expect(sql).toMatch(/\(?NULL\)? "secrets__code"/);
      expect(sql).toMatch(/\(?NULL\)? "secrets__score"/);
      expect(params).toEqual([]);
    });
  });
});
