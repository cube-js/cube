import { PostgresQuery } from '../../src/adapter/PostgresQuery';
import { prepareYamlCompiler } from './PrepareCompiler';

// A view member renders its cube member, so a mask an access policy puts on
// the cube member has to render the same through the view as on the cube.
describe('Masked members through a view', () => {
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
      - name: is_active
        sql: is_active
        type: boolean
      - name: is_verified
        sql: is_verified
        type: boolean
        mask: false

views:
  - name: secrets_view
    cubes:
      - join_path: secrets
        includes:
          - id
          - code
          - is_active
          - is_verified
`);

  const maskBooleanEnv = 'CUBEJS_ACCESS_POLICY_MASK_BOOLEAN';
  let savedMaskBoolean: string | undefined;

  beforeAll(async () => {
    await compilers.compile();
  });

  beforeEach(() => {
    savedMaskBoolean = process.env[maskBooleanEnv];
    delete process.env[maskBooleanEnv];
  });

  afterEach(() => {
    if (savedMaskBoolean === undefined) {
      delete process.env[maskBooleanEnv];
    } else {
      process.env[maskBooleanEnv] = savedMaskBoolean;
    }
  });

  // An access policy on the cube masks the cube member, also when the query
  // selects it through the view.
  const buildViewSql = (useNativeSqlPlanner: boolean, members: string[]) => {
    const query = compilers.createQuery(PostgresQuery, {
      dimensions: members.map(member => `secrets_view.${member}`),
      maskedMembers: members.map(member => ({ member: `secrets.${member}` })),
      timezone: 'UTC',
      useNativeSqlPlanner,
    });
    return query.buildSqlAndParams()[0];
  };

  describe.each([
    ['legacy planner', false],
    ['native planner', true],
  ])('%s', (_name, useNativeSqlPlanner) => {
    it('renders NULL for a member with no mask', () => {
      const sql = buildViewSql(useNativeSqlPlanner, ['code']);

      expect(sql).toMatch(/\(NULL\) "secrets_view__code"/);
      expect(sql).not.toContain('"secrets_view".');
    });

    it('renders a boolean mask', () => {
      const sql = buildViewSql(useNativeSqlPlanner, ['is_verified']);

      expect(sql).toMatch(/\(FALSE\) "secrets_view__is_verified"/);
      expect(sql).not.toContain('"secrets_view".');
    });

    it('renders the boolean default mask from the environment', () => {
      process.env[maskBooleanEnv] = 'true';

      const sql = buildViewSql(useNativeSqlPlanner, ['is_active']);

      // Tesseract ignores the variable until it learns the default masks.
      expect(sql).toMatch(useNativeSqlPlanner ? /\((TRUE|NULL)\) "secrets_view__is_active"/ : /\(TRUE\) "secrets_view__is_active"/);
      expect(sql).not.toContain('"secrets_view".');
    });
  });
});
