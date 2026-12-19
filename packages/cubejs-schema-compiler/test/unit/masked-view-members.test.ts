import { PostgresQuery } from '../../src/adapter/PostgresQuery';
import { prepareYamlCompiler } from './PrepareCompiler';

// A member that references a masked member, such as a view member, renders the
// mask. An access policy on the cube masks the cube member, also when the
// query selects it through a view.
describe('Masked members read through a reference', () => {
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
      - name: code_ref
        sql: "{code}"
        type: string
      - name: is_active
        sql: is_active
        type: boolean
      - name: is_verified
        sql: is_verified
        type: boolean
        mask: false
      - name: score
        sql: score
        type: number
        mask: -1
      - name: score_gap
        sql: "{id}-{score}"
        type: number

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

  beforeAll(async () => {
    await compilers.compile();
  });

  const buildSql = (useNativeSqlPlanner: boolean, dimension: string, maskedMember: string) => {
    const query = compilers.createQuery(PostgresQuery, {
      dimensions: [dimension],
      maskedMembers: [{ member: maskedMember }],
      timezone: 'UTC',
      useNativeSqlPlanner,
    });
    return query.buildSqlAndParams()[0];
  };

  describe.each([
    ['legacy planner', false],
    ['native planner', true],
  ])('%s', (_name, useNativeSqlPlanner) => {
    it('renders NULL for a view member with no mask', () => {
      const sql = buildSql(useNativeSqlPlanner, 'secrets_view.code', 'secrets.code');

      expect(sql).toMatch(/\(NULL\) "secrets_view__code"/);
      expect(sql).not.toContain('"secrets_view".');
    });

    it('renders the boolean mask of a view member', () => {
      const sql = buildSql(useNativeSqlPlanner, 'secrets_view.is_verified', 'secrets.is_verified');

      expect(sql).toMatch(/\(FALSE\) "secrets_view__is_verified"/);
      expect(sql).not.toContain('"secrets_view".');
    });

    it('renders a negative number mask in an expression', () => {
      const sql = buildSql(useNativeSqlPlanner, 'secrets.score_gap', 'secrets.score');

      expect(sql).toMatch(/\(-1\)/);
      expect(sql).not.toContain('--');
    });

    it('renders NULL for a cube member that references a masked member', () => {
      const sql = buildSql(useNativeSqlPlanner, 'secrets.code_ref', 'secrets.code');

      expect(sql).toMatch(/\(NULL\) "secrets__code_ref"/);
      expect(sql).not.toContain('"secrets".NULL');
    });
  });

  // Tesseract doesn't read the default mask variables yet.
  it('renders the boolean default mask of a view member on the legacy planner', () => {
    const name = 'CUBEJS_ACCESS_POLICY_MASK_BOOLEAN';
    const saved = process.env[name];
    process.env[name] = 'true';

    try {
      const sql = buildSql(false, 'secrets_view.is_active', 'secrets.is_active');

      expect(sql).toMatch(/\(TRUE\) "secrets_view__is_active"/);
      expect(sql).not.toContain('"secrets_view".');
    } finally {
      if (saved === undefined) {
        delete process.env[name];
      } else {
        process.env[name] = saved;
      }
    }
  });
});
