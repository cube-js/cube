import type { MaskedMember } from '../../src/adapter/BaseQuery';
import { CubeStoreQuery } from '../../src/adapter/CubeStoreQuery';
import { MssqlQuery } from '../../src/adapter/MssqlQuery';
import { PostgresQuery } from '../../src/adapter/PostgresQuery';
import { prepareYamlCompiler } from './PrepareCompiler';

// A boolean mask renders the dialect's literal, on both planners.
describe('Access policy boolean masks', () => {
  const model = `
cubes:
  - name: orders
    sql_table: orders
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
        public: true
      - name: status
        sql: status
        type: string
      - name: is_active
        sql: is_active
        type: boolean
        mask: false
      - name: is_paid
        sql: is_paid
        type: boolean
        mask: true
      - name: is_verified
        sql: is_verified
        type: boolean
    measures:
      - name: count
        type: count
      - name: any_active
        sql: "MAX(CAST({CUBE}.is_active AS INT))"
        type: boolean
        mask: false
    pre_aggregations:
      - name: by_active
        measures:
          - count
        dimensions:
          - is_active

views:
  - name: orders_view
    cubes:
      - join_path: orders
        includes: "*"
`;
  let compilers: ReturnType<typeof prepareYamlCompiler>;

  beforeAll(async () => {
    compilers = prepareYamlCompiler(model);
    await compilers.compile();
  });

  const buildSql = (
    queryClass: any,
    useNativeSqlPlanner: boolean,
    query: Record<string, any>,
    maskedMembers: MaskedMember[]
  ): string => compilers.createQuery(queryClass, {
    ...query,
    maskedMembers,
    timezone: 'UTC',
    useNativeSqlPlanner,
  }).buildSqlAndParams()[0];

  describe.each([
    ['legacy planner', false],
    ['native planner', true],
  ])('%s', (_name, useNativeSqlPlanner) => {
    describe.each([
      ['Postgres', PostgresQuery, 'TRUE', 'FALSE'],
      ['SQL Server', MssqlQuery, 'CAST(1 AS BIT)', 'CAST(0 AS BIT)'],
    ])('%s', (_dialect, queryClass, trueLiteral, falseLiteral) => {
      it.each(['orders', 'orders_view'])('renders the masks of members of %s', cube => {
        const members = ['is_active', 'is_paid', 'any_active'].map(name => `${cube}.${name}`);
        const sql = buildSql(queryClass, useNativeSqlPlanner, {
          measures: [members[2]],
          dimensions: [`${cube}.id`, members[0], members[1]],
        }, members.map(member => ({ member })));

        // Tesseract wraps the literal in parentheses, the legacy planner doesn't
        const select = sql.replace(/[()]/g, '');
        const literal = (value: string) => value.replace(/[()]/g, '');
        expect(select).toMatch(new RegExp(`${literal(falseLiteral)} ["[]${cube}__is_active`));
        expect(select).toMatch(new RegExp(`${literal(trueLiteral)} ["[]${cube}__is_paid`));
        expect(select).toMatch(new RegExp(`${literal(falseLiteral)} ["[]${cube}__any_active`));
      });

      it('renders the mask of a conditionally masked dimension', () => {
        const sql = buildSql(queryClass, useNativeSqlPlanner, {
          dimensions: ['orders.id', 'orders.is_active'],
          ungrouped: true,
          order: [],
        }, [{
          member: 'orders.is_active',
          filter: { member: 'orders.status', operator: 'equals', values: ['done'] },
        }]);

        expect(sql.replace(/[()]/g, '')).toContain(`ELSE ${falseLiteral.replace(/[()]/g, '')} END`);
      });
    });

    it('renders the Cube Store literal when an external rollup serves a SQL Server query', () => {
      const sql = compilers.createQuery(MssqlQuery, {
        measures: ['orders.count'],
        dimensions: ['orders.is_active'],
        maskedMembers: [{ member: 'orders.is_active' }],
        timezone: 'UTC',
        preAggregationsSchema: '',
        externalQueryClass: CubeStoreQuery,
        useNativeSqlPlanner,
      }).buildSqlAndParams()[0];

      expect(sql).toContain('orders_by_active');
      expect(sql).not.toContain('AS BIT');
      expect(sql.replace(/[()]/g, '')).toMatch(/FALSE [`"[]orders__is_active/);
    });
  });

  // Tesseract ignores the variable and masks such a member as NULL
  describe('CUBEJS_ACCESS_POLICY_MASK_BOOLEAN on the legacy planner', () => {
    const savedMask = process.env.CUBEJS_ACCESS_POLICY_MASK_BOOLEAN;

    // The compiler caches the SQL of a query, whatever the variable says
    beforeEach(async () => {
      compilers = prepareYamlCompiler(model);
      await compilers.compile();
    });

    afterEach(() => {
      if (savedMask === undefined) {
        delete process.env.CUBEJS_ACCESS_POLICY_MASK_BOOLEAN;
      } else {
        process.env.CUBEJS_ACCESS_POLICY_MASK_BOOLEAN = savedMask;
      }
    });

    it.each([
      ['Postgres', PostgresQuery, 'true', 'TRUE'],
      ['Postgres', PostgresQuery, 'false', 'FALSE'],
      ['SQL Server', MssqlQuery, 'true', 'CAST(1 AS BIT)'],
      ['SQL Server', MssqlQuery, 'false', 'CAST(0 AS BIT)'],
    ])('renders the default mask on %s (%#)', (_dialect, queryClass, value, literal) => {
      process.env.CUBEJS_ACCESS_POLICY_MASK_BOOLEAN = value;

      const sql = buildSql(queryClass, false, {
        dimensions: ['orders.id', 'orders.is_verified'],
      }, [{ member: 'orders.is_verified' }]);

      expect(sql).toMatch(new RegExp(`${literal.replace(/[()]/g, '\\$&')} ["[]orders__is_verified`));
    });
  });
});
