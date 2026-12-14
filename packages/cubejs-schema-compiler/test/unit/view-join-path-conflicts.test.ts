import { PostgresQuery } from '../../src';
import { prepareYamlCompiler } from './PrepareCompiler';

const cubes = (planJoin: string) => `
cubes:
  - name: accounts
    sql_table: accounts
    joins:
      - name: liability_party_current
        sql: "{CUBE}.current_party_id = {liability_party_current}.id"
        relationship: many_to_one
      - name: liability_party_primary
        sql: "{CUBE}.primary_party_id = {liability_party_primary}.id"
        relationship: many_to_one
      - name: sponsor_plan
        sql: "{CUBE}.default_plan_id = {sponsor_plan}.id"
        relationship: many_to_one
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
    measures:
      - name: count
        type: count

  - name: liability_party_current
    sql_table: liability_party
    joins:
${planJoin}
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true

  - name: liability_party_primary
    sql_table: liability_party
    joins:
${planJoin}
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true

  - name: sponsor_plan
    sql_table: sponsor_plan
    joins:
      - name: payer
        sql: "{CUBE}.payer_id = {payer}.id"
        relationship: many_to_one
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: financial_class
        sql: financial_class
        type: string

  - name: payer
    sql_table: payer
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: name
        sql: name
        type: string
`;

const plainPlanJoin = `
      - name: sponsor_plan
        sql: "{CUBE}.sponsor_plan_id = {sponsor_plan}.id"
        relationship: many_to_one
`;

const aliasedPlanJoin = `
      - name: sponsor_plan
        alias: plan
        sql: "{CUBE}.sponsor_plan_id = {sponsor_plan}.id"
        relationship: many_to_one
`;

const view = (...includes: string[]) => `
views:
  - name: accounts_view
    cubes:
      - join_path: accounts
        includes:
          - count
${includes.join('')}
`;

const include = (joinPath: string, alias: string, member = 'financial_class') => `
      - join_path: ${joinPath}
        prefix: true
        alias: ${alias}
        includes:
          - ${member}
`;

const currentPlan = include('accounts.liability_party_current.sponsor_plan', 'current');
const primaryPlan = include('accounts.liability_party_primary.sponsor_plan', 'primary');

async function compileError(schema: string): Promise<string> {
  try {
    await prepareYamlCompiler(schema).compile();
  } catch (e: any) {
    return e.message;
  }
  return '';
}

describe('View join paths that reach the same cube', () => {
  const envName = 'CUBEJS_VALIDATE_VIEW_JOIN_PATHS';
  const savedEnv = process.env[envName];

  afterEach(() => {
    if (savedEnv === undefined) {
      delete process.env[envName];
    } else {
      process.env[envName] = savedEnv;
    }
  });

  it('rejects two join paths ending at the same cube', async () => {
    const message = await compileError(cubes(plainPlanJoin) + view(currentPlan, primaryPlan));

    expect(message).toContain(
      'View \'accounts_view\' reaches cube \'sponsor_plan\' through two join paths: ' +
      '\'accounts.liability_party_current.sponsor_plan\' and \'accounts.liability_party_primary.sponsor_plan\''
    );
    expect(message).toContain('join alias');
  });

  it('rejects a cube reached as the end of one path and the middle of another', async () => {
    const message = await compileError(cubes(plainPlanJoin) + view(
      currentPlan,
      include('accounts.liability_party_primary.sponsor_plan.payer', 'primary_payer', 'name'),
    ));

    expect(message).toContain(
      'View \'accounts_view\' reaches cube \'sponsor_plan\' through two join paths: ' +
      '\'accounts.liability_party_current.sponsor_plan\' and \'accounts.liability_party_primary.sponsor_plan\''
    );
  });

  it('rejects a direct join and a longer path to the same cube', async () => {
    const message = await compileError(cubes(plainPlanJoin) + view(
      include('accounts.sponsor_plan', 'default'),
      currentPlan,
    ));

    expect(message).toContain(
      'View \'accounts_view\' reaches cube \'sponsor_plan\' through two join paths: ' +
      '\'accounts.sponsor_plan\' and \'accounts.liability_party_current.sponsor_plan\''
    );
  });

  it('allows the same join path in several includes', async () => {
    await prepareYamlCompiler(cubes(plainPlanJoin) + view(
      currentPlan,
      include('accounts.liability_party_current.sponsor_plan.payer', 'current_payer', 'name'),
    )).compile();
  });

  it('allows a cube included both as a root and through a join path', async () => {
    await prepareYamlCompiler(cubes(plainPlanJoin) + view(
      include('sponsor_plan', 'all_plans'),
      currentPlan,
    )).compile();
  });

  it('allows a split include to reach the cube by another path', async () => {
    await prepareYamlCompiler(cubes(plainPlanJoin) + view(
      currentPlan,
      `
      - join_path: accounts.liability_party_primary.sponsor_plan
        split: true
        includes:
          - financial_class
`,
    )).compile();
  });

  it('rejects a path from a root that the other path\'s root joins', async () => {
    const message = await compileError(cubes(plainPlanJoin) + view(
      currentPlan,
      include('liability_party_primary.sponsor_plan', 'primary'),
    ));

    expect(message).toContain(
      'View \'accounts_view\' reaches cube \'sponsor_plan\' through two join paths: ' +
      '\'accounts.liability_party_current.sponsor_plan\' and \'liability_party_primary.sponsor_plan\''
    );
  });

  it('rejects paths from sibling roots that a third root of the view joins', async () => {
    const message = await compileError(cubes(plainPlanJoin) + view(
      include('liability_party_current.sponsor_plan', 'current'),
      include('liability_party_primary.sponsor_plan', 'primary'),
    ));

    expect(message).toContain(
      'View \'accounts_view\' reaches cube \'sponsor_plan\' through two join paths: ' +
      '\'liability_party_current.sponsor_plan\' and \'liability_party_primary.sponsor_plan\''
    );
  });

  it('allows a path from a joined root that follows the same join', async () => {
    await prepareYamlCompiler(cubes(plainPlanJoin) + view(
      include('accounts.liability_party_primary', 'party', 'id'),
      include('liability_party_primary.sponsor_plan', 'primary'),
    )).compile();
  });

  it('allows paths from roots that no join tree can hold together', async () => {
    await prepareYamlCompiler(`${cubes(plainPlanJoin)}
views:
  - name: parties_view
    cubes:
${include('liability_party_current.sponsor_plan', 'current')}${include('liability_party_primary.sponsor_plan', 'primary')}
`).compile();
  });

  it('allows join paths that reach the cube through join aliases', async () => {
    const compilers = prepareYamlCompiler(cubes(aliasedPlanJoin) + view(
      include('accounts.liability_party_current.plan', 'current'),
      include('accounts.liability_party_primary.plan', 'primary'),
    ));
    await compilers.compile();

    const sql = compilers.createQuery(PostgresQuery, {
      dimensions: ['accounts_view.current_financial_class', 'accounts_view.primary_financial_class'],
      timezone: 'UTC',
    }).buildSqlAndParams()[0];

    expect(sql).toContain('"liability_party_current".sponsor_plan_id');
    expect(sql).toContain('"liability_party_primary".sponsor_plan_id');
  });

  it('compiles the colliding paths when the check is turned off', async () => {
    process.env[envName] = 'false';

    await prepareYamlCompiler(cubes(plainPlanJoin) + view(currentPlan, primaryPlan)).compile();
  });
});
