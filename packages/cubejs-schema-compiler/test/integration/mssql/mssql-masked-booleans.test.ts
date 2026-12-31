import type { MaskedMember } from '../../../src/adapter/BaseQuery';
import { MssqlQuery } from '../../../src/adapter/MssqlQuery';
import { prepareYamlCompiler } from '../../unit/PrepareCompiler';
import { dbRunner } from './MSSqlDbRunner';

// T-SQL has no TRUE or FALSE, so a boolean mask has to be cast to BIT.
describe('MSSQL boolean masks', () => {
  jest.setTimeout(200000);

  const compilers = prepareYamlCompiler(`
cubes:
  - name: visitors
    sql_table: "##visitors"
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
        public: true
      - name: is_active
        sql: "CAST(1 AS BIT)"
        type: boolean
        mask: false
      - name: is_paid
        sql: "CAST(0 AS BIT)"
        type: boolean
        mask: true
    measures:
      - name: count
        type: count
      - name: any_active
        sql: "MAX(CAST({CUBE}.status AS INT))"
        type: boolean
        mask: false

views:
  - name: visitors_view
    cubes:
      - join_path: visitors
        includes: "*"
`);

  beforeAll(async () => {
    await compilers.compile();
  });

  const run = (query: Record<string, any>, maskedMembers: MaskedMember[]) => {
    const mssqlQuery = compilers.createQuery(MssqlQuery, { ...query, maskedMembers, timezone: 'UTC' });
    return dbRunner.testQuery(mssqlQuery.buildSqlAndParams());
  };

  it.each(['visitors', 'visitors_view'])('returns the mask of a boolean measure of %s', async cube => {
    const rows = await run(
      { measures: [`${cube}.count`, `${cube}.any_active`] },
      [{ member: `${cube}.any_active` }]
    );

    expect(rows).toHaveLength(1);
    expect(rows[0][`${cube}__any_active`]).toBe(false);
  });

  it.each(['visitors', 'visitors_view'])('returns the masks of ungrouped boolean dimensions of %s', async cube => {
    const members = [`${cube}.is_active`, `${cube}.is_paid`];
    const rows = await run(
      {
        dimensions: [`${cube}.id`, ...members],
        ungrouped: true,
        order: [],
        // The primary key is checked by its cube member, which a view doesn't name
        allowUngroupedWithoutPrimaryKey: true,
      },
      members.map(member => ({ member }))
    );

    expect(rows.length).toBeGreaterThan(0);
    for (const row of rows) {
      expect(row[`${cube}__is_active`]).toBe(false);
      expect(row[`${cube}__is_paid`]).toBe(true);
    }
  });

  it('masks only the rows the policy filter hides', async () => {
    const rows = await run(
      { dimensions: ['visitors.id', 'visitors.is_active'], ungrouped: true, order: [] },
      [{ member: 'visitors.is_active', filter: { member: 'visitors.id', operator: 'equals', values: ['1'] } }]
    );

    expect(rows.length).toBeGreaterThan(1);
    for (const row of rows) {
      expect(row.visitors__is_active).toBe(Number(row.visitors__id) === 1);
    }
  });
});
