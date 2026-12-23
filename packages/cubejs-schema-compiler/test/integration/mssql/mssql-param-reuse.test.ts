import { MssqlQuery } from '../../../src/adapter/MssqlQuery';
import { prepareYamlCompiler } from '../../unit/PrepareCompiler';
import { dbRunner } from './MSSqlDbRunner';

describe('MSSQL param reuse', () => {
  jest.setTimeout(200000);

  const compilers = prepareYamlCompiler(`
  cubes:
    - name: events
      sql: SELECT 1 AS id

      dimensions:
        - name: id
          sql: id
          type: number
          primary_key: true

      measures:
        - name: count
          type: count
  `);

  // The SQL API renders a grouped expression twice, in SELECT and in GROUP BY, with the
  // same param placeholders. SQL Server only matches the two when the param names match.
  it.each([
    ['LOWER IN', (p: (v: string) => string) => `CASE WHEN LOWER(x.status) IN (${p('new')}, ${p('open')}) THEN ${p('active')} ELSE ${p('done')} END`],
    ['UPPER =', (p: (v: string) => string) => `CASE WHEN UPPER(x.status) = ${p('NEW')} THEN ${p('active')} WHEN UPPER(x.status) = ${p('OPEN')} THEN ${p('active')} ELSE ${p('done')} END`],
    ['plain IN', (p: (v: string) => string) => `CASE WHEN x.status IN (${p('new')}, ${p('open')}) THEN ${p('active')} ELSE ${p('done')} END`],
  ])('groups by a CASE with literals over a grouped sub-query (%s)', async (_name, caseExpr) => {
    await compilers.compile();
    const query = compilers.createQuery(MssqlQuery, { measures: ['events.count'], timezone: 'UTC' });

    const allocated: Record<string, string> = {};
    const param = (value: string) => {
      allocated[value] = allocated[value] || query.paramAllocator.allocateParam(value);
      return allocated[value];
    };
    const expr = caseExpr(param);
    const [sql, params] = query.paramAllocator.buildSqlAndParams(
      `SELECT ${expr} AS state, SUM(x.total) AS total
      FROM (
        SELECT status, COUNT(*) AS total
        FROM (VALUES ('new'), ('new'), ('open'), ('closed')) AS t (status)
        GROUP BY status
      ) AS x
      GROUP BY ${expr}
      ORDER BY 1`,
      false,
      query.shouldReuseParams
    );

    const res = await dbRunner.testQuery([sql, params]);
    expect(res).toEqual([
      { state: 'active', total: '3' },
      { state: 'done', total: '1' },
    ]);
  });
});
