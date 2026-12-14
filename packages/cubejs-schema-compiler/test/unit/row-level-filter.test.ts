import { PostgresQuery } from '../../src/adapter/PostgresQuery';
import { prepareYamlCompiler } from './PrepareCompiler';

describe('rowLevelFilter', () => {
  const compilers = prepareYamlCompiler(`
cubes:
  - name: orders
    sql_table: public.orders
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: status
        sql: status
        type: string
    measures:
      - name: count
        type: count
`);

  const rowLevelFilter = { member: 'orders.status', operator: 'equals', values: ['completed'] };
  const query = (useNativeSqlPlanner: boolean) => compilers.createQuery(PostgresQuery, {
    measures: ['orders.count'],
    filters: [{ member: 'orders.id', operator: 'set' }],
    rowLevelFilter,
    useNativeSqlPlanner,
  });

  beforeAll(() => compilers.compile());

  it('is a filter of the legacy planner', () => {
    const [sql, params] = query(false).buildSqlAndParams();

    expect(sql).toMatch(/"orders".status = \$1/);
    expect(params).toEqual(['completed']);
  });

  it('is left to Tesseract', () => {
    expect(query(true).options.filters).toEqual([{ member: 'orders.id', operator: 'set' }]);
  });

  it('is a filter of a query Tesseract hands to the legacy planner', () => {
    const [sql, params] = query(true).newQueryWithoutNative().buildSqlAndParams();

    expect(sql).toMatch(/"orders".status = \$1/);
    expect(params).toEqual(['completed']);
  });
});
