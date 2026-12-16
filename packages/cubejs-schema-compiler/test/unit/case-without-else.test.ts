import { PostgresQuery } from '../../src/adapter/PostgresQuery';
import { prepareYamlCompiler } from './PrepareCompiler';

describe('Case without else', () => {
  const model = `
cubes:
  - name: orders
    sql: "SELECT 1 AS id, 'new' AS status, 10 AS amount"
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: status
        sql: status
        type: string
      - name: currency
        type: switch
        values: [USD, EUR, GBP]
      - name: status_label
        type: string
        case:
          when:
            - sql: "{CUBE}.status = 'new'"
              label: New
      - name: currency_name
        type: string
        case:
          switch: "{CUBE.currency}"
          when:
            - value: USD
              sql: "'dollars'"
            - value: EUR
              sql: "'euros'"
    measures:
      - name: revenue
        sql: amount
        type: sum
      - name: revenue_converted
        multi_stage: true
        type: number
        case:
          switch: "{CUBE.currency}"
          when:
            - value: USD
              sql: "{CUBE.revenue}"
            - value: EUR
              sql: "{CUBE.revenue} * 0.9"
`;

  const compilers = prepareYamlCompiler(model);

  beforeAll(() => compilers.compile());

  const buildSql = (query: { measures: string[], dimensions: string[] }, useNativeSqlPlanner: boolean) => {
    const [sql] = compilers.createQuery(PostgresQuery, {
      ...query,
      timezone: 'UTC',
      useNativeSqlPlanner,
    }).buildSqlAndParams();
    return sql;
  };

  describe.each([
    ['Tesseract', true],
    ['legacy planner', false],
  ])('%s', (_planner, useNativeSqlPlanner) => {
    it('renders a case dimension without an ELSE', () => {
      const sql = buildSql({ measures: ['orders.revenue'], dimensions: ['orders.status_label'] }, useNativeSqlPlanner);
      expect(sql).toMatch(/CASE\s+WHEN .*'New'\s+END/);
      expect(sql).not.toMatch(/ELSE/);
    });
  });

  // The legacy planner does not support switch cases.
  describe('Tesseract, switch', () => {
    it('renders a switch dimension without an ELSE', () => {
      const sql = buildSql({ measures: ['orders.revenue'], dimensions: ['orders.currency_name'] }, true);
      expect(sql).toMatch(/CASE[\s\S]*'dollars'[\s\S]*'euros'[\s\S]*END/);
      expect(sql).not.toMatch(/ELSE/);
    });

    it('renders a multi-stage switch measure without an ELSE', () => {
      const sql = buildSql({ measures: ['orders.revenue_converted'], dimensions: ['orders.currency'] }, true);
      expect(sql).toMatch(/CASE[\s\S]*'USD'[\s\S]*'EUR'[\s\S]*END/);
      expect(sql).not.toMatch(/ELSE/);
    });
  });
});
