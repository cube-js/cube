import { PostgresQuery } from '../../src/adapter/PostgresQuery';
import { prepareYamlCompiler } from './PrepareCompiler';

// An `order_by` entry without `dir` ranks in ascending order, as `ORDER BY` does in SQL.
describe('Multi-stage measure order_by without dir', () => {
  const model = `
cubes:
  - name: orders
    sql: "SELECT 1 AS id, 'a' AS product, 10 AS amount"
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: product
        sql: product
        type: string
    measures:
      - name: revenue
        sql: amount
        type: sum
      - name: product_rank
        multi_stage: true
        type: rank
        order_by:
          - sql: "{revenue}"
        grain:
          exclude:
            - product
      - name: product_rank_desc
        multi_stage: true
        type: rank
        order_by:
          - sql: "{revenue}"
            dir: desc
        grain:
          exclude:
            - product

views:
  - name: orders_view
    cubes:
      - join_path: orders
        includes:
          - product
          - product_rank
`;

  const buildSql = async (member: string, useNativeSqlPlanner: boolean) => {
    const compilers = prepareYamlCompiler(model);
    await compilers.compile();
    const [cube] = member.split('.');
    const query = compilers.createQuery(PostgresQuery, {
      measures: [member],
      dimensions: [`${cube}.product`],
      timezone: 'UTC',
      useNativeSqlPlanner,
    });
    const [sql] = query.buildSqlAndParams();
    return sql;
  };

  const rankOrderBy = (sql: string) => sql.match(/rank\(\) OVER \([^)]*ORDER BY ([^)]*)\)/)?.[1];

  describe.each([
    ['Tesseract', true],
    ['legacy planner', false],
  ])('%s', (_planner, useNativeSqlPlanner) => {
    it('ranks in ascending order', async () => {
      const orderBy = rankOrderBy(await buildSql('orders.product_rank', useNativeSqlPlanner));
      expect(orderBy).toMatch(/ asc$/);
    });

    it('ranks in ascending order through a view', async () => {
      const orderBy = rankOrderBy(await buildSql('orders_view.product_rank', useNativeSqlPlanner));
      expect(orderBy).toMatch(/ asc$/);
    });

    it('keeps an explicit dir', async () => {
      const orderBy = rankOrderBy(await buildSql('orders.product_rank_desc', useNativeSqlPlanner));
      expect(orderBy).toMatch(/ desc$/);
    });
  });
});
