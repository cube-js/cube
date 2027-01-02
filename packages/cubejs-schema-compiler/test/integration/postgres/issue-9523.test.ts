import { PostgresQuery } from '../../../src/adapter/PostgresQuery';
import { prepareYamlCompiler } from '../../unit/PrepareCompiler';
import { dbRunner } from './PostgresDBRunner';

// https://github.com/cube-js/cube/issues/9523
// SQL API: `SELECT SUM(a.quantity * b.retail_price) FROM a CROSS JOIN b` turns
// into a dimension-only member expression measure over two cubes joined
// many_to_one. Evaluated at the order_items grain nothing is multiplied, and
// v1.2.24 returned 4604.91, but now both planners throw
// "... references cubes ... that lead to row multiplication".
describe('Issue 9523: dimension-only measure over two cubes joined many_to_one', () => {
  jest.setTimeout(200000);

  const compilers = prepareYamlCompiler(`
cubes:
  - name: order_items_data
    sql: >
      SELECT 1 as id, 1001 as order_id, 101 as product_id, 2 as quantity, 25.99 as price
      UNION ALL SELECT 2, 1001, 102, 1, 19.99
      UNION ALL SELECT 3, 1002, 103, 3, 15.50
      UNION ALL SELECT 4, 1003, 101, 1, 25.99
      UNION ALL SELECT 5, 1004, 104, 2, 45.00
    joins:
      - name: products_data
        relationship: many_to_one
        sql: "{CUBE.product_id} = {products_data.id}"
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: product_id
        sql: product_id
        type: number
      - name: quantity
        sql: quantity
        type: number

  - name: products_data
    sql: >
      SELECT 101 as id, 1299.99 as retail_price
      UNION ALL SELECT 102, 24.99
      UNION ALL SELECT 103, 59.99
      UNION ALL SELECT 104, 249.99
      UNION ALL SELECT 105, 89.99
    joins:
      - name: order_items_data
        relationship: one_to_many
        sql: "{CUBE.id} = {order_items_data.product_id}"
    dimensions:
      - name: id
        primary_key: true
        sql: id
        type: number
      - name: retail_price
        sql: retail_price
        type: number
`);

  it('SUM(order_items_data.quantity * products_data.retail_price)', async () => {
    await compilers.compile();
    const query = compilers.createQuery(PostgresQuery, {
      measures: [{
        // Shape of the member expression the SQL API sends for this query
        // eslint-disable-next-line no-new-func
        expression: new Function(
          'order_items_data',
          'products_data',
          // eslint-disable-next-line no-template-curly-in-string
          'return `SUM(${order_items_data.quantity} * ${products_data.retail_price})`'
        ),
        // eslint-disable-next-line no-template-curly-in-string
        definition: 'SUM(${order_items_data.quantity} * ${products_data.retail_price})',
        expressionName: 'sum_order_items_',
        cubeName: 'order_items_data',
      }],
      joinHints: [['order_items_data', 'products_data']],
    });

    const res = await dbRunner.testQuery(query.buildSqlAndParams());
    expect(res).toEqual([{ sum_order_items_: '4604.91' }]);
  });
});
