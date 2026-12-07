import { PostgresQuery } from '../../../src/adapter/PostgresQuery';
import { prepareYamlCompiler } from '../../unit/PrepareCompiler';
import { dbRunner } from './PostgresDBRunner';

// https://github.com/cube-js/cube/issues/9523
// SQL API: SELECT SUM(order_items_data.quantity * products_data.retail_price)
//          FROM order_items_data CROSS JOIN products_data
// is pushed down as a dimension-only member expression measure over two cubes.
// order_items_data -> products_data is many_to_one, so the join has exactly one
// row per order item and the expression is well defined, but it is rejected with
// "references cubes ... that lead to row multiplication" (worked before v1.2.25).
describe('Issue 9523: dimension-only measure over many_to_one joined cubes', () => {
  jest.setTimeout(200000);

  const compilers = prepareYamlCompiler(`
cubes:
  - name: order_items_data
    sql: >
      SELECT 1 as id, 1001 as order_id, 101 as product_id, 2 as quantity, 25.99 as price
      UNION ALL SELECT 2 as id, 1001 as order_id, 102 as product_id, 1 as quantity, 19.99 as price
      UNION ALL SELECT 3 as id, 1002 as order_id, 103 as product_id, 3 as quantity, 15.50 as price
      UNION ALL SELECT 4 as id, 1003 as order_id, 101 as product_id, 1 as quantity, 25.99 as price
      UNION ALL SELECT 5 as id, 1004 as order_id, 104 as product_id, 2 as quantity, 45.00 as price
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
    measures:
      - name: total_price
        sql: price * quantity
        type: sum

  - name: products_data
    sql: >
      SELECT 101 as id, 'Laptop' as name, 1299.99 as retail_price
      UNION ALL SELECT 102 as id, 'Mouse' as name, 24.99 as retail_price
      UNION ALL SELECT 103 as id, 'Headphones' as name, 59.99 as retail_price
      UNION ALL SELECT 104 as id, 'Monitor' as name, 249.99 as retail_price
      UNION ALL SELECT 105 as id, 'Keyboard' as name, 89.99 as retail_price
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

  it('sums an expression over dimensions of order_items_data and products_data', async () => {
    await compilers.compile();
    const query = compilers.createQuery(PostgresQuery, {
      measures: [
        {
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
        },
      ],
    });

    const res = await dbRunner.testQuery(query.buildSqlAndParams());
    // 2*1299.99 + 1*24.99 + 3*59.99 + 1*1299.99 + 2*249.99
    expect(res).toEqual([{ sum_order_items_: '4604.91' }]);
  });
});
