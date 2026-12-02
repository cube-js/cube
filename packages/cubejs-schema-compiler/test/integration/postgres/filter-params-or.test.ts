import { PostgresQuery } from '../../../src/adapter/PostgresQuery';
import { prepareJsCompiler } from '../../unit/PrepareCompiler';
import { dbRunner } from './PostgresDBRunner';

// https://github.com/cube-js/cube/issues/13247
// A dimension whose sql is a correlated subquery over its own FILTER_PARAMS.
describe('FILTER_PARAMS of a member inside an or filter group', () => {
  jest.setTimeout(200000);

  const compilers = prepareJsCompiler(`
    cube('orders', {
      sql: \`SELECT * FROM (VALUES (1, 'us'), (2, 'eu'), (3, 'us')) AS t(id, region)\`,
      measures: {
        count: { type: 'count' },
      },
      dimensions: {
        id: { sql: 'id', type: 'number', primaryKey: true },
        region: { sql: 'region', type: 'string' },
        product_filter: {
          type: 'number',
          sql: \`(SELECT MIN(l.product_id) FROM (VALUES (1, 42), (2, 10), (2, 42), (3, 7)) AS l(order_id, product_id)
                 WHERE l.order_id = \${CUBE}.id
                   AND \${FILTER_PARAMS.orders.product_filter.filter('l.product_id')})\`,
        },
      },
    });
  `);

  const productFilter = { member: 'orders.product_filter', operator: 'equals', values: ['42'] };

  it('single member filter', async () => dbRunner.runQueryTest({
    measures: ['orders.count'],
    filters: [productFilter],
  }, [{ orders__count: '2' }], compilers));

  it('or with a member that matches nothing', async () => dbRunner.runQueryTest({
    measures: ['orders.count'],
    filters: [{ or: [
      productFilter,
      { member: 'orders.region', operator: 'equals', values: ['no-such-region'] },
    ] }],
  }, [{ orders__count: '2' }], compilers));
});
