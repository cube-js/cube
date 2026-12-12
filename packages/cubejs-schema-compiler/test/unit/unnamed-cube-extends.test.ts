import { PostgresQuery } from '../../src/adapter/PostgresQuery';
import { prepareJsCompiler } from './PrepareCompiler';

// `cube({...})` with no name is never compiled on its own, so only the cubes that extend it
// see its parameters, and they read them in camelCase.
describe('Cube that extends a cube with no name', () => {
  const orderFacts = `
    const order_facts = cube({
      sql_table: \`public.orders\`,
      measures: { count: { type: \`count\` } },
    });
  `;

  const compile = async (model: string) => {
    const compilers = prepareJsCompiler(`${orderFacts}\n${model}`);
    await compilers.compiler.compile();

    const sql = new PostgresQuery(compilers, {
      measures: ['extended_order_facts.count'],
    }).buildSqlAndParams()[0];

    return { sql, cube: compilers.cubeEvaluator.cubeFromPath('extended_order_facts') };
  };

  it('inherits snake_case cube parameters, in every cube that extends it', async () => {
    const { sql, cube } = await compile(`
      const aliased_order_facts = cube({
        extends: order_facts,
        sql_alias: \`of\`,
        data_source: \`orders_db\`,
      });

      cube(\`other_order_facts\`, {
        extends: order_facts,
      });

      cube(\`extended_order_facts\`, {
        extends: aliased_order_facts,
      });
    `);

    expect(sql).toMatch(/FROM\s+public\.orders\s/);
    expect(cube.sqlAlias).toBe('of');
    expect(cube.dataSource).toBe('orders_db');
  });

  it('takes the snake_case table of the nearest cube in a chain of cubes with no name', async () => {
    const { sql } = await compile(`
      const recent_order_facts = cube({
        extends: order_facts,
        sql_table: \`public.recent_orders\`,
      });

      cube(\`extended_order_facts\`, {
        extends: recent_order_facts,
      });
    `);

    expect(sql).toMatch(/FROM\s+public\.recent_orders\s/);
  });

  it('leaves the snake_case parameters of the cube it extends readable', async () => {
    const { sql } = await compile(`
      cube(\`other_order_facts\`, {
        extends: order_facts,
      });

      cube(\`extended_order_facts\`, {
        extends: order_facts,
        sql: \`SELECT * FROM \${order_facts.sql_table()} WHERE 1 = 1\`,
      });
    `);

    expect(sql).toContain('SELECT * FROM public.orders WHERE 1 = 1');
  });

  it('replaces the inherited snake_case table with its own sql', async () => {
    const { sql } = await compile(`
      cube(\`extended_order_facts\`, {
        extends: order_facts,
        sql: \`SELECT * FROM public.other_orders\`,
      });
    `);

    expect(sql).toContain('public.other_orders');
    expect(sql).not.toMatch(/public\.orders\b/);
  });
});
