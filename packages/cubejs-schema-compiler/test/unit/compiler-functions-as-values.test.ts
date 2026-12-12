import { PostgresQuery } from '../../src/adapter/PostgresQuery';
import { prepareJsCompiler, prepareYamlCompiler } from './PrepareCompiler';

jest.setTimeout(30_000);

// `cube`, `view`, `memo` and the other functions a data model file calls are globals of the
// compile, so a reference that names one of them, e.g. a lowercase `{cube}`, finds the function
describe('A reference to a data model function', () => {
  const yamlModel = ({ status = '{CUBE}.status', description = 'Orders', cubeName = 'orders' } = {}) => `
cubes:
  - name: ${cubeName}
    sql_table: orders
    description: "${description}"
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: status
        sql: "${status}"
        type: string
    measures:
      - name: count
        type: count
`;

  const sqlOf = (compilers: any, cubeName = 'orders') => new PostgresQuery(compilers, {
    dimensions: [`${cubeName}.status`],
    measures: [`${cubeName}.count`],
    timezone: 'UTC',
  }).buildSqlAndParams()[0];

  describe.each([
    ['an isolated VM context', false],
    ['the shared VM context', true],
  ])('in %s', (_name, sharedVmContext) => {
    it.each([
      ['{cube}.status', 'cube'],
      ['{cube.status}', 'cube.status'],
    ])('fails to compile as %s in sql, and suggests CUBE', async (status, reference) => {
      const compilers = prepareYamlCompiler(yamlModel({ status }), { sharedVmContext });

      await expect(compilers.compiler.compile()).rejects.toThrow(
        `Member 'orders.status': '${reference}' refers to the cube() function of the data model, not to a cube or a member: ` +
        'use CUBE to reference the current cube'
      );
    });

    it.each(['view', 'context', 'view_group', 'addExport', 'setExport', 'asyncModule', 'memo', 'require'])(
      'fails to compile as {%s} in sql',
      async (name) => {
        const compilers = prepareYamlCompiler(yamlModel({ status: `{${name}}.status` }), { sharedVmContext });

        await expect(compilers.compiler.compile()).rejects.toThrow(
          `Member 'orders.status': '${name}' refers to the ${name}() function of the data model, not to a cube or a member`
        );
      }
    );

    it('fails to compile in a description', async () => {
      const compilers = prepareYamlCompiler(yamlModel({ description: '{cube} orders' }), { sharedVmContext });

      await expect(compilers.compiler.compile()).rejects.toThrow("'cube' refers to the cube() function of the data model");
    });

    it('fails to compile as a lowercase cube in a JavaScript template literal', async () => {
      const compilers = prepareJsCompiler(`
        cube('orders', {
          sql_table: 'orders',
          dimensions: {
            id: { sql: 'id', type: 'number', primary_key: true },
            status: { sql: \`\${cube}.status\`, type: 'string' },
          },
        });
      `, { sharedVmContext });

      await expect(compilers.compiler.compile()).rejects.toThrow("'cube' refers to the cube() function of the data model");
    });

    it.each(['{CUBE}.status', '{orders}.status'])('keeps %s working', async (status) => {
      const compilers = prepareYamlCompiler(yamlModel({ status }), { sharedVmContext });
      await compilers.compiler.compile();

      expect(sqlOf(compilers)).toContain('"orders".status "orders__status"');
    });

    it('keeps resolving {cube} to a cube named cube', async () => {
      const compilers = prepareYamlCompiler(yamlModel({ cubeName: 'cube', status: '{cube}.status' }), { sharedVmContext });
      await compilers.compiler.compile();

      expect(sqlOf(compilers, 'cube')).toContain('"cube".status "cube__status"');
    });

    it('keeps the functions callable, bindable and serializable from a model', async () => {
      const compilers = prepareJsCompiler(`
        const table = memo('table', () => 'orders_from_memo');
        // Reads of properties the functions have, and of the ones \`await\` and JSON.stringify probe
        cube.bind(null);
        JSON.stringify({ cube });
        Promise.resolve(cube);
        cube('orders', {
          sql_table: table,
          dimensions: {
            id: { sql: 'id', type: 'number', primary_key: true },
            status: { sql: \`\${CUBE}.status\`, type: 'string' },
          },
          measures: { count: { type: 'count' } },
        });
      `, { sharedVmContext });
      await compilers.compiler.compile();

      expect(sqlOf(compilers)).toMatch(/FROM\s+orders_from_memo\s+AS "orders"/);
    });
  });
});
