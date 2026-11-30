import { parse } from '@babel/parser';
import babelGenerator from '@babel/generator';
import babelTraverse from '@babel/traverse';
import path from 'path';
import workerpool from 'workerpool';

import { prepareJsCompiler } from './PrepareCompiler';
import { ImportExportTranspiler, MemoKeyTranspiler } from '../../src/compiler/transpilers';
import { ErrorReporter } from '../../src/compiler/ErrorReporter';
import * as TranspilerWorkerPool from '../../src/compiler/transpilers/TranspilerWorkerPool';
import { PostgresQuery } from '../../src';

describe('Transpilers', () => {
  it('CubeCheckDuplicatePropTranspiler', async () => {
    try {
      const compilers = prepareJsCompiler(`
        cube(\`Test\`, {
          sql: 'select * from test',
          dimensions: {
            test1: {
              sql: 'test_1',
              type: 'number'
            },
            'test1': {
              sql: 'test_1',
              type: 'number'
            },
            test2: {
              sql: 'test_2',
              type: 'number'
            },
          }
        })
      `);

      await compilers.compile();

      throw new Error('Compile should thrown an error');
    } catch (e: any) {
      expect(e.message).toMatch(/Duplicate property parsing test1/);
    }
  });

  it('MemoKeyTranspiler', () => {
    const content = [
      'memo(() => fetchColumns());',
      'memo(async () => 1, 2);',
      "memo('key', () => 1);",
      'memo(fetchTable);',
      'function local() { const memo = (fn) => fn(); return memo(() => 1); }',
    ].join('\n');
    const ast = parse(content, { sourceFilename: 'orders.js', sourceType: 'module' });
    babelTraverse(ast, new MemoKeyTranspiler().traverseObject(new ErrorReporter()));

    expect(babelGenerator(ast, {}, content).code.split('\n')).toEqual([
      'memo({',
      '  $memoCallSite: "orders.js:1:0"',
      '}, () => fetchColumns());',
      'memo(async () => 1, 2);',
      "memo('key', () => 1);",
      'memo({',
      '  $memoCallSite: "orders.js:4:0"',
      '}, fetchTable);',
      'function local() {',
      '  const memo = fn => fn();',
      '  return memo(() => 1);',
      '}',
    ]);
  });

  it('worker transpilation returns each file only the errors it caused', async () => {
    const pool = workerpool.pool(path.join(__dirname, '../../src/compiler/transpilers/transpiler_worker'), { maxWorkers: 1 });
    const file = (name: string, dimensions: string) => ({
      fileName: `${name}.js`,
      content: `cube(\`${name}\`, { sql: 'select 1', dimensions: { ${dimensions} } })`,
    });

    try {
      const res = await pool.exec('transpileJsBulk', [{
        files: [
          file('first', "id: { sql: 'id', type: 'number' }"),
          file('second', "id: { sql: 'id', type: 'number' }, 'id': { sql: 'id', type: 'number' }"),
          file('third', "id: { sql: 'id', type: 'number' }"),
        ],
        transpilers: ['CubeCheckDuplicatePropTranspiler'],
        cubeNames: [],
        cubeSymbols: {},
      }]);

      expect(res.map((r: { errors: unknown[] }) => r.errors.length)).toEqual([0, 1, 0]);
      expect(res[1].errors[0].message).toMatch(/Duplicate property parsing id/);

      // The per-file call on the same worker, whose reporter now holds the error above
      const single = await pool.exec('transpileJs', [{
        ...file('fourth', "id: { sql: 'id', type: 'number' }"),
        transpilers: ['CubeCheckDuplicatePropTranspiler'],
        cubeNames: [],
        cubeSymbols: {},
      }]);
      expect(single.errors).toEqual([]);

      // The YAML call on the same worker gets only its own errors too
      const yaml = await pool.exec('transpileYaml', [{
        fileName: 'fifth.yml',
        content: 'cubes:\n  - name: fifth\n    sql: select 1\n',
        transpilers: [],
        cubeNames: [],
        cubeSymbols: {},
      }]);
      expect(yaml.errors).toEqual([]);
    } finally {
      await pool.terminate();
    }
  });

  describe('worker bulk fallback', () => {
    const model = (dimensions: string) => `
      cube(\`orders\`, {
        sql: 'select * from orders',
        measures: { count: { type: 'count' } },
        dimensions: { ${dimensions} },
        joins: { customers: { relationship: 'many_to_one', sql: \`\${CUBE}.customer_id = \${customers.id}\` } }
      })
      cube(\`customers\`, {
        sql: 'select * from customers',
        dimensions: { id: { sql: 'id', type: 'number', primary_key: true } }
      })
    `;

    // The pool the compiler acquires answers transpileJsBulk with `bulk`; other calls reach the worker.
    // The pool is shared across compiles, so its exec is a spy that restoreAllMocks puts back.
    const stubBulk = (bulk: (files: unknown[]) => Promise<unknown>) => {
      const calls: number[] = [];
      const acquire = TranspilerWorkerPool.acquireTranspilerPool;
      jest.spyOn(TranspilerWorkerPool, 'acquireTranspilerPool').mockImplementation((maxWorkers) => {
        const p = acquire(maxWorkers);
        const exec = p.exec.bind(p);
        jest.spyOn(p, 'exec').mockImplementation(((method: string, params: any[]) => {
          if (method !== 'transpileJsBulk') {
            return exec(method, params);
          }

          calls.push(params[0].files.length);
          return bulk(params[0].files);
        }) as typeof p.exec);
        return p;
      });

      return calls;
    };

    afterEach(() => jest.restoreAllMocks());

    it.each([
      ['a rejected chunk', () => Promise.reject(new Error('Worker terminated'))],
      ['null entries', (files: unknown[]) => Promise.resolve(files.map(() => null))],
    ])('retries each file alone after %s', async (_, bulk) => {
      const calls = stubBulk(bulk);
      const compilers = prepareJsCompiler(model(
        "id: { sql: 'id', type: 'number', primary_key: true }, status: { sql: 'status', type: 'string' }"
      ));

      await compilers.compile();

      expect(calls.length).toBeGreaterThan(0);
      expect(Object.keys(compilers.cubeEvaluator.cubeFromPath('orders').dimensions)).toEqual(['id', 'status']);
      expect(compilers.cubeEvaluator.cubeFromPath('customers')).toBeDefined();
    });
  });

  it('CubePropContextTranspiler', async () => {
    const compilers = prepareJsCompiler(`
        let { securityContext } = COMPILE_CONTEXT;

        cube(\`Test\`, {
          sql_table: 'public.user_\${securityContext.tenantId}',
          dimensions: {}
        })
    `);

    await compilers.compile();
  });

  it('CubePropContextTranspiler with full path to userAttributes should work normally', async () => {
    const compilers = prepareJsCompiler(`
        cube(\`Test\`, {
          sql: 'SELECT * FROM users',
          dimensions: {
            userId: {
              sql: \`userId\`,
              type: 'string'
            }
          },
          accessPolicy: [
            {
              group: \`*\`,
              rowLevel: {
                filters: [
                  {
                    member: \`userId\`,
                    operator: \`equals\`,
                    values: [ securityContext.cubeCloud.userAttributes.userId ]
                  }
                ]
              }
            }
          ]
        })
    `);

    await compilers.compile();

    const transpiledValues = compilers.cubeEvaluator.cubeFromPath('Test').accessPolicy?.[0].rowLevel?.filters?.[0].values;
    expect(transpiledValues.toString()).toMatch('securityContext.cubeCloud.userAttributes.userId');
  });

  it('CubePropContextTranspiler with full path to user_attributes should work normally', async () => {
    const compilers = prepareJsCompiler(`
        cube(\`Test\`, {
          sql: 'SELECT * FROM users',
          dimensions: {
            userId: {
              sql: \`userId\`,
              type: 'string'
            }
          },
          accessPolicy: [
            {
              group: \`*\`,
              rowLevel: {
                filters: [
                  {
                    member: \`userId\`,
                    operator: \`equals\`,
                    values: [ securityContext.cubeCloud.user_attributes.userId ]
                  }
                ]
              }
            }
          ]
        })
    `);

    await compilers.compile();

    const transpiledValues = compilers.cubeEvaluator.cubeFromPath('Test').accessPolicy?.[0].rowLevel?.filters?.[0].values;
    expect(transpiledValues.toString()).toMatch('securityContext.cubeCloud.userAttributes.userId');
  });

  it('CubePropContextTranspiler with shorthand userAttributes should work normally', async () => {
    const compilers = prepareJsCompiler(`
        cube(\`Test\`, {
          sql: 'SELECT * FROM users',
          dimensions: {
            userId: {
              sql: \`userId\`,
              type: 'string'
            }
          },
          accessPolicy: [
            {
              group: \`*\`,
              rowLevel: {
                filters: [
                  {
                    member: \`userId\`,
                    operator: \`equals\`,
                    values: [ userAttributes.userId ]
                  }
                ]
              }
            }
          ]
        })
    `);

    await compilers.compile();

    const transpiledValues = compilers.cubeEvaluator.cubeFromPath('Test').accessPolicy?.[0].rowLevel?.filters?.[0].values;
    expect(transpiledValues.toString()).toMatch('securityContext.cubeCloud.userAttributes.userId');
  });

  it('CubePropContextTranspiler with shorthand user_attributes should work normally', async () => {
    const compilers = prepareJsCompiler(`
        cube(\`Test\`, {
          sql: 'SELECT * FROM users',
          dimensions: {
            userId: {
              sql: \`userId\`,
              type: 'string'
            }
          },
          accessPolicy: [
            {
              group: \`*\`,
              rowLevel: {
                filters: [
                  {
                    member: \`userId\`,
                    operator: \`equals\`,
                    values: [ user_attributes.userId ]
                  }
                ]
              }
            }
          ]
        })
    `);

    await compilers.compile();

    const transpiledValues = compilers.cubeEvaluator.cubeFromPath('Test').accessPolicy?.[0].rowLevel?.filters?.[0].values;
    expect(transpiledValues.toString()).toMatch('securityContext.cubeCloud.userAttributes.userId');
  });

  it('CubePropContextTranspiler with shorthand groups in values should transpile to securityContext.cubeCloud.groups', async () => {
    const compilers = prepareJsCompiler(`
        cube(\`Test\`, {
          sql: 'SELECT * FROM users',
          dimensions: {
            userId: {
              sql: \`userId\`,
              type: 'string'
            }
          },
          accessPolicy: [
            {
              group: \`*\`,
              rowLevel: {
                filters: [
                  {
                    member: \`userId\`,
                    operator: \`equals\`,
                    values: [ groups ]
                  }
                ]
              }
            }
          ]
        })
    `);

    await compilers.compile();

    const transpiledValues = compilers.cubeEvaluator.cubeFromPath('Test').accessPolicy?.[0].rowLevel?.filters?.[0].values;
    expect(transpiledValues.toString()).toMatch('securityContext.cubeCloud.groups');
  });

  it('CubePropContextTranspiler with bare shorthand groups (no array wrap) should transpile to securityContext.cubeCloud.groups', async () => {
    const compilers = prepareJsCompiler(`
        cube(\`Test\`, {
          sql: 'SELECT * FROM users',
          dimensions: {
            userId: {
              sql: \`userId\`,
              type: 'string'
            }
          },
          accessPolicy: [
            {
              group: \`*\`,
              rowLevel: {
                filters: [
                  {
                    member: \`userId\`,
                    operator: \`equals\`,
                    values: groups
                  }
                ]
              }
            }
          ]
        })
    `);

    await compilers.compile();

    const transpiledValues = compilers.cubeEvaluator.cubeFromPath('Test').accessPolicy?.[0].rowLevel?.filters?.[0].values;
    expect(transpiledValues.toString()).toMatch('securityContext.cubeCloud.groups');
  });

  it('CubePropContextTranspiler with shorthand groups member access should transpile to securityContext.cubeCloud.groups', async () => {
    const compilers = prepareJsCompiler(`
        cube(\`Test\`, {
          sql: 'SELECT * FROM users',
          dimensions: {
            userId: {
              sql: \`userId\`,
              type: 'string'
            }
          },
          accessPolicy: [
            {
              group: \`*\`,
              rowLevel: {
                filters: [
                  {
                    member: \`userId\`,
                    operator: \`equals\`,
                    values: [ groups.someProperty ]
                  }
                ]
              }
            }
          ]
        })
    `);

    await compilers.compile();

    const transpiledValues = compilers.cubeEvaluator.cubeFromPath('Test').accessPolicy?.[0].rowLevel?.filters?.[0].values;
    expect(transpiledValues.toString()).toMatch('securityContext.cubeCloud.groups.someProperty');
  });

  it('CubePropContextTranspiler with full path to groups should work normally', async () => {
    const compilers = prepareJsCompiler(`
        cube(\`Test\`, {
          sql: 'SELECT * FROM users',
          dimensions: {
            userId: {
              sql: \`userId\`,
              type: 'string'
            }
          },
          accessPolicy: [
            {
              group: \`*\`,
              rowLevel: {
                filters: [
                  {
                    member: \`userId\`,
                    operator: \`equals\`,
                    values: [ securityContext.cubeCloud.groups ]
                  }
                ]
              }
            }
          ]
        })
    `);

    await compilers.compile();

    const transpiledValues = compilers.cubeEvaluator.cubeFromPath('Test').accessPolicy?.[0].rowLevel?.filters?.[0].values;
    expect(transpiledValues.toString()).toMatch('securityContext.cubeCloud.groups');
  });

  it('CubePropContextTranspiler with groups shorthand in sql template should transpile to SECURITY_CONTEXT.cubeCloud.groups', async () => {
    const compilers = prepareJsCompiler(`
        cube(\`Test\`, {
          sql: \`SELECT * FROM users WHERE tenant_id = \${groups}\`,
          dimensions: {
            userId: {
              sql: \`userId\`,
              type: 'string'
            }
          }
        })
    `);

    await compilers.compile();

    const transpiledSql = compilers.cubeEvaluator.cubeFromPath('Test').sql;
    expect(transpiledSql!.toString()).toMatch('SECURITY_CONTEXT.cubeCloud.groups');
  });

  it('CubePropContextTranspiler with userAttributes shorthand in dimension sql should transpile to SECURITY_CONTEXT', async () => {
    const compilers = prepareJsCompiler(`
        cube(\`Test\`, {
          sql: 'SELECT * FROM users',
          dimensions: {
            userId: {
              sql: \`\${userAttributes.region}\`,
              type: 'string'
            }
          }
        })
    `);

    await compilers.compile();

    const transpiledSql = compilers.cubeEvaluator.cubeFromPath('Test').dimensions.userId.sql;
    expect(transpiledSql!.toString()).toMatch('SECURITY_CONTEXT.cubeCloud.userAttributes');
  });

  it('CubePropContextTranspiler with userAttributes shorthand in mask.sql should transpile to SECURITY_CONTEXT', async () => {
    const compilers = prepareJsCompiler(`
        cube(\`Test\`, {
          sql: 'SELECT * FROM users',
          dimensions: {
            userId: {
              sql: \`userId\`,
              type: 'string'
            },
            masked_dim: {
              sql: \`price\`,
              type: 'number',
              mask: {
                sql: \`CAST(\${userAttributes.tenantId} AS INTEGER)\`,
              }
            }
          }
        })
    `);

    await compilers.compile();

    const transpiledMaskSql = (compilers.cubeEvaluator.cubeFromPath('Test').dimensions.masked_dim as any).mask.sql;
    expect(transpiledMaskSql!.toString()).toMatch('SECURITY_CONTEXT.cubeCloud.userAttributes');
  });

  it('CubePropContextTranspiler mask.sql with CUBE reference should resolve correctly', async () => {
    const compilers = prepareJsCompiler(`
        cube(\`Test\`, {
          sql_table: 'public.test',
          dimensions: {
            id: {
              sql: \`id\`,
              type: 'number',
              primary_key: true,
            },
            secret: {
              sql: \`secret_val\`,
              type: 'string',
              mask: {
                sql: \`CONCAT('***', RIGHT(CAST(\${CUBE}.secret_val AS TEXT), 2))\`,
              }
            }
          },
          measures: {
            count: { type: 'count' }
          }
        })
    `);

    await compilers.compile();

    const query = compilers.createQuery(PostgresQuery, {
      measures: ['Test.count'],
      dimensions: ['Test.secret'],
      maskedMembers: [{ member: 'Test.secret' }],
    });
    const sql = query.buildSqlAndParams();
    expect(sql[0]).toContain('"test".secret_val');
  });

  it('CubePropContextTranspiler should not transform groups shorthand when a cube member named groups exists', async () => {
    const compilers = prepareJsCompiler(`
        cube(\`Test\`, {
          sql: 'SELECT * FROM users',
          dimensions: {
            groups: {
              sql: \`groups_col\`,
              type: 'string'
            },
            filtered: {
              sql: \`\${groups}\`,
              type: 'string'
            }
          }
        })
    `);

    await compilers.compile();

    const transpiledSql = compilers.cubeEvaluator.cubeFromPath('Test').dimensions.filtered.sql;
    expect(transpiledSql!.toString()).not.toMatch('SECURITY_CONTEXT');
    expect(transpiledSql!.toString()).not.toMatch('securityContext');
    expect(transpiledSql!.toString()).toMatch('groups');
  });

  it('ImportExportTranspiler', async () => {
    const ieTranspiler = new ImportExportTranspiler();
    const errorsReport = new ErrorReporter();
    const code = `
      export const helperFunction = () => 'hello'
      export { helperFunction as alias }
      export default helperFunction
      export function requireFilterParam() {
        return 'required';
      }
      export const someVar = 42
    `;
    const ast = parse(
      code,
      {
        sourceFilename: 'code.js',
        sourceType: 'module',
        plugins: ['objectRestSpread'],
      },
    );

    babelTraverse(ast, ieTranspiler.traverseObject(errorsReport));
    const content = babelGenerator(ast, {}, code).code;

    expect(content).toEqual(`const helperFunction = () => 'hello';
addExport({
  helperFunction: helperFunction
});
addExport({
  alias: helperFunction
});
setExport(helperFunction);
function requireFilterParam() {
  return 'required';
}
addExport({
  requireFilterParam: requireFilterParam
});
const someVar = 42;
addExport({
  someVar: someVar
});`);

    errorsReport.throwIfAny(); // should not throw
  });
});
