import { MysqlAuroraServerlessQuery } from '../../src/adapter/MysqlAuroraServerlessQuery';
import { queryClass } from '../../src/adapter/QueryBuilder';
import { prepareJsCompiler } from './PrepareCompiler';

describe('MysqlAuroraServerlessQuery', () => {
  const { compiler, joinGraph, cubeEvaluator } = prepareJsCompiler(`
    cube(\`visitors\`, {
      sql: \`select *, 'what?' as \\\`why?\\\` from visitors\`,

      measures: {
        count: {
          type: 'count'
        }
      },

      dimensions: {
        id: {
          type: 'number',
          sql: 'id',
          primaryKey: true
        },

        source: {
          type: 'string',
          sql: 'source'
        },

        question: {
          type: 'string',
          sql: \`\\\`why?\\\`\`
        }
      }
    })
  `);

  it('is the dialect of the mysqlauroraserverless database type', () => {
    expect(queryClass('mysqlauroraserverless', undefined)).toBe(MysqlAuroraServerlessQuery);
  });

  it('emits named parameters and leaves a literal ? as written', async () => {
    await compiler.compile();

    const query = new MysqlAuroraServerlessQuery({ joinGraph, cubeEvaluator, compiler }, {
      measures: ['visitors.count'],
      dimensions: ['visitors.question'],
      filters: [{
        member: 'visitors.source',
        operator: 'equals',
        values: ['google', 'bing'],
      }, {
        member: 'visitors.question',
        operator: 'equals',
        values: ['a?'],
      }],
      timezone: 'UTC',
    });

    const [sql, params] = query.buildSqlAndParams();

    expect(params).toEqual(['google', 'bing', 'a?']);
    expect(sql).toContain('`visitors`.source IN (:b0, :b1)');
    expect(sql).toContain('`why?` = :b2');
    expect(sql).toContain('\'what?\' as `why?`');
    expect(sql.match(/\?/g)).toHaveLength(4);
  });
});
