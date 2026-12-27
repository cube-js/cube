import { getEnv } from '@cubejs-backend/shared';
import { PostgresQuery } from '../../../src/adapter/PostgresQuery';
import { prepareJsCompiler } from '../../unit/PrepareCompiler';
import { dbRunner } from './PostgresDBRunner';

describe('PreAggregations case dimension over stored inputs', () => {
  jest.setTimeout(200000);

  const compilers = prepareJsCompiler(`
  cube(\`visitors_case\`, {
    sql: \`select * from visitors\`,
    sqlAlias: 'vcase',

    measures: {
      amount: {
        type: 'sum',
        sql: 'amount'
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
      source_group: {
        type: 'string',
        case: {
          when: [{
            sql: \`\${source} = 'some'\`,
            label: 'Some'
          }, {
            sql: \`\${source} = 'google'\`,
            label: 'Google'
          }],
          else: { label: 'Other' }
        }
      }
    },

    preAggregations: {
      bySource: {
        type: 'rollup',
        measures: [CUBE.amount],
        dimensions: [CUBE.source],
      }
    }
  })
  `);

  if (getEnv('nativeSqlPlanner')) {
    it('renders the case over the rollup column it reads', async () => {
      await compilers.compile();

      const query = compilers.createQuery(PostgresQuery, {
        measures: ['visitors_case.amount'],
        dimensions: ['visitors_case.source_group'],
        filters: [{
          member: 'visitors_case.source_group',
          operator: 'notEquals',
          values: ['Google'],
        }],
        order: [{ id: 'visitors_case.source_group' }],
        timezone: 'UTC',
        preAggregationsSchema: '',
      });

      const sqlAndParams = query.buildSqlAndParams();
      expect(sqlAndParams[0]).toContain('vcase_by_source');
      expect(sqlAndParams[0]).toContain('CASE');

      const res = await dbRunner.evaluateQueryWithPreAggregations(query);
      expect(res).toEqual([
        { vcase__source_group: 'Other', vcase__amount: '1400' },
        { vcase__source_group: 'Some', vcase__amount: '300' },
      ]);
    });
  } else {
    it.skip('renders the case over the rollup column it reads', async () => {
      // Tesseract only
    });
  }
});
