/* eslint-disable no-restricted-syntax, quotes */
import { PrestodbQuery } from '../../src/adapter/PrestodbQuery';
import { prepareJsCompiler } from './PrepareCompiler';

describe('PrestodbQuery', () => {
  const compilers = prepareJsCompiler(`
    cube('boolean_dimension', {
      sql: \`
        SELECT
          'true' AS dim,
          'name' AS name
      \`,
      dimensions: {
        dim: {
          sql: \`dim\`,
          type: 'boolean',
          primaryKey: true
        },
        name: {
          sql: \`name\`,
          type: 'string'
        }
      },
      measures: {
        count: {
          type: 'count',
        }
      }
    });
    `);

  it('bool param cast (PrestoQuery)', async () => {
    await compilers.compile();

    const query = compilers.createQuery(PrestodbQuery, {
      measures: [
        'boolean_dimension.count',
      ],
      timeDimensions: [{
        dimension: 'boolean_dimension.dim',
      }],
      filters: [
        {
          member: 'boolean_dimension.dim',
          operator: 'equals',
          values: ['true'],
        },
      ],
    });

    const queryAndParams = query.buildSqlAndParams();
    console.log(queryAndParams);

    expect(queryAndParams[0]).toContain('"boolean_dimension".dim = CAST(? AS BOOLEAN)');
  });

  it('escapes literal backslashes in LIKE filter parameters', async () => {
    await compilers.compile();

    const query = compilers.createQuery(PrestodbQuery, {
      useNativeSqlPlanner: false,
      dimensions: [
        'boolean_dimension.name',
      ],
      filters: [
        {
          member: 'boolean_dimension.name',
          operator: 'contains',
          values: ['folder\\name_%'],
        },
      ],
    });

    const [sql, params] = query.buildSqlAndParams();

    expect(sql).toContain("ESCAPE '\\'");
    expect(params).toEqual(['folder\\\\name\\_\\%']);
  });
});

// https://github.com/cube-js/cube/issues/4776
// Every number filter value is cast to DOUBLE, so an integer partition or id
// column is compared as a double: values above 2^53 are rounded (2^53 + 1
// matches 2^53) and the comparison can defeat partition pruning.
// BigqueryQuery already casts whole numbers to INT64 and others to FLOAT64.
describe('PrestodbQuery number filter params (#4776)', () => {
  const compilers = prepareJsCompiler(`
    cube('events', {
      sql: \`
        SELECT * FROM events
        WHERE \${FILTER_PARAMS.events.partition_id.filter('partition_id')}
      \`,
      dimensions: {
        id: {
          sql: \`id\`,
          type: 'number',
          primaryKey: true
        },
        partition_id: {
          sql: \`partition_id\`,
          type: 'number'
        }
      },
      measures: {
        count: {
          type: 'count',
        }
      }
    });
  `);

  for (const useNativeSqlPlanner of [true, false]) {
    it(`does not cast integer filter values to DOUBLE (${useNativeSqlPlanner ? 'tesseract' : 'legacy'} planner)`, async () => {
      await compilers.compile();

      const query = compilers.createQuery(PrestodbQuery, {
        useNativeSqlPlanner,
        measures: ['events.count'],
        filters: [
          {
            member: 'events.partition_id',
            operator: 'equals',
            values: ['20220601', '9007199254740993'],
          },
        ],
      });

      const [sql] = query.buildSqlAndParams();

      // Both the FILTER_PARAMS pushdown and the outer WHERE are affected.
      expect(sql).not.toContain('AS DOUBLE');
    });
  }
});
