import { PreAggregationPartitionRangeLoader } from '@cubejs-backend/query-orchestrator';
import { PostgresQuery } from '../../../src/adapter/PostgresQuery';
import { prepareJsCompiler } from '../../unit/PrepareCompiler';
import { dbRunner } from './PostgresDBRunner';

// https://github.com/cube-js/cube/issues/9638
// rollup_lambda + union_with_source_data with a non-UTC timezone (Europe/Madrid, UTC+2 in May):
//  1. the build range end is localized twice: the max() query already returns Madrid wall time
//     (`AT TIME ZONE 'Europe/Madrid'`), and extractDate() treats it as UTC and shifts it again;
//  2. the lambda (source data) query gets the localized build range end as its lower bound
//     without converting it back to UTC, unlike partition FROM/TO params (inDbTimeZone()).
// Either way rows that arrive right after the last built row fall into a gap between the
// batch and the speed layer and are missing from the result.

const TZ = 'Europe/Madrid';

const ROWS = [
  ['2025-01-15T10:23:45', '1'],
  ['2025-03-10T11:34:56', '4'],
  ['2025-05-20T09:10:20', '9'],
  ['2025-05-30T23:59:59', '10'], // max: 2025-05-31T01:59:59 in Madrid
];

const fixture = (rows: string[][]) => async (tx: any) => {
  await tx.query('CREATE TEMPORARY TABLE issue_9638_test ("createdAt" timestamp(3), id text) ON COMMIT DROP');

  for (const [createdAt, id] of rows) {
    await tx.query('INSERT INTO issue_9638_test VALUES ($1, $2)', [createdAt, id]);
  }
};

class TestRangeLoader extends PreAggregationPartitionRangeLoader {
  public dataset: string[][] = ROWS;

  protected async loadRangeQuery(rangeQuery: any) {
    const [sql, values] = rangeQuery;
    return dbRunner.testQuery([sql, values || []], fixture(this.dataset));
  }

  public async downloadLambdaTable(fromDate: string, lambdaTypes: any) {
    return super.downloadLambdaTable(fromDate, lambdaTypes);
  }
}

describe('Issue 9638: rollup lambda with timezone', () => {
  jest.setTimeout(200000);

  const compilers = prepareJsCompiler(`
    cube('Test', {
      sql_table: 'issue_9638_test',
      measures: { count: { type: 'count' } },
      dimensions: {
        createdAt: { sql: \`\${CUBE}."createdAt"\`, type: 'time' },
        id: { sql: \`\${CUBE}.id\`, type: 'string' },
      },
      preAggregations: {
        lambda: { type: 'rollup_lambda', union_with_source_data: true, rollups: [CUBE.main] },
        main: {
          measures: [CUBE.count],
          dimensions: [CUBE.id, CUBE.createdAt],
          timeDimension: CUBE.createdAt,
          granularity: 'hour',
          partitionGranularity: 'month',
          refreshKey: { every: '55 minutes' },
        },
      },
    });
  `);

  const makeLoader = async () => {
    await compilers.compile();
    const query = compilers.createQuery(PostgresQuery, {
      measures: ['Test.count'],
      timezone: TZ,
      preAggregationsSchema: '',
    });
    query.buildSqlAndParams();
    const descriptions: any[] = query.preAggregations!.preAggregationsDescription();
    const main = descriptions.find(d => d.preAggregationId === 'Test.main');
    expect(main).toBeDefined();
    const lambdaQuery: any = Object.values(query.buildLambdaQuery())[0];
    expect(lambdaQuery).toBeDefined();

    const loaderHolder: { loader?: TestRangeLoader } = {};
    const queryCache: any = {
      options: {},
      renewQuery: async (sql: string, values: unknown[]) => {
        const rows = await dbRunner.testQuery([sql, values], fixture(loaderHolder.loader!.dataset)) as any[];
        return { data: { rowCount: rows.length, types: [], csvRows: rows } };
      },
    };
    const loader = new TestRangeLoader(
      {} as any,
      () => undefined,
      queryCache,
      {} as any,
      main,
      [],
      {} as any,
      { maxPartitions: 10000, maxSourceRowLimit: 10000, lambdaQuery } as any,
    );
    loaderHolder.loader = loader;
    return loader;
  };

  it('localizes the build range end only once', async () => {
    const loader = await makeLoader();
    const [, buildRangeEnd] = await loader.loadBuildRange();
    // max("createdAt") = 2025-05-30T23:59:59Z, which is 2025-05-31T01:59:59 in Madrid
    expect(buildRangeEnd).toEqual('2025-05-31T01:59:59.000');
  });

  it('lambda query returns rows that arrived after the build range end', async () => {
    const loader = await makeLoader();
    // Batch layer was built when max was 2025-05-30T23:59:59Z; its localized build range end is:
    const buildRangeEnd = '2025-05-31T01:59:59.000';
    // A row arrives after the build, 30 min after the last built row.
    loader.dataset = [...ROWS, ['2025-05-31T00:30:00', '11']];
    const lambdaTable: any = await loader.downloadLambdaTable(buildRangeEnd, []);
    const ids = lambdaTable.csvRows.map((r: any) => r.test__id);
    expect(ids).toEqual(['11']);
  });
});
