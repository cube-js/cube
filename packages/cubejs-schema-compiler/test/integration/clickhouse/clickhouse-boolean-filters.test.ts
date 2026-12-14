import { prepareYamlCompiler } from '../../unit/PrepareCompiler';
import { ClickHouseQuery } from '../../../src/adapter/ClickHouseQuery';
import { ClickHouseDbRunner } from './ClickHouseDbRunner';

// A ClickHouse predicate evaluates to UInt8, which refuses the string 'true' a boolean filter sends
describe('ClickHouse boolean dimension value filters', () => {
  jest.setTimeout(200000);

  const dbRunner = new ClickHouseDbRunner();

  const noDataSet = async () => Promise.resolve();

  afterAll(async () => {
    await dbRunner.tearDown();
  });

  const schema = `
cubes:
  - name: rows
    sql: >
      SELECT 1 AS id, toUInt8(1) AS flag, true AS flag_bool, 'true' AS flag_text
      UNION ALL
      SELECT 2 AS id, toUInt8(0) AS flag, false AS flag_bool, 'false' AS flag_text
      UNION ALL
      SELECT 3 AS id, toUInt8(1) AS flag, true AS flag_bool, 'true' AS flag_text
    dimensions:
      - name: id
        sql: "{CUBE}.id"
        type: number
        primary_key: true
        public: true
      - name: is_flagged
        sql: "{CUBE}.flag = 1"
        type: boolean
      - name: flag_bool
        sql: "{CUBE}.flag_bool"
        type: boolean
      - name: flag_text
        sql: "{CUBE}.flag_text"
        type: boolean
      - name: flag_text_compared
        sql: "{CUBE}.flag_text = 'true'"
        type: boolean
    measures:
      - name: count
        type: count
      - name: all_flagged
        sql: "min({CUBE}.flag) = 1"
        type: boolean
views:
  - name: rows_view
    cubes:
      - join_path: rows
        includes: [id, is_flagged]
`;

  const compilers = prepareYamlCompiler(schema);

  beforeAll(async () => {
    await compilers.compiler.compile();
  });

  type Filter = { member: string, operator: string, values: (string | null)[] };

  const idsFor = async (filter: Filter, cube = 'rows', queryCompilers = compilers) => {
    const query = new ClickHouseQuery(queryCompilers, {
      dimensions: [`${cube}.id`],
      filters: [filter],
      order: [{ id: `${cube}.id` }],
      timezone: 'UTC',
    });
    const rows = await dbRunner.testQuery(query.buildSqlAndParams(), noDataSet);
    return rows.map((r: any) => Number(r[`${cube}__id`]));
  };

  const valueCases: [string, string[], number[]][] = [
    ['equals', ['true'], [1, 3]],
    ['equals', ['false'], [2]],
    ['equals', ['1'], [1, 3]],
    ['notEquals', ['true'], [2]],
    ['equals', ['true', 'false'], [1, 2, 3]],
    ['notEquals', ['true', 'false'], []],
    ['equals', ['true', 'false', 'true'], [1, 2, 3]],
    ['in', ['true'], [1, 3]],
    ['notIn', ['true'], [2]],
    ['in', ['true', 'false'], [1, 2, 3]],
    ['notIn', ['true', 'false'], []],
  ];

  describe.each(['rows.is_flagged', 'rows.flag_bool', 'rows.flag_text_compared'])('%s', (member) => {
    it.each(valueCases)('%s %j', async (operator, values, expected) => {
      expect(await idsFor({ member, operator, values })).toEqual(expected);
    });
  });

  it.each([
    ['equals', ['true', null], [1, 3]],
    ['notEquals', ['true', null], [2]],
  ])('%s %j keeps the null check', async (operator, values, expected) => {
    expect(await idsFor({ member: 'rows.is_flagged', operator, values })).toEqual(expected);
  });

  it('filters by a boolean measure', async () => {
    expect(await idsFor({ member: 'rows.all_flagged', operator: 'equals', values: ['true'] })).toEqual([1, 3]);
  });

  it('filters by a boolean member of a view', async () => {
    expect(await idsFor({ member: 'rows_view.is_flagged', operator: 'equals', values: ['true', 'false'] }, 'rows_view')).toEqual([1, 2, 3]);
  });

  // ClickHouse compares no String with Bool, and an IN set would turn that into no rows at all
  it.each([
    ['equals', ['true']],
    ['notEquals', ['true']],
    ['equals', ['true', 'false']],
    ['notEquals', ['true', 'false']],
    ['equals', ['true', 'false', 'true']],
    ['in', ['true']],
    ['notIn', ['true', 'false']],
  ])('rejects %s %j over a String column rather than return wrong rows', async (operator, values) => {
    await expect(idsFor({ member: 'rows.flag_text', operator, values })).rejects.toThrow(/String, Bool|type Bool/);
  });

  describe('without strict boolean filters', () => {
    // A compiler caches the SQL of a query, and the flag is read only while building it
    const looseCompilers = prepareYamlCompiler(schema);

    beforeAll(async () => {
      process.env.CUBEJS_DB_CLICKHOUSE_STRICT_BOOLEAN_FILTERS = 'false';
      await looseCompilers.compiler.compile();
    });

    afterAll(() => {
      delete process.env.CUBEJS_DB_CLICKHOUSE_STRICT_BOOLEAN_FILTERS;
    });

    describe.each(['rows.is_flagged', 'rows.flag_bool', 'rows.flag_text'])('%s', (member) => {
      it.each(valueCases)('%s %j', async (operator, values, expected) => {
        expect(await idsFor({ member, operator, values }, 'rows', looseCompilers)).toEqual(expected);
      });

      it.each([
        ['equals', ['true', null], [1, 3]],
        ['notEquals', ['true', null], [2]],
      ])('%s %j keeps the null check', async (operator, values, expected) => {
        expect(await idsFor({ member, operator, values }, 'rows', looseCompilers)).toEqual(expected);
      });
    });

    it('casts the column, not only the values', () => {
      const [sql] = new ClickHouseQuery(looseCompilers, {
        dimensions: ['rows.id'],
        filters: [{ member: 'rows.flag_bool', operator: 'equals', values: ['true'] }],
        timezone: 'UTC',
      }).buildSqlAndParams();
      expect(sql).toMatch(/toBool\(`rows`\.flag_bool\)/);
    });
  });
});
