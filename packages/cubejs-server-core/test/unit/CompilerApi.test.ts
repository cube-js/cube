import { SchemaFileRepository } from '@cubejs-backend/shared';
import { NormalizedQuery } from '@cubejs-backend/api-gateway';
import type { Compiler, QueryFactory } from '@cubejs-backend/schema-compiler';
import { CompilerApi } from '../../src/core/CompilerApi';
import { DbTypeInternalFn } from '../../src/core/types';

// Test helper class to expose protected properties
class CompilerApiTestable extends CompilerApi {
  public getCompilersProperty(): Promise<Compiler> | any {
    return this.compilers;
  }

  public getQueryFactoryProperty(): QueryFactory | any {
    return this.queryFactory;
  }

  public leafFilterImplies(
    queryLeaf: any,
    targetLeaf: any,
    isNumberDimension: (member: string) => boolean = () => true,
  ): boolean {
    return super.leafFilterImplies(queryLeaf, targetLeaf, isNumberDimension);
  }

  public queryFiltersImplyFilter(
    queryFilters: any[],
    maskFilter: any,
    isNumberDimension: (member: string) => boolean = () => true,
  ): boolean {
    return super.queryFiltersImplyFilter(queryFilters, maskFilter, isNumberDimension);
  }
}

describe('CompilerApi', () => {
  describe('dispose', () => {
    let compilerApi: CompilerApiTestable;

    // Mock repository
    const mockRepository: SchemaFileRepository = {
      localPath: () => '/mock/path',
      dataSchemaFiles: () => Promise.resolve([
        {
          fileName: 'test.js',
          content: `
            cube('TestCube', {
              sql: 'SELECT * FROM test',
              measures: {
                count: {
                  type: 'count'
                }
              }
            });
          `
        }
      ])
    };

    // Mock dbType function
    const mockDbType: DbTypeInternalFn = async () => 'postgres';

    beforeEach(() => {
      compilerApi = new CompilerApiTestable(
        mockRepository,
        mockDbType,
        {
          logger: () => {}, // eslint-disable-line @typescript-eslint/no-empty-function
        }
      );
    });

    afterEach(() => {
      if (compilerApi) {
        compilerApi.dispose();
      }
    });

    test('should replace compilers with disposed proxy after dispose', async () => {
      await compilerApi.getCompilers();

      compilerApi.dispose();

      // Try to access compilers after dispose - should throw
      const compilers = compilerApi.getCompilersProperty();

      // Since compilers is now a disposed proxy (not a Promise),
      // any property access should throw immediately
      expect(() => compilers.cubeEvaluator).toThrow(/disposed CompilerApi instance/);
    });

    test('should replace queryFactory with disposed proxy after dispose', async () => {
      await compilerApi.getCompilers();

      compilerApi.dispose();

      // Try to access queryFactory - should throw
      const queryFactory = compilerApi.getQueryFactoryProperty();

      expect(() => queryFactory.createQuery).toThrow(/disposed CompilerApi instance/);
    });

    test('should drop cached GraphQL schemas on dispose', async () => {
      const mockSchema = {} as any;
      compilerApi.setGraphQLSchema('compiler-id', mockSchema);

      expect(compilerApi.getGraphQLSchema('compiler-id')).toBe(mockSchema);
      expect(compilerApi.getGraphQLSchema('other-compiler-id')).toBeUndefined();

      compilerApi.dispose();

      expect(compilerApi.getGraphQLSchema('compiler-id')).toBeUndefined();
    });

    test('should be safe to call dispose multiple times', async () => {
      await compilerApi.getCompilers();

      compilerApi.dispose();
      compilerApi.dispose();
      compilerApi.dispose();

      // Should still throw on access
      const compilers = compilerApi.getCompilersProperty();

      expect(() => compilers.cubeEvaluator).toThrow(/disposed CompilerApi instance/);
    });
  });
});

describe('CompilerApi leafFilterImplies', () => {
  const repository: SchemaFileRepository = {
    localPath: () => '/mock/path',
    dataSchemaFiles: () => Promise.resolve([]),
  };
  const compilerApi = new CompilerApiTestable(repository, async () => 'postgres', {
    logger: () => {}, // eslint-disable-line @typescript-eslint/no-empty-function
  });

  afterAll(() => compilerApi.dispose());

  const leaf = (operator: string, values: (string | number)[]) => ({ member: 'statements.booked', operator, values });

  test('a range filter with reversed endpoints does not imply the policy range', () => {
    for (const operator of ['inDateRange', 'notInDateRange']) {
      expect(compilerApi.leafFilterImplies(
        leaf(operator, ['2025-03-31', '2025-02-01']),
        leaf(operator, ['2025-02-01', '2025-03-31']),
      )).toBe(false);
      expect(compilerApi.leafFilterImplies(
        leaf(operator, ['2025-02-01', '2025-03-31']),
        leaf(operator, ['2025-02-01', '2025-03-31']),
      )).toBe(true);
    }
  });

  test('date conditions only match the policy byte for byte', () => {
    const policy = leaf('inDateRange', ['2025-02-01', '2025-03-31']);
    const notImplied: [string, any[]][] = [
      ['inDateRange', ['2025-02-10', '2025-02-20']],
      ['inDateRange', ['2025-02-01T00:00:00.000', '2025-03-31T23:59:59.999']],
      ['inDateRange', ['2025-02-01T00:00:00.000Z', '2025-03-31T23:59:59.999Z']],
      ['inDateRange', ['2025-02-01', '2025-03-31', '2025-04-01']],
      ['inDateRange', ['2025-02-01']],
      ['notInDateRange', ['2025-02-01', '2025-03-31']],
      ['onTheDate', ['2025-02-01', '2025-03-31']],
      ['equals', ['2025-02-01', '2025-03-31']],
    ];

    for (const [operator, values] of notImplied) {
      expect(compilerApi.leafFilterImplies(leaf(operator, values), policy)).toBe(false);
    }

    expect(compilerApi.leafFilterImplies(leaf('afterDate', ['2025-03-01']), leaf('afterDate', ['2025-02-01']))).toBe(false);
    expect(compilerApi.leafFilterImplies(leaf('beforeDate', ['2025-02-01']), leaf('beforeOrOnDate', ['2025-02-01']))).toBe(false);
    expect(compilerApi.leafFilterImplies(leaf('gt', ['2025-03-01']), leaf('gt', ['2025-02-01']))).toBe(false);
    expect(compilerApi.leafFilterImplies(leaf('afterDate', ['2025-02-01']), leaf('afterDate', ['2025-02-01']))).toBe(true);
  });

  test('null is not the string "null"', () => {
    expect(compilerApi.leafFilterImplies(leaf('equals', ['null']), leaf('equals', [null] as any))).toBe(false);
    expect(compilerApi.leafFilterImplies(leaf('equals', ['null']), leaf('equals', ['a', null] as any))).toBe(false);
    expect(compilerApi.leafFilterImplies(leaf('notEquals', ['a', 'null']), leaf('notEquals', ['a', null] as any))).toBe(false);
    expect(compilerApi.leafFilterImplies(
      leaf('inDateRange', ['null', 'null']),
      leaf('inDateRange', [null, null] as any),
    )).toBe(false);
    expect(compilerApi.leafFilterImplies(leaf('equals', ['undefined']), leaf('equals', [undefined] as any))).toBe(false);
    expect(compilerApi.leafFilterImplies(leaf('equals', [['a', 'b']] as any), leaf('equals', ['a,b']))).toBe(false);
  });

  test('values that are not an array never imply', () => {
    expect(compilerApi.leafFilterImplies(
      leaf('inDateRange', ['2025-02-01', '2025-03-31']),
      { member: 'statements.booked', operator: 'inDateRange', values: 'last month' },
    )).toBe(false);
  });

  test('numeric bounds only compare plain decimals', () => {
    const loose = ['0x100', '0b1111111', '0o777', '', ' ', 'Infinity', '1e3', ' 200', '+200'];

    for (const value of loose) {
      expect(compilerApi.leafFilterImplies(leaf('gt', [value]), leaf('gt', ['100']))).toBe(false);
    }
    expect(compilerApi.leafFilterImplies(
      leaf('gt', ['9007199254740992']),
      leaf('gt', ['9007199254740993']),
    )).toBe(false);

    expect(compilerApi.leafFilterImplies(leaf('gt', ['200']), leaf('gt', ['100']))).toBe(true);
    expect(compilerApi.leafFilterImplies(leaf('gt', ['100.5']), leaf('gte', ['100']))).toBe(true);
    expect(compilerApi.leafFilterImplies(leaf('lt', ['-3']), leaf('lt', ['-2.5']))).toBe(true);
    expect(compilerApi.leafFilterImplies(leaf('gt', ['50']), leaf('gt', ['100']))).toBe(false);
  });

  test.each<[string, string, boolean[]]>([
    ['gt', 'gt', [false, true, true]],
    ['gt', 'gte', [false, true, true]],
    ['gte', 'gt', [false, false, false]],
    ['gte', 'gte', [false, true, true]],
    ['lt', 'lt', [true, true, false]],
    ['lt', 'lte', [true, true, false]],
    ['lte', 'lt', [false, false, false]],
    ['lte', 'lte', [true, true, false]],
    ['gt', 'lt', [false, false, false]],
    ['gt', 'lte', [false, false, false]],
    ['gte', 'lt', [false, false, false]],
    ['gte', 'lte', [false, false, false]],
    ['lt', 'gt', [false, false, false]],
    ['lt', 'gte', [false, false, false]],
    ['lte', 'gt', [false, false, false]],
    ['lte', 'gte', [false, false, false]],
  ])('query %s versus policy %s at lower, equal and higher bounds', (queryOperator, policyOperator, expected) => {
    const actual = ['10', '20', '30'].map(value => compilerApi.leafFilterImplies(
      leaf(queryOperator, [value]), leaf(policyOperator, ['20']),
    ));
    expect(actual).toEqual(expected);
  });

  test.each<[string, string, boolean, boolean]>([
    ['1', '-1', true, false],
    ['-1', '1', false, true],
    ['0', '-0.1', true, false],
    ['0', '0.1', false, true],
    ['-0.1', '0', false, true],
    ['0.1', '-0', true, false],
  ])('compares query bound %s with policy bound %s across zero', (queryBound, policyBound, lower, upper) => {
    for (const [operator, expected] of [['gt', lower], ['gte', lower], ['lt', upper], ['lte', upper]] as const) {
      expect(compilerApi.leafFilterImplies(
        leaf(operator, [queryBound]), leaf(operator, [policyBound]),
      )).toBe(expected);
    }
  });

  test('numeric bounds compare as numbers of any length', () => {
    const implies = (qOp: string, q: string, tOp: string, t: string) => compilerApi.leafFilterImplies(leaf(qOp, [q]), leaf(tOp, [t]));

    // Number() reads both of these as 9007199254740992.
    expect(implies('gt', '9007199254740993', 'gt', '9007199254740992')).toBe(true);
    expect(implies('lt', '9007199254740992', 'lt', '9007199254740993')).toBe(true);
    expect(implies('lt', '9007199254740993', 'lt', '9007199254740992')).toBe(false);
    expect(implies('gte', '12345678901234567890.123456789013', 'gte', '12345678901234567890.123456789012')).toBe(true);
    expect(implies('gte', '12345678901234567890.123456789011', 'gte', '12345678901234567890.123456789012')).toBe(false);
    expect(implies('lte', '-12345678901234567890.5', 'lte', '-12345678901234567890.4')).toBe(true);
    expect(implies('gt', '-12345678901234567890.5', 'gt', '-12345678901234567890.4')).toBe(false);

    expect(implies('gt', '100', 'gt', '99.999')).toBe(true);
    expect(implies('gt', '0100.50', 'gte', '100.5')).toBe(true);
    expect(implies('gt', '9', 'gt', '10')).toBe(false);
    expect(implies('gt', '-0', 'gt', '0.0')).toBe(true);
    expect(implies('lt', '-9', 'lt', '-10')).toBe(false);
    expect(implies('lt', '-10', 'lt', '-9')).toBe(true);
    expect(implies('gt', '-1', 'gt', '1')).toBe(false);
  });

  test('an inclusive query bound never implies an exclusive policy bound', () => {
    const implies = (qOp: string, q: string, tOp: string, t: string) => compilerApi.leafFilterImplies(leaf(qOp, [q]), leaf(tOp, [t]));

    // The bound is sent untyped and takes the column type: a `real` column runs
    // `amount >= 1.00000001` as `amount >= 1`, which returns the `amount = 1` row.
    expect(implies('gte', '1.00000001', 'gt', '1')).toBe(false);
    expect(implies('lte', '0.99999999', 'lt', '1')).toBe(false);
    expect(implies('gte', '100.004', 'gt', '100')).toBe(false);
    expect(implies('gte', '9007199254740993', 'gt', '9007199254740992')).toBe(false);
    expect(implies('lte', '9007199254740992', 'lt', '9007199254740993')).toBe(false);
    expect(implies('gte', '100.5', 'gt', '100')).toBe(false);
    expect(implies('gte', '200', 'gt', '100')).toBe(false);
    expect(implies('lte', '-3', 'lt', '-2.5')).toBe(false);
    expect(implies('gte', '100', 'gt', '100')).toBe(false);
    expect(implies('lte', '100', 'lt', '100')).toBe(false);

    // Rounding keeps the order of the bounds, so the other pairs still hold.
    expect(implies('gt', '1.00000001', 'gt', '1')).toBe(true);
    expect(implies('gte', '1.00000001', 'gte', '1')).toBe(true);
    expect(implies('gt', '1', 'gte', '1')).toBe(true);
    expect(implies('lt', '1', 'lte', '1')).toBe(true);
  });

  test('numeric bounds only compare on number dimensions', () => {
    // As text '1000' passes `gt '100'` and fails `gt '20'`.
    expect(compilerApi.leafFilterImplies(leaf('gt', ['100']), leaf('gt', ['20']), () => false)).toBe(false);
    expect(compilerApi.leafFilterImplies(leaf('lt', ['-3']), leaf('lt', ['-2.5']), () => false)).toBe(false);
    expect(compilerApi.leafFilterImplies(leaf('gt', ['20']), leaf('gt', ['20']), () => false)).toBe(true);
  });

  test('an empty policy group does not unmask', () => {
    const queryFilters = [leaf('equals', ['a'])];
    expect(compilerApi.queryFiltersImplyFilter(queryFilters, { and: [] })).toBe(false);
    expect(compilerApi.queryFiltersImplyFilter(queryFilters, { or: [] })).toBe(false);
    expect(compilerApi.queryFiltersImplyFilter(queryFilters, {})).toBe(false);
    expect(compilerApi.queryFiltersImplyFilter([{ or: queryFilters }], leaf('equals', ['a']))).toBe(false);
    expect(compilerApi.queryFiltersImplyFilter([{ and: queryFilters }], leaf('equals', ['a']))).toBe(true);
  });

  test('an AND policy requires every condition, including nested conditions on other members', () => {
    const amount = leaf('gt', ['20']);
    const status = { member: 'statements.status', operator: 'equals', values: ['paid'] };
    const country = { member: 'statements.country', operator: 'equals', values: ['NL'] };
    const policy = { and: [amount, { and: [status, country] }] };
    const narrower = leaf('gt', ['100']);

    expect(compilerApi.queryFiltersImplyFilter([narrower], policy)).toBe(false);
    expect(compilerApi.queryFiltersImplyFilter([narrower, status], policy)).toBe(false);
    expect(compilerApi.queryFiltersImplyFilter([{ and: [narrower, { and: [status, country] }] }], policy)).toBe(true);
  });

  test('an OR policy requires one complete branch', () => {
    const status = { member: 'statements.status', operator: 'equals', values: ['paid'] };
    const policy = { or: [{ and: [leaf('gt', ['20']), status] }, leaf('lt', ['-20'])] };

    expect(compilerApi.queryFiltersImplyFilter([leaf('gt', ['100'])], policy)).toBe(false);
    expect(compilerApi.queryFiltersImplyFilter([leaf('gt', ['100']), status], policy)).toBe(true);
    expect(compilerApi.queryFiltersImplyFilter([leaf('lt', ['-100'])], policy)).toBe(true);
    expect(compilerApi.queryFiltersImplyFilter([leaf('equals', ['0'])], policy)).toBe(false);
  });

  test.each(['and', 'or'])('a nested %s policy preserves each member type', (operator) => {
    const numericPolicy = leaf('gt', ['20']);
    const numericQuery = leaf('gt', ['100']);
    const stringPolicy = { ...numericPolicy, member: 'statements.code' };
    const stringQuery = { ...numericQuery, member: 'statements.code' };
    const isNumberDimension = (member: string) => member === 'statements.booked';

    expect(compilerApi.queryFiltersImplyFilter(
      [numericQuery, stringQuery],
      { [operator]: [{ and: [numericPolicy, stringPolicy] }] },
      isNumberDimension,
    )).toBe(false);
    expect(compilerApi.queryFiltersImplyFilter(
      [numericQuery, stringPolicy],
      { [operator]: [{ and: [numericPolicy, stringPolicy] }] },
      isNumberDimension,
    )).toBe(true);
    expect(compilerApi.queryFiltersImplyFilter(
      [stringQuery], { [operator]: [stringPolicy] }, isNumberDimension,
    )).toBe(false);
  });

  test('conditions inside query OR groups cannot prove a policy, even inside AND groups', () => {
    const policy = leaf('gt', ['20']);
    const alternatives = { or: [leaf('gt', ['100']), leaf('lt', ['0'])] };
    const status = { member: 'statements.status', operator: 'equals', values: ['paid'] };

    expect(compilerApi.queryFiltersImplyFilter([{ and: [status, alternatives] }], policy)).toBe(false);
    expect(compilerApi.queryFiltersImplyFilter([{ and: [policy, alternatives] }], policy)).toBe(true);
  });

  test('set operators still match regardless of value order', () => {
    expect(compilerApi.leafFilterImplies(leaf('equals', ['b', 'a']), leaf('equals', ['a', 'b']))).toBe(true);
    expect(compilerApi.leafFilterImplies(leaf('notEquals', ['b', 'a']), leaf('notEquals', ['a', 'b']))).toBe(true);
  });
});

describe('CompilerApi conditional mask lifting', () => {
  const model = `
cubes:
  - name: orders
    sql_table: orders
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: created_at
        sql: created_at
        type: time
      - name: created_at_ref
        sql: "{CUBE.created_at}"
        type: time
      - name: status
        sql: status
        type: string
      - name: status_all_time
        multi_stage: true
        sql: "{CUBE.status}"
        type: string
        filter:
          exclude:
            - orders.created_at
      - name: status_keep_only_id
        multi_stage: true
        sql: "{CUBE.status}"
        type: string
        filter:
          keep_only:
            - orders.id
      - name: code
        sql: code
        type: string
      - name: amount
        sql: amount
        type: number
    measures:
      - name: total
        sql: amount
        type: sum
      - name: total_prev_month
        multi_stage: true
        sql: "{total}"
        type: number
        time_shift:
          - time_dimension: created_at
            interval: 1 month
            type: prior
      - name: total_prev_month_doubled
        multi_stage: true
        sql: "{total_prev_month} * 2"
        type: number
      - name: total_all_time
        multi_stage: true
        sql: "{total}"
        type: sum
        filter:
          exclude:
            - orders.created_at
      - name: total_all_time_doubled
        multi_stage: true
        sql: "{total_all_time} * 2"
        type: number
      - name: total_keep_only_id
        multi_stage: true
        sql: "{total}"
        type: sum
        filter:
          keep_only:
            - orders.id
      - name: total_any_status
        multi_stage: true
        sql: "{total}"
        type: sum
        filter:
          exclude:
            - orders.status
      - name: total_keep_only_created_at
        multi_stage: true
        sql: "{total}"
        type: sum
        filter:
          keep_only:
            - orders.created_at
      - name: total_from_march
        multi_stage: true
        sql: "{total}"
        type: sum
        filter:
          include:
            - member: orders.created_at
              operator: afterOrOnDate
              values: ["2025-03-01"]
    access_policy:
      - group: "*"
        member_level:
          includes: []
        member_masking:
          includes: "*"
      - group: dates
        member_level:
          includes: "*"
        row_level:
          filters:
            - member: created_at
              operator: inDateRange
              values: ["2025-02-01", "2025-03-31"]
      - group: dates_ref
        member_level:
          includes: "*"
        row_level:
          filters:
            - member: created_at_ref
              operator: inDateRange
              values: ["2025-02-01", "2025-03-31"]
      - group: codes
        member_level:
          includes: "*"
        row_level:
          filters:
            - member: code
              operator: gt
              values: ["20"]
      - group: amounts
        member_level:
          includes: "*"
        row_level:
          filters:
            - member: amount
              operator: gt
              values: ["20"]
`;
  const repository: SchemaFileRepository = {
    localPath: () => '/mock/path',
    dataSchemaFiles: () => Promise.resolve([{ fileName: 'model.yml', content: model }]),
  };
  const compilerApi = new CompilerApi(repository, async () => 'postgres', {
    logger: () => {}, // eslint-disable-line @typescript-eslint/no-empty-function
    contextToGroups: async (context: any) => context.securityContext.groups,
  });

  afterAll(() => compilerApi.dispose());

  const maskedMembersOf = async (group: string, members: any, filter: any) => {
    const query: any = { timezone: 'UTC', ...members, filters: [filter] };
    const context: any = { securityContext: { groups: [group] }, requestId: 'test' };
    const result = await compilerApi.applyRowLevelSecurity(query, query, context);
    return ((result.query as any).maskedMembers || []).map((m: any) => m.member);
  };

  const maskedMembers = (group: string, measure: string, filter: any) => (
    maskedMembersOf(group, { measures: [`orders.${measure}`] }, filter)
  );

  const policyRange = { member: 'orders.created_at', operator: 'inDateRange', values: ['2025-02-01', '2025-03-31'] };

  test('the policy filter unmasks a measure that reads the filtered rows', async () => {
    expect(await maskedMembers('dates', 'total', policyRange)).toEqual([]);
  });

  test('a time-shifted measure stays masked, also behind another measure', async () => {
    expect(await maskedMembers('dates', 'total_prev_month', policyRange)).toContain('orders.total_prev_month');
    expect(await maskedMembers('dates', 'total_prev_month_doubled', policyRange))
      .toContain('orders.total_prev_month_doubled');
  });

  test('a measure whose filter directive drops query filters stays masked, also behind another measure', async () => {
    for (const measure of ['total_all_time', 'total_all_time_doubled', 'total_keep_only_id']) {
      expect(await maskedMembers('dates', measure, policyRange)).toContain(`orders.${measure}`);
    }
  });

  test('a dimension whose filter directive drops query filters stays masked', async () => {
    for (const dimension of ['status_all_time', 'status_keep_only_id']) {
      expect(await maskedMembersOf('dates', { dimensions: [`orders.${dimension}`] }, policyRange))
        .toContain(`orders.${dimension}`);
    }
  });

  test('such a dimension keeps the mask on a measure queried next to it', async () => {
    const members = { measures: ['orders.total'], dimensions: ['orders.status_all_time'] };
    expect(await maskedMembersOf('dates', members, policyRange)).toContain('orders.total');
    expect(await maskedMembersOf('dates', { measures: ['orders.total'], dimensions: ['orders.status'] }, policyRange))
      .toEqual([]);
  });

  // The planner drops a filter on created_at_ref when created_at is excluded,
  // although the directive doesn't name the member the policy filters on.
  test('excluding a member the policy filter only references keeps the mask', async () => {
    const refRange = { ...policyRange, member: 'orders.created_at_ref' };
    expect(await maskedMembers('dates_ref', 'total', refRange)).toEqual([]);
    expect(await maskedMembers('dates_ref', 'total_all_time', refRange)).toContain('orders.total_all_time');
  });

  test('a directive that leaves the policy filter in place still keeps the mask', async () => {
    for (const measure of ['total_any_status', 'total_keep_only_created_at']) {
      expect(await maskedMembers('dates', measure, policyRange)).toContain(`orders.${measure}`);
    }
  });

  test('a filter directive that only adds filters does not keep the mask', async () => {
    expect(await maskedMembers('dates', 'total_from_march', policyRange)).toEqual([]);
  });

  test('a narrower bound unmasks on a number dimension only', async () => {
    const narrower = (member: string) => ({ member: `orders.${member}`, operator: 'gt', values: ['100'] });

    expect(await maskedMembers('amounts', 'total', narrower('amount'))).toEqual([]);
    expect(await maskedMembers('codes', 'total', narrower('code'))).toContain('orders.total');
  });

  test('an inclusive bound above an exclusive policy bound keeps the mask', async () => {
    const amount = (operator: string, value: string) => ({ member: 'orders.amount', operator, values: [value] });

    expect(await maskedMembers('amounts', 'total', amount('gte', '20.0000001'))).toContain('orders.total');
    expect(await maskedMembers('amounts', 'total', amount('gte', '100'))).toContain('orders.total');
    expect(await maskedMembers('amounts', 'total', amount('gt', '20.0000001'))).toEqual([]);
  });
});

describe('CompilerApi access policy for view and cube members', () => {
  const model = `
cubes:
  - name: orders
    sql: SELECT * FROM orders
    joins:
      - name: customers
        sql: "{CUBE}.customer_id = {customers.id}"
        relationship: many_to_one
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: status
        sql: status
        type: string
      - name: status_copy
        sql: "{status}"
        type: string
      - name: region
        sql: region
        type: string
    measures:
      - name: count
        type: count
    access_policy:
      - group: admin
        member_level:
          includes: "*"
      - group: basic
        member_level:
          includes:
            - region
            - count
      - group: mixed
        member_level:
          includes: [region, status_copy]
        row_level:
          allow_all: true
      - group: join_view
        member_level:
          includes: []
        row_level:
          filters:
            - member: "{CUBE}.id"
              operator: equals
              values: ["1"]
      - group: mixed
        member_level:
          includes: [status]
        row_level:
          filters:
            - member: "{CUBE}.id"
              operator: equals
              values: ["1"]

  - name: customers
    sql_table: customers
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: city
        sql: city
        type: string
      - name: email
        sql: email
        type: string
    access_policy:
      - group: join_view
        member_level:
          includes: []
        row_level:
          filters:
            - member: "{CUBE}.city"
              operator: equals
              values: [Berlin]
      - group: mixed
        member_level:
          includes: [id, city]
        row_level:
          allow_all: true
      - group: mixed
        member_level:
          includes: [email]
        row_level:
          filters:
            - member: "{CUBE}.city"
              operator: equals
              values: [Berlin]

views:
  - name: orders_view
    cubes:
      - join_path: orders
        includes: [region, status, id, count]
      - join_path: orders.customers
        prefix: true
        includes: [city]
  - name: regional_orders_view
    cubes:
      - join_path: orders
        includes: [region, status]
    access_policy:
      - group: mixed
        member_level:
          includes: [region]
        row_level:
          filters:
            - member: "{CUBE}.region"
              operator: equals
              values: [EU]
  - name: outer_orders_view
    cubes:
      - join_path: regional_orders_view
        includes: [region, status]
`;

  let compilerApi: CompilerApi;

  beforeEach(() => {
    compilerApi = new CompilerApi(
      {
        localPath: () => '/mock/path',
        dataSchemaFiles: () => Promise.resolve([{ fileName: 'orders.yml', content: model }]),
      },
      async () => 'postgres',
      {
        logger: () => {}, // eslint-disable-line @typescript-eslint/no-empty-function
        contextToGroups: (context: any) => context.securityContext.groups,
      }
    );
  });

  afterEach(() => {
    compilerApi.dispose();
  });

  describe('row grants for joins through views', () => {
    const applyRls = async (members: Partial<NormalizedQuery>, groups = ['join_view']) => {
      const query: NormalizedQuery = { measures: [], dimensions: [], filters: [], timezone: 'UTC', ...members };
      return compilerApi.applyRowLevelSecurity(query, query, { securityContext: { groups }, requestId: 'test' });
    };

    test('allows a view over private cubes while retaining both cubes row filters', async () => {
      const { query, denied } = await applyRls({
        measures: ['orders_view.count'], dimensions: ['orders_view.customers_city'],
      });
      expect(denied).toBe(false);
      expect(JSON.stringify(query.filters)).toContain('"member":"orders.id","operator":"equals","values":["1"]');
      expect(JSON.stringify(query.filters)).toContain('"member":"customers.city","operator":"equals","values":["Berlin"]');
      const { sql } = await compilerApi.getSql(query);
      expect(sql[0]).toContain('"orders".customer_id = "customers".id');
      expect(sql[1]).toEqual(['1', 'Berlin']);
    });

    test('does not grant direct access to a private join key', async () => {
      const { denied } = await applyRls({
        measures: ['orders_view.count'], dimensions: ['orders_view.customers_city', 'customers.id'],
      });
      expect(denied).toBe(true);
    });

    test('retains a direct member row filter when the same cube is joined through a view', async () => {
      const { query, denied } = await applyRls({
        dimensions: ['orders_view.region', 'orders_view.customers_city', 'customers.email'],
      }, ['mixed']);
      expect(denied).toBe(false);
      const { sql } = await compilerApi.getSql(query);
      expect(sql[0]).toContain('"customers".city = $1');
      expect(sql[1]).toEqual(['Berlin']);
    });

    test('does not reuse the view exemption for a later query reading a join key directly', async () => {
      const members = { measures: ['orders_view.count'], dimensions: ['orders_view.customers_city'] };
      expect((await applyRls(members)).denied).toBe(false);
      expect((await applyRls({ ...members, dimensions: [...members.dimensions, 'customers.id'] })).denied).toBe(true);
    });
  });

  describe('row grants for mixed view and base members', () => {
    const context = { securityContext: { groups: ['mixed'] }, requestId: 'test' };
    const rowFilter = { member: 'orders.id', operator: 'equals', values: ['1'] };

    const applyRls = async (dimensions: string[], filters: any[] = []) => {
      const query: NormalizedQuery = { measures: [], dimensions, filters, timezone: 'UTC' };
      return compilerApi.applyRowLevelSecurity(query, query, context);
    };

    test.each([
      ['orders.status'],
      ['orders.status', 'orders.region'],
      ['orders.status', 'orders_view.region'],
      ['orders_view.region', 'orders.status'],
      ['orders_view.status', 'orders.status'],
      ['orders.status_copy', 'orders_view.region'],
    ].map(dimensions => ({ dimensions })))('retains the row filter for $dimensions', async ({ dimensions }) => {
      const { query, denied } = await applyRls(dimensions);
      expect(denied).toBe(false);
      expect(JSON.stringify(query.filters)).toContain(JSON.stringify(rowFilter));
      const { sql } = await compilerApi.getSql(query);
      expect(sql[0]).toContain('"orders".id = $1');
      expect(sql[1]).toEqual(['1']);
    });

    test('enforces a direct member used only in a nested filter', async () => {
      const { query, denied } = await applyRls(['orders_view.region'], [{
        or: [{ member: 'orders.status', operator: 'contains', values: ['completed'] }],
      }]);
      expect(denied).toBe(false);
      expect(JSON.stringify(query.filters)).toContain(JSON.stringify(rowFilter));
    });

    test('does not grant a hidden direct member because a view exposes it', async () => {
      const { denied } = await applyRls(['orders_view.id', 'orders.id']);
      expect(denied).toBe(true);
    });

    test('preserves member access through a view', async () => {
      const { query, denied } = await applyRls(['orders_view.id']);
      expect(denied).toBe(false);
      expect(query.filters).toEqual([]);
    });

    test('intersects the view policy with the directly accessed member policy', async () => {
      const { query, denied } = await applyRls(['regional_orders_view.region', 'orders.status']);
      expect(denied).toBe(false);
      const { sql } = await compilerApi.getSql(query);
      expect(sql[0]).toContain('"orders".region = $1');
      expect(sql[0]).toContain('"orders".id = $2');
      expect(sql[1]).toEqual(['EU', '1']);
    });

    test('a view-only query does not change the grants of a later mixed query', async () => {
      expect((await applyRls(['orders_view.status'])).query.filters).toEqual([]);
      const { query, denied } = await applyRls(['orders_view.status', 'orders.status']);
      expect(denied).toBe(false);
      expect(JSON.stringify(query.filters)).toContain(JSON.stringify(rowFilter));
    });

    test('applies the inner view row filter when reading through an outer view', async () => {
      const { query, denied } = await applyRls(['outer_orders_view.region']);
      expect(denied).toBe(false);
      const { sql } = await compilerApi.getSql(query);
      expect(sql[0]).toContain('"orders".region = $1');
      expect(sql[1]).toEqual(['EU']);
    });

    test('exposes a member the outer view includes, with the inner view row filter', async () => {
      const { query, denied } = await applyRls(['outer_orders_view.status']);
      expect(denied).toBe(false);
      const { sql } = await compilerApi.getSql(query);
      expect(sql[0]).toContain('"orders".region = $1');
      expect(sql[1]).toEqual(['EU']);
    });
  });
});
