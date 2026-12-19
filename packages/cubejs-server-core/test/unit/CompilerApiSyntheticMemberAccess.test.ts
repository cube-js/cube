import { SchemaFileRepository } from '@cubejs-backend/shared';
import { CompilerApi } from '../../src/core/CompilerApi';
import { DbTypeInternalFn } from '../../src/core/types';

const model = `
cubes:
  - name: orders
    sql_table: orders
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: status
        sql: status
        type: string
        links:
          - name: search
            label: Search
            url: "{search_url}"
      - name: search_url
        sql: "CONCAT('https://example.com/?q=', {CUBE}.status)"
        type: string
        public: false
      - name: city
        sql: city
        type: string
    measures:
      - name: amount
        sql: amount
        type: sum
        format:
          sql: "'$,.0f'"
      - name: count
        type: count
    access_policy:
      - group: denied
        member_level:
          includes: "*"
          excludes:
            - status
            - amount
      - group: masked
        member_level:
          includes: "*"
          excludes:
            - status
            - amount
        member_masking:
          includes: "*"
      - group: masked_listed
        member_level:
          includes:
            - count
        member_masking:
          includes:
            - status
            - search_url
            - amount
`;

const syntheticMembers = [
  ['orders.status___link_search_url', 'dimensions'],
  ['orders.amount___format', 'measures'],
];

describe('CompilerApi access to the synthetic members of an excluded member', () => {
  const repository: SchemaFileRepository = {
    localPath: () => '/mock/path',
    dataSchemaFiles: () => Promise.resolve([{ fileName: 'model.yml', content: model }]),
  };
  const dbType: DbTypeInternalFn = async () => 'postgres';

  let compilerApi: CompilerApi;

  const createCompilerApi = (group: string) => new CompilerApi(repository, dbType, {
    logger: () => {}, // eslint-disable-line @typescript-eslint/no-empty-function
    contextToGroups: async () => [group],
  });

  afterEach(() => compilerApi.dispose());

  const applyRls = async (group: string, query: any) => {
    compilerApi = createCompilerApi(group);
    const normalized = { timezone: 'UTC', filters: [], ...query };
    return compilerApi.applyRowLevelSecurity(normalized, normalized, { securityContext: {}, requestId: 'test' } as any);
  };

  test('hides the synthetic members of an excluded member in the metadata', async () => {
    compilerApi = createCompilerApi('denied');
    const [cube] = await compilerApi.metaConfig({ securityContext: {}, requestId: 'test' } as any);
    const visible = [...cube.config.dimensions, ...cube.config.measures]
      .filter((member: any) => member.isVisible)
      .map((member: any) => member.name);
    expect(visible).toEqual(['orders.city', 'orders.count']);
  });

  test.each(syntheticMembers)('denies %s together with its member', async (member, type) => {
    const { denied } = await applyRls('denied', { [type]: [member] });
    expect(denied).toBe(true);
  });

  test('grants the members that are not excluded', async () => {
    const { denied } = await applyRls('denied', { measures: ['orders.count'], dimensions: ['orders.city'] });
    expect(denied).toBe(false);
  });

  test.each(['masked', 'masked_listed'].flatMap((group) => syntheticMembers.map((member) => [group, ...member])))(
    'group %s masks %s together with its member',
    async (group, member, type) => {
      const { query, denied } = await applyRls(group, { [type]: [member] });
      expect(denied).toBe(false);
      expect(query.maskedMembers).toContainEqual({ member, filter: undefined });
    }
  );
});
