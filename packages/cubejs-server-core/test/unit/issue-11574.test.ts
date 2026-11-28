import { SchemaFileRepository } from '@cubejs-backend/shared';
import { CompilerApi } from '../../src/core/CompilerApi';
import { DbTypeInternalFn } from '../../src/core/types';

// https://github.com/cube-js/cube/issues/11574
// An access policy row_level filter on the joined (optional) side of a
// LEFT JOIN is rendered into the outer WHERE, turning the LEFT JOIN into an
// INNER JOIN and dropping rows of the main cube that have no match.
const model = `
cubes:
  - name: orders
    sql_table: public.orders
    joins:
      - name: shipments
        sql: "{CUBE.id} = {shipments.order_id}"
        relationship: one_to_one
    dimensions:
      - name: id
        sql: id
        type: string
        primary_key: true
      - name: tenant_id
        sql: tenant_id
        type: string
    measures:
      - name: count
        type: count

  - name: shipments
    sql_table: public.shipments
    access_policy:
      - group: "*"
        member_level:
          includes: "*"
        row_level:
          filters:
            - member: tenant_id
              operator: equals
              values: ["{ securityContext.tenant_id }"]
    dimensions:
      - name: order_id
        sql: order_id
        type: string
        primary_key: true
      - name: tenant_id
        sql: tenant_id
        type: string
      - name: carrier
        sql: carrier
        type: string
`;

describe('Issue 11574: row_level filter on the joined side of a LEFT JOIN', () => {
  let compilerApi: CompilerApi;

  const repository: SchemaFileRepository = {
    localPath: () => '/mock/path',
    dataSchemaFiles: () => Promise.resolve([{ fileName: 'model.yml', content: model }]),
  };
  const dbType: DbTypeInternalFn = async () => 'postgres';
  const context: any = { securityContext: { tenant_id: 't1' }, requestId: 'test' };

  beforeEach(() => {
    compilerApi = new CompilerApi(repository, dbType, {
      logger: () => {}, // eslint-disable-line @typescript-eslint/no-empty-function
      contextToGroups: async () => [],
    });
  });

  afterEach(() => compilerApi.dispose());

  describe.each([true, false])('useNativeSqlPlanner: %s', (useNativeSqlPlanner) => {
    test('keeps the tenant filter out of the outer WHERE so unmatched orders stay', async () => {
      const normalized: any = {
        timezone: 'UTC',
        filters: [],
        dimensions: ['orders.id', 'shipments.carrier'],
        useNativeSqlPlanner,
      };
      const { query, denied } = await compilerApi.applyRowLevelSecurity(normalized, normalized, context);
      expect(denied).toBe(false);

      const { sql } = await compilerApi.getSql(query as any);
      const [text, params] = sql;

      // Tenant isolation must still be applied to shipments ...
      expect(params).toContain('t1');
      expect(text).toMatch(/tenant_id\s*=\s*\$1/);
      // ... but not as a post-join WHERE on the optional side, which discards
      // orders without a shipment (LEFT JOIN degenerates into INNER JOIN).
      // Expected: the predicate lives in the JOIN ... ON clause or in a
      // subquery over shipments.
      expect(text).not.toMatch(/WHERE\s*\(\s*"shipments"\.tenant_id\s*=\s*\$1\s*\)/);
    });
  });
});
