// https://github.com/cube-js/cube/issues/11574
//
// An access policy `row_level` filter on a cube that is the joined (optional)
// side of a LEFT JOIN is applied as a regular query filter, i.e. in the outer
// WHERE after the join. Rows of the primary cube without a match then have NULL
// in the filtered column, fail the predicate and are dropped: the LEFT JOIN
// silently becomes an INNER JOIN. A policy on `shipments` should constrain which
// shipments are visible, not which orders are returned.
//
// Runs the generated SQL against a local Postgres (TEST_LOCAL setup:
// localhost:5432, root/passwd, model_test; override with CUBEJS_DB_* env vars).
import { Client } from 'pg';
import { SchemaFileRepository } from '@cubejs-backend/shared';
import { CompilerApi } from '../../src/core/CompilerApi';
import { DbTypeInternalFn } from '../../src/core/types';

const model = `
cubes:
  - name: orders
    sql: >
      SELECT 'o1' AS id, 't1' AS tenant_id
      UNION ALL
      SELECT 'o2' AS id, 't1' AS tenant_id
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
    sql: >
      SELECT 'o1' AS order_id, 't1' AS tenant_id, 'UPS' AS carrier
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

describe('Issue #11574: row_level filter on the joined side of a LEFT JOIN', () => {
  jest.setTimeout(60 * 1000);

  const repository: SchemaFileRepository = {
    localPath: () => '/mock/path',
    dataSchemaFiles: () => Promise.resolve([{ fileName: 'model.yml', content: model }]),
  };
  const dbType: DbTypeInternalFn = async () => 'postgres';
  const context: any = { securityContext: { tenant_id: 't1' }, requestId: 'issue-11574' };

  let compilerApi: CompilerApi;
  let client: Client;

  beforeAll(async () => {
    client = new Client({
      host: process.env.CUBEJS_DB_HOST || 'localhost',
      port: Number(process.env.CUBEJS_DB_PORT || 5432),
      user: process.env.CUBEJS_DB_USER || 'root',
      password: process.env.CUBEJS_DB_PASS || 'passwd',
      database: process.env.CUBEJS_DB_NAME || 'model_test',
    });
    await client.connect();
  });

  afterAll(async () => {
    await client.end();
  });

  beforeEach(() => {
    compilerApi = new CompilerApi(repository, dbType, {
      logger: () => {}, // eslint-disable-line @typescript-eslint/no-empty-function
      contextToGroups: async () => [],
    });
  });

  afterEach(() => compilerApi.dispose());

  const run = async (q: any) => {
    const normalized = { timezone: 'UTC', filters: [], ...q };
    const { query, denied } = await compilerApi.applyRowLevelSecurity(normalized, normalized, context);
    expect(denied).toBe(false);
    const { sql: [text, params] } = await compilerApi.getSql(query as any);
    const { rows } = await client.query(text, params);
    return rows;
  };

  test('keeps orders without a visible shipment', async () => {
    const rows = await run({
      dimensions: ['orders.id', 'shipments.carrier'],
      order: [['orders.id', 'asc']],
    });
    expect(rows).toEqual([
      { orders__id: 'o1', shipments__carrier: 'UPS' },
      { orders__id: 'o2', shipments__carrier: null },
    ]);
  });

  test('keeps the group of an aggregating query', async () => {
    const rows = await run({
      dimensions: ['orders.id', 'shipments.carrier'],
      measures: ['orders.count'],
      order: [['orders.id', 'asc']],
    });
    expect(rows).toEqual([
      { orders__id: 'o1', shipments__carrier: 'UPS', orders__count: '1' },
      { orders__id: 'o2', shipments__carrier: null, orders__count: '1' },
    ]);
  });
});
