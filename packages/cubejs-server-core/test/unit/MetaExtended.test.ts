import type { ApiGateway } from '@cubejs-backend/api-gateway';
import { CubejsServerCore } from '../../src/core/server';

class Core extends CubejsServerCore {
  public gateway(): ApiGateway {
    return this.apiGateway();
  }
}

type Formulas = { status: string, size: number, city: string };

const model = ({ status, size, city }: Formulas) => `
cubes:
  - name: base_orders
    sql_table: orders
    public: false
    joins:
      - name: users
        alias: customer
        relationship: many_to_one
        sql: "{CUBE}.customer_id = {customer}.id"
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: size
        type: string
        case:
          when:
            - sql: "{CUBE}.quantity > ${size}"
              label: big
          else:
            label: small
    measures:
      - name: count
        type: count
      - name: completed_count
        type: count
        filters:
          - sql: "{CUBE}.status = '${status}'"
    segments:
      - name: completed
        sql: "{CUBE}.status = '${status}'"

  - name: eu_orders
    extends: base_orders
    public: true
    measures:
      - name: total
        sql: amount
        type: sum
        format:
          sql: "MAX({CUBE}.currency_format)"

  - name: users
    sql_table: users
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: city
        sql: "${city}"
        type: string

views:
  - name: orders
    cubes:
      - join_path: base_orders
        includes:
          - completed_count
          - size
          - name: completed
            alias: done
      - join_path: base_orders.customer
        prefix: true
        includes:
          - city
  - name: split_orders
    cubes:
      - join_path: eu_orders
        split: true
        includes: "*"
  - name: orders_overview
    cubes:
      - join_path: orders
        includes: "*"
`;

const before: Formulas = { status: 'shipped', size: 5, city: 'city' };

describe('extended metadata', () => {
  const cores: Core[] = [];

  afterAll(async () => {
    await Promise.all(cores.map((core) => core.shutdown()));
  });

  const metaExtended = async (
    formulas: Formulas,
    { seesPrivate = false, onlyViews = false }: { seesPrivate?: boolean, onlyViews?: boolean } = {}
  ) => {
    const core = new Core(<any>{
      apiSecret: 'secret',
      devServer: false,
      scheduledRefreshTimer: false,
      cacheAndQueueDriver: 'memory',
      driverFactory: () => ({ type: 'postgres' }),
      logger: () => {}, // eslint-disable-line @typescript-eslint/no-empty-function
      repositoryFactory: () => ({
        localPath: () => '/mock/path',
        dataSchemaFiles: () => Promise.resolve([{ fileName: 'model.yml', content: model(formulas) }]),
      }),
    });
    cores.push(core);

    let response: any;
    await core.gateway().metaExtended({
      context: { securityContext: {}, requestId: 'request', signedWithPlaygroundAuthSecret: seesPrivate },
      onlyViews,
      res: (r: any) => {
        response = r;
      },
    } as any);
    expect(response.error).toBeUndefined();

    return response.cubes as any[];
  };

  const membersByName = (cubes: any[]): Record<string, any> => Object.fromEntries(
    cubes.flatMap((cube) => [...cube.measures, ...cube.dimensions, ...cube.segments])
      .map((member) => [member.name, member])
  );

  const changedMembers = async (after: Partial<Formulas>) => {
    const old = membersByName(await metaExtended(before, { seesPrivate: true }));
    const changed = membersByName(await metaExtended({ ...before, ...after }, { seesPrivate: true }));
    expect(Object.keys(changed)).toEqual(Object.keys(old));

    return Object.keys(old)
      .filter((name) => JSON.stringify(old[name]) !== JSON.stringify(changed[name]))
      .sort();
  };

  test('a changed filter or segment shows in the members that inherit or include it', async () => {
    expect(await changedMembers({ status: 'completed' })).toEqual([
      'base_orders.completed',
      'base_orders.completed_count',
      'eu_orders.completed',
      'eu_orders.completed_count',
      'orders.completed_count',
      'orders.done',
      'orders_overview.completed_count',
      'orders_overview.done',
      'split_orders_eu_orders.completed',
      'split_orders_eu_orders.completed_count',
    ]);
  });

  test('a changed case shows in the members that inherit or include it', async () => {
    expect(await changedMembers({ size: 10 })).toEqual([
      'base_orders.size',
      'eu_orders.size',
      'orders.size',
      'orders_overview.size',
      'split_orders_eu_orders.size',
    ]);
  });

  test('a changed SQL shows in the member included through a join alias', async () => {
    expect(await changedMembers({ city: 'UPPER(city)' })).toEqual([
      'orders.customer_city',
      'orders_overview.customer_city',
      'users.city',
    ]);
  });

  test('a view does not reveal the formulas of a cube that the request does not see', async () => {
    const cubes = await metaExtended(before);
    expect(cubes.map(({ name }) => name)).not.toContain('base_orders');

    const members = membersByName(cubes);
    for (const view of ['orders', 'orders_overview']) {
      expect(members[`${view}.completed_count`]).toMatchObject({ sql: undefined, filters: undefined });
      expect(members[`${view}.size`]).toMatchObject({ sql: undefined, case: undefined });
      expect(members[`${view}.done`].sql).toBeUndefined();

      expect(members[`${view}.customer_city`].sql).toBe('`city`');
    }
    expect(members['eu_orders.completed'].sql).toBe('`${CUBE}.status = \'shipped\'`'); // eslint-disable-line no-template-curly-in-string
  });

  test('onlyViews keeps the formulas that come from the cubes it leaves out', async () => {
    const cubes = await metaExtended(before, { onlyViews: true });

    expect(cubes.map(({ type }) => type)).toEqual(cubes.map(() => 'view'));
    expect(membersByName(cubes)['orders.customer_city'].sql).toBe('`city`');
  });

  test('members that Cube generates have no SQL', async () => {
    const members = membersByName(await metaExtended(before, { seesPrivate: true }));

    expect(members['eu_orders.total'].sql).toBe('`amount`');
    expect(members['eu_orders.total___format']).toMatchObject({ synthetic: true });
    expect(members['eu_orders.total___format'].sql).toBeUndefined();
    expect(members['split_orders_eu_orders.total___format'].sql).toBeUndefined();
  });
});
