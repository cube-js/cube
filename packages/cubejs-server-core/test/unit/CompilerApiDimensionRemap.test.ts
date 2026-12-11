import { SchemaFileRepository } from '@cubejs-backend/shared';
import { CompilerApi } from '../../src/core/CompilerApi';
import { DbTypeInternalFn } from '../../src/core/types';

const airportsPolicy = `    access_policy:
      - group: "*"
        member_level:
          includes: "*"
        row_level:
          filters:
            - member: "{CUBE}.country"
              operator: equals
              values: ["US"]
`;

const model = `
cubes:
  - name: airports
    sql_table: airports
    dimensions:
      - name: code
        sql: code
        type: string
        primary_key: true
      - name: country
        sql: country
        type: string
${airportsPolicy}
  - name: flights
    sql_table: flights
    joins:
      - name: airports
        alias: origin_airport
        sql: "{CUBE}.origin = {origin_airport.code}"
        relationship: many_to_one
      - name: airports
        alias: destination_airport
        sql: "{CUBE}.destination = {destination_airport.code}"
        relationship: many_to_one
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: origin
        sql: origin
        type: string
      - name: destination
        sql: destination
        type: string
    measures:
      - name: count
        type: count

views:
  - name: airport_traffic
    dimensions:
      - name: code
        shared: true
    cubes:
      - join_path: flights
        alias: departures
        prefix: true
        includes: [count]
        dimension_remap:
          code: flights.origin_airport.code
      - join_path: flights
        alias: arrivals
        prefix: true
        includes: [count]
        dimension_remap:
          code: flights.destination_airport.code

  - name: route_ends
    dimensions:
      - name: airport
        shared: true
    cubes:
      - join_path: flights
        includes:
          - name: id
            alias: flight_id
        dimension_remap:
          airport: flights.origin
      - join_path: flights
        alias: arrivals
        prefix: true
        includes: [count]
        dimension_remap:
          airport: flights.destination
`;

// The fact's own policy instead of the airports' one.
const modelWithFactPolicy = model
  .replace(airportsPolicy, '')
  .replace(`    measures:
      - name: count
        type: count
`, `    measures:
      - name: count
        type: count
    access_policy:
      - group: "*"
        member_level:
          includes: "*"
        row_level:
          filters:
            - member: "{CUBE}.origin"
              operator: equals
              values: ["SFO"]
`);

describe('CompilerApi row level security with view shared dimensions', () => {
  let compilerApi: CompilerApi;
  let content = model;
  const repository: SchemaFileRepository = {
    localPath: () => '/mock/path',
    dataSchemaFiles: () => Promise.resolve([{ fileName: 'model.yml', content }]),
  };
  const dbType: DbTypeInternalFn = async () => 'postgres';
  const context: any = { securityContext: {}, requestId: 'test' };

  beforeEach(() => {
    compilerApi = new CompilerApi(repository, dbType, {
      logger: () => {}, // eslint-disable-line @typescript-eslint/no-empty-function
      contextToGroups: async () => [],
    });
  });

  afterEach(() => {
    compilerApi.dispose();
    content = model;
  });

  const applyRls = async (query: any) => {
    const normalized = { timezone: 'UTC', filters: [], ...query };
    return compilerApi.applyRowLevelSecurity(normalized, normalized, context);
  };

  test('rejects a remap to a cube that restricts the user\'s rows', async () => {
    await expect(applyRls({
      measures: ['airport_traffic.arrivals_count'],
      dimensions: ['airport_traffic.code'],
    })).rejects.toThrow(
      "'airport_traffic.arrivals_count' remaps 'airport_traffic.code' to a cube that restricts rows or masks members by access policies, which shared dimensions don't support yet"
    );
  });

  test('applies policies to a measure whose remap the query does not use', async () => {
    const { query, denied } = await applyRls({
      measures: ['airport_traffic.arrivals_count'],
    });
    expect(denied).toBe(false);
    expect(query.filters).toEqual([]);
  });

  test('reads no cube for a shared dimension the measure\'s include excludes', async () => {
    content = model.replace(`        dimension_remap:
          code: flights.destination_airport.code
`, `        dimension_remap:
          code: flights.destination_airport.code
      - join_path: flights
        alias: all_flights
        prefix: true
        includes: [count]
        dimension_remap:
          code: {exclude: true}
`);
    const { denied } = await applyRls({
      measures: ['airport_traffic.all_flights_count'],
      filters: [{ member: 'airport_traffic.code', operator: 'equals', values: ['SFO'] }],
    });
    expect(denied).toBe(false);
  });

  const withViewPolicy = (policy: string) => model
    .replace(airportsPolicy, '')
    .replace(`  - name: airport_traffic
    dimensions:
      - name: code
        shared: true
`, `  - name: airport_traffic
    measures:
      - name: all_flights_share
        type: number
        sql: "{CUBE.all_flights_count} / NULLIF({CUBE.arrivals_count}, 0)"
    dimensions:
      - name: code
        shared: true
      - name: code_label
        type: string
        sql: "'A' || {CUBE.code}"
      - name: origin_label
        type: string
        sql: "'O' || {CUBE.info_origin}"
`)
    .replace(`        dimension_remap:
          code: flights.destination_airport.code
`, `        dimension_remap:
          code: flights.destination_airport.code
      - join_path: flights
        alias: all_flights
        prefix: true
        includes: [count]
        dimension_remap:
          code: {exclude: true}
      - join_path: flights
        alias: info
        prefix: true
        includes: [origin]
        dimension_remap:
          code: {exclude: true}
      - join_path: flights
        alias: route
        prefix: true
        includes: [destination]
        dimension_remap:
          code: flights.destination_airport.code
    access_policy:
${policy}`);

  const rowFilterPolicy = (member: string) => `      - group: "*"
        member_level:
          includes: "*"
        row_level:
          filters:
            - member: "{CUBE}.${member}"
              operator: equals
              values: ["SFO"]
`;

  test.each([
    ['a shared dimension', 'code', 'airport_traffic.code'],
    ['a view dimension built on a shared dimension', 'code_label', 'airport_traffic.code_label'],
  ])('rejects a view policy filtering rows by %s the measure\'s include excludes', async (_name, member, filterMember) => {
    content = withViewPolicy(rowFilterPolicy(member));
    await expect(applyRls({
      measures: ['airport_traffic.all_flights_count'],
    })).rejects.toThrow(
      `An access policy filters rows by '${filterMember}', which can't restrict 'airport_traffic.all_flights_count'`
    );
  });

  test('rejects a view policy on a shared dimension a view measure\'s leaf excludes', async () => {
    content = withViewPolicy(rowFilterPolicy('code'));
    await expect(applyRls({
      measures: ['airport_traffic.all_flights_share'],
    })).rejects.toThrow(
      "An access policy filters rows by 'airport_traffic.code', which can't restrict 'airport_traffic.all_flights_count'"
    );
  });

  test('applies a view policy on a view dimension built on no shared dimension', async () => {
    content = withViewPolicy(rowFilterPolicy('origin_label'));
    const { denied, query } = await applyRls({
      measures: ['airport_traffic.all_flights_count'],
    });
    expect(denied).toBe(false);
    expect(JSON.stringify(query.filters)).toContain('"member":"airport_traffic.origin_label"');
  });

  test('applies a view policy on a shared dimension to a measure whose include remaps it', async () => {
    content = withViewPolicy(rowFilterPolicy('code'));
    const { query, denied } = await applyRls({
      measures: ['airport_traffic.arrivals_count'],
      dimensions: ['airport_traffic.info_origin'],
    });
    expect(denied).toBe(false);
    expect(JSON.stringify(query.filters)).toContain('"member":"airport_traffic.code","operator":"equals","values":["SFO"]');
  });

  test('applies a view policy on a shared dimension that another dimension\'s include remaps', async () => {
    content = withViewPolicy(rowFilterPolicy('code'));
    const { query, denied } = await applyRls({
      dimensions: ['airport_traffic.info_origin', 'airport_traffic.route_destination'],
    });
    expect(denied).toBe(false);
    expect(JSON.stringify(query.filters)).toContain('"member":"airport_traffic.code","operator":"equals","values":["SFO"]');
  });

  test('rejects a view policy on a shared dimension that every dimension\'s include excludes', async () => {
    content = withViewPolicy(rowFilterPolicy('code'));
    await expect(applyRls({
      dimensions: ['airport_traffic.info_origin'],
    })).rejects.toThrow(
      "An access policy filters rows by 'airport_traffic.code', which can't restrict 'airport_traffic.info_origin'"
    );
  });

  test('rejects a view policy unmasking by a shared dimension the measure\'s include excludes', async () => {
    content = withViewPolicy(`      - group: "*"
        member_level:
          includes: [code]
        member_masking:
          includes: "*"
        row_level:
          allow_all: true
      - group: "*"
        member_level:
          includes: "*"
        row_level:
          filters:
            - member: "{CUBE}.code"
              operator: equals
              values: ["SFO"]
`);
    await expect(applyRls({
      measures: ['airport_traffic.all_flights_count'],
      filters: [{ member: 'airport_traffic.code', operator: 'equals', values: ['SFO'] }],
    })).rejects.toThrow(
      "An access policy filters rows by 'airport_traffic.code', which can't restrict 'airport_traffic.all_flights_count'"
    );
  });

  test('allows a remap within a cube without access policies', async () => {
    const { denied } = await applyRls({
      measures: ['route_ends.arrivals_count'],
      dimensions: ['route_ends.airport'],
    });
    expect(denied).toBe(false);
  });

  test('applies the fact\'s own policy to a remap within the fact', async () => {
    content = modelWithFactPolicy;
    const { query, denied } = await applyRls({
      measures: ['route_ends.arrivals_count'],
      dimensions: ['route_ends.airport'],
    });
    expect(denied).toBe(false);
    expect(JSON.stringify(query.filters)).toContain('"member":"flights.origin","operator":"equals","values":["SFO"]');
  });

  test.each([
    ['grants members only', `    access_policy:
      - group: "*"
        member_level:
          includes: "*"
`],
    ['allows all rows', `    access_policy:
      - group: "*"
        row_level:
          allow_all: true
`],
  ])('allows a remap to a cube whose policy %s', async (_name, policy) => {
    content = model.replace(airportsPolicy, policy);
    const { denied } = await applyRls({
      measures: ['airport_traffic.arrivals_count'],
      dimensions: ['airport_traffic.code'],
    });
    expect(denied).toBe(false);
  });

  test('rejects a remap within a fact whose policy masks members', async () => {
    content = model.replace(airportsPolicy, '').replace(`    measures:
      - name: count
        type: count
`, `    measures:
      - name: count
        type: count
    access_policy:
      - group: "*"
        member_level:
          includes: [count]
        member_masking:
          includes: "*"
`);
    await expect(applyRls({
      measures: ['route_ends.arrivals_count'],
      dimensions: ['route_ends.airport'],
    })).rejects.toThrow(
      "'route_ends.arrivals_count' remaps 'route_ends.airport' to a cube that restricts rows or masks members by access policies"
    );
  });

  test('checks the remaps of the dimensions of a query without measures', async () => {
    content = model.replace(airportsPolicy, '').replace(`    measures:
      - name: count
        type: count
`, `    measures:
      - name: count
        type: count
    access_policy:
      - group: "*"
        member_level:
          includes: "*"
        member_masking:
          includes: "*"
`);
    await expect(applyRls({
      dimensions: ['route_ends.airport', 'route_ends.flight_id'],
    })).rejects.toThrow(
      "'route_ends.flight_id' remaps 'route_ends.airport' to a cube that restricts rows or masks members by access policies"
    );
  });

  test('rejects a remap to another instance of the fact under a row filter', async () => {
    content = `
cubes:
  - name: tickets
    sql_table: tickets
    joins:
      - name: tickets
        alias: parent
        sql: "{CUBE}.parent_id = {parent.id}"
        relationship: many_to_one
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: status
        sql: status
        type: string
    measures:
      - name: count
        type: count
    access_policy:
      - group: "*"
        row_level:
          filters:
            - member: "{CUBE}.status"
              operator: equals
              values: ["open"]

views:
  - name: ticket_tree
    dimensions:
      - name: status
        shared: true
    cubes:
      - join_path: tickets
        includes: [id]
        dimension_remap:
          status: tickets.status
      - join_path: tickets
        alias: children
        prefix: true
        includes: [count]
        dimension_remap:
          status: tickets.parent.status
`;
    await expect(applyRls({
      measures: ['ticket_tree.children_count'],
      dimensions: ['ticket_tree.status'],
    })).rejects.toThrow(
      "'ticket_tree.children_count' remaps 'ticket_tree.status' to a cube that restricts rows or masks members by access policies"
    );
  });
});
