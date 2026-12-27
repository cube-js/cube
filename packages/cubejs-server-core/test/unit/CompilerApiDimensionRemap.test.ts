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

  test('rejects a default filter on a shared dimension remapped to a cube that restricts the user\'s rows', async () => {
    content = model.replace(`        dimension_remap:
          code: flights.destination_airport.code
`, `        dimension_remap:
          code: flights.destination_airport.code
    default_filters:
      - member: code
        operator: equals
        values: ["SFO"]
`);
    await expect(applyRls({
      measures: ['airport_traffic.arrivals_count'],
    })).rejects.toThrow(
      "'airport_traffic.arrivals_count' remaps 'airport_traffic.code' to a cube that restricts rows or masks members by access policies"
    );
  });

  test.each([
    ['a default filter', `    default_filters:
      - member: code_label
        operator: equals
        values: ["xSFO"]
`],
    ['a row filter of the view', `    access_policy:
      - group: "*"
        member_level:
          includes: "*"
        row_level:
          filters:
            - member: code_label
              operator: equals
              values: ["xSFO"]
`],
  ])('rejects %s on a view dimension built on a shared dimension remapped to a cube that restricts the user\'s rows', async (_name, filter) => {
    content = model.replace(`  - name: airport_traffic
    dimensions:
      - name: code
        shared: true
`, `  - name: airport_traffic
    dimensions:
      - name: code
        shared: true
      - name: code_label
        sql: "'x' || {CUBE.code}"
        type: string
`).replace(`        dimension_remap:
          code: flights.destination_airport.code
`, `        dimension_remap:
          code: flights.destination_airport.code
${filter}`);
    await expect(applyRls({
      measures: ['airport_traffic.arrivals_count'],
    })).rejects.toThrow(
      "'airport_traffic.arrivals_count' remaps 'airport_traffic.code' to a cube that restricts rows or masks members by access policies"
    );
  });

  test.each([
    ['a filter of the query', '', {
      filters: [{ member: 'airport_traffic.departures_flown_at', operator: 'set' }],
    }],
    ['a date range of the query', '', {
      timeDimensions: [{ dimension: 'airport_traffic.departures_flown_at', dateRange: ['2026-01-01', '2026-01-31'] }],
    }],
    ['a row filter of the view', `    access_policy:
      - group: "*"
        member_level:
          includes: "*"
        row_level:
          filters:
            - member: departures_flown_at
              operator: set
`, {}],
  ])('checks no default filter on a shared dimension that %s releases with unless', async (_name, policy, query) => {
    content = model.replace(`      - name: destination
        sql: destination
        type: string
`, `      - name: destination
        sql: destination
        type: string
      - name: flown_at
        sql: flown_at
        type: time
`).replace(`        alias: departures
        prefix: true
        includes: [count]
`, `        alias: departures
        prefix: true
        includes: [count, flown_at]
`).replace(`        dimension_remap:
          code: flights.destination_airport.code
`, `        dimension_remap:
          code: flights.destination_airport.code
    default_filters:
      - member: code
        operator: equals
        values: ["SFO"]
        unless: [departures_flown_at]
${policy}`);
    const { denied } = await applyRls({
      measures: ['airport_traffic.arrivals_count'],
      ...query,
    });
    expect(denied).toBe(false);
  });

  test('rejects a row filter of the view on a shared dimension remapped to a cube that restricts the user\'s rows', async () => {
    content = model.replace(`        dimension_remap:
          code: flights.destination_airport.code
`, `        dimension_remap:
          code: flights.destination_airport.code
    access_policy:
      - group: "*"
        member_level:
          includes: "*"
        row_level:
          filters:
            - member: code
              operator: equals
              values: ["SFO"]
`);
    await expect(applyRls({
      measures: ['airport_traffic.arrivals_count'],
    })).rejects.toThrow(
      "'airport_traffic.arrivals_count' remaps 'airport_traffic.code' to a cube that restricts rows or masks members by access policies"
    );
  });

  test('filters each measure on its own remap by a row filter of the view', async () => {
    content = model.replace(airportsPolicy, '').replace(`        dimension_remap:
          code: flights.destination_airport.code
`, `        dimension_remap:
          code: flights.destination_airport.code
    access_policy:
      - group: "*"
        member_level:
          includes: "*"
        row_level:
          filters:
            - member: code
              operator: equals
              values: ["SFO"]
`);
    const { query, denied } = await applyRls({
      measures: ['airport_traffic.departures_count', 'airport_traffic.arrivals_count'],
    });
    expect(denied).toBe(false);
    expect(JSON.stringify(query.filters)).toContain('"member":"airport_traffic.code","operator":"equals","values":["SFO"]');

    const { sql: [sql] } = await compilerApi.getSql(query);
    expect(sql).toMatch(/origin_airport"\.code = \$\d/);
    expect(sql).toMatch(/destination_airport"\.code = \$\d/);
  });
});
