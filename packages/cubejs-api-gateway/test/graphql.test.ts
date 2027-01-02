/* globals describe,test,expect */

import bodyParser from 'body-parser';
// eslint-disable-next-line import/no-extraneous-dependencies
import express from 'express';
import { graphqlHTTP } from 'express-graphql';
import { GraphQLObjectType } from 'graphql';
// eslint-disable-next-line import/no-extraneous-dependencies
import fs from 'fs-extra';
import request from 'supertest';

import { getJsonQueryFromGraphQLQuery, makeSchema, parseDocument } from '../src/graphql';

const metaConfig = [
  {
    config: {
      name: 'Orders',
      measures: [
        {
          name: 'Orders.count',
          isVisible: true,
        },
        {
          name: 'Orders.totalAmount',
          isVisible: true,
        },
      ],
      dimensions: [
        {
          name: 'Orders.id',
          isVisible: true,
        },
        {
          name: 'Orders.status',
          type: 'string',
          isVisible: true,
        },
        {
          name: 'Orders.createdAt',
          type: 'time',
          isVisible: true,
        },
      ],
    },
  },
  {
    config: {
      name: 'Users',
      measures: [
        {
          name: 'Users.count',
          isVisible: true,
        },
      ],
      dimensions: [
        {
          name: 'Users.id',
          isVisible: true,
        },
        {
          name: 'Users.city',
          type: 'string',
          isVisible: true,
        },
        {
          name: 'Users.createdAt',
          type: 'time',
          isVisible: true,
        },
      ],
    },
  },
];

const metaConfigSnakeCase = [
  {
    config: {
      name: 'orders',
      measures: [
        {
          name: 'orders.count',
          isVisible: true,
        },
      ],
      dimensions: [
        {
          name: 'orders.id',
          isVisible: true,
        },
        {
          name: 'orders.status',
          type: 'string',
          isVisible: true,
        },
        {
          name: 'orders.created_at',
          type: 'time',
          isVisible: true,
        },
      ],
    },
  },
  {
    config: {
      name: 'users',
      measures: [
        {
          name: 'users.count',
          isVisible: true,
        },
      ],
      dimensions: [
        {
          name: 'users.id',
          isVisible: true,
        },
        {
          name: 'users.city',
          type: 'string',
          isVisible: true,
        },
        {
          name: 'users.created_at',
          type: 'time',
          isVisible: true,
        },
      ],
    },
  },
];

const jsonParser = bodyParser.json({ limit: '1mb' });

function gqlQuery(query: string, variables?: Record<string, string | number>) {
  return JSON.stringify({
    operationName: 'CubeQuery',
    query,
    variables,
  });
}

function expectValidSchema(schema) {
  expect(schema).toBeDefined();
  expect(schema.getTypeMap()).toHaveProperty('OrdersMembers');
  const ordersFields = (schema.getType('OrdersMembers') as GraphQLObjectType).getFields();
  expect(ordersFields).toHaveProperty('id');
  expect(ordersFields).toHaveProperty('status');
  expect(ordersFields).toHaveProperty('createdAt');
}

describe('GraphQL Schema', () => {
  describe('with camelCase', () => {
    const app = express();

    app.use('/graphql', jsonParser, (req, res) => {
      const schema = makeSchema(metaConfig);

      return graphqlHTTP({
        schema,
        context: {
          req,
          res,
          apiGateway: {
            async load({ query, res: response }) {
              expect(query).toMatchSnapshot(req.body.query);

              response({
                query,
                annotation: {},
                data: [],
              });
            },
          },
        },
      })(req, res);
    });

    const GRAPHQL_QUERIES_PATH = `${process.cwd()}/test/graphql-queries/base.gql`;

    app.use('/graphql', jsonParser, (req, res) => {
      const schema = makeSchema(metaConfig);

      return graphqlHTTP({
        schema,
        context: {
          req,
          res,
          apiGateway: {
            async load({ query, res: response }) {
              expect(query).toMatchSnapshot(req.body.query);

              response({
                query,
                annotation: {},
                data: [],
              });
            },
          },
        },
      })(req, res);
    });

    test('should make valid schema', () => {
      const schema = makeSchema(metaConfig);
      expectValidSchema(schema);
    });

    test('should make valid schema when name is not capitalized', async () => {
      const schema = makeSchema(JSON.parse(
        JSON.stringify(metaConfig)
          .replace(/Orders/g, 'orders')
      ));
      expectValidSchema(schema);
    });

    const queries = fs.readFileSync(GRAPHQL_QUERIES_PATH, 'utf-8').split('\n\n');

    queries.forEach((query, index) => {
      test(`GraphQL query ${index}`, async () => {
        const { error } = await request(app)
          .post('/graphql')
          .set('Content-Type', 'application/json')
          .send(gqlQuery(query));

        expect((<any>error)?.text).toBeUndefined();
      });
    });
  });

  describe('with snake_case', () => {
    const app = express();

    app.use('/graphql', jsonParser, (req, res) => {
      const schema = makeSchema(metaConfigSnakeCase);

      return graphqlHTTP({
        schema,
        context: {
          req,
          res,
          apiGateway: {
            async load({ query, res: response }) {
              expect(query).toMatchSnapshot(req.body.query);

              response({
                query,
                annotation: {},
                data: [],
              });
            },
          },
        },
      })(req, res);
    });

    const GRAPHQL_QUERIES_PATH = `${process.cwd()}/test/graphql-queries/base-snake-case.gql`;

    const queries = fs.readFileSync(GRAPHQL_QUERIES_PATH, 'utf-8').split('\n\n');

    queries.forEach((query, index) => {
      test(`GraphQL query ${index}`, async () => {
        const { error } = await request(app)
          .post('/graphql')
          .set('Content-Type', 'application/json')
          .send(gqlQuery(query));

        expect((<any>error)?.text).toBeUndefined();
      });
    });
  });

  describe('extensions', () => {
    const mockAnnotation = {
      measures: {
        'Orders.count': {
          title: 'Orders Count',
          shortTitle: 'Count',
          type: 'number',
        },
        'Orders.totalAmount': {
          title: 'Orders Total Amount',
          shortTitle: 'Total Amount',
          type: 'number',
        },
      },
      dimensions: {
        'Orders.status': {
          title: 'Orders Status',
          shortTitle: 'Status',
          type: 'string',
        },
      },
      segments: {},
      timeDimensions: {},
    };

    const mockLastRefreshTime = '2025-06-01T12:00:00.000Z';

    const app = express();

    app.use('/graphql', jsonParser, (req: any, res: any) => {
      const schema = makeSchema(metaConfig);

      return graphqlHTTP({
        schema,
        context: {
          req,
          res,
          apiGateway: {
            async load({ query, res: response }) {
              response({
                query,
                annotation: mockAnnotation,
                lastRefreshTime: mockLastRefreshTime,
                data: [
                  { 'Orders.count': 10, 'Orders.totalAmount': 500, 'Orders.status': 'completed' },
                  { 'Orders.count': 5, 'Orders.totalAmount': 200, 'Orders.status': 'pending' },
                ],
              });
            },
          },
        },
        extensions: () => res.extensions || {},
      })(req, res);
    });

    test('should return annotation and lastRefreshTime in extensions', async () => {
      const query = `query CubeQuery {
        cube {
          orders { count totalAmount status }
        }
      }`;

      const res = await request(app)
        .post('/graphql')
        .set('Content-Type', 'application/json')
        .send(gqlQuery(query));

      expect(res.body.errors).toBeUndefined();
      expect(res.body.data.cube).toBeDefined();
      expect(res.body.extensions).toBeDefined();

      expect(res.body).toMatchSnapshot();
    });

    // `graphql.ts` copies the same pre-aggregation identity into `extensions`
    // as the REST response carries. Its own app so the snapshot above keeps
    // describing a query that hit no pre-aggregation.
    test('should return usedPreAggregations in extensions', async () => {
      const usedPreAggregations = {
        'schema.orders_main20240101': {
          preAggregationId: 'Orders.main',
          lastUpdatedAt: 1712000000000,
          type: 'rollup',
        },
      };

      const preAggApp = express();

      preAggApp.use('/graphql', jsonParser, (req: any, res: any) => {
        const schema = makeSchema(metaConfig);

        return graphqlHTTP({
          schema,
          context: {
            req,
            res,
            apiGateway: {
              async load({ query, res: response }) {
                response({
                  query,
                  annotation: mockAnnotation,
                  lastRefreshTime: mockLastRefreshTime,
                  usedPreAggregations,
                  data: [
                    { 'Orders.count': 10, 'Orders.totalAmount': 500, 'Orders.status': 'completed' },
                  ],
                });
              },
            },
          },
          extensions: () => res.extensions || {},
        })(req, res);
      });

      const query = `query CubeQuery {
        cube {
          orders { count totalAmount status }
        }
      }`;

      const res = await request(preAggApp)
        .post('/graphql')
        .set('Content-Type', 'application/json')
        .send(gqlQuery(query));

      expect(res.body.errors).toBeUndefined();
      expect(res.body.extensions.usedPreAggregations).toEqual(usedPreAggregations);
    });

    it('should accumulate all measures and dimensions', async () => {
      const query = `query CubeQuery {
        cube {
          orders { count totalAmount status }
        }
      }`;

      const res = await request(app)
        .post('/graphql')
        .set('Content-Type', 'application/json')
        .send(gqlQuery(query));

      expect(res.body.errors).toBeUndefined();

      expect(res.body.data.cube).toEqual([
        { orders: { count: '10', totalAmount: '500', status: 'completed' } },
        { orders: { count: '5', totalAmount: '200', status: 'pending' } },
      ]);
    });
  });

  describe('limit and offset', () => {
    const loadedQueries: any[] = [];
    const app = express();

    app.use('/graphql', jsonParser, (req: any, res: any) => graphqlHTTP({
      schema: makeSchema(metaConfig),
      context: {
        req,
        res,
        apiGateway: {
          async load({ query, res: response }) {
            loadedQueries.push(query);
            response({ query, annotation: {}, data: [] });
          },
        },
      },
    })(req, res));

    const loadQuery = async (args: string) => {
      loadedQueries.length = 0;
      const res = await request(app)
        .post('/graphql')
        .set('Content-Type', 'application/json')
        .send(gqlQuery(`query CubeQuery { cube${args} { orders { count } } }`));

      expect(res.body.errors).toBeUndefined();
      expect(loadedQueries).toHaveLength(1);
      return loadedQueries[0];
    };

    it('passes limit: 0 and offset: 0 to the query', async () => {
      const query = await loadQuery('(limit: 0, offset: 0)');
      expect(query.limit).toBe(0);
      expect(query.offset).toBe(0);
    });

    it('leaves limit and offset out when they are not set', async () => {
      const query = await loadQuery('');
      expect(query).not.toHaveProperty('limit');
      expect(query).not.toHaveProperty('offset');
    });
  });

  describe('cubes without selected members', () => {
    const loadedQueries: any[] = [];

    const sendQuery = (cubes: any[], data: any[], selection: string) => {
      loadedQueries.length = 0;

      const app = express();
      app.use('/graphql', jsonParser, (req: any, res: any) => graphqlHTTP({
        schema: makeSchema(cubes),
        context: {
          req,
          res,
          apiGateway: {
            async load({ query, res: response }) {
              loadedQueries.push(query);
              response({ query, annotation: { measures: {}, dimensions: {}, timeDimensions: {} }, data });
            },
          },
        },
      })(req, res));

      return request(app)
        .post('/graphql')
        .set('Content-Type', 'application/json')
        .send(JSON.stringify({
          query: `{ cube { ${selection} } }`,
        }));
    };

    it.each([
      ['@include', 'users { city @include(if: false) count @include(if: false) }'],
      ['@skip', 'users { city @skip(if: true) }'],
      ['a directive on a time dimension', 'users { createdAt @include(if: false) { day } }'],
    ])('returns an empty object when %s leaves out every member', async (_name, users) => {
      const { status, body } = await sendQuery(
        metaConfig,
        [{ 'Orders.count': 4 }, { 'Orders.count': 5 }],
        `orders { count } ${users}`
      );

      expect(body).toEqual({
        data: {
          cube: [
            { orders: { count: '4' }, users: {} },
            { orders: { count: '5' }, users: {} },
          ],
        },
      });
      expect(status).toBe(200);
      expect(loadedQueries).toEqual([{ measures: ['Orders.count'] }]);
    });

    it('returns an empty object for a cube in snake_case', async () => {
      const { body } = await sendQuery(
        metaConfigSnakeCase,
        [{ 'orders.count': 4 }],
        'orders { count } users { city @include(if: false) }'
      );

      expect(body).toEqual({ data: { cube: [{ orders: { count: '4' }, users: {} }] } });
    });

    it('returns __typename when it is the only field of a cube', async () => {
      const { body } = await sendQuery(
        metaConfig,
        [{ 'Orders.count': 4 }],
        'orders { count } users { __typename city @include(if: false) }'
      );

      expect(body).toEqual({
        data: { cube: [{ orders: { count: '4' }, users: { __typename: 'UsersMembers' } }] },
      });
    });

    it('leaves out a cube with a directive of its own', async () => {
      const { body } = await sendQuery(
        metaConfig,
        [{ 'Orders.count': 4 }],
        'orders { count } users @include(if: false) { city }'
      );

      expect(body).toEqual({ data: { cube: [{ orders: { count: '4' } }] } });
    });

    // Members in a fragment aren't loaded, so an object of nulls would hide that they're missing
    it('still fails when the members of a cube are in a fragment', async () => {
      const { body } = await sendQuery(
        metaConfig,
        [{ 'Orders.count': 4 }],
        'orders { count } users { ... on UsersMembers { city } }'
      );

      expect(body.errors[0].message).toBe('Cannot return null for non-nullable field Result.users.');
    });
  });

  describe('without queryable members', () => {
    const queryField = (cubes: any[]) => {
      const fields = (makeSchema(cubes).getQueryType() as GraphQLObjectType).getFields();
      expect(Object.keys(fields)).toEqual(['no_queries_available']);
      return fields.no_queries_available;
    };

    test('says the data model is empty when there are no cubes', () => {
      expect(queryField([]).description).toEqual('The data model has no cubes or views.');
    });

    test('points at access policies when every member is hidden', () => {
      const field = queryField([{
        config: {
          name: 'Orders',
          measures: [{ name: 'Orders.count', type: 'number', isVisible: false }],
          dimensions: [],
          segments: [],
        },
      }]);
      expect(field.description).toContain('No cubes or views have members visible to you');
    });
  });
});

describe('getJsonQueryFromGraphQLQuery', () => {
  it('translates queries that differ only by a comment-ending newline', () => {
    const where = '(where: { orders: { id: { equals: "1" } } })';
    const commented = `query { cube # note ${where}\n{ orders { count } } }`;
    const filtered = `query { cube # note\n${where}\n{ orders { count } } }`;

    expect(getJsonQueryFromGraphQLQuery(commented, metaConfig)).toEqual({
      measures: ['Orders.count'],
    });
    expect(getJsonQueryFromGraphQLQuery(filtered, metaConfig)).toEqual({
      measures: ['Orders.count'],
      filters: [{ member: 'Orders.id', operator: 'equals', values: ['1'] }],
    });
    expect(getJsonQueryFromGraphQLQuery(commented, metaConfig)).toEqual({
      measures: ['Orders.count'],
    });
  });

  describe('inDateRange filters', () => {
    const march = ['2025-03-01', '2025-03-31'];
    const april = ['2025-04-01', '2025-04-30'];
    const metaWithTimes = [
      {
        config: {
          name: 'Orders',
          measures: [
            { name: 'Orders.count', type: 'number', isVisible: true },
            { name: 'Orders.lastCompletedAt', type: 'time', isVisible: true },
          ],
          dimensions: [
            { name: 'Orders.createdAt', type: 'time', isVisible: true },
            { name: 'Orders.completedAt', type: 'time', isVisible: true },
          ],
        },
      },
      metaConfig[1],
    ];

    it('applies a range on another time dimension than the selected one', () => {
      expect(getJsonQueryFromGraphQLQuery(`{
        cube {
          orders(where: { completedAt: { inDateRange: ["2025-03-01", "2025-03-31"] } }) {
            count
            createdAt { day }
          }
        }
      }`, metaWithTimes)).toEqual({
        measures: ['Orders.count'],
        timeDimensions: [
          { dimension: 'Orders.createdAt', granularity: 'day' },
          { dimension: 'Orders.completedAt', dateRange: march },
        ],
      });
    });

    it('applies ranges on the selected time dimension and on another one', () => {
      expect(getJsonQueryFromGraphQLQuery(`{
        cube {
          orders(where: {
            createdAt: { inDateRange: ["2025-04-01", "2025-04-30"] }
            completedAt: { inDateRange: ["2025-03-01", "2025-03-31"] }
          }) {
            count
            createdAt { day month }
          }
        }
      }`, metaWithTimes)).toEqual({
        measures: ['Orders.count'],
        timeDimensions: [
          { dimension: 'Orders.createdAt', granularity: 'day', dateRange: april },
          { dimension: 'Orders.createdAt', granularity: 'month', dateRange: april },
          { dimension: 'Orders.completedAt', dateRange: march },
        ],
      });
    });

    it('applies ranges of every cube, whatever the order of the cubes', () => {
      expect(getJsonQueryFromGraphQLQuery(`{
        cube(where: { users: { createdAt: { inDateRange: ["2025-03-01", "2025-03-31"] } } }) {
          orders(where: { completedAt: { inDateRange: ["2025-04-01", "2025-04-30"] } }) {
            count
            createdAt { day }
          }
          users {
            createdAt { month }
          }
        }
      }`, metaWithTimes)).toEqual({
        measures: ['Orders.count'],
        timeDimensions: [
          { dimension: 'Orders.createdAt', granularity: 'day' },
          { dimension: 'Users.createdAt', granularity: 'month', dateRange: march },
          { dimension: 'Orders.completedAt', dateRange: april },
        ],
      });
    });

    it('keeps a range on a time measure as a filter', () => {
      expect(getJsonQueryFromGraphQLQuery(`{
        cube {
          orders(where: { lastCompletedAt: { inDateRange: ["2025-03-01", "2025-03-31"] } }) {
            count
            createdAt { day }
          }
        }
      }`, metaWithTimes)).toEqual({
        measures: ['Orders.count'],
        timeDimensions: [{ dimension: 'Orders.createdAt', granularity: 'day' }],
        filters: [{ member: 'Orders.lastCompletedAt', operator: 'inDateRange', values: march }],
      });
    });

    it('passes a relative range as a string in a time dimension and as an array in a filter', () => {
      expect(getJsonQueryFromGraphQLQuery(`{
        cube {
          orders(where: {
            createdAt: { inDateRange: "last month" }
            lastCompletedAt: { inDateRange: "last week" }
            completedAt: { notInDateRange: "yesterday" }
            OR: [{ completedAt: { inDateRange: ["last year"] } }]
          }) {
            count
            createdAt { day }
          }
        }
      }`, metaWithTimes)).toEqual({
        measures: ['Orders.count'],
        timeDimensions: [{ dimension: 'Orders.createdAt', granularity: 'day', dateRange: 'last month' }],
        filters: [
          { member: 'Orders.lastCompletedAt', operator: 'inDateRange', values: ['last week'] },
          { member: 'Orders.completedAt', operator: 'notInDateRange', values: ['yesterday'] },
          { or: [{ member: 'Orders.completedAt', operator: 'inDateRange', values: ['last year'] }] },
        ],
      });
    });
  });

  it.each([
    ['@include(if: true)', true],
    ['@include(if: false)', false],
    ['@skip(if: true)', false],
    ['@skip(if: false)', true],
  ])('applies %s the same way with a literal as with a variable', (directive, selected) => {
    const expected = {
      measures: ['Orders.count'],
      ...(selected && { dimensions: ['Orders.status'] }),
    };
    const literal = directive.includes('true');

    expect(getJsonQueryFromGraphQLQuery(
      `{ cube { orders { count status ${directive} } } }`,
      metaConfig
    )).toEqual(expected);
    expect(getJsonQueryFromGraphQLQuery(
      `query ($flag: Boolean!) { cube { orders { count status ${directive.replace(/true|false/, () => '$flag')} } } }`,
      metaConfig,
      { flag: literal }
    )).toEqual(expected);
  });

  describe('conditions in one object of OR', () => {
    const shipped = { member: 'Orders.status', operator: 'equals', values: ['shipped'] };
    const id = (operator: string, value: string) => ({ member: 'Orders.id', operator, values: [value] });
    const paris = { member: 'Users.city', operator: 'equals', values: ['Paris'] };

    it.each([
      [
        'on several members',
        '{ cube { orders(where: { OR: [{ status: { equals: "shipped" }, id: { equals: 2 } }] }) { count } } }',
        [{ or: [{ and: [shipped, id('equals', '2')] }] }],
      ],
      [
        'with several operators on one member',
        '{ cube { orders(where: { OR: [{ id: { gte: 2, lte: 3 } }, { status: { equals: "shipped" } }] }) { count } } }',
        [{ or: [{ and: [id('gte', '2'), id('lte', '3')] }, shipped] }],
      ],
      [
        'of one cube in the where of cube',
        '{ cube(where: { OR: [{ orders: { status: { equals: "shipped" }, id: { equals: 2 } } }] }) { orders { count } } }',
        [{ or: [{ and: [shipped, id('equals', '2')] }] }],
      ],
      [
        'of several cubes in the where of cube',
        `{ cube(where: { OR: [{
          orders: { status: { equals: "shipped" } }
          users: { city: { equals: "Paris" } }
        }] }) { orders { count } } }`,
        [{ or: [{ and: [shipped, paris] }] }],
      ],
      [
        'next to a nested OR',
        `{ cube { orders(where: { OR: [{
          status: { equals: "shipped" }
          OR: [{ id: { equals: 2 } }, { id: { equals: 3 } }]
        }] }) { count } } }`,
        [{ or: [{ and: [shipped, { or: [id('equals', '2'), id('equals', '3')] }] }] }],
      ],
    ])('match together %s', (_name, query, filters) => {
      expect(getJsonQueryFromGraphQLQuery(query, metaConfig)).toEqual({ measures: ['Orders.count'], filters });
    });

    it('keeps objects with one condition as they are, and the conditions of AND in one list', () => {
      expect(getJsonQueryFromGraphQLQuery(`{
        cube {
          orders(where: {
            OR: [{ status: { equals: "shipped" } }, { id: { equals: 2 } }]
            AND: [{ status: { equals: "shipped" }, id: { equals: 2 } }]
          }) { count }
        }
      }`, metaConfig)).toEqual({
        measures: ['Orders.count'],
        filters: [
          { or: [shipped, id('equals', '2')] },
          { and: [shipped, id('equals', '2')] },
        ],
      });
    });
  });

  it.each([
    ['OR', 'OR: { status: { equals: "shipped" } }', 'OR: [{ status: { equals: "shipped" } }]'],
    ['AND', 'AND: { status: { equals: "shipped" } }', 'AND: [{ status: { equals: "shipped" } }]'],
    [
      'OR with several conditions',
      'OR: { status: { equals: "shipped" }, id: { equals: 2 } }',
      'OR: [{ status: { equals: "shipped" }, id: { equals: 2 } }]',
    ],
    [
      'nested AND and OR',
      'AND: { OR: { status: { equals: "shipped" } } }',
      'AND: [{ OR: [{ status: { equals: "shipped" } }] }]',
    ],
  ])('takes one object in %s of the where of a cube as a list of one', (_name, where, whereWithList) => {
    const getQuery = (value: string) => getJsonQueryFromGraphQLQuery(
      `{ cube { orders(where: { ${value} }) { count } } }`,
      metaConfig
    );

    expect(getQuery(whereWithList).filters).toHaveLength(1);
    expect(getQuery(where)).toEqual(getQuery(whereWithList));
  });

  it('accepts a query wrapped in an array', () => {
    expect(getJsonQueryFromGraphQLQuery(['query { cube { orders { count } } }'], metaConfig)).toEqual({
      measures: ['Orders.count'],
    });
  });
});

describe('parseDocument', () => {
  // 160 accounted bytes per character: 12K characters stay under the 2 MB entry limit.
  const largeQuery = (id: number) => `{ cube { orders { ${'count '.repeat(2000)} } } } # ${id}`;

  afterEach(() => {
    jest.useRealTimers();
  });

  it('reuses the parsed document of a repeated query', () => {
    const query = '{ cube { orders { count } } } # reuse';

    expect(parseDocument(query)).toBe(parseDocument(query));
  });

  it('does not cache a query above the entry size limit', () => {
    const query = `{ cube { orders { ${'count '.repeat(3000)} } } }`;

    expect(parseDocument(query)).not.toBe(parseDocument(query));
  });

  it('evicts the least recently used documents past the total size limit', () => {
    const first = parseDocument(largeQuery(0));
    expect(parseDocument(largeQuery(0))).toBe(first);

    for (let id = 1; id <= 20; id++) {
      parseDocument(largeQuery(id));
    }

    expect(parseDocument(largeQuery(20))).toBe(parseDocument(largeQuery(20)));
    expect(parseDocument(largeQuery(0))).not.toBe(first);
  });

  it('expires a document an hour after its last use', () => {
    jest.useFakeTimers();

    // lru-cache reads time from the `performance` object it saw at load, and fake
    // timers install a new one, so only a copy loaded now follows the fake clock.
    let parseWithFakeClock = parseDocument;
    jest.isolateModules(() => {
      // eslint-disable-next-line global-require
      parseWithFakeClock = require('../src/graphql').parseDocument;
    });

    // The fake clock starts at 0, which lru-cache reads as an entry without a TTL.
    jest.advanceTimersByTime(1);

    const query = '{ cube { orders { count } } }';
    const document = parseWithFakeClock(query);

    jest.advanceTimersByTime(59 * 60 * 1000);
    expect(parseWithFakeClock(query)).toBe(document);

    jest.advanceTimersByTime(59 * 60 * 1000);
    expect(parseWithFakeClock(query)).toBe(document);

    jest.advanceTimersByTime(61 * 60 * 1000);
    expect(parseWithFakeClock(query)).not.toBe(document);
  });
});
