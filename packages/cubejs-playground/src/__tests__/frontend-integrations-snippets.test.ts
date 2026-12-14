import type { Cube } from '@cubejs-client/core';

import {
  graphqlCurl,
  initCubeApi,
  loadResultSet,
  pickSnippetQuery,
  PLACEHOLDER_MEMBER,
  reactResultSet,
  restCurl,
  toGraphQLQuery,
} from '../pages/FrontendIntegrations/snippets';
import { getPlaygroundEndpoints } from '../shared/api-endpoints';

function makeCube(cube: Partial<Cube> & Pick<Cube, 'name'>): Cube {
  return {
    title: cube.name,
    measures: [],
    dimensions: [],
    segments: [],
    folders: [],
    nestedFolders: [],
    hierarchies: [],
    type: 'cube',
    public: true,
    ...cube,
  } as Cube;
}

const member = (name: string, type: string, extra: Record<string, any> = {}) => ({
  name,
  type,
  title: name,
  shortTitle: name,
  public: true,
  ...extra,
}) as any;

describe('pickSnippetQuery', () => {
  it('falls back to the placeholder when the model is not loaded or empty', () => {
    expect(pickSnippetQuery(null)).toEqual({ measures: [PLACEHOLDER_MEMBER] });
    expect(pickSnippetQuery([])).toEqual({ measures: [PLACEHOLDER_MEMBER] });
  });

  it('picks the first measure of the first cube', () => {
    const cubes = [
      makeCube({ name: 'orders', measures: [member('orders.count', 'number'), member('orders.total', 'number')] }),
      makeCube({ name: 'users', measures: [member('users.count', 'number')] }),
    ];

    expect(pickSnippetQuery(cubes)).toEqual({ measures: ['orders.count'] });
  });

  it('prefers a view over a cube that comes first', () => {
    const cubes = [
      makeCube({ name: 'orders', measures: [member('orders.count', 'number')] }),
      makeCube({ name: 'orders_view', type: 'view', measures: [member('orders_view.count', 'number')] }),
    ];

    expect(pickSnippetQuery(cubes)).toEqual({ measures: ['orders_view.count'] });
  });

  it('skips private cubes and private members', () => {
    const cubes = [
      makeCube({ name: 'hidden', public: false, measures: [member('hidden.count', 'number')] }),
      makeCube({
        name: 'orders',
        measures: [member('orders.secret', 'number', { public: false }), member('orders.count', 'number')],
      }),
    ];

    expect(pickSnippetQuery(cubes)).toEqual({ measures: ['orders.count'] });
  });

  it('skips time members, which need a granularity in GraphQL', () => {
    const cubes = [
      makeCube({
        name: 'orders',
        measures: [member('orders.last_order_at', 'time'), member('orders.count', 'number')],
      }),
    ];

    expect(pickSnippetQuery(cubes)).toEqual({ measures: ['orders.count'] });
  });

  it('uses a non-time dimension when the model has no other measures', () => {
    const cubes = [
      makeCube({
        name: 'orders',
        measures: [member('orders.last_order_at', 'time')],
        dimensions: [member('orders.created_at', 'time'), member('orders.status', 'string')],
      }),
    ];

    expect(pickSnippetQuery(cubes)).toEqual({ dimensions: ['orders.status'] });
  });
});

describe('toGraphQLQuery', () => {
  it('builds a GraphQL document with the cube field lowercased', () => {
    expect(toGraphQLQuery({ measures: ['orders.count'] })).toBe('{ cube { orders { count } } }');
    expect(toGraphQLQuery({ measures: ['LineItems.count'] })).toBe('{ cube { lineItems { count } } }');
    expect(toGraphQLQuery({ dimensions: ['orders.status'] })).toBe('{ cube { orders { status } } }');
  });
});

describe('getPlaygroundEndpoints', () => {
  it('derives the endpoints from the page URL and base path', () => {
    expect(getPlaygroundEndpoints('http://localhost:4000/#/frontend-integrations', '/cubejs-api')).toEqual({
      apiUrl: 'http://localhost:4000/cubejs-api/v1',
      restUrl: 'http://localhost:4000/cubejs-api/v1/load',
      graphqlUrl: 'http://localhost:4000/cubejs-api/graphql',
      wsUrl: 'ws://localhost:4000/',
    });
  });

  it('follows the host, the page path, a custom base path and HTTPS', () => {
    expect(getPlaygroundEndpoints('https://cube.example.com:8443/dev/?foo=bar#/build', '/api')).toEqual({
      apiUrl: 'https://cube.example.com:8443/dev/api/v1',
      restUrl: 'https://cube.example.com:8443/dev/api/v1/load',
      graphqlUrl: 'https://cube.example.com:8443/dev/api/graphql',
      wsUrl: 'wss://cube.example.com:8443/dev/',
    });
  });
});

describe('snippets', () => {
  const { apiUrl, restUrl, graphqlUrl } = getPlaygroundEndpoints('http://localhost:4000/', '/cubejs-api');

  it('sends a REST (JSON) API query with the token', () => {
    expect(restCurl({ token: 'abc', restUrl, query: { measures: ['orders.count'] } })).toBe(`curl \\
  -H "Authorization: abc" \\
  -G \\
  --data-urlencode 'query={"measures":["orders.count"]}' \\
  http://localhost:4000/cubejs-api/v1/load`);
  });

  it('posts a GraphQL document to the GraphQL endpoint', () => {
    expect(graphqlCurl({ token: 'abc', graphqlUrl, query: { measures: ['orders.count'] } })).toBe(`curl \\
  -H "Authorization: abc" \\
  -H "Content-Type: application/json" \\
  -d '{"query":"{ cube { orders { count } } }"}' \\
  http://localhost:4000/cubejs-api/graphql`);
  });

  it('declares and uses the same client variable in the JavaScript snippets', () => {
    expect(initCubeApi({ token: 'abc', apiUrl })).toBe(`import cube from '@cubejs-client/core';
const cubeApi = cube(
  'abc',
  { apiUrl: 'http://localhost:4000/cubejs-api/v1' }
);`);
    expect(loadResultSet({ measures: ['orders.count'] })).toBe(`const resultSet = await cubeApi.load({
  "measures": [
    "orders.count"
  ]
});`);
    expect(reactResultSet({ dimensions: ['orders.status'] })).toContain(`useCubeQuery({
  "dimensions": [
    "orders.status"
  ]
});`);
  });
});
