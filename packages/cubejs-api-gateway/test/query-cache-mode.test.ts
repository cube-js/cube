// eslint-disable-next-line import/no-extraneous-dependencies
import express from 'express';
// eslint-disable-next-line import/no-extraneous-dependencies
import request from 'supertest';
import { testLogger, CacheMode } from '@cubejs-backend/shared';

import { ApiGateway, ApiGatewayOptions } from '../src';
import { SubscriptionServer } from '../src/ws/subscription-server';
import { LocalSubscriptionStore } from '../src/ws/local-subscription-store';
import { compilerApi, AdapterApiMock, DataSourceStorageMock } from './mocks';
import { generateAuthToken } from './utils';

// The GraphQL endpoint caches its schema on the compiler API, which the shared mock lacks.
const compilerApiWithGraphQL = async (...args: unknown[]) => ({
  ...(await compilerApi(...args)),
  getGraphQLSchema: () => undefined,
  setGraphQLSchema: () => undefined,
});

const createGateway = (options: Partial<ApiGatewayOptions> = {}) => {
  const adapterApi = new AdapterApiMock();
  const executeQuery = jest.spyOn(adapterApi, 'executeQuery');
  const gateway = new ApiGateway('secret', compilerApiWithGraphQL, async () => adapterApi, testLogger, {
    standalone: true,
    dataSourceStorage: new DataSourceStorageMock(),
    basePath: '/cubejs-api',
    refreshScheduler: {},
    ...options,
  });

  const cacheModes = () => executeQuery.mock.calls.map(([q]: any[]) => q.cacheMode);

  return { gateway, cacheModes };
};

describe('cache mode in the query object', () => {
  const measures = ['Foo.bar'];

  // [case, query, outer `cache`, expected cache mode]
  const cases: [string, Record<string, unknown>, CacheMode | undefined, CacheMode][] = [
    ['query.cache alone', { measures, cache: 'must-revalidate' }, undefined, 'must-revalidate'],
    ['query.cacheMode alone', { measures, cacheMode: 'no-cache' }, undefined, 'no-cache'],
    ['query.cache over query.cacheMode', { measures, cache: 'must-revalidate', cacheMode: 'no-cache' }, undefined, 'must-revalidate'],
    ['outer cache over query.cache', { measures, cache: 'must-revalidate' }, 'no-cache', 'no-cache'],
    ['outer cache over query.cacheMode', { measures, cacheMode: 'must-revalidate' }, 'no-cache', 'no-cache'],
    ['neither', { measures }, undefined, 'stale-if-slow'],
  ];

  describe('REST /v1/load', () => {
    const app = (gateway: ApiGateway) => {
      const result = express();
      result.use(express.json());
      gateway.initApp(result);
      return result;
    };

    test.each(cases)('GET: %s', async (_case, query, cache, expected) => {
      const { gateway, cacheModes } = createGateway();

      await request(app(gateway))
        .get('/cubejs-api/v1/load')
        .query({ query: JSON.stringify(query), ...(cache && { cache }) })
        .set('Authorization', generateAuthToken())
        .expect(200);

      expect(cacheModes()).toEqual([expected]);
    });

    test.each(cases)('POST: %s', async (_case, query, cache, expected) => {
      const { gateway, cacheModes } = createGateway();

      await request(app(gateway))
        .post('/cubejs-api/v1/load')
        .set('Content-type', 'application/json')
        .set('Authorization', generateAuthToken())
        .send({ query, ...(cache && { cache }) })
        .expect(200);

      expect(cacheModes()).toEqual([expected]);
    });
  });

  describe('GraphQL', () => {
    test.each([
      ['the cache argument', '(cache: "no-cache")', 'no-cache'],
      ['no cache argument', '', 'stale-if-slow'],
    ])('applies %s', async (_case, args, expected) => {
      const { gateway, cacheModes } = createGateway();
      const app = express();
      app.use(express.json());
      gateway.initApp(app);

      const res = await request(app)
        .post('/cubejs-api/graphql')
        .set('Content-type', 'application/json')
        .set('Authorization', generateAuthToken())
        .send({ query: `query { cube${args} { foo { bar } } }` })
        .expect(200);

      expect(res.body.errors).toBeUndefined();
      expect(cacheModes()).toEqual([expected]);
    });
  });

  describe('with queryRewrite', () => {
    const load = async (queryRewrite: ApiGatewayOptions['queryRewrite'], query: Record<string, unknown>) => {
      const { gateway, cacheModes } = createGateway({ queryRewrite });
      const res = jest.fn();

      await gateway.load({
        query,
        context: { securityContext: {}, requestId: 'test-req' },
        res,
      });

      expect(res.mock.calls[0][0]).not.toHaveProperty('error');
      return cacheModes();
    };

    test('keeps the cache modes of requests apart when queryRewrite returns a shared query object', async () => {
      const shared = { measures };
      const queryRewrite = async () => shared;

      expect(await load(queryRewrite, { measures, cache: 'no-cache' })).toEqual(['no-cache']);
      expect(await load(queryRewrite, { measures })).toEqual(['stale-if-slow']);
    });

    test('keeps query.cache when queryRewrite changes the query in place', async () => {
      const queryRewrite = async (q) => {
        q.limit = 10;
        return q;
      };

      expect(await load(queryRewrite, { measures, cache: 'no-cache' })).toEqual(['no-cache']);
    });

    test('keeps query.cache when queryRewrite returns a new query object', async () => {
      const queryRewrite = async (q) => ({ measures: q.measures });

      expect(await load(queryRewrite, { measures, cache: 'no-cache' })).toEqual(['no-cache']);
    });

    test('applies the cache that queryRewrite sets', async () => {
      const queryRewrite = async (q) => ({ ...q, cache: 'must-revalidate' });

      expect(await load(queryRewrite, { measures, cache: 'no-cache' })).toEqual(['must-revalidate']);
    });
  });

  describe('WebSocket subscribe', () => {
    const connectionId = 'conn-1';

    test.each([
      ['query.cache', { measures, cache: 'no-cache' }, 'no-cache'],
      ['query.cacheMode', { measures, cacheMode: 'must-revalidate' }, 'must-revalidate'],
      ['neither', { measures }, 'stale-if-slow'],
    ])('applies %s to the first load and to every replayed tick', async (_case, query, expected) => {
      const { gateway, cacheModes } = createGateway();
      const sent: any[] = [];
      const server = new SubscriptionServer(
        gateway,
        async (_connectionId, message) => {
          sent.push(message);
        },
        new LocalSubscriptionStore(),
        async () => ({ accepted: true }),
      );
      const send = (message: unknown) => server.processMessage(connectionId, JSON.stringify(message));

      await send({ authorization: generateAuthToken() });
      await send({ messageId: '1', method: 'subscribe', params: { query } });
      await server.processSubscriptions();
      await server.processSubscriptions();

      expect(sent.filter((m) => m.message?.error)).toEqual([]);
      expect(cacheModes()).toEqual([expected, expected, expected]);
    });
  });
});
