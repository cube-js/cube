// eslint-disable-next-line import/no-extraneous-dependencies
import express from 'express';
// eslint-disable-next-line import/no-extraneous-dependencies
import request from 'supertest';
import { testLogger, CacheMode } from '@cubejs-backend/shared';

import { ApiGateway } from '../src';
import { SubscriptionServer } from '../src/ws/subscription-server';
import { LocalSubscriptionStore } from '../src/ws/local-subscription-store';
import { compilerApi, AdapterApiMock, DataSourceStorageMock } from './mocks';
import { generateAuthToken } from './utils';

const createGateway = () => {
  const adapterApi = new AdapterApiMock();
  const executeQuery = jest.spyOn(adapterApi, 'executeQuery');
  const gateway = new ApiGateway('secret', compilerApi, async () => adapterApi, testLogger, {
    standalone: true,
    dataSourceStorage: new DataSourceStorageMock(),
    basePath: '/cubejs-api',
    refreshScheduler: {},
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
