import { testLogger, CacheMode } from '@cubejs-backend/shared';

import { ApiGateway } from '../../src';
import type { SQLServer } from '../../src/sql-server';
import { SubscriptionServer } from '../../src/ws/subscription-server';
import { LocalSubscriptionStore } from '../../src/ws/local-subscription-store';
import { compilerApi, AdapterApiMock, DataSourceStorageMock } from '../mocks';
import { generateAuthToken } from '../utils';

class TestApiGateway extends ApiGateway {
  // The SQL server needs the native binary, which subscribe() doesn't touch.
  protected createSQLServerInstance(): SQLServer {
    return {} as unknown as SQLServer;
  }
}

const createGateway = () => {
  const adapterApi = new AdapterApiMock();
  const executeQuery = jest.spyOn(adapterApi, 'executeQuery');
  const gateway = new TestApiGateway('secret', compilerApi, async () => adapterApi, testLogger, {
    standalone: true,
    dataSourceStorage: new DataSourceStorageMock(),
    basePath: '/cubejs-api',
    refreshScheduler: {},
  });

  const cacheModes = () => executeQuery.mock.calls.map(([q]: any[]) => q.cacheMode);

  return { gateway, cacheModes };
};

describe('ApiGateway.subscribe cache mode', () => {
  const cases: [string, Record<string, unknown>, CacheMode | undefined, CacheMode][] = [
    ['cacheMode alone', { measures: ['Foo.bar'] }, 'no-cache', 'no-cache'],
    ['cacheMode over query.cache', { measures: ['Foo.bar'], cache: 'must-revalidate' }, 'no-cache', 'no-cache'],
    ['neither', { measures: ['Foo.bar'] }, undefined, 'stale-if-slow'],
  ];

  describe.each([
    ['with a subscribe callback', true],
    ['without a subscribe callback', false],
  ])('%s', (_name, withCallback) => {
    test.each(cases)('%s', async (_case, query, cacheMode, expected) => {
      const { gateway, cacheModes } = createGateway();
      const res = jest.fn();

      await gateway.subscribe({
        query,
        cacheMode,
        context: { securityContext: {}, requestId: 'test-req' },
        res,
        subscribe: withCallback ? async () => undefined : undefined,
        subscriptionState: async () => undefined,
        queryType: 'multi',
        apiType: 'ws',
      });

      expect(res).toHaveBeenCalledTimes(1);
      expect(res.mock.calls[0][0]).not.toHaveProperty('error');
      expect(cacheModes()).toEqual([expected]);
    });
  });
});

describe('WebSocket subscribe cache mode', () => {
  const connectionId = 'conn-1';

  const createServer = () => {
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

    return { server, sent, cacheModes };
  };

  const send = (server: SubscriptionServer, message: unknown) => server.processMessage(connectionId, JSON.stringify(message));

  test('applies params.cache to the first load and to every replayed tick', async () => {
    const { server, sent, cacheModes } = createServer();

    await send(server, { authorization: generateAuthToken() });
    await send(server, {
      messageId: '1',
      method: 'subscribe',
      params: { query: { measures: ['Foo.bar'] }, cache: 'no-cache' },
    });
    await server.processSubscriptions();
    await server.processSubscriptions();

    expect(sent.filter((m) => m.message?.error)).toEqual([]);
    expect(cacheModes()).toEqual(['no-cache', 'no-cache', 'no-cache']);
  });

  test('falls back to stale-if-slow without params.cache', async () => {
    const { server, cacheModes } = createServer();

    await send(server, { authorization: generateAuthToken() });
    await send(server, {
      messageId: '1',
      method: 'subscribe',
      params: { query: { measures: ['Foo.bar'] } },
    });
    await server.processSubscriptions();

    expect(cacheModes()).toEqual(['stale-if-slow', 'stale-if-slow']);
  });

  test('rejects an invalid params.cache, as load does', async () => {
    const { server, sent, cacheModes } = createServer();

    await send(server, { authorization: generateAuthToken() });
    await send(server, {
      messageId: '1',
      method: 'subscribe',
      params: { query: { measures: ['Foo.bar'] }, cache: 'foo' },
    });

    expect(cacheModes()).toEqual([]);
    expect(sent.find((m) => m.messageId === '1')?.message?.error).toMatch(/Invalid query format/);
  });
});
