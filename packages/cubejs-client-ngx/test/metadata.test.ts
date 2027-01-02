import { BehaviorSubject, of, Subject } from 'rxjs';

import { CubeClient, CubeConfig } from '../src/client';
import { QueryBuilderService } from '../src/query-builder/query-builder.service';
import { createMeta, metaResponse } from './meta-fixture';

const flush = () => new Promise((resolve) => setTimeout(resolve, 0));

/** Holds every metadata request until the test answers it. */
class ManualTransport {
  public readonly requests: { respond: () => Promise<unknown>; fail: (message: string) => Promise<unknown> }[] = [];

  public request() {
    return {
      subscribe: (callback: any) => new Promise((resolve) => {
        const reply = (status: number, body: unknown) => {
          resolve(callback({ status, text: async () => JSON.stringify(body) }, () => undefined));

          return flush();
        };

        this.requests.push({
          respond: () => reply(200, metaResponse),
          fail: (message) => reply(403, { error: message }),
        });
      }),
    };
  }
}

describe('QueryBuilderService metadata', () => {
  let consoleError: jest.SpyInstance;
  let transport: ManualTransport;
  let config: CubeConfig;
  let service: QueryBuilderService;
  let loaded: string[];

  beforeEach(() => {
    consoleError = jest.spyOn(console, 'error').mockImplementation(() => undefined);
    transport = new ManualTransport();
    config = { token: 'token', options: { transport } as unknown as CubeConfig['options'] };
    service = new QueryBuilderService();
    loaded = [];
    service.query.then(() => loaded.push('query'));
    service.builderMeta.then(() => loaded.push('builderMeta'));
  });

  afterEach(() => {
    service.ngOnDestroy();
    consoleError.mockRestore();
  });

  const expectLoaded = async () => {
    await flush();
    expect(loaded.sort()).toEqual(['builderMeta', 'query']);
    expect(service.metaError.getValue()).toBeNull();
    expect((await service.builderMeta).measures.map(({ name }) => name)).toEqual([
      'Orders.count',
      'Orders.totalAmount',
    ]);
  };

  test('loads once a config that arrives after setCubeClient does', async () => {
    const config$ = new Subject<CubeConfig>();
    service.setCubeClient(new CubeClient(config$));
    await flush();

    expect(transport.requests).toHaveLength(0);
    expect(service.metaError.getValue()).toBeNull();

    config$.next(config);
    await flush();
    await transport.requests[0].respond();

    await expectLoaded();
  });

  test('a client without a config clears the error of the one before it', async () => {
    service.setCubeClient(new CubeClient(config));
    await flush();
    await transport.requests[0].fail('Invalid token');

    service.setCubeClient(new CubeClient(new Subject<CubeConfig>()));

    expect(service.metaError.getValue()).toBeNull();
  });

  test('metaError holds the error of a failed request', async () => {
    service.setCubeClient(new CubeClient(config));
    await flush();
    await transport.requests[0].fail('Invalid token');

    const error = service.metaError.getValue();
    expect(error).toBeInstanceOf(Error);
    expect(error?.message).toBe('Invalid token');
    expect(consoleError).toHaveBeenCalledWith(error);
    expect(service.state.getValue()).not.toHaveProperty('metaError');
    expect(loaded).toEqual([]);
  });

  test('metaError holds an error that the client throws', () => {
    const client = new CubeClient(config);
    const error = new Error('Cannot create CubeApi instance');
    jest.spyOn(client, 'meta').mockImplementation(() => {
      throw error;
    });

    service.setCubeClient(client);

    expect(service.metaError.getValue()).toBe(error);
  });

  test('loads with a client stub that has only meta', async () => {
    service.setCubeClient({ meta: () => of(createMeta()) } as unknown as CubeClient);

    await expectLoaded();
  });

  test('the next config retries a failed request', async () => {
    const config$ = new BehaviorSubject(config);
    service.setCubeClient(new CubeClient(config$));
    await flush();
    await transport.requests[0].fail('Invalid token');

    config$.next({ ...config, token: 'next-token' });
    expect(service.metaError.getValue()).toBeNull();
    await flush();
    await transport.requests[1].respond();

    await expectLoaded();
  });

  test('a later setCubeClient retries a failed request', async () => {
    const client = new CubeClient(config);
    service.setCubeClient(client);
    await flush();
    await transport.requests[0].fail('Invalid token');

    service.setCubeClient(client);
    expect(service.metaError.getValue()).toBeNull();
    await flush();
    await transport.requests[1].respond();

    await expectLoaded();
  });

  test('a config that arrives after the metadata does not load it again', async () => {
    const config$ = new BehaviorSubject(config);
    service.setCubeClient(new CubeClient(config$));
    await flush();
    await transport.requests[0].respond();

    config$.next({ ...config, token: 'next-token' });
    await flush();

    expect(transport.requests).toHaveLength(1);
  });

  test('the late error of a replaced client is dropped', async () => {
    const replaced = new ManualTransport();
    service.setCubeClient(new CubeClient({ ...config, options: { transport: replaced } as unknown as CubeConfig['options'] }));
    service.setCubeClient(new CubeClient(config));
    await flush();
    await transport.requests[0].respond();

    await replaced.requests[0].fail('Invalid token');

    await expectLoaded();
  });

  test('a destroyed service does not retry', async () => {
    const config$ = new BehaviorSubject(config);
    service.setCubeClient(new CubeClient(config$));
    await flush();
    await transport.requests[0].fail('Invalid token');

    service.ngOnDestroy();
    config$.next({ ...config, token: 'next-token' });
    await flush();

    expect(transport.requests).toHaveLength(1);
  });
});
