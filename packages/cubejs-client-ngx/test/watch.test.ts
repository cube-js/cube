import { TestBed } from '@angular/core/testing';
import { Subject } from 'rxjs';
import { ResultSet } from '@cubejs-client/core';

import { CubeClient } from '../src/client';
import { CubeClientModule } from '../src/module';

const loadResponse = (measure: string) => ({
  queryType: 'regularQuery',
  results: [
    {
      query: { measures: [measure] },
      data: [{ [measure]: '1' }],
      annotation: {
        measures: { [measure]: { title: measure, type: 'number' } },
        dimensions: {},
        segments: {},
        timeDimensions: {},
      },
    },
  ],
});

const flush = () => new Promise((resolve) => setTimeout(resolve, 0));

type PendingRequest = {
  measure: string;
  respond: () => Promise<unknown>;
  fail: () => Promise<unknown>;
  /** Answers "Continue wait", so the client polls again with a new request. */
  wait: () => Promise<unknown>;
};

/**
 * Holds every request until the test answers it, so the test decides the
 * order in which loads finish.
 */
class ManualTransport {
  public readonly requests: PendingRequest[] = [];

  public request(_method: string, params: any) {
    const measure = params.query.measures[0];

    const subscribe = (callback: any) => new Promise((resolve) => {
      // Resolves after the client has handled the response.
      const reply = (status: number, body: any) => {
        resolve(callback({ status, text: async () => JSON.stringify(body) }, () => subscribe(callback)));

        return flush();
      };

      this.requests.push({
        measure,
        respond: () => reply(200, loadResponse(measure)),
        fail: () => reply(400, { error: `${measure} failed` }),
        wait: () => reply(200, { error: 'Continue wait' }),
      });
    });

    return { subscribe };
  }

  /** The latest request for the measure. */
  public pending(measure: string): PendingRequest {
    const request = this.requests.filter((r) => r.measure === measure).pop();

    if (!request) {
      throw new Error(`No request for ${measure}`);
    }

    return request;
  }

  public count(measure: string): number {
    return this.requests.filter((r) => r.measure === measure).length;
  }
}

describe('CubeClient.watch', () => {
  let transport: ManualTransport;
  let client: CubeClient;
  let query$: Subject<any>;
  let events: string[];

  const record = {
    next: (resultSet: ResultSet<any>) => events.push(`next ${resultSet.loadResponse.results[0].query.measures[0]}`),
    error: (error: Error) => events.push(`error ${error.message}`),
    complete: () => events.push('complete'),
  };

  beforeEach(() => {
    transport = new ManualTransport();
    TestBed.configureTestingModule({
      imports: [CubeClientModule.forRoot({ token: 'token', options: { transport } })],
    });
    client = TestBed.inject(CubeClient);
    query$ = new Subject<any>();
    events = [];
  });

  afterEach(() => {
    TestBed.resetTestingModule();
  });

  test('emits only the latest query result when an earlier load finishes last', async () => {
    client.watch(query$).subscribe(record);

    query$.next({ measures: ['Slow.count'] });
    query$.next({ measures: ['Fast.count'] });
    await flush();

    await transport.pending('Fast.count').respond();
    await transport.pending('Slow.count').respond();

    expect(events).toEqual(['next Fast.count']);
  });

  test('emits a result per query when each load finishes before the next query', async () => {
    client.watch(query$).subscribe(record);

    query$.next({ measures: ['First.count'] });
    await flush();
    await transport.pending('First.count').respond();

    query$.next({ measures: ['Second.count'] });
    await flush();
    await transport.pending('Second.count').respond();

    expect(events).toEqual(['next First.count', 'next Second.count']);
  });

  test('a failed load ends the stream and stops loading later queries', async () => {
    client.watch(query$).subscribe(record);

    query$.next({ measures: ['Bad.count'] });
    await flush();
    await transport.pending('Bad.count').fail();

    query$.next({ measures: ['Next.count'] });
    await flush();

    expect(events).toEqual(['error Bad.count failed']);
    expect(transport.requests.map((r) => r.measure)).toEqual(['Bad.count']);
    expect(query$.observed).toBe(false);
  });

  test('a failed load of a superseded query is dropped', async () => {
    client.watch(query$).subscribe(record);

    query$.next({ measures: ['Bad.count'] });
    query$.next({ measures: ['Good.count'] });
    await flush();

    await transport.pending('Bad.count').fail();
    await transport.pending('Good.count').respond();

    expect(events).toEqual(['next Good.count']);
  });

  test('unsubscribing drops the load in flight and stops watching the queries', async () => {
    const subscription = client.watch(query$).subscribe(record);

    query$.next({ measures: ['Pending.count'] });
    await flush();
    subscription.unsubscribe();

    await transport.pending('Pending.count').respond();

    expect(events).toEqual([]);
    expect(query$.observed).toBe(false);
  });

  test('an error from the queries reaches the subscriber', () => {
    client.watch(query$).subscribe(record);

    query$.error(new Error('query source failed'));

    expect(events).toEqual(['error query source failed']);
  });

  test('completes once the queries complete and the last load finishes', async () => {
    client.watch(query$).subscribe(record);

    query$.next({ measures: ['Last.count'] });
    query$.complete();
    await flush();

    expect(events).toEqual([]);

    await transport.pending('Last.count').respond();

    expect(events).toEqual(['next Last.count', 'complete']);
  });

  test('a superseded load stops polling for its result', async () => {
    client.watch(query$).subscribe(record);

    query$.next({ measures: ['Slow.count'] });
    await flush();
    await transport.pending('Slow.count').wait();
    expect(transport.count('Slow.count')).toBe(2);

    query$.next({ measures: ['Fast.count'] });
    await flush();
    await transport.pending('Slow.count').wait();
    await transport.pending('Fast.count').respond();

    expect(transport.count('Slow.count')).toBe(2);
    expect(events).toEqual(['next Fast.count']);
  });

  test('unsubscribing stops polling for the load in flight', async () => {
    const subscription = client.watch(query$).subscribe(record);

    query$.next({ measures: ['Pending.count'] });
    await flush();
    subscription.unsubscribe();
    await transport.pending('Pending.count').wait();

    expect(transport.count('Pending.count')).toBe(1);
  });

  test('unsubscribing stops polling for the load in flight with a custom mutexKey', async () => {
    const subscription = client.watch(query$, { mutexKey: 'custom' }).subscribe(record);

    query$.next({ measures: ['Pending.count'] });
    await flush();
    subscription.unsubscribe();
    await transport.pending('Pending.count').wait();

    expect(transport.count('Pending.count')).toBe(1);
  });

  test('a superseded load stops polling with a mutexObj from the options', async () => {
    const mutexObj = {};
    client.watch(query$, { mutexObj }).subscribe(record);

    query$.next({ measures: ['Slow.count'] });
    query$.next({ measures: ['Fast.count'] });
    await flush();
    await transport.pending('Slow.count').wait();
    await transport.pending('Fast.count').respond();

    expect(transport.count('Slow.count')).toBe(1);
    expect(events).toEqual(['next Fast.count']);
  });

  test('stops polling on unsubscribe when the options set the mutex fields to undefined', async () => {
    const subscription = client.watch(query$, { mutexObj: undefined, mutexKey: undefined }).subscribe(record);

    query$.next({ measures: ['Pending.count'] });
    await flush();
    subscription.unsubscribe();
    await transport.pending('Pending.count').wait();

    expect(transport.count('Pending.count')).toBe(1);
  });

  test('accepts any object with a subscribe method as the queries', async () => {
    client.watch({ subscribe: (observer: any) => query$.subscribe(observer) }).subscribe(record);

    query$.next({ measures: ['Orders.count'] });
    await flush();
    await transport.pending('Orders.count').respond();

    expect(events).toEqual(['next Orders.count']);
  });

  test('passes the options to load', async () => {
    const results: ResultSet<any>[] = [];
    client.watch(query$, { castNumerics: true }).subscribe((resultSet) => results.push(resultSet));

    query$.next({ measures: ['Orders.count'] });
    await flush();
    await transport.pending('Orders.count').respond();

    expect(results[0].rawData()).toEqual([{ 'Orders.count': 1 }]);
  });
});

describe('CubeClient.watch before the config emits', () => {
  afterEach(() => {
    TestBed.resetTestingModule();
  });

  test('ends with an error', () => {
    TestBed.configureTestingModule({
      imports: [CubeClientModule.forRoot(new Subject<any>())],
    });
    const client = TestBed.inject(CubeClient);
    const query$ = new Subject<any>();
    const errors: string[] = [];

    client.watch(query$).subscribe({ error: (error) => errors.push(error.message) });
    query$.next({ measures: ['Orders.count'] });

    expect(errors).toEqual([expect.stringContaining('config observable has not emitted yet')]);
    expect(query$.observed).toBe(false);
  });
});
