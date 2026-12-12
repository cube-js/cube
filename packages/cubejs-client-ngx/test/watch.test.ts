import { TestBed } from '@angular/core/testing';
import { Subject } from 'rxjs';
import { retry } from 'rxjs/operators';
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

type PendingRequest = {
  measure: string;
  respond: () => void;
  fail: () => void;
};

/**
 * Holds every load until the test responds to it, so the test decides the
 * order in which loads finish.
 */
class ManualTransport {
  public readonly requests: PendingRequest[] = [];

  public request(_method: string, params: any) {
    const query = typeof params.query === 'string' ? JSON.parse(params.query) : params.query;
    const measure = query.measures[0];

    return {
      subscribe: (callback: any) => new Promise((resolve) => {
        const reply = (status: number, body: any) => resolve(
          callback({ status, text: async () => JSON.stringify(body) }, () => undefined)
        );

        this.requests.push({
          measure,
          respond: () => reply(200, loadResponse(measure)),
          fail: () => reply(400, { error: `${measure} failed` }),
        });
      }),
    };
  }

  public pending(measure: string): PendingRequest {
    const request = this.requests.find((r) => r.measure === measure);

    if (!request) {
      throw new Error(`No request for ${measure}`);
    }

    return request;
  }
}

const flush = () => new Promise((resolve) => setTimeout(resolve, 0));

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

    transport.pending('Fast.count').respond();
    await flush();
    transport.pending('Slow.count').respond();
    await flush();

    expect(events).toEqual(['next Fast.count']);
  });

  test('emits a result per query when each load finishes before the next query', async () => {
    client.watch(query$).subscribe(record);

    query$.next({ measures: ['First.count'] });
    await flush();
    transport.pending('First.count').respond();
    await flush();

    query$.next({ measures: ['Second.count'] });
    await flush();
    transport.pending('Second.count').respond();
    await flush();

    expect(events).toEqual(['next First.count', 'next Second.count']);
  });

  test('a failed load ends the stream and stops loading later queries', async () => {
    client.watch(query$).subscribe(record);

    query$.next({ measures: ['Bad.count'] });
    await flush();
    transport.pending('Bad.count').fail();
    await flush();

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

    transport.pending('Bad.count').fail();
    await flush();
    transport.pending('Good.count').respond();
    await flush();

    expect(events).toEqual(['next Good.count']);
  });

  test('with retry, the next query after a failed load still emits', async () => {
    client.watch(query$).pipe(retry()).subscribe(record);

    query$.next({ measures: ['Bad.count'] });
    await flush();
    transport.pending('Bad.count').fail();
    await flush();

    query$.next({ measures: ['Next.count'] });
    await flush();
    transport.pending('Next.count').respond();
    await flush();

    expect(events).toEqual(['next Next.count']);
  });

  test('unsubscribing drops the load in flight and stops watching the queries', async () => {
    const subscription = client.watch(query$).subscribe(record);

    query$.next({ measures: ['Pending.count'] });
    await flush();
    subscription.unsubscribe();

    transport.pending('Pending.count').respond();
    await flush();

    expect(events).toEqual([]);
    expect(query$.observed).toBe(false);
  });

  test('an error from the queries reaches the subscriber', async () => {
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

    transport.pending('Last.count').respond();
    await flush();

    expect(events).toEqual(['next Last.count', 'complete']);
  });

  test('passes the options to load', async () => {
    const results: ResultSet<any>[] = [];
    client.watch(query$, { castNumerics: true }).subscribe((resultSet) => results.push(resultSet));

    query$.next({ measures: ['Orders.count'] });
    await flush();
    transport.pending('Orders.count').respond();
    await flush();

    expect(results[0].rawData()).toEqual([{ 'Orders.count': 1 }]);
  });
});
