import { BehaviorSubject, from, Subject } from 'rxjs';
import { DryRunResponse, Query as TCubeQuery } from '@cubejs-client/core';

import { CubeClient } from '../src/client';
import { Query } from '../src/query-builder/query';
import { QueryBuilderService } from '../src/query-builder/query-builder.service';
import { createMeta } from './meta-fixture';

/** Holds every dry run until the test answers it. */
class StubCubeClient {
  public readonly ready$ = new BehaviorSubject(true);

  public readonly dryRuns: { query: TCubeQuery; response: Subject<DryRunResponse> }[] = [];

  public meta() {
    return from(Promise.resolve(createMeta()));
  }

  public dryRun(query: TCubeQuery) {
    const response = new Subject<DryRunResponse>();
    this.dryRuns.push({ query, response });

    return response;
  }

  public respond(index = this.dryRuns.length - 1) {
    const { query, response } = this.dryRuns[index];
    response.next({ pivotQuery: query, queryOrder: [query.order || {}] } as unknown as DryRunResponse);
  }

  public fail(error: Error, index = this.dryRuns.length - 1) {
    this.dryRuns[index].response.error(error);
  }
}

async function start(prepare: (service: QueryBuilderService) => void = () => undefined) {
  const client = new StubCubeClient();
  const service = new QueryBuilderService();
  prepare(service);
  service.setCubeClient(client as unknown as CubeClient);
  const query: Query = await service.query;

  return { client, service, query };
}

const createdAtByDay = { dimension: 'Orders.createdAt', granularity: 'day' };

describe('QueryBuilderService heuristics', () => {
  let consoleError: jest.SpyInstance;

  beforeEach(() => {
    consoleError = jest.spyOn(console, 'error').mockImplementation(() => undefined);
  });

  afterEach(() => {
    consoleError.mockRestore();
  });

  describe('the query and the chart type', () => {
    test('the first measure adds its default time dimension, a line chart and the order', async () => {
      const { client, service, query } = await start();
      service.chartType.set('table');

      query.measures.add('Orders.count');

      const expected = {
        measures: ['Orders.count'],
        timeDimensions: [createdAtByDay],
        order: { 'Orders.createdAt': 'asc' },
      };
      expect(query.asCubeQuery()).toEqual(expected);
      expect(service.chartType.get()).toBe('line');
      expect(client.dryRuns.map((dryRun) => dryRun.query)).toEqual([expected]);

      client.respond();
      expect(service.pivotConfig.get()).toMatchObject({ x: ['Orders.createdAt.day'], y: ['measures'] });
    });

    test('the first dimension removes the granularity and sets a table', async () => {
      const { client, service, query } = await start();
      query.measures.add('Orders.count');
      client.respond();

      query.dimensions.add('Orders.status');
      client.respond();

      expect(query.asCubeQuery()).toEqual({
        measures: ['Orders.count'],
        dimensions: ['Orders.status'],
        timeDimensions: [{ dimension: 'Orders.createdAt', granularity: undefined }],
        order: { 'Orders.count': 'desc' },
      });
      expect(service.chartType.get()).toBe('table');
      expect(service.pivotConfig.get()).toMatchObject({ x: ['Orders.status'], y: ['measures'] });
    });

    test('the order survives later changes made before the dry run answers', async () => {
      const { client, query } = await start();

      query.measures.add('Orders.count');
      query.timeDimensions.add('Orders.createdAt');
      query.timeDimensions.setGranularity('Orders.createdAt', 'month');
      client.respond();

      expect(query.asCubeQuery()).toEqual({
        measures: ['Orders.count'],
        timeDimensions: [{ dimension: 'Orders.createdAt', granularity: 'month' }],
        order: { 'Orders.createdAt': 'asc' },
      });
    });

    test('a change the heuristics leave alone keeps the chart type and the pivot the app set', async () => {
      const { client, service, query } = await start();
      query.measures.add('Orders.count');
      client.respond();
      service.chartType.set('bar');
      service.pivotConfig.moveItem(0, 0, 'x', 'y');

      query.setLimit(10);
      query.measures.add('Orders.totalAmount');
      client.respond();

      expect(service.chartType.get()).toBe('bar');
      expect(service.pivotConfig.get()).toMatchObject({ x: [], y: ['Orders.createdAt.day', 'measures'] });
    });

    test('replacing the only measure puts time back on the x axis', async () => {
      const { client, service, query } = await start();
      query.measures.add('Orders.count');
      query.dimensions.add('Orders.status');
      client.respond();

      query.measures.replace('Orders.count', 'Orders.totalAmount');
      client.respond();

      expect(service.chartType.get()).toBe('line');
      expect(service.pivotConfig.get()).toMatchObject({
        x: ['Orders.createdAt.day'],
        y: ['Orders.status', 'measures'],
      });
    });

    test('removing the last dimension brings back the granularity in use before', async () => {
      const { query } = await start();
      query.measures.add('Orders.count');
      query.timeDimensions.setGranularity('Orders.createdAt', 'month');
      query.dimensions.add('Orders.status');
      query.dimensions.remove('Orders.status');

      expect(query.timeDimensions.granularity).toBe('month');

      query.measures.remove('Orders.count');
      query.measures.add('Orders.count');

      expect(query.timeDimensions.granularity).toBe('day');
    });

    test.each([true, false])('setQuery forgets the previous granularity, heuristics on: %s', async (enabled) => {
      const { service, query } = await start();
      query.measures.add('Orders.count');
      query.timeDimensions.setGranularity('Orders.createdAt', 'month');
      query.dimensions.add('Orders.status');

      if (!enabled) {
        service.disableHeuristics();
      }
      query.setQuery({ dimensions: ['Orders.status'], timeDimensions: [{ dimension: 'Orders.createdAt' }] });
      service.enableHeuristics();
      query.dimensions.remove('Orders.status');

      expect(query.timeDimensions.granularity).toBe('day');
    });

    test('setQuery and deserialize take the query as it is', async () => {
      const { client, service, query } = await start();
      const saved: TCubeQuery = {
        measures: ['Orders.count'],
        timeDimensions: [{ dimension: 'Orders.createdAt', granularity: 'month' }],
        order: { 'Orders.count': 'desc' },
      };

      query.setQuery({ measures: ['Orders.count'] });
      expect(query.asCubeQuery()).toEqual({ measures: ['Orders.count'] });

      await service.deserialize({ query: saved, chartType: 'bar' });
      expect(query.asCubeQuery()).toEqual(saved);
      expect(service.chartType.get()).toBe('bar');
      expect(client.dryRuns.pop()?.query).toEqual(saved);
    });

    test('state and asCubeQuery agree on an order that setQuery takes', async () => {
      const { service, query } = await start();
      const order: TCubeQuery['order'] = [['Orders.createdAt.month', 'asc'], ['Orders.count', 'desc']];

      query.setQuery({
        measures: ['Orders.count'],
        timeDimensions: [{ dimension: 'Orders.createdAt', granularity: 'month' }],
        order,
      });

      expect(query.asCubeQuery().order).toEqual(order);
      expect(service.state.getValue().query).toBe(query.asCubeQuery());

      query.setLimit(10);
      expect(query.asCubeQuery().order).toEqual(order);
    });

    test('order.reorder changes the priority with heuristics on', async () => {
      const { client, query } = await start();
      query.measures.set(['Orders.count', 'Orders.totalAmount']);
      query.order.set({ 'Orders.count': 'desc', 'Orders.totalAmount': 'asc' });

      query.order.reorder(0, 1);

      const expected = ['Orders.totalAmount', 'Orders.count'];
      expect(Object.keys(query.asCubeQuery().order || {})).toEqual(expected);
      expect(Object.keys(client.dryRuns.pop()?.query.order || {})).toEqual(expected);
    });
  });

  test('removing the last measure clears the time dimensions and the filters', async () => {
    const { service, query } = await start();
    query.measures.add('Orders.count');
    query.filters.add({ member: 'Orders.status', operator: 'set' });

    query.measures.remove('Orders.count');

    expect(query.asCubeQuery()).toEqual({ measures: [], timeDimensions: [], filters: [], order: {} });
    expect(service.chartType.get()).toBe('line');
  });

  test('work after setQuery(null)', async () => {
    const { query } = await start();
    query.setQuery(null as unknown as TCubeQuery);

    query.measures.add('Orders.count');

    expect(query.asCubeQuery().timeDimensions).toEqual([createdAtByDay]);
  });

  describe('dry runs', () => {
    test('one change starts one dry run, and its answer starts none', async () => {
      const { client, query } = await start();

      query.measures.add('Orders.count');
      client.respond();
      expect(client.dryRuns).toHaveLength(1);

      query.dimensions.add('Orders.status');
      client.respond();
      expect(client.dryRuns).toHaveLength(2);
    });

    test('a late answer does not undo a newer change', async () => {
      const { client, service, query } = await start();
      query.measures.add('Orders.count');
      query.order.setMemberOrder('Orders.createdAt', 'desc');
      query.dimensions.add('Orders.status');
      query.order.setMemberOrder('Orders.count', 'asc');
      const changed = query.asCubeQuery();
      client.respond();
      const pivotConfig = service.pivotConfig.get();

      client.dryRuns.slice(0, -1).forEach((_, index) => client.respond(index));

      expect(query.asCubeQuery()).toBe(changed);
      expect(changed.order).toEqual({ 'Orders.count': 'asc' });
      expect(service.pivotConfig.get()).toBe(pivotConfig);
    });

    test.each<[string, number, (query: Query) => void]>([
      ['the ordered time dimension', 1, (query) => query.timeDimensions.remove('Orders.createdAt')],
      ['the ordered measure', 3, (query) => {
        query.dimensions.add('Orders.status');
        query.measures.add('Orders.totalAmount');
        query.measures.remove('Orders.count');
      }],
    ])('removing %s emits each change once, without its order', async (_, changes, remove) => {
      const { client, service, query } = await start();
      query.measures.add('Orders.count');
      const emitted: TCubeQuery[] = [];
      query.subject.subscribe((value) => emitted.push(value));
      emitted.length = 0;
      client.dryRuns.length = 0;

      remove(query);

      expect(query.asCubeQuery().order).toEqual({});
      expect(emitted[emitted.length - 1]).toBe(query.asCubeQuery());
      expect(service.state.getValue().query).toBe(query.asCubeQuery());
      expect(emitted).toHaveLength(changes);
      expect(client.dryRuns).toHaveLength(changes);
    });

    test('an answer for a query that is now empty is dropped', async () => {
      const { client, service, query } = await start();
      query.measures.add('Orders.count');

      query.setQuery({});
      const pivotConfig = service.pivotConfig.get();
      client.respond(0);

      expect(service.pivotConfig.get()).toBe(pivotConfig);
    });

    test('replacing the client does not double the dry runs', async () => {
      const { service } = await start();
      const nextClient = new StubCubeClient();
      service.setCubeClient(nextClient as unknown as CubeClient);
      await service.deserialize({ query: { measures: ['Orders.count'] } });

      expect(nextClient.dryRuns).toHaveLength(1);
    });
  });

  describe('disableHeuristics and enableHeuristics', () => {
    test('disabled heuristics change nothing and start no dry run', async () => {
      const { client, service, query } = await start((s) => s.disableHeuristics());

      query.measures.add('Orders.count');
      query.dimensions.add('Orders.status');

      expect(query.asCubeQuery()).toEqual({ measures: ['Orders.count'], dimensions: ['Orders.status'] });
      expect(service.chartType.get()).toBe('line');
      expect(client.dryRuns).toHaveLength(0);
    });

    test('enableHeuristics brings both back after a start with heuristics off', async () => {
      const { client, service, query } = await start((s) => s.disableHeuristics());

      service.enableHeuristics();
      query.measures.add('Orders.count');

      expect(query.asCubeQuery().timeDimensions).toEqual([createdAtByDay]);
      expect(client.dryRuns).toHaveLength(1);
      client.respond();
      expect(service.pivotConfig.get()).toMatchObject({ x: ['Orders.createdAt.day'] });
    });

    test('disableHeuristics drops the answer of a dry run in flight', async () => {
      const { client, service, query } = await start();
      query.measures.add('Orders.count');

      service.disableHeuristics();
      const pivotConfig = service.pivotConfig.get();
      client.respond();

      expect(service.pivotConfig.get()).toBe(pivotConfig);
    });
  });

  describe('queryError', () => {
    const error = new Error('Orders.count not found');

    test('holds the error of a failed dry run until the next change', async () => {
      const { client, service, query } = await start();
      expect(service.queryError.getValue()).toBeNull();

      query.measures.add('Orders.count');
      client.fail(error);
      expect(service.queryError.getValue()).toBe(error);
      expect(consoleError).toHaveBeenCalledWith(error);
      expect(service.state.getValue()).not.toHaveProperty('queryError');

      query.dimensions.add('Orders.status');
      expect(service.queryError.getValue()).toBeNull();
      client.respond();
      expect(service.queryError.getValue()).toBeNull();
      expect(service.pivotConfig.get()).toMatchObject({ x: ['Orders.status'] });
    });

    test('holds an error that dryRun throws, and the next change starts a dry run', async () => {
      const { client, service, query } = await start();
      jest.spyOn(client, 'dryRun').mockImplementationOnce(() => {
        throw error;
      });

      query.measures.add('Orders.count');
      expect(service.queryError.getValue()).toBe(error);

      query.dimensions.add('Orders.status');
      expect(service.queryError.getValue()).toBeNull();
      expect(client.dryRuns).toHaveLength(1);
    });

    test('ignores the late error of an older query', async () => {
      const { client, service, query } = await start();
      query.measures.add('Orders.count');
      query.dimensions.add('Orders.status');

      client.fail(error, 0);

      expect(service.queryError.getValue()).toBeNull();
    });

    test('disableHeuristics clears it', async () => {
      const { client, service, query } = await start();
      query.measures.add('Orders.count');
      client.fail(error);

      service.disableHeuristics();

      expect(service.queryError.getValue()).toBeNull();
    });
  });
});
