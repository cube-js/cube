import { from, Observable, of } from 'rxjs';
import { Meta } from '@cubejs-client/core';

import { CubeClient } from '../src/client';
import { QueryBuilderService } from '../src/query-builder/query-builder.service';
import { StateSubject } from '../src/query-builder/common';
import { createMeta } from './meta-fixture';

const STATE_KEYS = ['chartType', 'pivotConfig', 'query'];

function stubClient(meta: () => Observable<Meta>): CubeClient {
  return {
    meta,
    // No dry-run response, so `state` only emits for the service's own changes
    dryRun: () => of(null),
  } as unknown as CubeClient;
}

const asyncMeta = () => from(Promise.resolve(createMeta()));

async function startService(meta = asyncMeta) {
  const service = new QueryBuilderService();
  service.setCubeClient(stubClient(meta));
  await service.query;

  return service;
}

async function countEmissions(service: QueryBuilderService, change: () => unknown) {
  let count = 0;
  const subscription = service.state.subscribe(() => {
    count++;
  });
  count = 0;
  await change();
  subscription.unsubscribe();

  return count;
}

describe('QueryBuilderService', () => {
  test.each([
    ['asynchronously', asyncMeta],
    ['synchronously', () => of(createMeta())],
  ])('state carries only query, chartType and pivotConfig when meta loads %s', async (_, meta) => {
    const service = await startService(meta);

    expect(Object.keys(service.state.getValue()).sort()).toEqual(STATE_KEYS);
  });

  describe('deserialize', () => {
    const savedState = {
      query: { measures: ['Orders.count'] },
      chartType: 'bar' as const,
      pivotConfig: { x: ['Orders.status'], y: ['measures'] },
    };

    test('restores the query, the chart type and the pivot config', async () => {
      const service = await startService();

      await service.deserialize(savedState);

      expect((await service.query).asCubeQuery()).toEqual(savedState.query);
      expect(service.chartType.get()).toBe('bar');
      expect(service.pivotConfig.get()).toEqual(savedState.pivotConfig);
      expect(service.state.getValue()).toEqual(savedState);
    });

    test('restores only the keys the state has', async () => {
      const service = await startService();

      await service.deserialize({ chartType: 'table' });

      expect(service.chartType.get()).toBe('table');
      expect((await service.query).asCubeQuery()).toEqual({});
      expect(Object.keys(service.state.getValue()).sort()).toEqual(STATE_KEYS);
    });

    test.each([1, 2])('state emits once per change after %i call(s)', async (calls) => {
      const service = await startService();
      const query = await service.query;

      for (let i = 0; i < calls; i++) {
        await service.deserialize(savedState);
      }

      expect(Object.keys(service.state.getValue()).sort()).toEqual(STATE_KEYS);
      expect(await countEmissions(service, () => service.chartType.set('table'))).toBe(1);
      expect(await countEmissions(service, () => service.pivotConfig.setFillMissingDates(false))).toBe(1);
      expect(await countEmissions(service, () => query.measures.add('Orders.totalAmount'))).toBe(1);
    });

    test('state emits once for each restored key', async () => {
      const service = await startService();
      await service.deserialize(savedState);

      expect(await countEmissions(service, () => service.deserialize({ ...savedState, chartType: 'table' }))).toBe(3);
    });

    test('restores a state passed before setCubeClient', async () => {
      const service = new QueryBuilderService();
      const restored = service.deserialize(savedState);
      service.setCubeClient(stubClient(asyncMeta));
      await restored;

      expect(service.state.getValue()).toEqual(savedState);
      expect(Object.keys(service.state.getValue()).sort()).toEqual(STATE_KEYS);
      expect(await countEmissions(service, () => service.chartType.set('table'))).toBe(1);
    });

    test('ignores _query and other unknown keys', async () => {
      const service = await startService();

      await service.deserialize({
        ...savedState,
        _query: { measures: ['Orders.totalAmount'] },
        _disableHeuristics: true,
      });

      expect((await service.query).asCubeQuery()).toEqual(savedState.query);
      expect(service.state.getValue()).toEqual(savedState);
    });

    test('restores a public StateSubject of a subclass', async () => {
      class LimitedQueryBuilderService extends QueryBuilderService {
        public limit = new StateSubject(10);
      }
      const service = new LimitedQueryBuilderService();
      service.setCubeClient(stubClient(asyncMeta));
      await service.deserialize({ ...savedState, limit: 50 });

      expect(service.limit.get()).toBe(50);
      expect(service.state.getValue()).toEqual({ ...savedState, limit: 50 });
    });

    test('restores a state it saved itself', async () => {
      const service = await startService();
      await service.deserialize(savedState);

      const restored = await startService();
      await restored.deserialize(service.state.getValue());

      expect(restored.state.getValue()).toEqual(savedState);
    });
  });
});
