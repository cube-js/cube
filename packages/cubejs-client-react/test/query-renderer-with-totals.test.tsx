import React, { act } from 'react';
import { createRoot } from 'react-dom/client';
import type { Root } from 'react-dom/client';
import cube from '@cubejs-client/core';
import type { Query } from '@cubejs-client/core';

import QueryRendererWithTotals from '../src/QueryRendererWithTotals';

(globalThis as typeof globalThis & { IS_REACT_ACT_ENVIRONMENT: boolean })
  .IS_REACT_ACT_ENVIRONMENT = true;

describe('QueryRendererWithTotals', () => {
  let root: Root;

  beforeEach(() => {
    root = createRoot(document.createElement('div'));
  });

  afterEach(() => {
    act(() => root.unmount());
  });

  async function loadedQueries(query: Query): Promise<Query[]> {
    const cubeApi = cube('token', { apiUrl: 'http://localhost/cubejs-api/v1' });
    const load = jest.spyOn(cubeApi, 'load').mockReturnValue(new Promise(() => {}));

    await act(async () => {
      root.render(<QueryRendererWithTotals query={query} cubeApi={cubeApi} render={() => null} />);
    });

    return load.mock.calls.map(([q]) => q as Query);
  }

  it('drops the granularity from the time dimensions of the totals query', async () => {
    const query: Query = {
      measures: ['orders.count'],
      dimensions: ['orders.status'],
      timeDimensions: [{ dimension: 'orders.created_at', granularity: 'month', dateRange: ['2024-01-01', '2024-12-31'] }],
      filters: [{ member: 'orders.status', operator: 'set' }],
    };

    const [totals, main] = await loadedQueries(query);

    expect(totals).toStrictEqual({
      measures: ['orders.count'],
      dimensions: [],
      timeDimensions: [{ dimension: 'orders.created_at', dateRange: ['2024-01-01', '2024-12-31'] }],
      filters: [{ member: 'orders.status', operator: 'set' }],
    });
    expect(main).toStrictEqual(query);
  });

  it('keeps compareDateRange in the totals query', async () => {
    const query: Query = {
      measures: ['orders.count'],
      timeDimensions: [{
        dimension: 'orders.created_at',
        granularity: 'month',
        compareDateRange: [['2024-01-01', '2024-12-31'], ['2025-01-01', '2025-12-31']],
      }],
    };

    const [totals, main] = await loadedQueries(query);

    expect(totals).toStrictEqual({
      measures: ['orders.count'],
      dimensions: [],
      timeDimensions: [{
        dimension: 'orders.created_at',
        compareDateRange: [['2024-01-01', '2024-12-31'], ['2025-01-01', '2025-12-31']],
      }],
    });
    expect(main).toStrictEqual(query);
  });

  it('keeps a time dimension that has only a granularity, without it', async () => {
    const query: Query = {
      measures: ['orders.count'],
      timeDimensions: [{ dimension: 'orders.created_at', granularity: 'day' }],
    };

    const [totals] = await loadedQueries(query);

    expect(totals).toStrictEqual({
      measures: ['orders.count'],
      dimensions: [],
      timeDimensions: [{ dimension: 'orders.created_at' }],
    });
  });

  it('leaves a query without time dimensions as it was', async () => {
    const query: Query = { measures: ['orders.count'], dimensions: ['orders.status'] };

    const [totals, main] = await loadedQueries(query);

    expect(totals).toEqual({ measures: ['orders.count'], dimensions: [] });
    expect(main).toStrictEqual(query);
  });
});
