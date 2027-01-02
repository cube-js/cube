import React, { act } from 'react';
import { createRoot } from 'react-dom/client';
import type { Root } from 'react-dom/client';
import cube from '@cubejs-client/core';
import type { Query } from '@cubejs-client/core';

import QueryRendererWithTotals from '../src/QueryRendererWithTotals';

(globalThis as typeof globalThis & { IS_REACT_ACT_ENVIRONMENT: boolean })
  .IS_REACT_ACT_ENVIRONMENT = true;

describe('QueryRendererWithTotals row options', () => {
  let root: Root;

  beforeEach(() => {
    root = createRoot(document.createElement('div'));
  });

  afterEach(() => {
    act(() => root.unmount());
  });

  async function loadedQueries(query: Query): Promise<Record<string, Query>> {
    const cubeApi = cube('token', { apiUrl: 'http://localhost/cubejs-api/v1' });
    const load = jest.spyOn(cubeApi, 'load').mockReturnValue(new Promise(() => {}));

    await act(async () => {
      root.render(<QueryRendererWithTotals query={query} cubeApi={cubeApi} render={() => null} />);
    });

    expect(load).toHaveBeenCalledTimes(2);
    const [totals, main] = load.mock.calls.map(([q]) => q as Query);
    return { totals, main };
  }

  const pagedQuery = (): Query => ({
    measures: ['orders.count'],
    dimensions: ['orders.status'],
    segments: ['orders.completed'],
    filters: [{ member: 'orders.status', operator: 'set' }],
    order: { 'orders.status': 'asc' },
    limit: 2,
    offset: 2,
    total: true,
    ungrouped: true,
    timezone: 'America/Los_Angeles',
    responseFormat: 'compact',
  });

  it('leaves paging, sorting, total and ungrouped out of the totals query only', async () => {
    const { totals, main } = await loadedQueries(pagedQuery());

    expect(totals).toStrictEqual({
      measures: ['orders.count'],
      dimensions: [],
      segments: ['orders.completed'],
      filters: [{ member: 'orders.status', operator: 'set' }],
      timezone: 'America/Los_Angeles',
      responseFormat: 'compact',
      timeDimensions: undefined,
    });
    expect(main).toStrictEqual(pagedQuery());
  });
});
