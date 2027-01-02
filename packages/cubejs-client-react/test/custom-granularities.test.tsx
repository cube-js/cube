import React, { act } from 'react';
import { createRoot } from 'react-dom/client';
import type { Root } from 'react-dom/client';
import cube, { Meta } from '@cubejs-client/core';
import type { CubeTimeDimensionGranularity } from '@cubejs-client/core';

import { QueryBuilder } from '../src';
import type { QueryBuilderRenderProps } from '../src';

(globalThis as typeof globalThis & { IS_REACT_ACT_ENVIRONMENT: boolean })
  .IS_REACT_ACT_ENVIRONMENT = true;

const BUILT_IN = [undefined, 'second', 'minute', 'hour', 'day', 'week', 'month', 'quarter', 'year'];

describe('QueryBuilder granularities of timeDimensions', () => {
  let root: Root;

  beforeEach(() => {
    root = createRoot(document.createElement('div'));
  });

  afterEach(() => {
    act(() => root.unmount());
  });

  async function renderGranularities(granularities?: CubeTimeDimensionGranularity[]) {
    const meta = new Meta({
      cubes: [{
        name: 'Orders',
        title: 'Orders',
        measures: [],
        dimensions: [{
          name: 'Orders.createdAt',
          title: 'Created at',
          shortTitle: 'Created at',
          type: 'time',
          suggestFilterValues: true,
          ...(granularities ? { granularities } : {}),
        }],
        segments: [],
        folders: [],
        nestedFolders: [],
        hierarchies: [],
      }],
    });
    const cubeApi = Object.assign(cube('token', { apiUrl: 'http://localhost/cubejs-api/v1' }), {
      meta: async () => meta,
    });

    let renderProps!: QueryBuilderRenderProps;
    await act(async () => {
      root.render(
        <QueryBuilder
          cubeApi={cubeApi}
          wrapWithQueryRenderer={false}
          disableHeuristics
          defaultQuery={{ timeDimensions: [{ dimension: 'Orders.createdAt', granularity: 'day' }] }}
          render={(props) => {
            renderProps = props;
            return null;
          }}
        />
      );
    });

    return renderProps.timeDimensions[0].dimension.granularities;
  }

  it('lists the custom granularities of the dimension after the built-in ones', async () => {
    const granularities = await renderGranularities([{ name: 'fiscal_year', title: 'Fiscal Year' }]);

    expect(granularities.map(({ name }) => name)).toEqual([...BUILT_IN, 'fiscal_year']);
    expect(granularities[granularities.length - 1].title).toBe('Fiscal Year');
  });

  it('lists an overridden built-in granularity once', async () => {
    const granularities = await renderGranularities([
      { name: 'month', title: 'Retail Month' },
      { name: 'fiscal_year', title: 'Fiscal Year' },
    ]);

    expect(granularities.map(({ name }) => name)).toEqual([...BUILT_IN, 'fiscal_year']);
  });

  it('lists the built-in granularities of a dimension without custom ones', async () => {
    const granularities = await renderGranularities();

    expect(granularities.map(({ name }) => name)).toEqual(BUILT_IN);
  });
});
