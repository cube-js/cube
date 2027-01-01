import React, { act } from 'react';
import { createRoot } from 'react-dom/client';
import type { Root } from 'react-dom/client';
import cube from '@cubejs-client/core';
import type { ITransport, ResultSet } from '@cubejs-client/core';

import CubeProvider from '../src/CubeProvider';
import QueryRenderer from '../src/QueryRenderer';
import QueryRendererWithTotals from '../src/QueryRendererWithTotals';
import QueryBuilder from '../src/QueryBuilder';
import type { CubeProviderOptions } from '../src/types';

(globalThis as typeof globalThis & { IS_REACT_ACT_ENVIRONMENT: boolean })
  .IS_REACT_ACT_ENVIRONMENT = true;

const query = { measures: ['Orders.amount'] };

const loadResponse = {
  queryType: 'regularQuery',
  results: [{
    query,
    data: [{ 'Orders.amount': '12.5' }],
    annotation: {
      measures: { 'Orders.amount': { title: 'Orders Amount', shortTitle: 'Amount', type: 'number' } },
      dimensions: {},
      segments: {},
      timeDimensions: {},
    },
  }],
};

const metaResponse = {
  cubes: [{
    name: 'Orders',
    title: 'Orders',
    type: 'cube',
    measures: [{ name: 'Orders.amount', title: 'Orders Amount', shortTitle: 'Amount', type: 'number' }],
    dimensions: [],
    segments: [],
  }],
};

// Answers `meta` with one cube and every other request with the load response
function createTransport(): ITransport<Response> {
  return {
    authorization: 'token',
    request: (method) => ({
      subscribe: async (callback) => callback(
        {
          status: 200,
          text: async () => JSON.stringify(method === 'meta' ? metaResponse : loadResponse),
        } as Response,
        () => new Promise(() => undefined)
      ),
      unsubscribe: async () => undefined,
    }),
  };
}

type Case = {
  name: string;
  client?: boolean;
  provider?: boolean | number;
  expected: unknown;
};

const cases: Case[] = [
  { name: 'nothing set', expected: '12.5' },
  { name: 'the client', client: true, expected: 12.5 },
  { name: 'the provider', provider: true, expected: 12.5 },
  { name: 'the provider over the client', client: true, provider: false, expected: '12.5' },
  { name: 'the provider set to true over the client', client: false, provider: true, expected: 12.5 },
  // A value that isn't a boolean, possible from untyped code, falls through
  { name: 'the client when the provider is 1', client: false, provider: 1, expected: '12.5' },
];

// With `queries`, the render prop gets the result sets keyed by query name
const main = (resultSet: ResultSet | null) => (resultSet as unknown as Record<string, ResultSet> | null)?.main;

type Render = (onResultSet: (resultSet: ResultSet | null | undefined, error: unknown) => void) => React.ReactElement;

// Each entry renders one component and reports the result set it gets for `Orders.amount`
const components: [string, Render][] = [
  ['QueryRenderer with query', (report) => (
    <QueryRenderer
      query={query}
      render={({ resultSet, error }) => {
        report(resultSet, error);
        return null;
      }}
    />
  )],
  ['QueryRenderer with queries', (report) => (
    <QueryRenderer
      query={null as never}
      queries={{ main: query }}
      render={({ resultSet, error }) => {
        report(main(resultSet), error);
        return null;
      }}
    />
  )],
  ['QueryRendererWithTotals', (report) => (
    <QueryRendererWithTotals
      query={query}
      render={({ resultSet, error }) => {
        report(main(resultSet), error);
        return null;
      }}
    />
  )],
  ['QueryBuilder', (report) => (
    <QueryBuilder
      query={query}
      render={({ resultSet, error }) => {
        report(resultSet, error);
        return null;
      }}
    />
  )],
];

describe('QueryRenderer castNumerics', () => {
  let container: HTMLDivElement;
  let root: Root;

  beforeEach(() => {
    container = document.createElement('div');
    root = createRoot(container);
  });

  afterEach(() => {
    act(() => root.unmount());
  });

  describe.each(components)('%s', (_, renderComponent) => {
    it.each(cases)('takes the value from $name', async ({ client, provider, expected }) => {
      const cubeApi = cube('token', {
        apiUrl: 'http://localhost:4000/cubejs-api/v1',
        transport: createTransport(),
        ...(client === undefined ? {} : { castNumerics: client }),
      });
      const providerOptions = (provider === undefined ? {} : { castNumerics: provider }) as CubeProviderOptions;

      let resultSet: ResultSet | null | undefined;
      let error: unknown;

      await act(async () => {
        root.render(
          <CubeProvider cubeApi={cubeApi} options={providerOptions}>
            {renderComponent((r, e) => {
              resultSet = r;
              error = e;
            })}
          </CubeProvider>
        );
      });

      expect(error).toBeFalsy();
      expect(resultSet?.rawData()).toEqual([{ 'Orders.amount': expected }]);
    });
  });

  it('takes the value from the client without a provider', async () => {
    const cubeApi = cube('token', {
      apiUrl: 'http://localhost:4000/cubejs-api/v1',
      transport: createTransport(),
      castNumerics: true,
    });

    let resultSet: ResultSet | null = null;
    let error: unknown;

    await act(async () => {
      root.render(
        <QueryRenderer
          cubeApi={cubeApi}
          query={query}
          render={(props) => {
            ({ resultSet, error } = props);
            return null;
          }}
        />
      );
    });

    expect(error).toBeFalsy();
    expect((resultSet as ResultSet | null)?.rawData()).toEqual([{ 'Orders.amount': 12.5 }]);
  });
});
