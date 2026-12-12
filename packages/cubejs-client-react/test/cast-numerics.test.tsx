import React, { act } from 'react';
import { createRoot } from 'react-dom/client';
import type { Root } from 'react-dom/client';
import cube from '@cubejs-client/core';
import type { ITransport } from '@cubejs-client/core';

import CubeProvider from '../src/CubeProvider';
import { useCubeQuery } from '../src/hooks/cube-query';
import type { CubeProviderOptions, UseCubeQueryInternalResult } from '../src/types';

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

// Answers every request with the same load response. `unsubscribe` makes a
// subscription wait for the next push instead of polling on a timer.
function createTransport(): ITransport<Response> {
  return {
    authorization: 'token',
    request: () => ({
      subscribe: async (callback) => callback(
        { status: 200, text: async () => JSON.stringify(loadResponse) } as Response,
        () => new Promise(() => undefined)
      ),
      unsubscribe: async () => undefined,
    }),
  };
}

type Case = {
  name: string;
  client?: boolean;
  provider?: boolean;
  hook?: boolean | number;
  expected: unknown;
};

const cases: Case[] = [
  { name: 'nothing set', expected: '12.5' },
  { name: 'the client', client: true, expected: 12.5 },
  { name: 'the provider', provider: true, expected: 12.5 },
  { name: 'the hook', hook: true, expected: 12.5 },
  { name: 'the provider over the client', client: true, provider: false, expected: '12.5' },
  { name: 'the hook over the client', client: true, hook: false, expected: '12.5' },
  { name: 'the hook over the provider', provider: false, hook: true, expected: 12.5 },
  { name: 'the hook over the provider and the client', client: true, provider: true, hook: false, expected: '12.5' },
  // A value that isn't a boolean, possible from untyped code, falls through
  { name: 'the provider when the hook is 0', provider: true, hook: 0, expected: 12.5 },
];

describe('useCubeQuery castNumerics', () => {
  let container: HTMLDivElement;
  let root: Root;
  let hookResult: UseCubeQueryInternalResult;

  function TestComponent({ hook, subscribe }: { hook?: boolean | number; subscribe: boolean }) {
    hookResult = useCubeQuery(query, {
      subscribe,
      ...(hook === undefined ? {} : { castNumerics: hook as boolean }),
    });

    return null;
  }

  beforeEach(() => {
    container = document.createElement('div');
    root = createRoot(container);
  });

  afterEach(() => {
    act(() => root.unmount());
  });

  describe.each([false, true])('with subscribe: %s', (subscribe) => {
    it.each(cases)('takes the value from $name', async ({ client, provider, hook, expected }) => {
      const cubeApi = cube('token', {
        apiUrl: 'http://localhost:4000/cubejs-api/v1',
        transport: createTransport(),
        ...(client === undefined ? {} : { castNumerics: client }),
      });
      const providerOptions: CubeProviderOptions = provider === undefined ? {} : { castNumerics: provider };

      await act(async () => {
        root.render(
          <CubeProvider cubeApi={cubeApi} options={providerOptions}>
            <TestComponent hook={hook} subscribe={subscribe} />
          </CubeProvider>
        );
      });

      expect(hookResult.error).toBeNull();
      expect(hookResult.resultSet?.rawData()).toEqual([{ 'Orders.amount': expected }]);
    });
  });
});
