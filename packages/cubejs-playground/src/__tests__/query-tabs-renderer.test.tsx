import type { Query } from '@cubejs-client/core';
import { act } from 'react';
import { createRoot, Root } from 'react-dom/client';
import { MemoryRouter } from 'react-router-dom';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { ChartRendererStateProvider } from '../components/QueryTabs/ChartRendererStateProvider';
import { QueryTabsRenderer } from '../components/PlaygroundQueryBuilder/QueryBuilderContainer';

(globalThis as any).IS_REACT_ACT_ENVIRONMENT = true;

const setRollupDesignerQuery = vi.fn();
const onContainerQueryChange = vi.fn();

type QueryChangeHandler = (data: { query: Query }) => void;

// Builders register under the first measure of their tab's query
const queryChangeHandlers = new Map<string, QueryChangeHandler>();

function emitQueryChange(tabMeasure: string, query: Query) {
  const handler = queryChangeHandlers.get(tabMeasure);
  expect(handler).toBeDefined();
  act(() => handler!({ query }));
}

vi.mock('../rollup-designer', () => ({
  RollupDesignerContext: ({ children }: { children: unknown }) => children,
  useRollupDesignerContext: () => ({
    setQuery: setRollupDesignerQuery,
    toggleModal: vi.fn(),
    isLoading: false,
  }),
}));

vi.mock('../QueryBuilderV2/index', () => ({
  QueryBuilder: ({ defaultQuery, onQueryChange }: {
    defaultQuery: Query;
    onQueryChange: QueryChangeHandler;
  }) => {
    queryChangeHandlers.set(defaultQuery.measures![0], onQueryChange);
    return null;
  },
}));

vi.mock('../components/Vizard/Vizard', () => ({ default: () => null }));

// Node 25+ defines its own `localStorage` global, which stays undefined without
// --localstorage-file and hides the jsdom one, so each test gets its own
function createMemoryStorage(): Storage {
  const items = new Map<string, string>();
  return {
    get length() {
      return items.size;
    },
    key: (index) => Array.from(items.keys())[index] ?? null,
    getItem: (key) => items.get(key) ?? null,
    setItem: (key, value) => {
      items.set(key, String(value));
    },
    removeItem: (key) => {
      items.delete(key);
    },
    clear: () => items.clear(),
  };
}

const firstTabQuery: Query = { measures: ['orders.count'] };
const secondTabQuery: Query = { measures: ['line_items.count'] };
const builtQuery: Query = {
  measures: ['orders.count'],
  dimensions: ['orders.status'],
};

describe('QueryTabsRenderer', () => {
  let container: HTMLDivElement;
  let root: Root;

  beforeEach(() => {
    vi.stubGlobal('localStorage', createMemoryStorage());
    localStorage.setItem(
      'queryTabs',
      JSON.stringify({
        activeId: '1',
        tabs: [
          { id: '1', query: firstTabQuery },
          { id: '2', query: secondTabQuery },
        ],
      })
    );
    container = document.createElement('div');
    document.body.appendChild(container);
    root = createRoot(container);
  });

  afterEach(() => {
    act(() => root.unmount());
    container.remove();
    vi.unstubAllGlobals();
    setRollupDesignerQuery.mockReset();
    onContainerQueryChange.mockReset();
    queryChangeHandlers.clear();
  });

  function renderQueryTabs() {
    act(() => {
      root.render(
        <MemoryRouter>
          <ChartRendererStateProvider>
            <QueryTabsRenderer
              apiUrl="http://localhost:4000/cubejs-api/v1"
              token="token"
              securityContextToken={null}
              onSecurityContextModalOpen={() => undefined}
              onQueryChange={onContainerQueryChange}
            />
          </ChartRendererStateProvider>
        </MemoryRouter>
      );
    });
  }

  function openTab(name: string) {
    const tab = [...container.querySelectorAll('[role="tab"]')].find(
      (element) => element.textContent === name
    );
    expect(tab).toBeDefined();
    act(() => {
      tab!.dispatchEvent(new MouseEvent('click', { bubbles: true }));
    });
  }

  it('passes a query built after the tab opened to the Rollup Designer', () => {
    renderQueryTabs();

    // Opening the tab hands its saved query to the designer
    expect(setRollupDesignerQuery).toHaveBeenLastCalledWith(firstTabQuery);

    emitQueryChange('orders.count', builtQuery);

    expect(setRollupDesignerQuery).toHaveBeenLastCalledWith(builtQuery);
  });

  it('keeps changes from the builder of an inactive tab in that tab', () => {
    renderQueryTabs();
    openTab('Query 2');

    expect(setRollupDesignerQuery).toHaveBeenLastCalledWith(secondTabQuery);

    // The first tab's builder stays mounted after the switch
    emitQueryChange('orders.count', builtQuery);
    expect(setRollupDesignerQuery).toHaveBeenLastCalledWith(secondTabQuery);
    expect(onContainerQueryChange).not.toHaveBeenCalled();
    expect(JSON.parse(localStorage.getItem('queryTabs')!)).toEqual({
      activeId: '2',
      tabs: [
        { id: '1', query: builtQuery },
        { id: '2', query: secondTabQuery },
      ],
    });

    const builtOnSecondTab: Query = { ...secondTabQuery, dimensions: ['line_items.status'] };
    emitQueryChange('line_items.count', builtOnSecondTab);
    expect(setRollupDesignerQuery).toHaveBeenLastCalledWith(builtOnSecondTab);
    expect(onContainerQueryChange).toHaveBeenLastCalledWith({ query: builtOnSecondTab });
  });
});
