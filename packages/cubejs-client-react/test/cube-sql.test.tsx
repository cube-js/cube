import React, { act } from 'react';
import { createRoot } from 'react-dom/client';
import type { Root } from 'react-dom/client';
import { SqlQuery } from '@cubejs-client/core';
import type { CubeApi, DryRunResponse, Query } from '@cubejs-client/core';

import { useCubeSql } from '../src/hooks/cube-sql';
import type { UseCubeSqlResult } from '../src/types';

(globalThis as typeof globalThis & { IS_REACT_ACT_ENVIRONMENT: boolean })
  .IS_REACT_ACT_ENVIRONMENT = true;

describe('useCubeSql', () => {
  let root: Root;
  let lastSql: string | null;
  const query: Query = { measures: ['orders.count'] };

  function TestComponent({ cubeApi }: { cubeApi: CubeApi }) {
    const { response, isLoading } = useCubeSql(query, { cubeApi });

    lastSql = isLoading || !response ? null : response.sql();
    return null;
  }

  beforeEach(() => {
    lastSql = null;
    root = createRoot(document.createElement('div'));
  });

  afterEach(() => {
    act(() => root.unmount());
  });

  // `tsc` checks these assignments in `yarn test:types`; Jest only sees the constants
  it('declares response as an SqlQuery', () => {
    type Result = ReturnType<typeof useCubeSql>;
    type Response = Result['response'];
    const isUseCubeSqlResult: Result extends UseCubeSqlResult ? true : false = true;
    const isAny: 0 extends 1 & Response ? true : false = false;
    const isSqlQuery: Response extends SqlQuery ? true : false = true;
    const isDryRunResponse: Response extends DryRunResponse ? true : false = false;

    expect([isUseCubeSqlResult, isAny, isSqlQuery, isDryRunResponse]).toEqual([true, false, true, false]);
  });

  it('resolves with an SqlQuery', async () => {
    const sqlQuery = new SqlQuery({
      sql: {
        sql: ['SELECT count(*) FROM orders', []],
        aliasNameToMember: {},
        cacheKeyQueries: [],
        dataSource: 'default',
        external: false,
        preAggregations: [],
        rollupMatchResults: [],
      },
    });
    const sql = jest.fn(async () => sqlQuery);
    const cubeApi = { sql } as unknown as CubeApi;

    await act(async () => {
      root.render(<TestComponent cubeApi={cubeApi} />);
    });

    expect(sql).toHaveBeenCalledTimes(1);
    expect(sql).toHaveBeenCalledWith(query, expect.objectContaining({ mutexKey: 'sql' }));
    expect(lastSql).toBe('SELECT count(*) FROM orders');
  });
});
