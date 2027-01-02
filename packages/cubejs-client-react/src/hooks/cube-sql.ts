import type { Query, SqlQuery } from '@cubejs-client/core';

import { useCubeFetch } from './cube-fetch';
import type { UseCubeFetchOptions, UseCubeSqlResult } from '../types';

/**
 * Loads the SQL that Cube generates for a query. `response` is an `SqlQuery`:
 * call `sql()` on it for the SQL text. For a query that Cube splits into
 * several (an array of queries, `compareDateRange`), it is an array of them,
 * as with `CubeApi.sql()`, which declares a single `SqlQuery`.
 *
 * @hidden
 */
export function useCubeSql(
  query: Query | Query[],
  options: UseCubeFetchOptions = {}
): UseCubeSqlResult {
  return useCubeFetch<SqlQuery>('sql', {
    ...options,
    query
  });
}
