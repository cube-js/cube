import { areQueriesEqual } from '@cubejs-client/core';
import type { DeeplyReadonly, Query } from '@cubejs-client/core';
import { equals } from 'ramda';

type QueryInput = DeeplyReadonly<Query> | DeeplyReadonly<Query[]> | null | undefined;

function isQueryArray(query: QueryInput): query is DeeplyReadonly<Query[]> {
  return Array.isArray(query);
}

/**
 * Compares the queries of two renders. Unlike `equals`, it tells apart
 * `order` objects whose keys only differ in sequence, which sets the sort priority.
 */
export function isSameQuery(prev: QueryInput, next: QueryInput): boolean {
  if (isQueryArray(prev) && isQueryArray(next)) {
    return prev.length === next.length
      && prev.every((query, index) => areQueriesEqual(query, next[index]));
  }

  return areQueriesEqual(prev as DeeplyReadonly<Query> | null, next as DeeplyReadonly<Query> | null);
}

/**
 * Same as `isSameQuery`, for the `queries` prop.
 */
export function areSameQueries(
  prev: { [key: string]: Query } | null | undefined,
  next: { [key: string]: Query } | null | undefined
): boolean {
  return equals(prev, next)
    && Object.keys(next || {}).every((name) => areQueriesEqual(prev![name], next![name]));
}

/**
 * The keys of the `order` of each query, for a dependency list that is compared
 * with `equals`, which ignores their sequence inside the query.
 */
export function orderKeys(query: QueryInput): string[][] {
  return (isQueryArray(query) ? query : [query]).map((item) => Object.keys(item?.order || {}));
}

export function removeEmpty<T>(obj: T): T {
  if (Array.isArray(obj) || typeof obj !== 'object') {
    return obj;
  }

  return Object.fromEntries(
    Object.entries(obj as Record<string, unknown>)
      .filter(([, v]) => v != null)
      .map(([k, v]) => {
        if (Array.isArray(v)) {
          return [k, v.map(removeEmpty)];
        }

        return [k, typeof v === 'object' ? removeEmpty(v) : v];
      })
  ) as T;
}
