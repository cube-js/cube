import { areQueriesEqual } from '@cubejs-client/core';
import type { Query } from '@cubejs-client/core';
import { equals } from 'ramda';

/**
 * Compares the `query` props of two renders. Unlike `equals`, it tells apart
 * `order` objects whose keys only differ in sequence, which sets the sort priority.
 */
export function isSameQuery(
  prev: Query | Query[] | null | undefined,
  next: Query | Query[] | null | undefined
): boolean {
  if (Array.isArray(prev) && Array.isArray(next)) {
    return prev.length === next.length
      && prev.every((query, index) => areQueriesEqual(query, next[index]));
  }

  return areQueriesEqual(prev as Query | null, next as Query | null);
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
