import { QueuePriority } from '@cubejs-backend/base-driver';
import { watermarkParamGroup } from '@cubejs-backend/shared';

import type { QueryWithParams } from './QueryCache';
import type { PreAggregationLoadCache } from './PreAggregationLoadCache';

/** A refresh group's watermark query, and the version its snapshot is kept by */
export type WatermarkQuery = { query: QueryWithParams; version: string };

/** The watermark query of each refresh group, by `cube.group` */
export type WatermarkQueries = Record<string, WatermarkQuery>;

/** The value `WATERMARKS` renders as, by `cube.group` of the refresh group */
export type WatermarkValues = Record<string, string | null>;

/**
 * The watermark a refresh group's key query result holds: the first column of its first row,
 * in the form the snapshot records it in.
 */
export const watermarkValueFromResult = (result: unknown): string | null => {
  const [row] = Array.isArray(result) ? result : [];
  const [value] = row && typeof row === 'object' ? Object.values(JSON.parse(JSON.stringify(row))) : [];
  return value === null || value === undefined ? null : `${value}`;
};

export const hasWatermarkParams = (params: unknown[] | undefined): boolean => !!params?.some(param => watermarkParamGroup(param));

/**
 * Replaces each `WATERMARKS` param with its group's watermark. A group missing from `values` is
 * an error: the query would compare data with the param's placeholder.
 */
export function replaceWatermarkParams<T extends unknown[] | undefined>(params: T, values: WatermarkValues): T {
  if (!params || !hasWatermarkParams(params)) {
    return params;
  }
  return params.map(param => {
    const groupId = watermarkParamGroup(param);
    if (groupId === undefined) {
      return param;
    }
    if (!(groupId in values)) {
      throw new Error(`No watermark of refresh group '${groupId}' to render WATERMARKS with`);
    }
    return values[groupId];
  }) as T;
}

export function replaceWatermarksInQuery<T extends QueryWithParams | undefined>(query: T, values: WatermarkValues): T {
  if (!query || !hasWatermarkParams(query[1])) {
    return query;
  }
  const [sql, params, ...rest] = query;
  return [sql, replaceWatermarkParams(params, values), ...rest] as T;
}

/**
 * Runs the watermark query of each group not in `known`. Through the load cache, so a build reads
 * the same watermark its group key, the same query, gave the table's version.
 */
export async function resolveWatermarks(
  queries: WatermarkQueries | undefined,
  loadCache: PreAggregationLoadCache,
  waitForRenew: boolean,
  priority: QueuePriority,
  known: WatermarkValues = {},
): Promise<WatermarkValues> {
  const missing = Object.entries(queries || {}).filter(([groupId]) => !(groupId in known));
  const resolved = await Promise.all(missing.map(async ([groupId, { query }]) => [
    groupId,
    watermarkValueFromResult(await loadCache.keyQueryResult(query, waitForRenew, priority)),
  ] as const));
  return { ...known, ...Object.fromEntries(resolved) };
}
