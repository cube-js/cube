/**
 * The query orchestrator replaces a `WATERMARKS` param with the group's watermark before the query runs
 */
export const WATERMARK_PARAM_PREFIX = '__cube_watermark__:';

export const watermarkParam = (refreshGroupId: string): string => `${WATERMARK_PARAM_PREFIX}${refreshGroupId}`;

/**
 * The refresh group a `WATERMARKS` param stands for, or `undefined` for any other value.
 */
export const watermarkParamGroup = (value: unknown): string | undefined => (
  typeof value === 'string' && value.startsWith(WATERMARK_PARAM_PREFIX)
    ? value.substring(WATERMARK_PARAM_PREFIX.length)
    : undefined
);

/**
 * What, with each refresh group, keys the snapshot a query that no snapshot table serves reads
 * its group's watermark from: the one its pre-aggregations would be served from.
 */
export type WatermarkScope = {
  timezone?: string,
  preAggregationsSchema: string,
};
