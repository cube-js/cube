import { getEnv } from '@cubejs-backend/shared';

/**
 * The row filter `applyRowLevelSecurity` adds: the legacy planner appends it to the query
 * filters, Tesseract gets it on its own.
 */
export const rowLevelFilterOf = (query: { filters?: any[], rowLevelFilter?: any }) => (
  getEnv('nativeSqlPlanner') ? query.rowLevelFilter : query.filters?.[query.filters.length - 1]
);
