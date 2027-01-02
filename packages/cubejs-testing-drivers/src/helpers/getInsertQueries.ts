import { getFixtures } from './getFixtures';
import { RetailCalendar } from '../dataset';

/**
 * Returns the queries that add the rows `getCreateQueries` left out, see `INSERT_ROWS` in Cast.
 */
export function getInsertQueries(type: string, suf?: string): string[] {
  const { cast, tables } = getFixtures(type);
  return cast.INSERT_ROWS ? [RetailCalendar.insert(cast, tables.retailcalendar, suf)] : [];
}
