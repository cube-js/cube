import { getFixtures } from './getFixtures';
import { RetailCalendar } from '../dataset';

export function getInsertQueries(type: string, suf?: string): string[] {
  const { cast, tables } = getFixtures(type);
  return cast.INSERT_ROWS ? [RetailCalendar.insert(cast, tables.retailcalendar, suf)] : [];
}
