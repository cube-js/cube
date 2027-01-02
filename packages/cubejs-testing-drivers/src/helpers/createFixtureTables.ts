import { allDone } from './allDone';
import { getCreateQueries } from './getCreateQueries';
import { getInsertQueries } from './getInsertQueries';
import { getRefreshQueries } from './getRefreshQueries';

/**
 * Creates the fixture tables and fills them. `run` executes one statement in the data source.
 */
export async function createFixtureTables(
  type: string,
  suf: string,
  run: (query: string) => Promise<unknown>
): Promise<void> {
  await allDone(getCreateQueries(type, suf).map(run));
  await allDone(getInsertQueries(type, suf).map(run));
  // CrateDB is eventually consistent: make the freshly loaded rows visible
  // before any queries run against the fixture tables.
  if (type === 'crate') {
    await allDone(getRefreshQueries(type, suf).map(run));
  }
}
