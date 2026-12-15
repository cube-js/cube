import { testQueries } from '../src/tests/testQueries';

testQueries('athena', {
  includeIncrementalSchemaSuite: true,
  includeInDatabaseHLLRollingSuite: true,
});
