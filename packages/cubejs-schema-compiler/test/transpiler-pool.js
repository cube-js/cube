// Jest setup (setupFilesAfterEnv) for packages whose tests compile many small data models.
//
// PlainDataSchemaCompiler starts a pool of worker threads for each compile, and every thread spends
// about 0.4 s of CPU loading Babel. Here the compiles of a test file share the threads, which are
// terminated when the file ends. transpiler-pool-worker.js still gives each compile a new state.
//
// Tests of the pool itself opt out with `jest.unmock('workerpool')`.
const mockWorker = require.resolve('./transpiler-pool-worker');
const mockPools = new Map();
let mockLastPoolId = 0;

jest.mock('workerpool', () => {
  const actual = jest.requireActual('workerpool');

  return {
    ...actual,
    pool: (script, options) => {
      const key = JSON.stringify([script, options]);
      if (!mockPools.has(key)) {
        mockPools.set(key, actual.pool(mockWorker, options));
      }
      const pool = mockPools.get(key);
      const id = ++mockLastPoolId;

      return {
        maxWorkers: pool.maxWorkers,
        exec: (method, params) => pool.exec('runTranspiler', [script, id, method, params]),
        terminate: () => Promise.resolve(),
      };
    },
  };
});

afterAll(async () => {
  const pools = [...mockPools.values()];
  mockPools.clear();
  await Promise.all(pools.map((pool) => pool.terminate(true)));
});
