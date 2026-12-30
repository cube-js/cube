// Shares the transpiler threads between the compiles of a test file. Otherwise each compile starts its
// own, and every thread spends about 0.4 s of CPU loading Babel.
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
