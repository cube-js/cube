import workerpool from 'workerpool';

import { prepareJsCompiler } from './PrepareCompiler';

describe('Transpiler worker pool', () => {
  let terminated: boolean[];

  beforeEach(() => {
    terminated = [];
    const createPool = workerpool.pool;
    jest.spyOn(workerpool, 'pool').mockImplementation((...args: Parameters<typeof workerpool.pool>) => {
      const pool = createPool(...args);
      const index = terminated.push(false) - 1;
      const terminate = pool.terminate.bind(pool);
      pool.terminate = (...terminateArgs: Parameters<typeof pool.terminate>) => {
        terminated[index] = true;
        return terminate(...terminateArgs);
      };
      return pool;
    });
  });

  afterEach(() => {
    jest.restoreAllMocks();
  });

  it('is terminated after a successful compile', async () => {
    const { compiler } = prepareJsCompiler(`
      cube('orders', {
        sql_table: 'orders',
        measures: { count: { type: 'count' } },
      });
    `);

    await compiler.compile();

    expect(terminated).toEqual([true]);
  });

  it('is terminated after a failed compile', async () => {
    const { compiler } = prepareJsCompiler(`
      asyncModule(async () => {
        throw new Error('fetch failed');
      });
    `);

    await expect(compiler.compile()).rejects.toThrow('fetch failed');

    expect(terminated).toEqual([true]);
  });
});
