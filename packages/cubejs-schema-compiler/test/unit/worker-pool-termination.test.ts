import type workerpool from 'workerpool';

import { prepareJsCompiler } from './PrepareCompiler';
import * as TranspilerWorkerPool from '../../src/compiler/transpilers/TranspilerWorkerPool';

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

describe('Transpiler worker pool', () => {
  let acquired: workerpool.Pool[];
  let released: workerpool.Pool[];

  beforeEach(() => {
    acquired = [];
    released = [];
    const acquire = TranspilerWorkerPool.acquireTranspilerPool;
    const release = TranspilerWorkerPool.releaseTranspilerPool;
    jest.spyOn(TranspilerWorkerPool, 'acquireTranspilerPool').mockImplementation((maxWorkers) => {
      const pool = acquire(maxWorkers);
      acquired.push(pool);
      return pool;
    });
    jest.spyOn(TranspilerWorkerPool, 'releaseTranspilerPool').mockImplementation((pool) => {
      released.push(pool);
      release(pool);
    });
  });

  afterEach(() => jest.restoreAllMocks());

  it('is released after a successful compile', async () => {
    const { compiler } = prepareJsCompiler(`
      cube('orders', {
        sql_table: 'orders',
        measures: { count: { type: 'count' } },
      });
    `);

    await compiler.compile();

    expect(acquired).toHaveLength(1);
    expect(released).toEqual(acquired);
  });

  it('is released after a failed compile, and terminated once idle', async () => {
    const { compiler } = prepareJsCompiler(`
      asyncModule(async () => {
        throw new Error('fetch failed');
      });
    `);

    await expect(compiler.compile()).rejects.toThrow('fetch failed');

    expect(acquired).toHaveLength(1);
    expect(released).toEqual(acquired);

    const terminate = jest.spyOn(acquired[0], 'terminate');
    await sleep(TranspilerWorkerPool.TRANSPILER_POOL_IDLE_TIMEOUT_MS * 2);
    expect(terminate).toHaveBeenCalled();
  });
});
