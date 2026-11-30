import {
  acquireTranspilerPool,
  releaseTranspilerPool,
  TRANSPILER_POOL_IDLE_TIMEOUT_MS,
} from '../../src/compiler/transpilers/TranspilerWorkerPool';

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

describe('TranspilerWorkerPool', () => {
  it('hands a compile that starts right after another the same pool', () => {
    const first = acquireTranspilerPool(1);
    releaseTranspilerPool(first);
    const second = acquireTranspilerPool(1);
    releaseTranspilerPool(second);

    expect(second).toBe(first);
  });

  it('keeps the pool while a compile holds it', async () => {
    const held = acquireTranspilerPool(1);
    const other = acquireTranspilerPool(1);
    releaseTranspilerPool(other);
    await sleep(TRANSPILER_POOL_IDLE_TIMEOUT_MS * 2);

    const next = acquireTranspilerPool(1);
    expect(next).toBe(held);
    releaseTranspilerPool(next);
    releaseTranspilerPool(held);
  });

  it('terminates an idle pool and starts a new one for the next compile', async () => {
    const first = acquireTranspilerPool(1);
    releaseTranspilerPool(first);
    await sleep(TRANSPILER_POOL_IDLE_TIMEOUT_MS * 2);

    const second = acquireTranspilerPool(1);
    releaseTranspilerPool(second);
    expect(second).not.toBe(first);
  });
});
