import { prepareYamlCompiler } from './PrepareCompiler';

const compileError = () => prepareYamlCompiler(`
  cubes:
    - name: orders
      sql: "{broken"
`).compiler.compile().then(() => null, (e: Error) => e.message);

describe('Transpiler worker pool of the tests (transpiler-pool.js)', () => {
  it('reports the same error in every compile', async () => {
    const error = await compileError();

    expect(error).toBeTruthy();
    expect(await compileError()).toEqual(error);
  });
});
