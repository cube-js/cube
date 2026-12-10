import { CubeSymbols } from '../../src/compiler/CubeSymbols';

function spyOnSource(fn: Function) {
  const source = Function.prototype.toString.call(fn);
  const toString = jest.fn(() => source);
  fn.toString = toString;

  return toString;
}

describe('CubeSymbols', () => {
  describe('funcArguments', () => {
    it('parses argument names for every supported function form', () => {
      const cubeSymbols = new CubeSymbols();

      // eslint-disable-next-line @typescript-eslint/no-unused-vars
      expect(cubeSymbols.funcArguments((CUBE: any, orders: any) => '')).toEqual(['CUBE', 'orders']);
      // eslint-disable-next-line @typescript-eslint/no-unused-vars
      expect(cubeSymbols.funcArguments((CUBE: any) => '')).toEqual(['CUBE']);
      expect(cubeSymbols.funcArguments(() => '')).toEqual([]);
    });

    it('caches by function identity without reading the source again', () => {
      const cubeSymbols = new CubeSymbols();
      // eslint-disable-next-line @typescript-eslint/no-unused-vars
      const fn = (CUBE: any, orders: any) => '';
      const toString = spyOnSource(fn);

      const first = cubeSymbols.funcArguments(fn);
      const second = cubeSymbols.funcArguments(fn);

      expect(second).toBe(first);
      expect(toString).toHaveBeenCalledTimes(1);
    });

    it('caches functions without arguments', () => {
      const cubeSymbols = new CubeSymbols();
      const fn = () => '';
      const toString = spyOnSource(fn);

      cubeSymbols.funcArguments(fn);
      cubeSymbols.funcArguments(fn);

      expect(toString).toHaveBeenCalledTimes(1);
    });

    it('resolves functions with identical source independently', () => {
      const cubeSymbols = new CubeSymbols();
      // eslint-disable-next-line @typescript-eslint/no-unused-vars
      const build = () => (CUBE: any) => '';

      expect(cubeSymbols.funcArguments(build())).toEqual(['CUBE']);
      expect(cubeSymbols.funcArguments(build())).toEqual(['CUBE']);
    });

    it('drops the cache on free()', () => {
      const cubeSymbols = new CubeSymbols();
      // eslint-disable-next-line @typescript-eslint/no-unused-vars
      const fn = (CUBE: any) => '';
      const toString = spyOnSource(fn);

      cubeSymbols.funcArguments(fn);
      cubeSymbols.free();
      cubeSymbols.funcArguments(fn);

      expect(toString).toHaveBeenCalledTimes(2);
    });
  });
});
