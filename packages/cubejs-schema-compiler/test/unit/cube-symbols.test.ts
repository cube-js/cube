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
      // eslint-disable-next-line no-new-func
      expect(cubeSymbols.funcArguments(new Function('CUBE', 'orders', 'return ``'))).toEqual(['CUBE', 'orders']);
      // eslint-disable-next-line no-new-func
      expect(cubeSymbols.funcArguments(new Function('return ``'))).toEqual([]);
    });

    it('reads the arguments from the start of the source only', () => {
      const cubeSymbols = new CubeSymbols();
      const withSource = (source: string) => {
        const fn = () => '';
        fn.toString = () => source;
        return fn;
      };

      expect(cubeSymbols.funcArguments(withSource('CUBE => CUBE.id'))).toEqual(['CUBE']);
      expect(cubeSymbols.funcArguments(withSource('async (CUBE, orders) => 1'))).toEqual(['CUBE', 'orders']);
      expect(cubeSymbols.funcArguments(withSource('function sql(CUBE, orders) { return 1; }'))).toEqual(['CUBE', 'orders']);
      expect(cubeSymbols.funcArguments(withSource('function (CUBE) { return [1].map((x) => x); }'))).toEqual(['CUBE']);
      expect(cubeSymbols.funcArguments(withSource('() => [1].map((x) => x)'))).toEqual([]);
      expect(cubeSymbols.funcArguments(withSource('(CUBE) => [1].map(x => x)'))).toEqual(['CUBE']);
      expect(() => cubeSymbols.funcArguments(withSource('sql() { return [1].map((x) => x); }')))
        .toThrow(/Can't match args/);
    });

    it('matches a pathological source in linear time', () => {
      const cubeSymbols = new CubeSymbols();
      const fn = () => '';
      fn.toString = () => '(a'.repeat(200000);

      const startedAt = Date.now();
      expect(() => cubeSymbols.funcArguments(fn)).toThrow(/Can't match args/);
      expect(Date.now() - startedAt).toBeLessThan(1000);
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
