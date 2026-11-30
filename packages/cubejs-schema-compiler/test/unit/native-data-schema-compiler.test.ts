import { spawnSync } from 'child_process';
import path from 'path';
import * as native from '@cubejs-backend/native';

import { PlainDataSchemaCompiler } from '../../src/compiler/PlainDataSchemaCompiler';
import { NativeDataSchemaCompiler } from '../../src/compiler/NativeDataSchemaCompiler';
import { prepareJsCompiler } from './PrepareCompiler';

// Written the way the transpilers would leave it, so an identity can stand in for the native side
const MODEL = `
  cube('orders', {
    sql: () => 'SELECT 1',
    measures: { count: { type: 'count' } },
  });
`;

describe('NativeDataSchemaCompiler', () => {
  const originalEnv = process.env.CUBEJS_TRANSPILATION_NATIVE;

  afterEach(() => {
    jest.restoreAllMocks();
    if (originalEnv === undefined) {
      delete process.env.CUBEJS_TRANSPILATION_NATIVE;
    } else {
      process.env.CUBEJS_TRANSPILATION_NATIVE = originalEnv;
    }
  });

  it('is used only with CUBEJS_TRANSPILATION_NATIVE', () => {
    process.env.CUBEJS_TRANSPILATION_NATIVE = 'false';
    expect(prepareJsCompiler(MODEL).compiler).toBeInstanceOf(PlainDataSchemaCompiler);

    process.env.CUBEJS_TRANSPILATION_NATIVE = 'true';
    expect(prepareJsCompiler(MODEL).compiler).toBeInstanceOf(NativeDataSchemaCompiler);
  });

  it('compiles through the native transpiler and releases its cache', async () => {
    process.env.CUBEJS_TRANSPILATION_NATIVE = 'true';
    const transpileJs = jest.spyOn(native, 'transpileJs').mockImplementation(
      async (requests) => requests.map((r) => ({ code: r.fileContent, errors: [], warnings: [] })) as any
    );

    const { compiler, cubeEvaluator } = prepareJsCompiler(MODEL);
    await compiler.compile();

    expect(cubeEvaluator.cubeNames()).toEqual(['orders']);

    const fileNames = transpileJs.mock.calls.flatMap(([requests]) => requests.map((r) => r.fileName));
    expect(fileNames).toContain('main.js');
    expect(fileNames[fileNames.length - 1]).toEqual('terminate.js');
  });

  it('loads neither Babel nor workerpool', () => {
    const prepareCompilerPath = path.join(__dirname, '../../src/compiler/PrepareCompiler');
    const script = `
      const { prepareCompiler } = require(${JSON.stringify(prepareCompilerPath)});
      prepareCompiler({ localPath: () => '.', dataSchemaFiles: async () => [] });
      const heavy = /node_modules\\/(@babel\\/(generator|traverse|parser|types)|workerpool)\\//;
      process.stdout.write(JSON.stringify(Object.keys(require.cache).filter((k) => heavy.test(k))));
    `;

    const res = spawnSync(process.execPath, ['-e', script], {
      env: { ...process.env, CUBEJS_TRANSPILATION_NATIVE: 'true' },
      encoding: 'utf-8',
    });

    expect(res.status).toEqual(0);
    expect(JSON.parse(res.stdout)).toEqual([]);
  });
});
