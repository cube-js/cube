import babel from '@rollup/plugin-babel';
import resolve from '@rollup/plugin-node-resolve';
import commonjs from '@rollup/plugin-commonjs';
import peerDepsExternal from 'rollup-plugin-peer-deps-external';
import json from '@rollup/plugin-json';

// Keep rollup 2 semantics for CommonJS consumers: always mark named-export bundles with
// `__esModule` (rollup 3+ only does it when there is a default export) and keep the
// `'default' in x` check on external default imports (rollup 3+ uses `require(x)` as-is).
const cjsCompat = { esModule: true, interop: 'compat' };

const bundle = (
  name,
  globalName,
  { globals = {}, ...baseConfig },
  umdConfig
) => {
  const baseUmdConfig = {
    ...(umdConfig || baseConfig),
    plugins: [
      commonjs({
        extensions: ['.js'],
      }),
      resolve({
        extensions: ['.ts', '.tsx', '.js', '.jsx', '.json'],
        mainFields: ['browser', 'module', 'main'],
        resolveOnly: [/^\.\.?/],
      }),
      babel({
        extensions: ['.js', '.jsx', '.ts', '.tsx'],
        exclude: ['node_modules/**', /\/core-js\//],
        babelHelpers: 'bundled',
        presets: [
          '@babel/preset-react',
          '@babel/preset-typescript',
          [
            '@babel/preset-env',
            {
              shippedProposals: true,
              useBuiltIns: 'usage',
              corejs: 3,
            },
          ],
        ],
      }),
    ],
  };

  // Will be built with typescript
  const skipEsModule = name === 'cubejs-client-core';

  // Packages with "type": "module" need a .cjs extension so Node treats the
  // CJS bundle as CommonJS regardless of the package's module type.
  const cjsExtension = name === 'cubejs-client-core' ? 'cjs' : 'cjs.js';

  const config = [
    // browser-friendly UMD build
    {
      ...baseUmdConfig,
      output: [
        {
          file: `packages/${name}/dist/${name}.umd.js`,
          format: 'umd',
          ...cjsCompat,
          name: globalName,
          exports: 'auto',
          sourcemap: true,
        },
      ],
    },

    {
      ...baseConfig,
      plugins: [
        json(),
        resolve({
          extensions: ['.mjs', '.js', '.jsx', '.ts', '.tsx', '.json'],
          resolveOnly: [/^\.\.?/],
        }),
        commonjs(),
        peerDepsExternal(),
        babel({
          extensions: ['.js', '.jsx', '.ts', '.tsx'],
          exclude: 'node_modules/**',
          babelHelpers: 'bundled',
          presets: [
            '@babel/preset-react',
            '@babel/preset-typescript',
            [
              '@babel/preset-env',
              {
                shippedProposals: true,
                useBuiltIns: 'usage',
                corejs: 3,
              },
            ],
          ],
        }),
      ],
      output: [
        {
          file: `packages/${name}/dist/${name}.${cjsExtension}`,
          format: 'cjs',
          ...cjsCompat,
          sourcemap: true,
        },
      ],
    },
  ];

  if (!skipEsModule) {
    // ES module (for bundlers) build.
    config.push({
      ...baseConfig,
      plugins: [
        resolve({
          extensions: ['.mjs', '.js', '.jsx', '.ts', '.tsx', '.json'],
          resolveOnly: [/^\.\.?/],
        }),
        commonjs(),
        peerDepsExternal(),
        babel({
          extensions: ['.js', '.jsx', '.ts', '.tsx'],
          exclude: 'node_modules/**',
          presets: ['@babel/preset-react', '@babel/preset-typescript'],
        }),
      ],
      output: [
        {
          file: `packages/${name}/dist/${name}.esm.js`,
          format: 'es',
          sourcemap: true,
          globals,
        },
      ],
    });
  }

  return config;
};

export default bundle(
  'cubejs-client-core',
  'cubejs',
  {
    input: 'packages/cubejs-client-core/src/index.ts',
  },
  {
    input: 'packages/cubejs-client-core/src/index.umd.ts',
  }
)
  .concat(
    bundle('cubejs-client-ws-transport', 'CubejsWebSocketTransport', {
      input: 'packages/cubejs-client-ws-transport/src/index.ts',
    })
  )
  .concat(
    bundle('cubejs-client-react', 'cubejsReact', {
      input: 'packages/cubejs-client-react/src/index.ts',
      external: ['react', 'prop-types'],
    })
  )
  .concat(
    bundle('cubejs-client-vue3', 'cubejsVue3', {
      input: 'packages/cubejs-client-vue3/src/index.js',
      external: ['vue'],
      globals: {
        vue: 'Vue',
      },
    })
  )
  .concat([
    {
      input: 'packages/cubejs-client-core/src/format.ts',
      plugins: [
        json(),
        resolve({
          extensions: ['.mjs', '.js', '.jsx', '.ts', '.tsx', '.json'],
          resolveOnly: [/^\.\.?/, /^d3-format/, /^d3-time-format/, /^d3-time/, /^d3-array/, /^internmap/],
        }),
        commonjs(),
        babel({
          extensions: ['.js', '.jsx', '.ts', '.tsx'],
          exclude: 'node_modules/**',
          babelHelpers: 'bundled',
          presets: [
            '@babel/preset-typescript',
            [
              '@babel/preset-env',
              {
                shippedProposals: true,
                useBuiltIns: 'usage',
                corejs: 3,
              },
            ],
          ],
        }),
      ],
      output: [
        {
          file: 'packages/cubejs-client-core/dist/format.cjs',
          format: 'cjs',
          ...cjsCompat,
          exports: 'named',
          sourcemap: true,
        },
      ],
    },
  ]);
