import { defineConfig } from 'vite';
import react from '@vitejs/plugin-react';
import environmentPlugin from 'vite-plugin-environment';

// https://vitejs.dev/config/
export default defineConfig({
  base: '/vizard/',
  build: {
    outDir: 'build',
    target: ['chrome104', 'safari14', 'firefox103'],
    rolldownOptions: {
      output: {
        codeSplitting: {
          groups: [
            {
              name: 'react',
              test: /node_modules[\\/](react|react-dom|scheduler)[\\/]/,
              tags: ['$initial'],
            },
            {
              name: 'other',
              test: /node_modules[\\/]styled-components[\\/]/,
              tags: ['$initial'],
            },
            {
              name: 'icons',
              test: /node_modules[\\/]@ant-design[\\/]icons[\\/]/,
              tags: ['$initial'],
            },
            {
              name: 'uikit',
              test: /node_modules[\\/]@cube-dev[\\/]ui-kit[\\/]/,
              tags: ['$initial'],
            },
            {
              name: 'monaco',
              test: /node_modules[\\/]monaco-editor[\\/]/,
              tags: ['$initial'],
            },
          ],
        },
      },
    },
  },
  plugins: [
    react(),
    environmentPlugin(
      {
        SC_DISABLE_SPEEDY: 'false',
        NODE_ENV: process.env.NODE_ENV,
      },
      { loadEnvFiles: true }
    ),
    {
      name: 'configure-response-headers',
      configureServer: (server) => {
        server.middlewares.use((req, res, next) => {
          res.setHeader('Cross-Origin-Embedder-Policy', 'require-corp');
          res.setHeader('Cross-Origin-Opener-Policy', 'same-origin');
          next();
        });
      },
      configurePreviewServer: (server) => {
        server.middlewares.use((req, res, next) => {
          res.setHeader('Cross-Origin-Embedder-Policy', 'require-corp');
          res.setHeader('Cross-Origin-Opener-Policy', 'same-origin');
          next();
        });
      },
    },
  ],
});
