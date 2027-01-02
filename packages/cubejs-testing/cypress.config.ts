import { defineConfig } from 'cypress';

export default defineConfig({
  chromeWebSecurity: false,
  viewportWidth: 1600,
  viewportHeight: 1400,
  projectId: 'zv1vfg',
  blockHosts: ['*.cube.dev'],
  retries: {
    runMode: 2,
    openMode: 0,
  },
  e2e: {
    // We've imported your old cypress plugins here.
    // You may want to clean this up later by importing these.
    setupNodeEvents(on, config) {
      // eslint-disable-next-line node/global-require
      return require('./cypress/plugins/index.js')(on, config);
    },
    baseUrl: 'http://localhost:3080',
    specPattern: 'cypress/e2e/**/*.{js,jsx,ts,tsx}',
    // All tests in these files are skipped or commented out, but opening each file takes several seconds.
    // Remove a file from the list when you enable a test in it.
    excludeSpecPattern: [
      'cypress/e2e/chart-renderers.spec.js',
      'cypress/e2e/rollup-designer.js',
    ],
  },
});
