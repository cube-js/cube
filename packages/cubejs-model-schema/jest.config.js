const base = require('../../jest.base.config');

/** @type {import('jest').Config} */
module.exports = {
  ...base,
  rootDir: '.',
  setupFilesAfterEnv: ['<rootDir>/../cubejs-schema-compiler/test/transpiler-pool.js'],
  snapshotResolver: '<rootDir>/test/snapshotResolver.js',
};
