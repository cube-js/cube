import fs from 'fs';
import { ChildProcess } from 'child_process';

import { CubeStoreHandler } from '../src/process';
import { getBinaryPath } from '../src/download';

class CubeStoreHandlerOpen extends CubeStoreHandler {
  public cubeStore: ChildProcess | null = null;
}

// https://github.com/cube-js/cube/issues/9073
// The dev-mode Cube Store wrapper detects a successful start by waiting for the
// "MySQL port open on" INFO log line. With CUBESTORE_LOG_LEVEL=error/warn that line
// is never printed, so startup times out after 4s and the process is killed.
describe('CubeStoreHandler with CUBESTORE_LOG_LEVEL above info (issue #9073)', () => {
  jest.setTimeout(60 * 1000);

  const prevLogLevel = process.env.CUBESTORE_LOG_LEVEL;

  afterEach(() => {
    if (prevLogLevel === undefined) {
      delete process.env.CUBESTORE_LOG_LEVEL;
    } else {
      process.env.CUBESTORE_LOG_LEVEL = prevLogLevel;
    }
  });

  for (const level of ['error', 'warn']) {
    it(`starts with CUBESTORE_LOG_LEVEL=${level}`, async () => {
      if (!fs.existsSync(getBinaryPath())) {
        console.log(`Cube Store binary is missing at ${getBinaryPath()}, it will be downloaded`);
      }

      process.env.CUBESTORE_LOG_LEVEL = level;

      const handler = new CubeStoreHandlerOpen({
        stdout: (v) => {
          console.log(v.toString());
        },
        stderr: (v) => {
          console.log(v.toString());
        },
        onRestart: () => {
          throw new Error('Process should not restart, while we are testing it!');
        },
      });

      try {
        await expect(handler.acquire()).resolves.toBeDefined();
      } finally {
        await handler.release(true);
      }
    });
  }
});
