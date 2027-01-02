/* globals jest, describe, test, expect, beforeEach, afterEach */

import os from 'os';
import path from 'path';
import fs from 'fs-extra';
import dotenv from '@cubejs-backend/dotenv';
import type { Application, Request, Response } from 'express';

import { DevServer } from '../../src/core/DevServer';
import type { CubejsServerCore } from '../../src/core/server';
import type { ServerCoreInitializedOptions } from '../../src/core/types';

type Handler = (req: Partial<Request>, res: Partial<Response>) => Promise<void>;

function initRoutes() {
  const routes: Record<string, Handler> = {};
  const record = (method: string) => (route: unknown, handler: Handler) => {
    if (typeof route === 'string') {
      routes[`${method} ${route}`] = handler;
    }
  };
  const app = { get: record('GET'), post: record('POST'), use: (): void => undefined } as unknown as Application;
  const cubejsServer = { event: jest.fn(), resetInstanceState: jest.fn() } as unknown as CubejsServerCore;

  new DevServer(cubejsServer, {
    externalDbTypeFn: () => 'cubestore',
    isReadyForQueryProcessing: () => true,
  }).initDevEnv(app, { apiSecret: 'test-secret' } as ServerCoreInitializedOptions);

  return routes;
}

describe('DevServer /playground/env', () => {
  const envBackup = { ...process.env };
  let projectDir: string;

  beforeEach(() => {
    projectDir = fs.mkdtempSync(path.join(os.tmpdir(), 'dev-server-env-'));
    jest.spyOn(process, 'cwd').mockReturnValue(projectDir);
    jest.spyOn(console, 'log').mockImplementation(() => undefined);
    delete process.env.CUBEJS_SCHEMA_PATH;
  });

  afterEach(() => {
    jest.restoreAllMocks();

    // Restore in place: `getEnv` keeps a reference to the original `process.env` object
    for (const key of Object.keys(process.env)) {
      if (!(key in envBackup)) {
        delete process.env[key];
      }
    }
    Object.assign(process.env, envBackup);
    fs.removeSync(projectDir);
  });

  async function saveConnection(variables: Record<string, string>) {
    const handler = initRoutes()['POST /playground/env'];
    const res = { status: jest.fn().mockReturnThis(), json: jest.fn() };

    await handler({ body: { variables } }, res as unknown as Response);

    expect(res.status).toHaveBeenCalledWith(200);

    return dotenv.parse(fs.readFileSync(path.join(projectDir, '.env')));
  }

  test('writes only the connection variables and the ones dev mode needs', async () => {
    const env = await saveConnection({
      CUBEJS_DB_TYPE: 'postgres',
      CUBEJS_DB_HOST: 'localhost',
    });

    expect(env).toEqual({
      CUBEJS_DB_TYPE: 'postgres',
      CUBEJS_DB_HOST: 'localhost',
      CUBEJS_API_SECRET: 'test-secret',
      CUBEJS_DEV_MODE: 'true',
      CUBEJS_SCHEMA_PATH: 'model',
    });
  });

  test('keeps the data model path from an existing .env', async () => {
    fs.writeFileSync(path.join(projectDir, '.env'), 'CUBEJS_SCHEMA_PATH=schema\n');

    const env = await saveConnection({ CUBEJS_DB_TYPE: 'postgres' });

    expect(env.CUBEJS_SCHEMA_PATH).toEqual('schema');
  });

  test('leaves pre-aggregation defaults set in the environment untouched', async () => {
    process.env.CUBEJS_EXTERNAL_DEFAULT = 'false';
    process.env.CUBEJS_SCHEDULED_REFRESH_DEFAULT = 'false';

    await saveConnection({ CUBEJS_DB_TYPE: 'postgres' });

    expect(process.env.CUBEJS_EXTERNAL_DEFAULT).toEqual('false');
    expect(process.env.CUBEJS_SCHEDULED_REFRESH_DEFAULT).toEqual('false');
  });
});

describe('DevServer /playground/test-connection', () => {
  const envBackup = { ...process.env };

  beforeEach(() => {
    jest.spyOn(console, 'log').mockImplementation(() => undefined);
  });

  afterEach(() => {
    jest.restoreAllMocks();

    // Restore in place: `getEnv` keeps a reference to the original `process.env` object
    for (const key of Object.keys(process.env)) {
      if (!(key in envBackup)) {
        delete process.env[key];
      }
    }
    Object.assign(process.env, envBackup);
  });

  test('restores the environment when driver creation fails', async () => {
    process.env.CUBEJS_DB_HOST = 'original-host';
    delete process.env.CUBEJS_DB_TYPE;
    delete process.env.CUBEJS_DB_NAME;

    const handler = initRoutes()['POST /playground/test-connection'];
    const res = { status: jest.fn().mockReturnThis(), json: jest.fn() };

    await handler({
      body: {
        variables: {
          CUBEJS_DB_TYPE: 'not-a-driver',
          CUBEJS_DB_HOST: 'request-host',
          CUBEJS_DB_NAME: 'request-db',
        },
      },
    }, res as unknown as Response);

    expect(res.status).toHaveBeenCalledWith(400);
    expect(process.env.CUBEJS_DB_HOST).toEqual('original-host');
    expect(process.env.CUBEJS_DB_TYPE).toBeUndefined();
    expect(process.env.CUBEJS_DB_NAME).toBeUndefined();
  });
});
