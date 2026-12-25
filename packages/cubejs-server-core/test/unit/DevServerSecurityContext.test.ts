// Reproduces https://github.com/cube-js/cube/issues/8624
//
// The dev-mode Data Model "generate from tables" flow calls GET /playground/db-schema and
// POST /playground/generate-schema. DevServer hardcodes `securityContext: null` when it asks for
// the driver, so a multitenant `driverFactory` that reads the security context fails
// ("'NoneType' object is not subscriptable" in Python, TypeError in JS) even when the request
// carries a valid JWT. These tests fail on master (1.8.40).
//
// Note: a full fix also needs the Playground front end (packages/cubejs-playground,
// src/pages/Schema/SchemaPage.tsx -> playgroundFetch('playground/db-schema')) to send the
// Playground security context token; it currently sends no Authorization header.
import fs from 'fs';
import os from 'os';
import path from 'path';
import express from 'express';
import request from 'supertest';
import jwt from 'jsonwebtoken';
import { BaseDriver } from '@cubejs-backend/base-driver';
import { CubejsServerCore } from '../../src/core/server';
import type { DriverContext } from '../../src/core/types';

class MockDriver extends BaseDriver {
  public constructor(protected readonly database: string) {
    super();
  }

  public async testConnection(): Promise<void> {
    // Nothing to connect to
  }

  public async query<R = unknown>(_sql: string): Promise<R[]> {
    return [];
  }

  public async tablesSchemaV2(): Promise<any> {
    return { public: { [`orders_${this.database}`]: [{ name: 'id', type: 'integer', attributes: [] }] } };
  }
}

describe('DevServer: security context in data model generation (#8624)', () => {
  const driverFactory = jest.fn((ctx: DriverContext) => {
    // Same shape as the issue's `ctx["securityContext"]["tenant_db"]`
    const tenantDb = (ctx.securityContext as any).tenant_db;
    return new MockDriver(tenantDb);
  });

  let app: express.Express;
  let core: CubejsServerCore;
  const schemaPath = fs.mkdtempSync(path.join(os.tmpdir(), 'cube-8624-'));

  beforeAll(async () => {
    core = new CubejsServerCore(<any>{
      apiSecret: 'secret',
      devServer: true,
      schemaPath,
      scheduledRefreshTimer: false,
      cacheAndQueueDriver: 'memory',
      externalDbType: 'cubestore',
      logger: () => {}, // eslint-disable-line @typescript-eslint/no-empty-function
      contextToAppId: ({ securityContext }: any) => `APP_${securityContext?.tenant_db}`,
      contextToOrchestratorId: ({ securityContext }: any) => `ORCH_${securityContext?.tenant_db}`,
      driverFactory,
      repositoryFactory: () => ({
        localPath: () => '/mock/path',
        dataSchemaFiles: () => Promise.resolve([]),
      }),
    });
    app = express();
    app.use(express.json());
    await core.initApp(app);
  });

  afterAll(async () => {
    await core.shutdown();
    fs.rmSync(schemaPath, { recursive: true, force: true });
  });

  beforeEach(() => driverFactory.mockClear());

  const token = jwt.sign({ tenant_db: 'tenant_a' }, 'secret');

  test('GET /playground/db-schema passes the request security context to driverFactory', async () => {
    const res = await request(app)
      .get('/playground/db-schema')
      .set('Authorization', token);

    expect(driverFactory).toHaveBeenCalledWith(
      expect.objectContaining({ securityContext: expect.objectContaining({ tenant_db: 'tenant_a' }) })
    );
    expect(res.status).toBe(200);
    expect(res.body.tablesSchema).toEqual({
      public: { orders_tenant_a: [{ name: 'id', type: 'integer', attributes: [] }] },
    });
  });

  test('POST /playground/generate-schema passes the request security context to driverFactory', async () => {
    const res = await request(app)
      .post('/playground/generate-schema')
      .set('Authorization', token)
      .send({
        tables: [['public', 'orders_tenant_a']],
        format: 'yaml',
        // tablesSchema omitted on purpose so the driver is used
      });

    expect(driverFactory).toHaveBeenCalledWith(
      expect.objectContaining({ securityContext: expect.objectContaining({ tenant_db: 'tenant_a' }) })
    );
    // Body is not asserted: on success the handler writes files under schemaPath.
    expect(res.status).not.toBe(500);
  });
});
