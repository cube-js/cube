/* eslint-disable @typescript-eslint/no-shadow */

// eslint-disable-next-line import/no-extraneous-dependencies
import express from 'express';
// eslint-disable-next-line import/no-extraneous-dependencies
import request from 'supertest';
import jwt from 'jsonwebtoken';
import { QueryAlias, testLogger } from '@cubejs-backend/shared';
import { redactSqlLiterals } from '@cubejs-backend/native';

import * as console from 'console';
import { ApiGateway, ApiGatewayOptions, Query, QueryRequest, Request } from '../src';
import { generateAuthToken } from './utils';
import {
  preAggregationsResultFactory,
  preAggregationPartitionsResultFactory,
  preAggregationVersionEntriesResultFactory,
  compilerApi,
  RefreshSchedulerMock,
  DataSourceStorageMock,
  AdapterApiMock
} from './mocks';
import { ApiScopesTuple } from '../src/types/auth';
import { PreAggJob } from '../src/types/request';
import type { RefreshGroupDescription } from '@cubejs-backend/query-orchestrator';

// The redaction pass lives in the native module; only its plumbing is under test here.
// A Proxy rather than a spread: the module's exports are non-enumerable getters.
jest.mock('@cubejs-backend/native', () => {
  const actual = jest.requireActual('@cubejs-backend/native');
  const redactSqlLiterals = jest.fn((sql: string) => sql.replace(/'[^']*'/g, "'redacted'"));
  return new Proxy(actual, {
    get: (target, prop) => (prop === 'redactSqlLiterals' ? redactSqlLiterals : target[prop]),
  });
});

async function requestBothGetAndPost(app, { url, query, body }, assert) {
  {
    const res = await request(app)
      .get(url)
      .query(query)
      .set('Authorization', 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M')
      .expect(200);

    assert(res);
  }

  {
    const res = await request(app)
      .post(url)
      .set('Content-type', 'application/json')
      .set('Authorization', 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M')
      .send(body)
      .expect(200);

    assert(res);
  }
}

const API_SECRET = 'secret';
async function createApiGateway(
  adapterApi: any = new AdapterApiMock(),
  dataSourceStorage: any = new DataSourceStorageMock(),
  options: Partial<ApiGatewayOptions> = {}
) {
  process.env.NODE_ENV = 'production';

  const apiGateway = new ApiGateway(API_SECRET, compilerApi, async () => adapterApi, testLogger, {
    standalone: true,
    dataSourceStorage,
    basePath: '/cubejs-api',
    refreshScheduler: {},
    ...options,
  });

  process.env.NODE_ENV = 'unknown';
  const app = express();
  app.use(express.json());
  apiGateway.initApp(app);

  return {
    app,
    apiGateway,
    dataSourceStorage,
    adapterApi
  };
}

describe('enforceSecurityChecks resolution', () => {
  class ApiGatewayExposed extends ApiGateway {
    public get securityChecksEnforced(): boolean {
      return this.enforceSecurityChecks;
    }
  }

  const build = (options: Partial<ApiGatewayOptions>) => new ApiGatewayExposed(
    API_SECRET,
    compilerApi,
    async () => new AdapterApiMock(),
    testLogger,
    {
      standalone: true,
      dataSourceStorage: new DataSourceStorageMock(),
      basePath: '/cubejs-api',
      refreshScheduler: {},
      ...options,
    } as ApiGatewayOptions,
  );

  const devMode = process.env.CUBEJS_DEV_MODE;

  afterEach(() => {
    if (devMode === undefined) {
      delete process.env.CUBEJS_DEV_MODE;
    } else {
      process.env.CUBEJS_DEV_MODE = devMode;
    }
  });

  test('follows the devServer option server-core resolved, not CUBEJS_DEV_MODE', () => {
    // An embedder asking for a dev server through CreateOptions rather than the env
    // var: the playground is mounted, so its own requests must not be rejected
    delete process.env.CUBEJS_DEV_MODE;

    expect(build({ devServer: true }).securityChecksEnforced).toBe(false);
    expect(build({ devServer: false }).securityChecksEnforced).toBe(true);
  });

  test('does not let devServer: true override an explicit CUBEJS_DEV_MODE=false', () => {
    // Code that builds ApiGateway directly, without server-core resolving dev mode first
    process.env.CUBEJS_DEV_MODE = 'false';

    expect(build({ devServer: true }).securityChecksEnforced).toBe(true);
  });

  test('falls back to CUBEJS_DEV_MODE when devServer is not supplied', () => {
    delete process.env.CUBEJS_DEV_MODE;
    expect(build({}).securityChecksEnforced).toBe(true);

    process.env.CUBEJS_DEV_MODE = 'true';
    expect(build({}).securityChecksEnforced).toBe(false);
  });

  test('lets an explicit `true` enable checks in dev mode', () => {
    delete process.env.CUBEJS_DEV_MODE;

    expect(build({ devServer: true, enforceSecurityChecks: true }).securityChecksEnforced).toBe(true);
  });

  test('does not let an explicit `false` disable checks outside dev mode', () => {
    // `||`, as on master: opting out of auth on a non-dev instance is not offered
    delete process.env.CUBEJS_DEV_MODE;

    expect(build({ devServer: false, enforceSecurityChecks: false }).securityChecksEnforced).toBe(true);
  });
});

describe('API Gateway', () => {
  test('bad token', async () => {
    const { app } = await createApiGateway();

    const res = await request(app)
      .get('/cubejs-api/v1/load?query={"measures":["Foo.bar"]}')
      .set('Authorization', 'foo')
      .expect(403);
    expect(res.body && res.body.error).toStrictEqual('Invalid token');
  });

  test('bad token with schema', async () => {
    const { app } = await createApiGateway();

    const res = await request(app)
      .get('/cubejs-api/v1/load?query={"measures":["Foo.bar"]}')
      .set('Authorization', 'Bearer foo')
      .expect(403);
    expect(res.body && res.body.error).toStrictEqual('Invalid token');
  });

  test('rejects x-request-id with forbidden characters', async () => {
    const { app } = await createApiGateway();

    const res = await request(app)
      .get('/cubejs-api/v1/load?query={"measures":["Foo.bar"]}')
      .set('Authorization', 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M')
      .set('x-request-id', 'my request')
      .expect(400);
    expect(res.body.error).toContain('Request id must be');
  });

  test('query field is empty', async () => {
    const { app } = await createApiGateway();

    const res = await request(app)
      .get('/cubejs-api/v1/load?query=')
      .set('Authorization', 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M')
      .expect(400);

    expect(res.body && res.body.error).toStrictEqual(
      'Query param is required'
    );
  });

  test('incorrect json for query field', async () => {
    const { app } = await createApiGateway();

    const res = await request(app)
      .get('/cubejs-api/v1/load?query=NOT_A_JSON')
      .set('Authorization', 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M')
      .expect(400);

    expect(res.body && res.body.error).toContain(
      // different JSON.parse errors between Node.js versions
      'Unable to decode query param as JSON, error: Unexpected token'
    );
  });

  test('requires auth', async () => {
    const { app } = await createApiGateway();

    const res = await request(app).get('/cubejs-api/v1/load?query={"measures":["Foo.bar"]}').expect(403);
    expect(res.body && res.body.error).toStrictEqual('Authorization header isn\'t set');
  });

  test('passes correct token', async () => {
    const { app } = await createApiGateway();

    const res = await request(app)
      .get('/cubejs-api/v1/load?query={}')
      .set('Authorization', 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M')
      .expect(400);
    expect(res.body && res.body.error).toStrictEqual(
      'Query should contain either measures, dimensions or timeDimensions with granularities in order to be valid'
    );
  });

  test('passes correct token with auth schema', async () => {
    const { app } = await createApiGateway();

    const res = await request(app)
      .get('/cubejs-api/v1/load?query={}')
      .set('Authorization', 'Bearer eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M')
      .expect(400);

    expect(res.body && res.body.error).toStrictEqual(
      'Query should contain either measures, dimensions or timeDimensions with granularities in order to be valid'
    );
  });

  test('catch error requestContextMiddleware', async () => {
    const { app } = await createApiGateway(
      new AdapterApiMock(),
      new DataSourceStorageMock(),
      {
        extendContext: (_req) => {
          throw new Error('Server should not crash');
        }
      }
    );

    const res = await request(app)
      .get('/cubejs-api/v1/load?query={"measures":["Foo.bar"]}')
      .set('Authorization', 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M')
      .expect(500);

    expect(res.body && res.body.error).toStrictEqual('Error: Server should not crash');
  });

  test('query transform with checkAuth', async () => {
    const queryRewrite = jest.fn(async (query: Query, context) => {
      expect(context.securityContext).toEqual({
        exp: 2475857705,
        iat: 1611857705,
        uid: 5
      });

      expect(context.authInfo).toEqual({
        exp: 2475857705,
        iat: 1611857705,
        uid: 5
      });

      return query;
    });

    const { app } = await createApiGateway(
      new AdapterApiMock(),
      new DataSourceStorageMock(),
      {
        checkAuth: (req: Request, authorization) => {
          if (authorization) {
            req.authInfo = jwt.verify(authorization, API_SECRET);
          }
        },
        queryRewrite
      }
    );

    const res = await request(app)
      .get(
        '/cubejs-api/v1/load?query={"measures":["Foo.bar"],"filters":[{"dimension":"Foo.id","operator":"equals","values":[null]}]}'
      )
      // console.log(generateAuthToken({ uid: 5, }));
      .set('Authorization', 'Authorization: eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJ1aWQiOjUsImlhdCI6MTYxMTg1NzcwNSwiZXhwIjoyNDc1ODU3NzA1fQ.tTieqdIcxDLG8fHv8YWwfvg_rPVe1XpZKUvrCdzVn3g')
      .expect(200);

    console.log(res.body);
    expect(res.body && res.body.data).toStrictEqual([{ 'Foo.bar': '42' }]);

    expect(queryRewrite.mock.calls.length).toEqual(1);
  });

  test('query transform with checkAuth (return securityContext as string)', async () => {
    const queryRewrite = jest.fn(async (query: Query, context) => {
      expect(context.securityContext).toEqual(
        'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJ1aWQiOjUsImlhdCI6MTYxMTg1NzcwNSwiZXhwIjoyNDc1ODU3NzA1fQ.tTieqdIcxDLG8fHv8YWwfvg_rPVe1XpZKUvrCdzVn3g'
      );

      expect(context.authInfo).toEqual(
        'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJ1aWQiOjUsImlhdCI6MTYxMTg1NzcwNSwiZXhwIjoyNDc1ODU3NzA1fQ.tTieqdIcxDLG8fHv8YWwfvg_rPVe1XpZKUvrCdzVn3g'
      );

      return query;
    });

    const { app } = await createApiGateway(
      new AdapterApiMock(),
      new DataSourceStorageMock(),
      {
        checkAuth: (req: Request, authorization) => {
          if (authorization) {
            jwt.verify(authorization, API_SECRET);
            req.authInfo = authorization;
          }
        },
        queryRewrite
      }
    );

    const res = await request(app)
      .get(
        '/cubejs-api/v1/load?query={"measures":["Foo.bar"],"filters":[{"dimension":"Foo.id","operator":"equals","values":[null]}]}'
      )
      // console.log(generateAuthToken({ uid: 5, }));
      .set('Authorization', 'Authorization: eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJ1aWQiOjUsImlhdCI6MTYxMTg1NzcwNSwiZXhwIjoyNDc1ODU3NzA1fQ.tTieqdIcxDLG8fHv8YWwfvg_rPVe1XpZKUvrCdzVn3g')
      .expect(200);

    console.log(res.body);
    expect(res.body && res.body.data).toStrictEqual([{ 'Foo.bar': '42' }]);

    expect(queryRewrite.mock.calls.length).toEqual(1);
  });

  test('query transform with checkAuth with return', async () => {
    const queryRewrite = jest.fn(async (query: Query, context) => {
      expect(context.securityContext).toEqual({
        exp: 2475857705,
        iat: 1611857705,
        uid: 5
      });

      expect(context.authInfo).toEqual({
        exp: 2475857705,
        iat: 1611857705,
        uid: 5
      });

      return query;
    });

    const { app } = await createApiGateway(
      new AdapterApiMock(),
      new DataSourceStorageMock(),
      {
        checkAuth: (req: Request, authorization) => {
          if (authorization) {
            return {
              security_context: jwt.verify(authorization, API_SECRET),
            };
          }

          return {};
        },
        queryRewrite
      }
    );

    const res = await request(app)
      .get(
        '/cubejs-api/v1/load?query={"measures":["Foo.bar"],"filters":[{"dimension":"Foo.id","operator":"equals","values":[null]}]}'
      )
      // console.log(generateAuthToken({ uid: 5, }));
      .set('Authorization', 'Authorization: eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJ1aWQiOjUsImlhdCI6MTYxMTg1NzcwNSwiZXhwIjoyNDc1ODU3NzA1fQ.tTieqdIcxDLG8fHv8YWwfvg_rPVe1XpZKUvrCdzVn3g')
      .expect(200);

    console.log(res.body);
    expect(res.body && res.body.data).toStrictEqual([{ 'Foo.bar': '42' }]);

    expect(queryRewrite.mock.calls.length).toEqual(1);
  });

  test('null filter values', async () => {
    const { app } = await createApiGateway();

    const res = await request(app)
      .get(
        '/cubejs-api/v1/load?query={"measures":["Foo.bar"],"filters":[{"dimension":"Foo.id","operator":"equals","values":[null]}]}'
      )
      .set('Authorization', 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M')
      .expect(200);
    console.log(res.body);
    expect(res.body && res.body.data).toStrictEqual([{ 'Foo.bar': '42' }]);
  });

  test('custom granularities in annotation from timeDimensions', async () => {
    const { app } = await createApiGateway();

    const res = await request(app)
      .get(
        '/cubejs-api/v1/load?query={"measures":["Foo.bar"],"timeDimensions":[{"dimension":"Foo.timeGranularities","granularity":"half_year_by_1st_april"}]}'
      )
      .set('Authorization', 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M')
      .expect(200);
    console.log(res.body);
    expect(res.body && res.body.data).toStrictEqual([{ 'Foo.bar': '42' }]);
    expect(res.body.annotation.timeDimensions['Foo.timeGranularities.half_year_by_1st_april'])
      .toStrictEqual({
        granularity: {
          name: 'half_year_by_1st_april',
          title: 'Half Year By1 St April',
          interval: '6 months',
          offset: '3 months',
        }
      });
  });

  test('custom granularities in annotation from dimensions', async () => {
    const { app } = await createApiGateway();

    const res = await request(app)
      .get(
        '/cubejs-api/v1/load?query={"measures":["Foo.bar"],"dimensions":["Foo.timeGranularities.half_year_by_1st_april"]}'
      )
      .set('Authorization', 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M')
      .expect(200);
    console.log(res.body);
    expect(res.body && res.body.data).toStrictEqual([{ 'Foo.bar': '42' }]);
    expect(res.body.annotation.timeDimensions['Foo.timeGranularities.half_year_by_1st_april'])
      .toStrictEqual({
        granularity: {
          name: 'half_year_by_1st_april',
          title: 'Half Year By1 St April',
          interval: '6 months',
          offset: '3 months',
        }
      });
  });

  test('dry-run', async () => {
    const { app } = await createApiGateway();

    const query = {
      measures: ['Foo.bar']
    };

    return requestBothGetAndPost(
      app,
      { url: '/cubejs-api/v1/dry-run', query: { query: JSON.stringify(query) }, body: { query } },
      (res) => {
        expect(res.body).toStrictEqual({
          queryType: 'regularQuery',
          normalizedQueries: [
            {
              cacheMode: 'stale-if-slow',
              measures: ['Foo.bar'],
              timezone: 'UTC',
              filters: [],
              rowLimit: 10000,
              limit: 10000,
              dimensions: [],
              timeDimensions: [],
              queryType: 'regularQuery'
            }
          ],
          queryOrder: [{ id: 'desc' }],
          pivotQuery: {
            cacheMode: 'stale-if-slow',
            measures: ['Foo.bar'],
            timezone: 'UTC',
            filters: [],
            rowLimit: 10000,
            limit: 10000,
            dimensions: [],
            timeDimensions: [],
            queryType: 'regularQuery'
          },
          transformedQueries: [null]
        });
      }
    );
  });

  test('normalize filter number values', async () => {
    const { app } = await createApiGateway();

    const query = {
      measures: ['Foo.bar'],
      filters: [{
        member: 'Foo.bar',
        operator: 'gte',
        values: [10.5]
      }, {
        member: 'Foo.bar',
        operator: 'gte',
        values: [0]
      }, {
        or: [{
          member: 'Foo.bar',
          operator: 'gte',
          values: [10.5]
        }, {
          member: 'Foo.bar',
          operator: 'gte',
          values: [0]
        }]
      }]
    };

    return requestBothGetAndPost(
      app,
      { url: '/cubejs-api/v1/dry-run', query: { query: JSON.stringify(query) }, body: { query } },
      (res) => {
        expect(res.body.normalizedQueries).toStrictEqual([
          {
            cacheMode: 'stale-if-slow',
            measures: ['Foo.bar'],
            timezone: 'UTC',
            filters: [{
              member: 'Foo.bar',
              operator: 'gte',
              values: ['10.5']
            }, {
              member: 'Foo.bar',
              operator: 'gte',
              values: ['0']
            }, {
              or: [{
                member: 'Foo.bar',
                operator: 'gte',
                values: ['10.5']
              }, {
                member: 'Foo.bar',
                operator: 'gte',
                values: ['0']
              }]
            }],
            rowLimit: 10000,
            limit: 10000,
            dimensions: [],
            timeDimensions: [],
            queryType: 'regularQuery'
          }
        ]);
      }
    );
  });

  test('normalize empty filters', async () => {
    const { app } = await createApiGateway();

    const res = await request(app)
      .get(
        '/cubejs-api/v1/load?query={"measures":["Foo.bar"],"filters":[{"member":"Foo.bar","operator":"equals","values":[]}]}'
      )
      .set('Authorization', 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M')
      .expect(400);
    console.log(res.body);
    expect(res.body.error).toMatch(/Values required for filter/);
  });

  test('queryRewrite that returns no query is a user error', async () => {
    const { app } = await createApiGateway(
      new AdapterApiMock(),
      new DataSourceStorageMock(),
      {
        checkAuth: (req: Request, authorization) => {
          if (authorization) {
            jwt.verify(authorization, API_SECRET);
            req.authInfo = authorization;
          }
        },
        // A user's queryRewrite that forgets to return on one of its paths
        queryRewrite: async () => undefined as unknown as Query,
      }
    );

    const res = await request(app)
      .get('/cubejs-api/v1/load?query={"measures":["Foo.bar"]}')
      .set('Authorization', 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M')
      .expect(400);

    expect(res.body.error).toEqual('queryRewrite must return the query, but it returned undefined');
  });

  test('normalize queryRewrite limit', async () => {
    const { app } = await createApiGateway(
      new AdapterApiMock(),
      new DataSourceStorageMock(),
      {
        checkAuth: (req: Request, authorization) => {
          if (authorization) {
            jwt.verify(authorization, API_SECRET);
            req.authInfo = authorization;
          }
        },
        queryRewrite: async (query, _context) => {
          query.limit = 2;
          return query;
        },
      }
    );

    const query = {
      measures: ['Foo.bar']
    };

    return requestBothGetAndPost(
      app,
      { url: '/cubejs-api/v1/dry-run', query: { query: JSON.stringify(query) }, body: { query } },
      (res) => {
        expect(res.body).toStrictEqual({
          queryType: 'regularQuery',
          normalizedQueries: [
            {
              cacheMode: 'stale-if-slow',
              measures: ['Foo.bar'],
              timezone: 'UTC',
              filters: [],
              rowLimit: 2,
              limit: 2,
              dimensions: [],
              timeDimensions: [],
              queryType: 'regularQuery'
            }
          ],
          queryOrder: [{ id: 'desc' }],
          pivotQuery: {
            cacheMode: 'stale-if-slow',
            measures: ['Foo.bar'],
            timezone: 'UTC',
            filters: [],
            rowLimit: 2,
            limit: 2,
            dimensions: [],
            timeDimensions: [],
            queryType: 'regularQuery'
          },
          transformedQueries: [null]
        });
      }
    );
  });

  test('normalize order', async () => {
    const { app } = await createApiGateway();

    const query = {
      measures: ['Foo.bar'],
      order: {
        'Foo.bar': 'desc'
      }
    };

    return requestBothGetAndPost(
      app,
      { url: '/cubejs-api/v1/dry-run', query: { query: JSON.stringify(query) }, body: { query } },
      (res) => {
        expect(res.body).toStrictEqual({
          queryType: 'regularQuery',
          normalizedQueries: [
            {
              cacheMode: 'stale-if-slow',
              measures: ['Foo.bar'],
              order: [{ id: 'Foo.bar', desc: true }],
              timezone: 'UTC',
              filters: [],
              rowLimit: 10000,
              limit: 10000,
              dimensions: [],
              timeDimensions: [],
              queryType: 'regularQuery'
            }
          ],
          queryOrder: [{ id: 'desc' }],
          pivotQuery: {
            cacheMode: 'stale-if-slow',
            measures: ['Foo.bar'],
            order: [{ id: 'Foo.bar', desc: true }],
            timezone: 'UTC',
            filters: [],
            rowLimit: 10000,
            limit: 10000,
            dimensions: [],
            timeDimensions: [],
            queryType: 'regularQuery'
          },
          transformedQueries: [null]
        });
      }
    );
  });

  test('date range padding', async () => {
    const { app } = await createApiGateway();

    const res = await request(app)
      .get(
        '/cubejs-api/v1/load?query={"measures":["Foo.bar"],"timeDimensions":[{"dimension":"Foo.time","granularity":"hour","dateRange":["2020-01-01","2020-01-01"]}]}'
      )
      .set('Authorization', 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M')
      .expect(200);
    console.log(res.body);
    expect(res.body.query.timeDimensions[0].dateRange).toStrictEqual([
      '2020-01-01T00:00:00.000',
      '2020-01-01T23:59:59.999',
    ]);
  });

  test('order support object format', async () => {
    const { app } = await createApiGateway();

    const query = {
      measures: ['Foo.bar'],
      order: {
        'Foo.bar': 'asc',
      },
    };
    const res = await request(app)
      .get(`/cubejs-api/v1/load?query=${JSON.stringify(query)}`)
      .set('Authorization', 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M')
      .expect(200);

    expect(res.body.query.order).toStrictEqual([{ id: 'Foo.bar', desc: false }]);
  });

  test('order support array of tuples', async () => {
    const { app } = await createApiGateway();

    const query = {
      measures: ['Foo.bar'],
      order: [
        ['Foo.bar', 'asc'],
        ['Foo.foo', 'desc'],
      ],
    };
    const res = await request(app)
      .get(`/cubejs-api/v1/load?query=${JSON.stringify(query)}`)
      .set('Authorization', 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M')
      .expect(200);

    expect(res.body.query.order).toStrictEqual([
      { id: 'Foo.bar', desc: false },
      { id: 'Foo.foo', desc: true },
    ]);
  });

  test('post http method for load route', async () => {
    const { app } = await createApiGateway();

    const query = {
      measures: ['Foo.bar'],
      order: [
        ['Foo.bar', 'asc'],
        ['Foo.foo', 'desc'],
      ],
    };
    const res = await request(app)
      .post('/cubejs-api/v1/load')
      .set('Content-type', 'application/json')
      .set('Authorization', 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M')
      .send({ query })
      .expect(200);

    expect(res.body.query.order).toStrictEqual([
      { id: 'Foo.bar', desc: false },
      { id: 'Foo.foo', desc: true },
    ]);
    expect(res.body.query.measures).toStrictEqual(['Foo.bar']);
  });

  test('total: true returns 0 when the count query returns no row (#11973)', async () => {
    // MongoDB BI Connector maps COUNT(*) to $group, which emits no row for an empty input
    class EmptyResultAdapterApiMock extends AdapterApiMock {
      public async executeQuery() {
        return { data: [] };
      }
    }

    const { app } = await createApiGateway(new EmptyResultAdapterApiMock());

    const res = await request(app)
      .post('/cubejs-api/v1/load')
      .set('Content-type', 'application/json')
      .set('Authorization', 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M')
      .send({ query: { measures: ['Foo.bar'], total: true } });

    expect(res.status).toBe(200);
    expect(res.body.data).toStrictEqual([]);
    expect(res.body.total).toBe(0);
  });

  test('meta endpoint to get schema information', async () => {
    const { app } = await createApiGateway();

    const res = await request(app)
      .get('/cubejs-api/v1/meta')
      .set('Authorization', 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M')
      .expect(200);
    expect(res.body).toHaveProperty('cubes');
    expect(res.body.cubes[0]?.name).toBe('Foo');
    expect(res.body.cubes[0]?.description).toBe('cube from compilerApi mock');
    expect(res.body.cubes[0]?.hasOwnProperty('sql')).toBe(false);
    expect(res.body.cubes[0]?.dimensions.find(dimension => dimension.name === 'Foo.id').description).toBe('id dimension from compilerApi mock');
    expect(res.body.cubes[0]?.measures.find(measure => measure.name === 'Foo.bar').description).toBe('measure from compilerApi mock');
    expect(res.body.cubes[0]?.segments.find(segment => segment.name === 'Foo.quux').description).toBe('segment from compilerApi mock');
    expect(res.body.cubes[0]?.dimensions.find(dimension => dimension.name === 'Foo.timeCalc').values).toEqual(['selection', 'last_year', 'ytd']);
  });

  test('meta endpoint returns view groups', async () => {
    const { app } = await createApiGateway();

    const res = await request(app)
      .get('/cubejs-api/v1/meta')
      .set('Authorization', 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M')
      .expect(200);

    expect(res.body).toHaveProperty('cubes');
    expect(res.body).toHaveProperty('viewGroups');

    expect(res.body.viewGroups).toHaveLength(1);
    // The nested `restricted` group references only a hidden view, so it is
    // pruned from the response.
    expect(res.body.viewGroups[0]).toEqual({
      name: 'analytics',
      title: 'Analytics',
      description: 'Analytics related views',
      views: ['FooView'],
      includes: ['FooView'],
    });

    const fooView = res.body.cubes.find(c => c.name === 'FooView');
    expect(fooView).toBeDefined();
    expect(fooView.viewGroups).toEqual(['analytics']);
    expect(fooView.type).toBe('view');

    const fooCube = res.body.cubes.find(c => c.name === 'Foo');
    expect(fooCube).toBeDefined();
    expect(fooCube.viewGroups).toBeUndefined();
  });

  test('meta endpoint extended to get schema information with additional data', async () => {
    const { app } = await createApiGateway();

    const res = await request(app)
      .get('/cubejs-api/v1/meta?extended')
      .set('Authorization', 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M')
      .expect(200);

    expect(res.body).toHaveProperty('cubes');
    expect(res.body.cubes[0]?.name).toBe('Foo');
    expect(res.body.cubes[0]?.description).toBe('cube from compilerApi mock');
    expect(res.body.cubes[0]?.hasOwnProperty('sql')).toBe(true);
    expect(res.body.cubes[0]?.dimensions.find(dimension => dimension.name === 'Foo.id').description).toBe('id dimension from compilerApi mock');
    expect(res.body.cubes[0]?.measures.find(measure => measure.name === 'Foo.bar').description).toBe('measure from compilerApi mock');
    expect(res.body.cubes[0]?.segments.find(segment => segment.name === 'Foo.quux').description).toBe('segment from compilerApi mock');
    expect(res.body.cubes[0]?.dimensions.find(dimension => dimension.name === 'Foo.timeCalc').values).toEqual(['selection', 'last_year', 'ytd']);
  });

  test('meta endpoint with onlyViews=true returns only views and their groups', async () => {
    const { app } = await createApiGateway();

    const res = await request(app)
      .get('/cubejs-api/v1/meta?onlyViews=true')
      .set('Authorization', 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M')
      .expect(200);

    expect(res.body).toHaveProperty('cubes');
    expect(res.body.cubes).toHaveLength(1);
    expect(res.body.cubes[0].name).toBe('FooView');
    expect(res.body.cubes[0].type).toBe('view');
    expect(res.body.viewGroups).toEqual([
      {
        name: 'analytics',
        title: 'Analytics',
        description: 'Analytics related views',
        views: ['FooView'],
        includes: ['FooView'],
      },
    ]);
  });

  test('meta endpoint with onlyViews=false returns all cubes and views', async () => {
    const { app } = await createApiGateway();

    const res = await request(app)
      .get('/cubejs-api/v1/meta?onlyViews=false')
      .set('Authorization', 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M')
      .expect(200);

    expect(res.body.cubes.map(c => c.name).sort()).toEqual(['Foo', 'FooView']);
  });

  test('meta endpoint extended with onlyViews=true returns only views', async () => {
    const { app } = await createApiGateway();

    const res = await request(app)
      .get('/cubejs-api/v1/meta?extended&onlyViews=true')
      .set('Authorization', 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M')
      .expect(200);

    expect(res.body).toHaveProperty('cubes');
    expect(res.body.cubes).toHaveLength(1);
    expect(res.body.cubes[0].name).toBe('FooView');
  });

  describe('multi query support', () => {
    const searchParams = new URLSearchParams({
      query: JSON.stringify({
        measures: ['Foo.bar'],
        timeDimensions: [
          {
            dimension: 'Foo.time',
            granularity: 'day',
            compareDateRange: ['last week', 'this week'],
          },
        ],
      }),
      queryType: 'multi',
    });

    test('multi query with a flag', async () => {
      const { app } = await createApiGateway();

      const res = await request(app)
        .get(`/cubejs-api/v1/load?${searchParams.toString()}`)
        .set('Content-type', 'application/json')
        .set('Authorization', 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M')
        .expect(200);

      expect(res.body).toMatchObject({
        queryType: 'compareDateRangeQuery',
        pivotQuery: {
          measures: ['Foo.bar'],
          dimensions: ['compareDateRange'],
        },
      });
    });

    test('multi query reports a slow result in the top-level slowQuery', async () => {
      class SlowSecondQueryAdapterApi extends AdapterApiMock {
        protected calls = 0;

        public async executeQuery(query) {
          const result = await super.executeQuery(query);
          this.calls += 1;

          // Only one of the queries is served stale, as when one was too slow
          return this.calls === 2 ? { ...result, slowQuery: true } : result;
        }
      }

      const { app } = await createApiGateway(new SlowSecondQueryAdapterApi());

      const res = await request(app)
        .get(`/cubejs-api/v1/load?${searchParams.toString()}`)
        .set('Content-type', 'application/json')
        .set('Authorization', 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M')
        .expect(200);

      expect(res.body.results.map((r: { slowQuery: boolean }) => r.slowQuery)).toEqual([false, true]);
      expect(res.body.slowQuery).toBe(true);
    });

    test('query with a total reports a slow total query in slowQuery', async () => {
      class SlowTotalQueryAdapterApi extends AdapterApiMock {
        protected calls = 0;

        public async executeQuery(query) {
          const result = await super.executeQuery(query);
          this.calls += 1;

          // The total query runs second. Only its result is served stale, as when it was too slow
          return this.calls === 2
            ? { data: [{ foo__bar: 42, [QueryAlias.TOTAL_COUNT]: '101' }], slowQuery: true }
            : result;
        }
      }

      const { app } = await createApiGateway(new SlowTotalQueryAdapterApi());

      const res = await request(app)
        .get('/cubejs-api/v1/load')
        .query({ query: JSON.stringify({ measures: ['Foo.bar'], total: true }) })
        .set('Authorization', 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M')
        .expect(200);

      expect(res.body.total).toBe(101);
      expect(res.body.slowQuery).toBe(true);
    });

    test('multi query without a flag', async () => {
      const { app } = await createApiGateway();

      searchParams.delete('queryType');

      await request(app)
        .get(`/cubejs-api/v1/load?${searchParams.toString()}`)
        .set('Content-type', 'application/json')
        .set('Authorization', 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M')
        .expect(400);
    });

    test('regular query', async () => {
      const { app } = await createApiGateway();

      const query = JSON.stringify({
        measures: ['Foo.bar'],
        timeDimensions: [
          {
            dimension: 'Foo.time',
            granularity: 'day',
          },
        ],
      });

      const res = await request(app)
        .get(`/cubejs-api/v1/load?query=${query}`)
        .set('Content-type', 'application/json')
        .set('Authorization', 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M')
        .expect(200);

      expect(res.body).toMatchObject({
        query: {
          measures: ['Foo.bar'],
          timeDimensions: [{ dimension: 'Foo.time', granularity: 'day' }],
        },
        data: [{ 'Foo.bar': '42' }],
      });
    });
  });

  describe('sql api member expressions evaluations', () => {
    const query = {
      measures: [
        // eslint-disable-next-line no-template-curly-in-string
        '{"cubeName":"sales","alias":"sum_sales_line_i","expr":{"type":"SqlFunction","cubeParams":["sales"],"sql":"SUM(${sales.line_items_price})"},"groupingSet":null}'
      ],
      dimensions: [
        // eslint-disable-next-line no-template-curly-in-string
        '{"cubeName":"sales","alias":"users_age","expr":{"type":"SqlFunction","cubeParams":["sales"],"sql":"${sales.users_age}"},"groupingSet":null}',
        // eslint-disable-next-line no-template-curly-in-string
        '{"cubeName":"sales","alias":"cast_sales_users","expr":{"type":"SqlFunction","cubeParams":["sales"],"sql":"CAST(${sales.users_first_name} AS TEXT)"},"groupingSet":null}'
      ],
      segments: [],
      order: []
    };

    test('throw error if expressions are not allowed', async () => {
      const { apiGateway } = await createApiGateway();
      const request: QueryRequest = {
        // eslint-disable-next-line @typescript-eslint/no-empty-function
        res(message) {
          const errorMessage = message as { error: string };
          expect(errorMessage.error).toEqual('Expressions are not allowed in this context');
        },
        query,
        expressionParams: [],
        exportAnnotatedSql: true,
        memberExpressions: false,
        disableExternalPreAggregations: true,
        queryType: 'multi',
        disableLimitEnforcing: true,
        context: {
          securityContext: {},
          signedWithPlaygroundAuthSecret: false,
          requestId: 'd592f44e-9c26-4187-aa09-e9d39ca19a88-span-1',
          protocol: 'postgres',
          apiType: 'sql',
          appName: 'NULL'
        },
        apiType: 'sql'
      };

      await apiGateway.sql(request);
    });

    test('no error if expressions are allowed', async () => {
      const { apiGateway } = await createApiGateway();
      const request: QueryRequest = {
        // eslint-disable-next-line @typescript-eslint/no-empty-function
        res(message) {
          expect(message.hasOwnProperty('sql')).toBe(true);
        },
        query,
        expressionParams: [],
        exportAnnotatedSql: true,
        memberExpressions: true,
        disableExternalPreAggregations: true,
        queryType: 'multi',
        disableLimitEnforcing: true,
        context: {
          securityContext: {},
          signedWithPlaygroundAuthSecret: false,
          requestId: 'd592f44e-9c26-4187-aa09-e9d39ca19a88-span-1',
          protocol: 'postgres',
          apiType: 'sql',
          appName: 'NULL'
        },
        apiType: 'sql'
      };

      await apiGateway.sql(request);
    });

    // Gateway-level rejection cases: the eval-sink guard must reject these at both call sites.
    type RejectedMembers = (string | Record<string, unknown>)[];
    const rejectedMemberExpression = (
      members: { measures?: RejectedMembers, dimensions?: RejectedMembers }
    ): QueryRequest => ({
      res(message) {
        const errorMessage = message as { error: string };
        expect(errorMessage.error).toMatch(/Unsafe member expression/);
      },
      query: {
        measures: members.measures ?? [],
        dimensions: members.dimensions ?? [],
        segments: [],
        order: []
      },
      expressionParams: [],
      exportAnnotatedSql: true,
      memberExpressions: true,
      disableExternalPreAggregations: true,
      queryType: 'multi',
      disableLimitEnforcing: true,
      context: {
        securityContext: {},
        signedWithPlaygroundAuthSecret: false,
        requestId: 'd592f44e-9c26-4187-aa09-e9d39ca19a88-span-1',
        protocol: 'postgres',
        apiType: 'sql',
        appName: 'NULL'
      },
      apiType: 'sql'
    });

    test('rejects arbitrary JS in a SqlFunction expression', async () => {
      expect.assertions(1);
      const { apiGateway } = await createApiGateway();
      await apiGateway.sql(rejectedMemberExpression({
        dimensions: [
          // eslint-disable-next-line no-template-curly-in-string
          '{"cubeName":"sales","alias":"x","expr":{"type":"SqlFunction","cubeParams":["sales"],"sql":"${process.version}"},"groupingSet":null}'
        ]
      }));
    });

    test('rejects a non-identifier cubeParams entry', async () => {
      expect.assertions(1);
      const { apiGateway } = await createApiGateway();
      await apiGateway.sql(rejectedMemberExpression({
        measures: [
          '{"cubeName":"sales","alias":"x","expr":{"type":"SqlFunction","cubeParams":["[a = process.version] = []"],"sql":"1"},"groupingSet":null}'
        ]
      }));
    });

    test('rejects a template-literal breakout via backtick', async () => {
      expect.assertions(1);
      const { apiGateway } = await createApiGateway();
      await apiGateway.sql(rejectedMemberExpression({
        dimensions: [
          '{"cubeName":"sales","alias":"x","expr":{"type":"SqlFunction","cubeParams":["sales"],"sql":"` + process.version + `"},"groupingSet":null}'
        ]
      }));
    });

    test('rejects arbitrary JS in a PatchMeasure addFilters expression', async () => {
      expect.assertions(1);
      const { apiGateway } = await createApiGateway();
      await apiGateway.sql(rejectedMemberExpression({
        measures: [
          // eslint-disable-next-line no-template-curly-in-string
          '{"cubeName":"sales","alias":"pm","expr":{"type":"PatchMeasure","sourceMeasure":"sales.count","replaceAggregationType":null,"addFilters":[{"cubeParams":["sales"],"sql":"${process.version}"}]}}'
        ]
      }));
    });

    // Only the eval-sink guard closes this: an object-form member skips
    // parseMemberExpression, and a sibling string expression flips
    // hasExpressionsInQuery on so it still reaches evalMemberExpression.
    test('rejects an object-form member expression at the eval sink', async () => {
      expect.assertions(1);
      const { apiGateway } = await createApiGateway();
      await apiGateway.sql(rejectedMemberExpression({
        dimensions: [
          // eslint-disable-next-line no-template-curly-in-string
          '{"cubeName":"sales","alias":"users_age","expr":{"type":"SqlFunction","cubeParams":["sales"],"sql":"${sales.users_age}"},"groupingSet":null}',
          { cubeName: 'sales', name: 'x', expressionName: 'x', definition: 'x', expression: ['return process.version'] },
        ]
      }));
    });
  });

  describe('query validation', () => {
    const TOKEN = 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M';

    const patchMeasure = {
      cubeName: 'Foo',
      name: 'x',
      expressionName: 'x" FROM (SELECT 1) t --',
      expression: {
        type: 'PatchMeasure',
        sourceMeasure: 'Foo.bar',
        replaceAggregationType: null,
        addFilters: [],
      },
    };
    const sqlFunction = {
      cubeName: 'Foo',
      name: 'x',
      expressionName: 'x',
      definition: 'x',
      // eslint-disable-next-line no-template-curly-in-string
      expression: ['Foo', 'return `${Foo.bar}`'],
    };
    // eslint-disable-next-line no-template-curly-in-string
    const serializedSqlFunction = '{"cubeName":"Foo","alias":"x","expr":{"type":"SqlFunction","cubeParams":["Foo"],"sql":"${Foo.a} + ${Foo.b}"},"groupingSet":null}';
    // eslint-disable-next-line no-template-curly-in-string
    const serializedPatchMeasure = '{"cubeName":"Foo","alias":"pm","expr":{"type":"PatchMeasure","sourceMeasure":"Foo.bar","replaceAggregationType":null,"addFilters":[{"cubeParams":["Foo"],"sql":"${Foo.status} = \'done\'"}]}}';

    const postError = async (url: string, query: unknown) => {
      const { app } = await createApiGateway();
      const res = await request(app)
        .post(url)
        .set('Content-type', 'application/json')
        .set('Authorization', TOKEN)
        .send({ query });
      return res.body?.error;
    };

    const notAllowed = (label: string) => `Invalid query format: "${label}" is a member expression, which is not allowed in this context`;

    test('rejects an object-form PatchMeasure in /load', async () => {
      expect(await postError('/cubejs-api/v1/load', { measures: [patchMeasure] })).toStrictEqual(notAllowed('measures[0]'));
    });

    test('rejects an object-form SqlFunction in /load dimensions', async () => {
      expect(await postError('/cubejs-api/v1/load', { measures: ['Foo.bar'], dimensions: [sqlFunction] })).toStrictEqual(notAllowed('dimensions[0]'));
    });

    test('rejects sub-query filters, which only access policies set', async () => {
      expect(await postError('/cubejs-api/v1/load', {
        measures: ['Foo.bar'],
        subQueryFilters: [{ dimension: 'Foo.id', filter: { member: 'Foo.id', operator: 'equals', values: ['1'] } }],
      })).toStrictEqual('subQueryFilters cannot be provided in the query');
    });

    test('hands the sub-query filters of access policies to the compiler past queryRewrite', async () => {
      const subQueryFilters = [{ dimension: 'Foo.id', filter: { member: 'Foo.time', operator: 'equals', values: ['1'] } }];
      const queries: any[] = [];
      const policyCompilerApi = async (ctx: any) => {
        const api = await compilerApi(ctx);
        return {
          ...api,
          applyRowLevelSecurity: async (query: any) => ({ query: { ...query, subQueryFilters }, denied: false }),
          getSql: (query: any) => {
            queries.push(query);
            return api.getSql();
          },
        };
      };
      const apiGateway = new ApiGateway(API_SECRET, policyCompilerApi, async () => new AdapterApiMock(), testLogger, {
        standalone: true,
        dataSourceStorage: new DataSourceStorageMock(),
        basePath: '/cubejs-api',
        refreshScheduler: {},
        // A fresh object, as a rewrite that builds its query from the fields it knows
        queryRewrite: async (query: Query) => ({
          measures: query.measures,
          dimensions: query.dimensions,
          filters: query.filters,
          timezone: query.timezone,
        }),
      });
      const app = express();
      app.use(express.json());
      apiGateway.initApp(app);

      const res = await request(app)
        .post('/cubejs-api/v1/load')
        .set('Content-type', 'application/json')
        .set('Authorization', TOKEN)
        .send({ query: { measures: ['Foo.bar'], dimensions: ['Foo.id'] } })
        .expect(200);

      expect(res.body.error).toBeUndefined();
      expect(queries.length).toBeGreaterThan(0);

      for (const query of queries) {
        expect(query.subQueryFilters).toEqual(subQueryFilters);
      }
    });

    test('rejects an object-form member expression in /load segments', async () => {
      expect(await postError('/cubejs-api/v1/load', { measures: ['Foo.bar'], segments: [sqlFunction] })).toStrictEqual(notAllowed('segments[0]'));
    });

    test('rejects an object-form member expression passed in the GET query param', async () => {
      const { app } = await createApiGateway();
      const res = await request(app)
        .get('/cubejs-api/v1/load')
        .query({ query: JSON.stringify({ measures: [patchMeasure] }) })
        .set('Authorization', TOKEN);

      expect(res.body.error).toStrictEqual(notAllowed('measures[0]'));
    });

    test('rejects a serialized member expression in /load', async () => {
      expect(await postError('/cubejs-api/v1/load', { measures: [serializedPatchMeasure] })).toStrictEqual(
        'Expressions are not allowed in this context'
      );
    });

    test('rejects an object-form member expression in /v1/sql', async () => {
      expect(await postError('/cubejs-api/v1/sql', { measures: [patchMeasure] })).toStrictEqual(notAllowed('measures[0]'));
    });

    test('rejects an object-form member expression in /v1/dry-run', async () => {
      expect(await postError('/cubejs-api/v1/dry-run', { measures: [patchMeasure] })).toStrictEqual(notAllowed('measures[0]'));
    });

    test('rejects an object-form member expression in any query of a blending query', async () => {
      expect(await postError('/cubejs-api/v1/sql', [
        { measures: ['Foo.bar'], timeDimensions: [{ dimension: 'Foo.time', granularity: 'day' }] },
        { measures: [patchMeasure], timeDimensions: [{ dimension: 'Foo.time', granularity: 'day' }] },
      ])).toStrictEqual(notAllowed('measures[0]'));
    });

    test('rejects an object-form member expression in a compare date range query', async () => {
      expect(await postError('/cubejs-api/v1/load', {
        measures: [patchMeasure],
        timeDimensions: [{ dimension: 'Foo.time', compareDateRange: ['2020-01-01', '2020-02-01'] }],
      })).toStrictEqual(notAllowed('measures[0]'));
    });

    test('rejects a compiled member expression passed as an array', async () => {
      expect(await postError('/cubejs-api/v1/load', { measures: [['Foo', 'return `1`']] })).toStrictEqual(
        'Invalid query format: "measures[0]" must be a string'
      );
    });

    test('rejects an object-form member expression in timeDimensions and filters', async () => {
      expect(await postError('/cubejs-api/v1/load', {
        measures: ['Foo.bar'],
        timeDimensions: [{ dimension: patchMeasure }],
      })).toStrictEqual('Invalid query format: "timeDimensions[0].dimension" must be a string');

      expect(await postError('/cubejs-api/v1/load', {
        measures: ['Foo.bar'],
        filters: [{ member: patchMeasure, operator: 'set' }],
      })).toStrictEqual('Invalid query format: "filters[0]" does not match any of the allowed types');
    });

    test('rejects subqueryJoins in /load', async () => {
      expect(await postError('/cubejs-api/v1/load', {
        measures: ['Foo.bar'],
        subqueryJoins: [{ sql: 'SELECT 1', on: 'Foo.id', joinType: 'LEFT', alias: 't' }],
      })).toStrictEqual('Invalid query format: "subqueryJoins" are not allowed in this context');
    });

    test('rejects an object that is not a member expression with a string error', async () => {
      // A bare `{}` or an unrelated object must not be mistaken for a member
      // expression, or the error message misleads the caller.
      expect(await postError('/cubejs-api/v1/load', { measures: [{}] })).toStrictEqual(
        'Invalid query format: "measures[0]" must be a string'
      );
      expect(await postError('/cubejs-api/v1/load', { measures: ['Foo.bar'], dimensions: [{ foo: 1 }] })).toStrictEqual(
        'Invalid query format: "dimensions[0]" must be a string'
      );
    });

    test('/v1/cubesql accepts only SQL', async () => {
      const { app, apiGateway } = await createApiGateway();
      const execSql = jest.fn();
      apiGateway.getSQLServer().execSql = execSql;

      const postCubeSql = async (body: object) => {
        const res = await request(app)
          .post('/cubejs-api/v1/cubesql')
          .set('Content-type', 'application/json')
          .set('Authorization', TOKEN)
          .send(body)
          .expect(400);
        return res.body.error;
      };

      expect(await postCubeSql({ query: { measures: [patchMeasure] } })).toStrictEqual(
        'Invalid query format: "query" must be a string'
      );
      expect(await postCubeSql({ query: 'SELECT 1', memberExpressions: true })).toStrictEqual(
        'Invalid query format: "memberExpressions" is not allowed'
      );
      expect(execSql).not.toHaveBeenCalled();
    });

    test('accepts member expressions queryRewrite adds to a /load query', async () => {
      const { app } = await createApiGateway(new AdapterApiMock(), new DataSourceStorageMock(), {
        queryRewrite: async (query: Query) => ({
          ...query,
          segments: [{ cubeName: 'Foo', name: 'rewritten', expressionName: 'rewritten', definition: 'rewritten', expression: () => '1 = 1' }],
        }),
      });

      const res = await request(app)
        .post('/cubejs-api/v1/load')
        .set('Content-type', 'application/json')
        .set('Authorization', TOKEN)
        .send({ query: { measures: ['Foo.bar'] } })
        .expect(200);

      expect(res.body.error).toBeUndefined();
    });

    describe('in the SQL API', () => {
      const sqlApiQuery = async (query: Query) => {
        const queries: any[] = [];
        const recordingCompilerApi = async (ctx: any) => {
          const api = await compilerApi(ctx);
          return {
            ...api,
            getSql: (q: any) => {
              queries.push(q);
              return api.getSql();
            },
          };
        };
        const apiGateway = new ApiGateway(API_SECRET, recordingCompilerApi, async () => new AdapterApiMock(), testLogger, {
          standalone: true,
          dataSourceStorage: new DataSourceStorageMock(),
          basePath: '/cubejs-api',
          refreshScheduler: {},
        });

        let response: any;
        await apiGateway.sql({
          res(message) {
            response = message;
          },
          query,
          expressionParams: [],
          exportAnnotatedSql: true,
          memberExpressions: true,
          disableExternalPreAggregations: true,
          queryType: 'multi',
          disableLimitEnforcing: true,
          context: {
            securityContext: {},
            signedWithPlaygroundAuthSecret: false,
            requestId: 'd592f44e-9c26-4187-aa09-e9d39ca19a88-span-1',
            protocol: 'postgres',
            apiType: 'sql',
            appName: 'NULL'
          },
          apiType: 'sql'
        });

        return { response, queries };
      };

      test('keeps a serialized member expression whose SQL has two member references a dimension', async () => {
        const { response, queries } = await sqlApiQuery({ measures: ['Foo.bar'], dimensions: [serializedSqlFunction] });

        expect(response.error).toBeUndefined();
        expect(queries[0].timeDimensions).toEqual([]);
        expect(queries[0].dimensions).toEqual([
          expect.objectContaining({ cubeName: 'Foo', name: 'x', expressionName: 'x', expression: expect.any(Function) }),
        ]);
      });

      test('parses a serialized PatchMeasure and evaluates its filters', async () => {
        const { response, queries } = await sqlApiQuery({ measures: [serializedPatchMeasure] });

        expect(response.error).toBeUndefined();
        expect(queries[0].measures).toEqual([
          expect.objectContaining({
            cubeName: 'Foo',
            expressionName: 'pm',
            expression: {
              type: 'PatchMeasure',
              sourceMeasure: 'Foo.bar',
              replaceAggregationType: null,
              addFilters: [{ sql: expect.any(Function) }],
            },
          }),
        ]);
      });

      test('parses the member expression of a subquery join', async () => {
        const { response, queries } = await sqlApiQuery({
          measures: ['Foo.bar'],
          subqueryJoins: [{ sql: 'SELECT 1', on: serializedSqlFunction, joinType: 'LEFT', alias: 't' }],
        });

        expect(response.error).toBeUndefined();
        expect(queries[0].subqueryJoins).toEqual([
          expect.objectContaining({ sql: 'SELECT 1', alias: 't', on: expect.objectContaining({ expression: expect.any(Function) }) }),
        ]);
      });

      test('rejects a member path that is not one', async () => {
        const { response } = await sqlApiQuery({ measures: ['Foo'] });

        expect(response.error).toMatch(/^Invalid query format: "measures\[0\]"/);
      });
    });
  });

  describe('transformed query', () => {
    const PLAYGROUND_SECRET = 'playgroundSecret';
    const DEFAULT_TOKEN = 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M';

    const recordSqlOptions = async (devServer: boolean, token: string = DEFAULT_TOKEN, endpoint: string = 'load') => {
      const sqlOptions: any[] = [];
      const recordingCompilerApi = async (ctx: any) => {
        const api = await compilerApi(ctx);
        return {
          ...api,
          getSql: (query: any, options: any) => {
            sqlOptions.push(options);
            return api.getSql();
          },
        };
      };
      const apiGateway = new ApiGateway(API_SECRET, recordingCompilerApi, async () => new AdapterApiMock(), testLogger, {
        standalone: true,
        dataSourceStorage: new DataSourceStorageMock(),
        basePath: '/cubejs-api',
        refreshScheduler: {},
        devServer,
        playgroundAuthSecret: PLAYGROUND_SECRET,
      });
      const app = express();
      app.use(express.json());
      apiGateway.initApp(app);

      await request(app)
        .get(`/cubejs-api/v1/${endpoint}?query=${encodeURIComponent(JSON.stringify({ measures: ['Foo.bar'] }))}`)
        .set('Authorization', token)
        .expect(200);
      return sqlOptions;
    };

    // The pre-aggregation matcher behind it walks every multi-stage member, and
    // only the dev/Playground `/load`, `/sql` and `/dry-run` responses return it.
    test('is not computed for /load outside dev mode', async () => {
      expect(await recordSqlOptions(false)).toEqual([{ includeTransformedQuery: false }]);
    });

    test('is computed in dev mode', async () => {
      expect(await recordSqlOptions(true)).toEqual([{ includeTransformedQuery: true }]);
    });

    test('is computed for a Playground token outside dev mode', async () => {
      const playgroundToken = generateAuthToken({ uid: 5, scope: ['dev-token'] }, {}, PLAYGROUND_SECRET);
      expect(await recordSqlOptions(false, playgroundToken)).toEqual([{ includeTransformedQuery: true }]);
    });

    test.each(['sql', 'dry-run'])('is computed for /%s', async (endpoint) => {
      expect(await recordSqlOptions(false, DEFAULT_TOKEN, endpoint))
        .toEqual([expect.objectContaining({ includeTransformedQuery: true })]);
    });
  });

  describe('/graphql schema visibility', () => {
    test('introspection lists only members visible to the caller', async () => {
      const schemas = new Map<string, any>();
      const metaConfigCalls: any[] = [];
      const visibilityAwareCompilerApi = async () => ({
        async metaConfig(ctx: any, options: any) {
          metaConfigCalls.push(options);
          const privileged = ctx.securityContext?.role === 'admin';
          return {
            compilerId: privileged ? 'compiler-admin' : 'compiler-user',
            cubes: [{
              config: {
                name: 'Orders',
                measures: [{ name: 'Orders.count', type: 'number', isVisible: true }],
                dimensions: [{ name: 'Orders.secret', type: 'string', isVisible: privileged }],
                segments: [],
              },
            }],
          };
        },
        getGraphQLSchema: (compilerId: string) => schemas.get(compilerId),
        setGraphQLSchema: (compilerId: string, schema: any) => schemas.set(compilerId, schema),
      });

      const apiGateway = new ApiGateway(API_SECRET, visibilityAwareCompilerApi, async () => new AdapterApiMock(), testLogger, {
        standalone: true,
        dataSourceStorage: new DataSourceStorageMock(),
        basePath: '/cubejs-api',
        refreshScheduler: {},
      });
      const app = express();
      app.use(express.json());
      apiGateway.initApp(app);

      const fieldsFor = async (role: string) => {
        const res = await request(app)
          .post('/cubejs-api/graphql')
          .set('Authorization', jwt.sign({ role }, API_SECRET))
          .send({ query: '{ __type(name: "OrdersMembers") { fields { name } } }' })
          .expect(200);
        return res.body.data.__type.fields.map((f: any) => f.name);
      };

      expect(await fieldsFor('admin')).toEqual(['count', 'secret']);
      expect(await fieldsFor('user')).toEqual(['count']);
      expect(await fieldsFor('admin')).toEqual(['count', 'secret']);

      expect([...schemas.keys()]).toEqual(['compiler-admin', 'compiler-user']);

      for (const options of metaConfigCalls) {
        expect(options.skipVisibilityPatch).toBeFalsy();
      }
    });

    test('serves a schema without cubes when no member is visible to the caller', async () => {
      const schemas = new Map<string, any>();
      const noVisibleMembersCompilerApi = async () => ({
        async metaConfig() {
          return {
            compilerId: 'compiler-none',
            cubes: [{
              config: {
                name: 'Orders',
                measures: [{ name: 'Orders.count', type: 'number', isVisible: false }],
                dimensions: [{ name: 'Orders.secret', type: 'string', isVisible: false }],
                segments: [],
              },
            }],
          };
        },
        getGraphQLSchema: (compilerId: string) => schemas.get(compilerId),
        setGraphQLSchema: (compilerId: string, schema: any) => schemas.set(compilerId, schema),
      });

      const apiGateway = new ApiGateway(API_SECRET, noVisibleMembersCompilerApi, async () => new AdapterApiMock(), testLogger, {
        standalone: true,
        dataSourceStorage: new DataSourceStorageMock(),
        basePath: '/cubejs-api',
        refreshScheduler: {},
      });
      const app = express();
      app.use(express.json());
      apiGateway.initApp(app);

      const introspection = await request(app)
        .post('/cubejs-api/graphql')
        .set('Authorization', jwt.sign({}, API_SECRET))
        .send({ query: '{ __schema { types { name } } }' })
        .expect(200);

      const typeNames = introspection.body.data.__schema.types.map((t: any) => t.name);
      expect(typeNames).toContain('Query');
      expect(typeNames).not.toContain('Result');
      expect(typeNames.filter((name: string) => name.startsWith('Orders'))).toEqual([]);

      const query = await request(app)
        .post('/cubejs-api/graphql')
        .set('Authorization', jwt.sign({}, API_SECRET))
        .send({ query: '{ cube { orders { count } } }' })
        .expect(400);

      expect(query.body.data).toBeUndefined();
      expect(query.body.errors[0].message).toContain('Cannot query field "cube"');

      const reason = 'No cubes or views have members visible to you. Check the data model and the access policies that apply to your security context.';

      const placeholder = await request(app)
        .post('/cubejs-api/graphql')
        .set('Authorization', jwt.sign({}, API_SECRET))
        .send({ query: '{ no_queries_available __type(name: "Query") { fields { name description } } }' })
        .expect(200);

      expect(placeholder.body.data.no_queries_available).toEqual(reason);
      expect(placeholder.body.data.__type.fields).toEqual([{ name: 'no_queries_available', description: reason }]);
    });
  });

  describe('/v1/sql endpoint dataSource', () => {
    test('returns dataSource for single query', async () => {
      const { app } = await createApiGateway();
      const query = JSON.stringify({ measures: ['Foo.bar'] });

      const res = await request(app)
        .get(`/cubejs-api/v1/sql?query=${encodeURIComponent(query)}`)
        .set('Authorization', 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M')
        .expect(200);

      expect(res.body).toHaveProperty('sql');
      expect(res.body).toHaveProperty('dataSource');
      expect(res.body.dataSource).toBe('default');
    });

    test('returns dataSource for blending query', async () => {
      const { app } = await createApiGateway();
      const query = JSON.stringify([
        { measures: ['Foo.bar'], timeDimensions: [{ dimension: 'Foo.time', granularity: 'day' }] },
        { measures: ['Foo.bar'], timeDimensions: [{ dimension: 'Foo.time', granularity: 'day' }] }
      ]);

      const res = await request(app)
        .get(`/cubejs-api/v1/sql?query=${encodeURIComponent(query)}`)
        .set('Authorization', 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M')
        .expect(200);

      expect(Array.isArray(res.body)).toBe(true);
      expect(res.body.length).toBe(2);
      res.body.forEach((item: any) => {
        expect(item).toHaveProperty('sql');
        expect(item).toHaveProperty('dataSource');
        expect(item.dataSource).toBe('default');
      });
    });
  });

  describe('/cubejs-system/v1', () => {
    const scheduledRefreshContextsFactory = () => ([
      { securityContext: { foo: 'bar' } },
      { securityContext: { bar: 'foo' } }
    ]);

    const scheduledRefreshTimeZonesFactory = () => (['UTC', 'America/Los_Angeles']);

    const appPrepareFactory = async (scope?: string[], options: Partial<ApiGatewayOptions> = {}) => {
      const playgroundAuthSecret = 'test12345';
      const { app } = await createApiGateway(
        new AdapterApiMock(),
        new DataSourceStorageMock(),
        {
          basePath: 'awesomepathtotest',
          playgroundAuthSecret,
          refreshScheduler: () => new RefreshSchedulerMock(),
          scheduledRefreshContexts: () => Promise.resolve(scheduledRefreshContextsFactory()),
          scheduledRefreshTimeZones: scheduledRefreshTimeZonesFactory,
          ...options
        }
      );
      const token = generateAuthToken({ uid: 5, scope }, {}, playgroundAuthSecret);
      const tokenUser = generateAuthToken({ uid: 5, }, {}, API_SECRET);

      return { app, token, tokenUser };
    };

    const notAllowedTestFactory = ({ route, method = 'get' }) => async () => {
      const { app } = await appPrepareFactory();
      return request(app)[method](`/cubejs-system/v1/${route}`)
        .set('Content-type', 'application/json')
        .expect(403);
    };

    const notAllowedWithUserTokenTestFactory = ({ route, method = 'get' }) => async () => {
      const { app, tokenUser } = await appPrepareFactory();

      return request(app)[method](`/cubejs-system/v1/${route}`)
        .set('Content-type', 'application/json')
        .set('Authorization', `Bearer ${tokenUser}`)
        .expect(403);
    };

    const notExistsTestFactory = ({ route, method = 'get' }) => async () => {
      const { app } = await createApiGateway();

      return request(app)[method](`/cubejs-system/v1/${route}`)
        .set('Content-type', 'application/json')
        .expect(404);
    };

    const successTestFactory = ({ route, method = 'get', successBody = {}, successResult, scope = ['dev-token'] }) => async () => {
      const { app, token } = await appPrepareFactory(scope);

      const req = request(app)[method](`/cubejs-system/v1/${route}`)
        .set('Content-type', 'application/json')
        .set('Authorization', `Bearer ${token}`)
        .expect(200);

      if (method === 'post') {
        req.send(successBody);
      }

      const res = await req;
      expect(res.body).toMatchObject(successResult);
    };

    /*
     Test using this is commented out below
    const wrongPayloadsTestFactory = ({ route, wrongPayloads, scope }: {
      route: string,
      method: string,
      scope?: string[],
      wrongPayloads: {
        result: {
          status: number,
          error: string
        },
        body: {},
      }[]
    }) => async () => {
      const { app, token } = await appPrepareFactory(scope);

      for (const payload of wrongPayloads) {
        const req = request(app).post(`/cubejs-system/v1/${route}`)
          .set('Content-type', 'application/json')
          .set('Authorization', `Bearer ${token}`)
          .expect(payload.result.status);

        req.send(payload.body);
        const res = await req;
        expect(res.body.error).toBe(payload.result.error);
      }
    };
    */

    const testConfigs = [
      { route: 'context', successResult: { basePath: 'awesomepathtotest' } },
      { route: 'pre-aggregations', successResult: { preAggregations: preAggregationsResultFactory() } },
      { route: 'pre-aggregations/security-contexts', successResult: { securityContexts: scheduledRefreshContextsFactory().map(obj => obj.securityContext) } },
      { route: 'pre-aggregations/timezones', successResult: { timezones: scheduledRefreshTimeZonesFactory() } },
      {
        route: 'pre-aggregations/partitions',
        method: 'post',
        successBody: {
          query: {
            timezones: ['UTC'],
            preAggregations: [
              {
                id: 'cube.preAggregationName'
              }
            ]
          }
        },
        successResult: { preAggregationPartitions: preAggregationPartitionsResultFactory() }
      }
    ];

    testConfigs.forEach((config) => {
      describe(`/cubejs-system/v1/${config.route}`, () => {
        test('not allowed', notAllowedTestFactory(config));
        test('not allowed with user token', notAllowedWithUserTokenTestFactory(config));
        test('not route (works only with playgroundAuthSecret)', notExistsTestFactory(config));
        test('success', successTestFactory(config));
        /* if (config.method === 'post' && config.wrongPayloads?.length) {
          test('wrong params', wrongPayloadsTestFactory(config));
        } */
      });
    });

    describe('requires the dev-token scope', () => {
      const routes = [
        ['get', 'context'],
        ['get', 'pre-aggregations'],
        ['get', 'pre-aggregations/security-contexts'],
        ['get', 'pre-aggregations/timezones'],
        ['post', 'pre-aggregations/partitions'],
        ['post', 'pre-aggregations/preview'],
        ['post', 'pre-aggregations/build'],
        ['post', 'pre-aggregations/queue'],
        ['post', 'pre-aggregations/cancel'],
      ];

      test.each(routes)('rejects a playground-signed token with no scope on %s %s', async (method, route) => {
        const { app, token } = await appPrepareFactory();

        await request(app)[method](`/cubejs-system/v1/${route}`)
          .set('Authorization', `Bearer ${token}`)
          .expect(403);
      });

      test.each(routes)('rejects a playground-signed token scoped to something else on %s %s', async (method, route) => {
        const { app, token } = await appPrepareFactory(['sql-runner']);

        await request(app)[method](`/cubejs-system/v1/${route}`)
          .set('Authorization', `Bearer ${token}`)
          .expect(403);
      });

      test.each(routes)('rejects a request without a token in dev mode on %s %s', async (method, route) => {
        const { app } = await createApiGateway(
          new AdapterApiMock(),
          new DataSourceStorageMock(),
          { playgroundAuthSecret: 'test12345', devServer: true }
        );

        await request(app)[method](`/cubejs-system/v1/${route}`).expect(403);
      });
    });

    test('pre-aggregations/timezones awaits an async scheduledRefreshTimeZones', async () => {
      const { app, token } = await appPrepareFactory(['dev-token'], {
        scheduledRefreshTimeZones: async () => scheduledRefreshTimeZonesFactory()
      });

      const res = await request(app).get('/cubejs-system/v1/pre-aggregations/timezones')
        .set('Authorization', `Bearer ${token}`)
        .expect(200);

      expect(res.body).toEqual({ timezones: scheduledRefreshTimeZonesFactory() });
    });

    test('pre-aggregations/timezones returns an error when scheduledRefreshTimeZones rejects', async () => {
      const { app, token } = await appPrepareFactory(['dev-token'], {
        scheduledRefreshTimeZones: async () => {
          throw new Error('Time zones are unavailable');
        }
      });

      const res = await request(app).get('/cubejs-system/v1/pre-aggregations/timezones')
        .set('Authorization', `Bearer ${token}`)
        .expect(500);

      expect(res.body.error).toContain('Time zones are unavailable');
    });

    test('pre-aggregations reads refresh SQL without expanding partitions', async () => {
      const listSpy = jest.spyOn(RefreshSchedulerMock.prototype, 'preAggregationsWithRefreshSql');
      const partitionsSpy = jest.spyOn(RefreshSchedulerMock.prototype, 'preAggregationPartitions');

      try {
        const { app, token } = await appPrepareFactory(['dev-token']);

        const res = await request(app).get('/cubejs-system/v1/pre-aggregations?cacheOnly=true')
          .set('Content-type', 'application/json')
          .set('Authorization', `Bearer ${token}`)
          .expect(200);

        expect(res.body).toEqual({ preAggregations: preAggregationsResultFactory() });
        expect(partitionsSpy).not.toHaveBeenCalled();
        expect(listSpy).toHaveBeenCalledWith(
          expect.anything(),
          expect.objectContaining({
            timezones: scheduledRefreshTimeZonesFactory(),
            preAggregations: preAggregationsResultFactory().map(({ id }) => ({ id, cacheOnly: true, metaOnly: false })),
          })
        );
      } finally {
        listSpy.mockRestore();
        partitionsSpy.mockRestore();
      }
    });

    test('pre-aggregations/partitions passes Joi-converted flags to the refresh scheduler', async () => {
      const partitionsSpy = jest.spyOn(RefreshSchedulerMock.prototype, 'preAggregationPartitions');

      try {
        const { app, token } = await appPrepareFactory(['dev-token']);

        await request(app).post('/cubejs-system/v1/pre-aggregations/partitions')
          .set('Content-type', 'application/json')
          .set('Authorization', `Bearer ${token}`)
          .send({ query: { preAggregations: [{ id: 'cube.preAggregationName', cacheOnly: 'false', metaOnly: 'true' }] } })
          .expect(200);

        // A raw 'false' string is truthy and would make the scheduler skip the build.
        expect(partitionsSpy).toHaveBeenCalledWith(
          expect.anything(),
          expect.objectContaining({
            preAggregations: [{ id: 'cube.preAggregationName', cacheOnly: false, metaOnly: true }],
          })
        );
      } finally {
        partitionsSpy.mockRestore();
      }
    });
    test('pre-aggregations/partitions reports what the refresh groups of a partition serve', async () => {
      const partitionsSpy = jest.spyOn(RefreshSchedulerMock.prototype, 'preAggregationPartitions')
        .mockImplementation(async () => preAggregationPartitionsResultFactory().map(p => ({
          ...p,
          partitions: [
            {
              tableName: 'dev_pre_aggregations.usage_usages20210430',
              refreshGroups: [{ id: 'usage.etl', invalidateKeyQueries: [['SELECT 1', []]], version: 'v1' }],
              timezone: 'UTC',
            },
            { tableName: 'dev_pre_aggregations.usage_usages20210501' },
          ],
        })));

      try {
        const { app, token } = await appPrepareFactory(['dev-token']);

        const res = await request(app).post('/cubejs-system/v1/pre-aggregations/partitions')
          .set('Content-type', 'application/json')
          .set('Authorization', `Bearer ${token}`)
          .send({ query: { preAggregations: [{ id: 'cube.preAggregationName' }], expand: ['partitions.refreshGroupSnapshots'] } })
          .expect(200);

        expect(res.body.preAggregationPartitions[0].partitions).toEqual([
          {
            refreshGroupSnapshots: {
              servedTable: 'dev_pre_aggregations.usage_usages20210430_served',
              refreshGroups: [{ id: 'usage.etl' }],
            },
          },
          {},
        ]);
      } finally {
        partitionsSpy.mockRestore();
      }
    });
    test('pre-aggregations/partitions passes each partition\'s tables, to report what its newest one is built for', async () => {
      const partitionsSpy = jest.spyOn(RefreshSchedulerMock.prototype, 'preAggregationPartitions')
        .mockImplementation(async () => preAggregationPartitionsResultFactory().map(p => ({
          ...p,
          partitions: [{
            tableName: 'dev_pre_aggregations.usage_usages20210430',
            refreshGroups: [{ id: 'usage.etl', invalidateKeyQueries: [['SELECT 1', []]], version: 'v1' }],
            timezone: 'UTC',
          }],
        })));
      const statusesSpy = jest.spyOn(AdapterApiMock.prototype, 'getRefreshGroupPartitionStatuses');

      try {
        const { app, token } = await appPrepareFactory(['dev-token']);

        await request(app).post('/cubejs-system/v1/pre-aggregations/partitions')
          .set('Content-type', 'application/json')
          .set('Authorization', `Bearer ${token}`)
          .send({ query: { preAggregations: [{ id: 'cube.preAggregationName' }], expand: ['partitions.refreshGroupSnapshots'] } })
          .expect(200);

        expect(statusesSpy).toHaveBeenCalledWith([expect.objectContaining({
          partitionTableName: 'dev_pre_aggregations.usage_usages20210430',
          structureVersion: 'osacmcoe',
          versionEntries: preAggregationVersionEntriesResultFactory().versionEntriesByTableName['dev_pre_aggregations.usage_usages20210430'],
        })]);
      } finally {
        partitionsSpy.mockRestore();
        statusesSpy.mockRestore();
      }
    });
    test('pre-aggregations/partitions reads no refresh group snapshots unless they are expanded', async () => {
      const partitionsSpy = jest.spyOn(RefreshSchedulerMock.prototype, 'preAggregationPartitions')
        .mockImplementation(async () => preAggregationPartitionsResultFactory().map(p => ({
          ...p,
          partitions: [{
            tableName: 'dev_pre_aggregations.usage_usages20210430',
            refreshGroups: [{ id: 'usage.etl', invalidateKeyQueries: [['SELECT 1', []]], version: 'v1' }],
            timezone: 'UTC',
          }],
        })));
      const statusesSpy = jest.spyOn(AdapterApiMock.prototype, 'getRefreshGroupPartitionStatuses');

      try {
        const { app, token } = await appPrepareFactory(['dev-token']);

        await request(app).post('/cubejs-system/v1/pre-aggregations/partitions')
          .set('Content-type', 'application/json')
          .set('Authorization', `Bearer ${token}`)
          .send({ query: { preAggregations: [{ id: 'cube.preAggregationName' }], expand: ['partitions.meta'] } })
          .expect(200);

        expect(statusesSpy).not.toHaveBeenCalled();
      } finally {
        partitionsSpy.mockRestore();
        statusesSpy.mockRestore();
      }
    });
  });

  describe('/v1/pre-aggregations/jobs', () => {
    const scheduledRefreshContextsFactory = () => ([
      { securityContext: { foo: 'bar' } },
      { securityContext: { bar: 'foo' } }
    ]);

    const scheduledRefreshTimeZonesFactory = () => (['UTC', 'America/Los_Angeles']);

    const appPrepareFactory = async (scope: string[]) => {
      const playgroundAuthSecret = 'test12345';
      const { app } = await createApiGateway(
        new AdapterApiMock(),
        new DataSourceStorageMock(),
        {
          basePath: '/test',
          playgroundAuthSecret,
          refreshScheduler: () => new RefreshSchedulerMock(),
          scheduledRefreshContexts: () => Promise.resolve(scheduledRefreshContextsFactory()),
          scheduledRefreshTimeZones: scheduledRefreshTimeZonesFactory,
          contextToApiScopes: () => Promise.resolve(<ApiScopesTuple>scope)
        }
      );
      const token = generateAuthToken({ uid: 5, scope }, {}, playgroundAuthSecret);
      const tokenUser = generateAuthToken({ uid: 5, scope }, {}, API_SECRET);

      return { app, token, tokenUser };
    };

    test('no input', async () => {
      const { app, tokenUser } = await appPrepareFactory(['graphql', 'data', 'meta', 'jobs']);

      const req = request(app).post('/test/v1/pre-aggregations/jobs')
        .set('Content-type', 'application/json')
        .set('Authorization', `Bearer ${tokenUser}`);

      const res = await req;
      expect(res.status).toEqual(400);
      expect(res.body.error).toEqual('No job description provided');
    });

    test('invalid input action', async () => {
      const { app, tokenUser } = await appPrepareFactory(['graphql', 'data', 'meta', 'jobs']);

      const req = request(app).post('/test/v1/pre-aggregations/jobs')
        .set('Content-type', 'application/json')
        .set('Authorization', `Bearer ${tokenUser}`)
        .send({ action: 'patch' });

      const res = await req;
      expect(res.status).toEqual(400);
      expect(res.body.error.includes('Invalid Job query format')).toBeTruthy();
    });

    test('invalid input date range', async () => {
      const { app, tokenUser } = await appPrepareFactory(['graphql', 'data', 'meta', 'jobs']);

      let req = request(app).post('/test/v1/pre-aggregations/jobs')
        .set('Content-type', 'application/json')
        .set('Authorization', `Bearer ${tokenUser}`)
        .send({
          action: 'post',
          selector: {
            contexts: [{ securityContext: {} }],
            timezones: ['UTC', 'America/Los_Angeles'],
            dateRange: ['invalid string', '2020-02-20']
          }
        });

      let res = await req;
      expect(res.status).toEqual(400);
      expect(res.body.error.includes('Cannot parse selector date range')).toBeTruthy();

      req = request(app).post('/test/v1/pre-aggregations/jobs')
        .set('Content-type', 'application/json')
        .set('Authorization', `Bearer ${tokenUser}`)
        .send({
          action: 'post',
          selector: {
            contexts: [{ securityContext: {} }],
            timezones: ['UTC', 'America/Los_Angeles'],
            dateRange: ['2020-02-20', 'invalid string']
          }
        });

      res = await req;
      expect(res.status).toEqual(400);
      expect(res.body.error.includes('Cannot parse selector date range')).toBeTruthy();
    });

    // https://github.com/cube-js/cube/issues/11313
    test('job queue status is reported per job data source, not only for the default one', async () => {
      // Constructed off the prototype (bypassing the constructor, which requires a full
      // native SQL server) since getPreAggJobQueueStatus doesn't use instance state.
      const apiGateway = Object.create(ApiGateway.prototype);

      const job: PreAggJob = {
        request: 'request-id',
        context: { securityContext: {} },
        preagg: 'orders_test.main',
        table: 'orders_test_main',
        target: 'orders_test_main_20200101',
        structure: 'structure-version',
        content: 'content-version',
        updated: 1,
        key: [],
        status: 'scheduled',
        timezone: 'UTC',
        dataSource: 'test_ds',
      };

      // Mimics QueryOrchestrator#getPreAggregationQueueStates, which defaults
      // its dataSource argument to 'default' and only returns queue entries
      // that were scheduled on the requested data source's queue.
      const orchestrator = {
        getPreAggregationQueueStates: jest.fn((dataSource = 'default') => {
          if (dataSource !== job.dataSource) {
            return [];
          }
          return [{
            queryHandler: 'query',
            query: {
              requestId: job.request,
              newVersionEntry: {
                table_name: job.table,
                structure_version: job.structure,
                content_version: job.content,
                last_updated_at: job.updated,
              },
            },
            status: ['active'],
          }];
        }),
      };

      const status = await (apiGateway as any).getPreAggJobQueueStatus(orchestrator, job, job.dataSource);

      expect(orchestrator.getPreAggregationQueueStates).toHaveBeenCalledWith(job.dataSource);
      expect(status).toEqual('processing');
    });

    // https://github.com/cube-js/cube/issues/11615
    describe('job result status', () => {
      const jobFor = (overrides: Partial<PreAggJob> = {}): PreAggJob => ({
        request: 'request-id',
        context: { securityContext: {} },
        preagg: 'orders_test.main',
        table: 'orders_test_main',
        target: 'orders_test_main_20200101',
        structure: 'structure-version',
        content: 'content-version',
        updated: 1,
        key: [],
        status: 'posted',
        timezone: 'UTC',
        dataSource: 'test_ds',
        ...overrides,
      });

      const compiler = {
        preAggregations: async () => ([
          { id: 'orders_dep.main', cube: 'orders_dep', dataSource: 'dep_ds', preAggregation: { external: false } },
          { id: 'orders_test.main', cube: 'orders_test', dataSource: 'model_ds', preAggregation: { external: true } },
        ]),
        preAggregationsSchema: 'stb_pre_aggregations',
      };

      const resultStatus = async (job: PreAggJob, orchestrator: any) => {
        const apiGateway = Object.create(ApiGateway.prototype);
        return (apiGateway as any).getPreAggJobResultStatus(
          job.request,
          orchestrator,
          compiler,
          job,
          job.dataSource,
          'job-token',
        );
      };

      test('is checked on the data source resolved for the job', async () => {
        const orchestrator = { isPartitionExist: jest.fn(async () => [true, 'done']) };
        const job = jobFor();

        await expect(resultStatus(job, orchestrator)).resolves.toEqual('done');

        expect(orchestrator.isPartitionExist).toHaveBeenCalledWith(
          job.request,
          true,
          'test_ds',
          compiler.preAggregationsSchema,
          job.target,
          job.key,
          'job-token',
        );
      });

      test('reports a pre-aggregation the model no longer has', async () => {
        const orchestrator = { isPartitionExist: jest.fn() };

        await expect(
          resultStatus(jobFor({ preagg: 'orders_test.dropped' }), orchestrator)
        ).resolves.toEqual('pre_agg_not_found');

        expect(orchestrator.isPartitionExist).not.toHaveBeenCalled();
      });

      // Everywhere, because a queue lookup left on the default data source finds nothing
      // and a build that is still scheduled then reads as a missing partition.
      // TODO(1.8): goes away with the fallback in preAggregationsJobsGET.
      test('a job with no recorded data source resolves it from the model everywhere', async () => {
        const apiGateway = Object.create(ApiGateway.prototype);
        const job = jobFor({ dataSource: undefined as any, status: 'scheduled' });
        const orchestrator = {
          getPreAggregationQueueStates: jest.fn(async () => []),
          isPartitionExist: jest.fn(async () => [false, 'missing_partition']),
        };
        apiGateway.refreshScheduler = () => ({
          getCachedBuildJobs: async () => [{ job, token: 'job-token' }],
        });
        apiGateway.getAdapterApi = async () => orchestrator;
        apiGateway.getCompilerApi = async () => compiler;

        const [item] = await (apiGateway as any).preAggregationsJobsGET(
          {},
          { requestId: 'request-id' },
          ['job-token'],
        );

        expect(item.status).toEqual('missing_partition');
        expect(item.selector.dataSources).toEqual(['model_ds']);
        expect(orchestrator.getPreAggregationQueueStates).toHaveBeenCalledWith('model_ds');
        expect(orchestrator.isPartitionExist).toHaveBeenCalledWith(
          'request-id',
          true,
          'model_ds',
          compiler.preAggregationsSchema,
          job.target,
          job.key,
          'job-token',
        );
      });

      // A deployment can build a refresh group through jobs alone, with no refresh worker
      describe('refresh groups of finished jobs', () => {
        const groupedCompiler = {
          ...compiler,
          preAggregations: async () => ([
            { id: 'orders_dep.main', cube: 'orders_dep', dataSource: 'dep_ds', preAggregation: { external: false } },
            {
              id: 'orders_test.main',
              cube: 'orders_test',
              dataSource: 'model_ds',
              preAggregation: { external: true, refreshGroup: 'orders_test.etl' },
            },
          ]),
        };

        // The status of each job by token: a job whose cached status is final isn't checked again
        const statuses = async (jobs: Record<string, PreAggJob>, checked: Record<string, string>) => {
          const apiGateway = Object.create(ApiGateway.prototype);
          const refreshScheduler = {
            getCachedBuildJobs: async (_ctx, tokens: string[]) => tokens.map(token => ({ job: jobs[token], token })),
            updateRefreshGroupSnapshotsAfterJobs: jest.fn(async () => undefined),
          };
          apiGateway.refreshScheduler = () => refreshScheduler;
          apiGateway.getAdapterApi = async () => ({
            getPreAggregationQueueStates: async () => [],
            isPartitionExist: async (_request, _external, _dataSource, _schema, _target, _key, token: string) => [
              true,
              checked[token],
            ],
            getRefreshGroupPartitionStatuses: async (partitions: unknown[]) => partitions.map(() => ({ servedTable: null, refreshGroups: [] })),
          });
          apiGateway.getCompilerApi = async () => groupedCompiler;

          const response = await (apiGateway as any).preAggregationsJobsGET(
            {},
            { requestId: 'request-id' },
            Object.keys(jobs),
          );
          // The update runs after the response
          await new Promise(resolve => setImmediate(resolve));
          return { response, update: refreshScheduler.updateRefreshGroupSnapshotsAfterJobs };
        };

        test('are recorded after the response, which doesn\'t wait for them', async () => {
          const apiGateway = Object.create(ApiGateway.prototype);
          let finishUpdate: () => void = () => undefined;
          apiGateway.refreshScheduler = () => ({
            getCachedBuildJobs: async () => [{ job: jobFor({ status: 'posted' }), token: 'building' }],
            updateRefreshGroupSnapshotsAfterJobs: () => new Promise<void>(resolve => {
              finishUpdate = resolve;
            }),
          });
          apiGateway.getAdapterApi = async () => ({
            getPreAggregationQueueStates: async () => [],
            isPartitionExist: async () => [true, 'done'],
            getRefreshGroupPartitionStatuses: async (partitions: unknown[]) => partitions.map(() => ({ servedTable: null, refreshGroups: [] })),
          });
          apiGateway.getCompilerApi = async () => groupedCompiler;

          const [item] = await (apiGateway as any).preAggregationsJobsGET({}, { requestId: 'request-id' }, ['building']);
          expect(item.status).toEqual('done');
          finishUpdate();
        });

        test('are recorded for the jobs a request finds done', async () => {
          const { update } = await statuses({
            built: jobFor({ status: 'done' }),
            building: jobFor({ status: 'posted', timezone: 'America/Los_Angeles' }),
            other: jobFor({ status: 'posted', preagg: 'orders_dep.main' }),
          }, { building: 'done', other: 'done' });

          // A job read back as done had its groups recorded by the request that found it so
          expect(update).toHaveBeenCalledTimes(1);
          expect(update).toHaveBeenCalledWith(expect.anything(), ['America/Los_Angeles'], ['orders_test.etl']);
        });

        test('are recorded while other jobs of the request still build', async () => {
          // A client may poll only the tokens it still waits on, so a later request may not ask for this one
          const { update } = await statuses({
            built: jobFor({ status: 'posted' }),
            building: jobFor({ status: 'posted', preagg: 'orders_dep.main' }),
          }, { built: 'done', building: 'processing' });

          expect(update).toHaveBeenCalledWith(expect.anything(), ['UTC'], ['orders_test.etl']);
        });

        test('aren\'t recorded for a job that failed', async () => {
          const { update } = await statuses({ failed: jobFor({ status: 'posted' }) }, { failed: 'failure: error' });

          expect(update).not.toHaveBeenCalled();
        });

        test('report the table their snapshots serve for the job\'s partition', async () => {
          const refreshGroups: RefreshGroupDescription[] = [{ id: 'orders_test.etl', invalidateKeyQueries: [['SELECT MAX(loaded_at) FROM loads', []]], version: 'v1' }];
          const snapshots = {
            servedTable: 'orders_test_main_20200101',
            refreshGroups: [{ id: 'orders_test.etl', snapshot: { watermark: '1', updatedAt: 1, table: 'orders_test_main_20200101' } }],
          };
          const getRefreshGroupPartitionStatuses = jest.fn(async () => [snapshots]);
          const apiGateway = Object.create(ApiGateway.prototype);
          apiGateway.refreshScheduler = () => ({
            getCachedBuildJobs: async () => [
              { job: jobFor({ status: 'done', refreshGroups, refreshGroupsSchema: 'source_pre_aggregations' }), token: 'grouped' },
              { job: jobFor({ status: 'done', preagg: 'orders_dep.main' }), token: 'ungrouped' },
            ],
            updateRefreshGroupSnapshotsAfterJobs: async () => undefined,
          });
          apiGateway.getAdapterApi = async () => ({ getPreAggregationQueueStates: async () => [], getRefreshGroupPartitionStatuses });
          apiGateway.getCompilerApi = async () => ({ ...groupedCompiler, preAggregationsSchema: 'stb_pre_aggregations' });

          const [grouped, ungrouped] = await (apiGateway as any).preAggregationsJobsGET({}, { requestId: 'request-id' }, ['grouped', 'ungrouped']);
          expect(grouped.refreshGroupSnapshots).toEqual(snapshots);
          expect(ungrouped.refreshGroupSnapshots).toBeUndefined();
          expect(getRefreshGroupPartitionStatuses).toHaveBeenCalledWith([{
            refreshGroups,
            partitionTableName: 'orders_test_main',
            structureVersion: 'structure-version',
            timezone: 'UTC',
            // The schema the description keys the snapshot by, not the compiler's
            preAggregationsSchema: 'source_pre_aggregations',
          }]);
        });

        test('are not recorded when no job has just finished', async () => {
          const running = await statuses({
            building: jobFor({ status: 'posted' }),
          }, { building: 'missing_partition' });
          expect(running.update).not.toHaveBeenCalled();

          const polledAgain = await statuses({
            built: jobFor({ status: 'done' }),
            failed: jobFor({ status: 'failure: error' }),
          }, {});
          expect(polledAgain.update).not.toHaveBeenCalled();

          const ungrouped = await statuses({
            other: jobFor({ status: 'posted', preagg: 'orders_dep.main' }),
          }, { other: 'done' });
          expect(ungrouped.update).not.toHaveBeenCalled();
        });
      });
    });

    describe('extendContext', () => {
      type SecurityContext = { tenant: string, datasources?: { databricks: { tenant: string } } };

      // A model that reads what extendContext added into securityContext at compile time.
      const prepare = async () => {
        const compiledWith: SecurityContext[] = [];
        const compiledContexts: Record<string, unknown>[] = [];
        const jobCompilerApi = async (ctx: { securityContext: SecurityContext }) => {
          compiledWith.push(ctx.securityContext);
          compiledContexts.push(ctx);
          // Throws "Cannot read properties of undefined" without the extension.
          const { tenant } = ctx.securityContext.datasources!.databricks;
          return {
            preAggregations: async () => preAggregationsResultFactory()
              .map(p => ({ ...p, dataSource: `ds_${tenant}` })),
          };
        };

        const postedJobContexts: { securityContext: SecurityContext }[] = [];
        const extendContext = jest.fn((req: Request) => ({
          securityContext: {
            ...req.securityContext,
            datasources: { databricks: { tenant: req.securityContext.tenant } },
          },
          // An extension only the caller's security context gets.
          ...(req.securityContext.tenant === 'caller' ? { callerOnly: true } : {}),
        }));
        const refreshScheduler = {
          postBuildJobs: jest.fn(async (ctx, _options, jobContext) => {
            postedJobContexts.push(jobContext);
            return [`token_${ctx.securityContext.tenant}`];
          }),
          getCachedBuildJobs: jest.fn(async (_ctx, tokens: string[]) => tokens.map((token) => ({
            token,
            job: <PreAggJob>{
              request: 'request-id',
              context: { securityContext: { tenant: token.split('_')[1] } },
              preagg: 'Usage.usages',
              table: 'usage_usages',
              target: 'usage_usages_20210430',
              structure: 'structure',
              content: 'content',
              updated: 1,
              key: [],
              status: 'done',
              timezone: 'UTC',
              dataSource: 'default',
            },
          }))),
        };

        const apiGateway = new ApiGateway(
          API_SECRET,
          <any>jobCompilerApi,
          async () => new AdapterApiMock(),
          testLogger,
          {
            standalone: true,
            dataSourceStorage: new DataSourceStorageMock(),
            basePath: '/test',
            refreshScheduler: () => refreshScheduler,
            contextToApiScopes: () => Promise.resolve(<ApiScopesTuple>['jobs']),
            extendContext,
          }
        );
        const app = express();
        app.use(express.json());
        apiGateway.initApp(app);

        const token = generateAuthToken({ tenant: 'caller' }, {}, API_SECRET);

        return { app, token, compiledWith, compiledContexts, postedJobContexts, extendContext };
      };

      const extended = (tenant: string) => expect.objectContaining({
        tenant,
        datasources: { databricks: { tenant } },
      });

      test('applies to each POST selector context', async () => {
        const { app, token, compiledWith, compiledContexts, postedJobContexts } = await prepare();

        const res = await request(app).post('/test/v1/pre-aggregations/jobs')
          .set('Content-type', 'application/json')
          .set('Authorization', `Bearer ${token}`)
          .send({
            action: 'post',
            selector: {
              contexts: [{ securityContext: { tenant: 'a' } }, { securityContext: { tenant: 'b' } }],
              timezones: ['UTC'],
            },
          });

        expect(res.body).toEqual(['token_a', 'token_b']);
        expect(res.status).toEqual(200);
        expect(compiledWith).toEqual([extended('a'), extended('b')]);
        // Nothing the caller's extendContext returned leaks into a job's context.
        compiledContexts.forEach(ctx => expect(ctx).not.toHaveProperty('callerOnly'));
        // The job keeps the context it was posted with, not the extended one.
        expect(postedJobContexts).toEqual([
          { securityContext: { tenant: 'a' } },
          { securityContext: { tenant: 'b' } },
        ]);
      });

      test('applies to the context of each job on GET', async () => {
        const { app, token, compiledWith, extendContext } = await prepare();

        const res = await request(app).post('/test/v1/pre-aggregations/jobs')
          .set('Content-type', 'application/json')
          .set('Authorization', `Bearer ${token}`)
          .send({ action: 'get', tokens: ['token_a_1', 'token_a_2', 'token_b_1'] });

        expect(res.status).toEqual(200);
        expect(res.body.map(({ status }) => status)).toEqual(['done', 'done', 'done']);
        expect(res.body.map(({ selector }) => selector.contexts)).toEqual([
          [{ securityContext: { tenant: 'a' } }],
          [{ securityContext: { tenant: 'a' } }],
          [{ securityContext: { tenant: 'b' } }],
        ]);
        // Once for the request itself, then once per distinct job security context.
        const extendedTenants = extendContext.mock.calls.map(([req]) => req.securityContext.tenant);
        expect(extendedTenants.sort()).toEqual(['a', 'b', 'caller']);
        expect(compiledWith).toEqual(expect.arrayContaining([extended('a'), extended('b')]));
        expect(compiledWith).not.toContainEqual(expect.objectContaining({ tenant: 'caller' }));
      });
    });

    describe('force and dryRun', () => {
      const prepare = async () => {
        const job = <PreAggJob>{
          request: 'request-id',
          context: { securityContext: { tenant: 'a' } },
          preagg: 'Usage.usages',
          table: 'usage_usages',
          target: 'usage_usages_20210430',
          structure: 'structure',
          content: 'content',
          updated: 1,
          key: [],
          status: 'outdated',
          timezone: 'UTC',
          dataSource: 'default',
        };
        const refreshScheduler = {
          postBuildJobs: jest.fn(async () => ['token']),
          getBuildJobsStatus: jest.fn(async () => [job]),
        };
        const apiGateway = new ApiGateway(
          API_SECRET,
          <any>(async () => ({ preAggregations: async () => preAggregationsResultFactory() })),
          async () => new AdapterApiMock(),
          testLogger,
          {
            standalone: true,
            dataSourceStorage: new DataSourceStorageMock(),
            basePath: '/test',
            refreshScheduler: () => refreshScheduler,
            contextToApiScopes: () => Promise.resolve(<ApiScopesTuple>['jobs']),
          }
        );
        const app = express();
        app.use(express.json());
        apiGateway.initApp(app);

        const token = generateAuthToken({ tenant: 'caller' }, {}, API_SECRET);
        const post = (selector: Record<string, unknown>) => request(app).post('/test/v1/pre-aggregations/jobs')
          .set('Content-type', 'application/json')
          .set('Authorization', `Bearer ${token}`)
          .send({
            action: 'post',
            selector: { contexts: [{ securityContext: { tenant: 'a' } }], timezones: ['UTC'], ...selector },
          });

        return { post, refreshScheduler };
      };

      test('forces builds by default', async () => {
        const { post, refreshScheduler } = await prepare();

        const res = await post({});

        expect(res.status).toEqual(200);
        expect(res.body).toEqual(['token']);
        expect(refreshScheduler.postBuildJobs).toHaveBeenCalledWith(
          expect.anything(),
          expect.objectContaining({ forceBuildPreAggregations: true }),
          expect.anything(),
        );
      });

      test('passes force: false to the scheduler', async () => {
        const { post, refreshScheduler } = await prepare();

        const res = await post({ force: false });

        expect(res.status).toEqual(200);
        expect(refreshScheduler.postBuildJobs).toHaveBeenCalledWith(
          expect.anything(),
          expect.objectContaining({ forceBuildPreAggregations: false }),
          expect.anything(),
        );
      });

      test('a dry run answers with partition statuses and posts no job', async () => {
        const { post, refreshScheduler } = await prepare();

        const res = await post({ dryRun: true });

        expect(res.status).toEqual(200);
        expect(refreshScheduler.postBuildJobs).not.toHaveBeenCalled();
        expect(res.body).toEqual([{
          table: 'usage_usages_20210430',
          status: 'outdated',
          selector: {
            cubes: ['Usage'],
            preAggregations: ['Usage.usages'],
            contexts: [{ securityContext: { tenant: 'a' } }],
            timezones: ['UTC'],
            dataSources: ['default'],
          },
        }]);
      });

      test('rejects a non-boolean dryRun', async () => {
        const { post } = await prepare();

        const res = await post({ dryRun: 'yes' });

        expect(res.status).toEqual(400);
        expect(res.body.error).toContain('dryRun');
      });
    });
  });

  describe('healtchecks', () => {
    test('readyz (standalone)', async () => {
      const { app, adapterApi } = await createApiGateway();

      const res = await request(app)
        .get('/readyz')
        .set('Content-type', 'application/json')
        .expect(200);

      expect(res.body).toMatchObject({ health: 'HEALTH' });

      console.log(adapterApi);
      expect(adapterApi.$testConnectionsDone).toEqual(true);
      expect(adapterApi.$testOrchestratorConnectionsDone).toEqual(true);
    });

    test('readyz (standalone)', async () => {
      const { app, adapterApi } = await createApiGateway();

      const res = await request(app)
        .get('/readyz')
        .set('Content-type', 'application/json')
        .expect(200);

      expect(res.body).toMatchObject({ health: 'HEALTH' });

      console.log(adapterApi);
      expect(adapterApi.$testConnectionsDone).toEqual(true);
      expect(adapterApi.$testOrchestratorConnectionsDone).toEqual(true);
    });

    test('readyz (standalone) partial outage', async () => {
      class AdapterApiUnhealthyMock extends AdapterApiMock {
        public async testConnection() {
          this.$testConnectionsDone = true;

          throw new Error('It\'s expected exception for testing');

          return [];
        }
      }

      const { app, adapterApi } = await createApiGateway(new AdapterApiUnhealthyMock());

      const res = await request(app)
        .get('/readyz')
        .set('Content-type', 'application/json')
        .expect(500);

      expect(res.body).toMatchObject({ health: 'DOWN' });

      console.log(adapterApi);
      expect(adapterApi.$testConnectionsDone).toEqual(true);
      expect(adapterApi.$testOrchestratorConnectionsDone).toEqual(false);
    });

    test('livez (standalone) partial outage', async () => {
      class DataSourceStorageUnhealthyMock extends DataSourceStorageMock {
        public async testConnections() {
          this.$testConnectionsDone = true;

          throw new Error('It\'s expected exception for testing');

          return [];
        }
      }

      const { app, dataSourceStorage } = await createApiGateway(new AdapterApiMock(), new DataSourceStorageUnhealthyMock());

      const res = await request(app)
        .get('/livez')
        .set('Content-type', 'application/json')
        .expect(500);

      expect(res.body).toMatchObject({ health: 'DOWN' });

      expect(dataSourceStorage.$testConnectionsDone).toEqual(true);
      expect(dataSourceStorage.$testOrchestratorConnectionsDone).toEqual(false);
    });
  });

  describe('/v1/cubesql', () => {
    describe('with log redaction on', () => {
      beforeEach(() => {
        process.env.CUBEJS_LOG_REDACTION = 'true';
      });

      afterEach(() => {
        delete process.env.CUBEJS_LOG_REDACTION;
      });

      test('a malformed body is still a 400 and its User Error is still logged', async () => {
        const { app, apiGateway } = await createApiGateway();
        const logSpy = jest.spyOn(apiGateway, 'log');

        const res = await request(app)
          .post('/cubejs-api/v1/cubesql')
          .set('Content-type', 'application/json')
          .set('Authorization', 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M')
          .send({ query: 42 })
          .expect(400);

        expect(res.body.error).toMatch(/Invalid query format/);
        const userError = logSpy.mock.calls.find(([event]) => event.type === 'User Error');
        expect(userError).toBeDefined();
        expect(userError![0]).toMatchObject({ query: { sql: 42 } });
        expect(userError![0]).not.toHaveProperty('redactedQuery');
      });

      test('a failing statement is logged with its redacted twin', async () => {
        const { app, apiGateway } = await createApiGateway();
        const logSpy = jest.spyOn(apiGateway, 'log');
        apiGateway.getSQLServer().execSql = jest.fn(async () => {
          throw new Error('boom');
        });

        await request(app)
          .post('/cubejs-api/v1/cubesql')
          .set('Content-type', 'application/json')
          .set('Authorization', 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M')
          .send({ query: "SELECT id FROM test WHERE email = 'john@example.com'" })
          .expect(500);

        const event = logSpy.mock.calls.find(([e]) => e.type === 'Internal Server Error');
        expect(event).toBeDefined();
        expect(event![0]).toMatchObject({
          query: { sql: "SELECT id FROM test WHERE email = 'john@example.com'" },
          redactedQuery: { sql: "SELECT id FROM test WHERE email = 'redacted'" },
        });
      });

      test('a redaction failure does not replace the statement error', async () => {
        const { app, apiGateway } = await createApiGateway();
        const logSpy = jest.spyOn(apiGateway, 'log');
        apiGateway.getSQLServer().execSql = jest.fn(async () => {
          throw new Error('boom');
        });
        jest.mocked(redactSqlLiterals).mockImplementationOnce(() => {
          throw new Error('internal error in Neon module');
        });

        const res = await request(app)
          .post('/cubejs-api/v1/cubesql')
          .set('Content-type', 'application/json')
          .set('Authorization', 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M')
          .send({ query: "SELECT id FROM test WHERE email = 'john@example.com'" })
          .expect(500);

        expect(res.body.error).toMatch(/boom/);
        const event = logSpy.mock.calls.find(([e]) => e.type === 'Internal Server Error');
        expect(event).toBeDefined();
        expect(event![0].redactedQuery).toBeUndefined();
        expect(jest.mocked(redactSqlLiterals).mock.results.at(-1)?.type).toBe('throw');
      });
    });

    test('an error after streaming started ends the stream with an error line', async () => {
      const { app, apiGateway } = await createApiGateway();
      apiGateway.getSQLServer().execSql = jest.fn(async (_query, stream) => {
        stream.write(Buffer.from('{"schema":[]}\n'));
        throw new Error('boom');
      });

      const res = await request(app)
        .post('/cubejs-api/v1/cubesql')
        .set('Content-type', 'application/json')
        .set('Authorization', 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M')
        .send({ query: 'SELECT 1' })
        .responseType('text')
        .expect(200);

      const lines = res.body.toString().trim().split('\n').map((line) => JSON.parse(line));
      expect(lines).toHaveLength(2);
      expect(lines[0]).toEqual({ schema: [] });
      expect(lines[1].error).toMatch(/boom/);
    });

    test('simple query works', async () => {
      const { app, apiGateway } = await createApiGateway();

      // Mock the sqlServer.execSql method
      const execSqlMock = jest.fn(async (query, stream, securityContext, cacheMode, timezone) => {
        // Simulate writing schema and data to the stream
        stream.write(`${JSON.stringify({
          schema: [{ name: 'id', column_type: 'Int' }]
        })}\n`);
        stream.write(`${JSON.stringify({
          data: [[1], [2], [3]]
        })}\n`);
        stream.end();
      });

      apiGateway.getSQLServer().execSql = execSqlMock;

      await request(app)
        .post('/cubejs-api/v1/cubesql')
        .set('Content-type', 'application/json')
        .set('Authorization', 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M')
        .send({
          query: 'SELECT id FROM test LIMIT 3'
        })
        .responseType('text')
        .expect(200);

      // Verify the mock was called with correct parameters
      expect(execSqlMock).toHaveBeenCalledWith(
        'SELECT id FROM test LIMIT 3',
        expect.anything(),
        {},
        undefined,
        undefined,
        undefined,
        expect.any(String),
        undefined,
        undefined,
      );
    });

    test('params are passed to execSql and described by /v1/cubesql/params', async () => {
      const { app, apiGateway } = await createApiGateway();
      const token = 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M';
      const query = 'SELECT id FROM test WHERE id > :min';

      const execSqlMock = jest.fn(async (_query, stream) => {
        stream.end();
      });
      const describeMock = jest.fn(async (): Promise<{ params: { name: string, type: 'number' }[] } | { error: string }> => ({ params: [{ name: 'min', type: 'number' }] }));
      apiGateway.getSQLServer().execSql = execSqlMock;
      apiGateway.getSQLServer().describeSqlParams = describeMock;

      await request(app)
        .post('/cubejs-api/v1/cubesql')
        .set('Content-type', 'application/json')
        .set('Authorization', token)
        .send({ query, params: [{ name: 'min', value: '1 + 1', type: 'expr' }, { name: 'max', value: 10, type: 'number' }, { name: 'none', value: null, type: 'string' }, { name: 'empty', value: '', type: 'string' }] })
        .responseType('text')
        .expect(200);
      expect(execSqlMock).toHaveBeenCalledWith(
        query,
        expect.anything(),
        {},
        undefined,
        undefined,
        undefined,
        expect.any(String),
        undefined,
        [{ name: 'min', value: '1 + 1', type: 'expr' }, { name: 'max', value: 10, type: 'number' }, { name: 'none', value: null, type: 'string' }, { name: 'empty', value: '', type: 'string' }],
      );

      await request(app)
        .post('/cubejs-api/v1/cubesql')
        .set('Content-type', 'application/json')
        .set('Authorization', token)
        .send({ query, params: { min: '1' } })
        .expect(400);
      await request(app)
        .post('/cubejs-api/v1/cubesql')
        .set('Content-type', 'application/json')
        .set('Authorization', token)
        .send({ query, params: [{ name: 'min', value: 1, type: 'integer' }] })
        .expect(400);
      await request(app)
        .post('/cubejs-api/v1/cubesql')
        .set('Content-type', 'application/json')
        .set('Authorization', token)
        .send({ query, params: [{ name: 'min', value: '1' }] })
        .expect(400);

      const res = await request(app)
        .post('/cubejs-api/v1/cubesql/params')
        .set('Content-type', 'application/json')
        .set('Authorization', token)
        .send({ query })
        .expect(200);
      expect(res.body).toEqual({ params: [{ name: 'min', type: 'number' }] });
      expect(describeMock).toHaveBeenCalledWith(query, {});

      describeMock.mockResolvedValueOnce({ error: 'Unable to parse' });
      const bad = await request(app)
        .post('/cubejs-api/v1/cubesql/params')
        .set('Content-type', 'application/json')
        .set('Authorization', token)
        .send({ query: 'SELEC' })
        .expect(400);
      expect(bad.body.error).toBe('Unable to parse');
    });

    test('timezone can be passed', async () => {
      const { app, apiGateway } = await createApiGateway();

      // Mock the sqlServer.execSql method
      const execSqlMock = jest.fn(async (query, stream, securityContext, cacheMode, timezone) => {
        // Simulate writing schema and data to the stream
        stream.write(`${JSON.stringify({
          schema: [{ name: 'created_at', column_type: 'Timestamp' }]
        })}\n`);
        stream.write(`${JSON.stringify({
          data: [['2025-12-22T16:00:00.000'], ['2025-12-24T16:00:00.000']]
        })}\n`);
        stream.end();
      });

      apiGateway.getSQLServer().execSql = execSqlMock;

      await request(app)
        .post('/cubejs-api/v1/cubesql')
        .set('Content-type', 'application/json')
        .set('Authorization', 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M')
        .send({
          query: 'SELECT created_at FROM orders WHERE created_at > \'2025-12-22 13:00:00\'::timestamptz',
          cache: 'stale-while-revalidate',
          timezone: 'America/Los_Angeles'
        })
        .responseType('text')
        .expect(200);

      // Verify the mock was called with correct parameters including timezone
      expect(execSqlMock).toHaveBeenCalledWith(
        'SELECT created_at FROM orders WHERE created_at > \'2025-12-22 13:00:00\'::timestamptz',
        expect.anything(),
        {},
        'stale-while-revalidate',
        'America/Los_Angeles',
        undefined,
        expect.any(String),
        undefined,
        undefined,
      );
    });

    test('responseFormat can be passed', async () => {
      const { app, apiGateway } = await createApiGateway();

      const execSqlMock = jest.fn(async (query, stream) => {
        stream.write(`${JSON.stringify({
          schema: [{ name: 'id', column_type: 'Int' }]
        })}\n`);
        stream.write(`${JSON.stringify({
          data: [[1, 2, 3]]
        })}\n`);
        stream.end();
      });

      apiGateway.getSQLServer().execSql = execSqlMock;

      await request(app)
        .post('/cubejs-api/v1/cubesql')
        .set('Content-type', 'application/json')
        .set('Authorization', 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M')
        .send({
          query: 'SELECT id FROM test LIMIT 3',
          responseFormat: 'columnar',
        })
        .responseType('text')
        .expect(200);

      expect(execSqlMock).toHaveBeenCalledWith(
        'SELECT id FROM test LIMIT 3',
        expect.anything(),
        {},
        undefined,
        undefined,
        undefined,
        expect.any(String),
        'columnar',
        undefined,
      );
    });

    test('an unsupported responseFormat is a 400', async () => {
      const { app, apiGateway } = await createApiGateway();
      const execSqlMock = jest.fn();
      apiGateway.getSQLServer().execSql = execSqlMock;

      const res = await request(app)
        .post('/cubejs-api/v1/cubesql')
        .set('Content-type', 'application/json')
        .set('Authorization', 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M')
        .send({
          query: 'SELECT id FROM test LIMIT 3',
          responseFormat: 'compact',
        })
        .expect(400);

      expect(res.body.error).toMatch(/Invalid query format.*responseFormat/);
      expect(execSqlMock).not.toHaveBeenCalled();
    });

    test('throwContinueWait can be passed', async () => {
      const { app, apiGateway } = await createApiGateway();

      // Mock the sqlServer.execSql method
      const execSqlMock = jest.fn(async (query, stream, securityContext, cacheMode, timezone) => {
        // Simulate writing error to the stream
        stream.write(`${JSON.stringify({
          error: 'Continue wait'
        })}\n`);
        stream.end();
      });

      apiGateway.getSQLServer().execSql = execSqlMock;

      await request(app)
        .post('/cubejs-api/v1/cubesql')
        .set('Content-type', 'application/json')
        .set('Authorization', 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M')
        .send({
          query: 'SELECT id FROM test LIMIT 3',
          throwContinueWait: true,
        })
        .responseType('text')
        .expect(200);

      // Verify the mock was called with correct parameters
      expect(execSqlMock).toHaveBeenCalledWith(
        'SELECT id FROM test LIMIT 3',
        expect.anything(),
        {},
        undefined,
        undefined,
        true,
        expect.any(String),
        undefined,
        undefined,
      );
    });

    test('request id is propagated from x-request-id header', async () => {
      const { app, apiGateway } = await createApiGateway();

      const execSqlMock = jest.fn(async (query, stream, securityContext, cacheMode, timezone, throwContinueWait, requestId) => {
        stream.write(`${JSON.stringify({
          schema: [{ name: 'id', column_type: 'Int' }]
        })}\n`);
        stream.write(`${JSON.stringify({
          data: [[1]]
        })}\n`);
        stream.end();
      });

      apiGateway.getSQLServer().execSql = execSqlMock;

      await request(app)
        .post('/cubejs-api/v1/cubesql')
        .set('Content-type', 'application/json')
        .set('Authorization', 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M')
        .set('x-request-id', 'test-request-id-12345')
        .send({
          query: 'SELECT id FROM test LIMIT 1'
        })
        .responseType('text')
        .expect(200);

      expect(execSqlMock).toHaveBeenCalledWith(
        'SELECT id FROM test LIMIT 1',
        expect.anything(),
        {},
        undefined,
        undefined,
        undefined,
        'test-request-id-12345',
        undefined,
        undefined,
      );
    });

    test('request id is auto-generated when no header is provided', async () => {
      const { app, apiGateway } = await createApiGateway();

      const execSqlMock = jest.fn(async (query: any, stream: any, securityContext: any, cacheMode: any, timezone: any, throwContinueWait: any, requestId: any) => {
        stream.write(`${JSON.stringify({
          schema: [{ name: 'id', column_type: 'Int' }]
        })}\n`);
        stream.write(`${JSON.stringify({
          data: [[1]]
        })}\n`);
        stream.end();
      });

      apiGateway.getSQLServer().execSql = execSqlMock;

      await request(app)
        .post('/cubejs-api/v1/cubesql')
        .set('Content-type', 'application/json')
        .set('Authorization', 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M')
        .send({
          query: 'SELECT id FROM test LIMIT 1'
        })
        .responseType('text')
        .expect(200);

      const requestId = execSqlMock.mock.calls[0][6];
      expect(requestId).toBeDefined();
      expect(requestId).toMatch(/^[0-9a-f-]+-span-1$/);
    });
  });

  describe('external pre-aggregation indicator', () => {
    // Helper mock that lets a test pretend the query orchestrator served
    // the result from an external (CubeStore) pre-aggregation, optionally
    // with the `usedPreAggregations` object as well.
    class AdapterApiMockWithFlags extends AdapterApiMock {
      public constructor(
        private readonly external: boolean | undefined,
        private readonly usedPreAggregations?: any,
      ) {
        super();
      }

      public async executeQuery(query: any) {
        const base = await super.executeQuery(query);
        return {
          ...base,
          external: this.external,
          usedPreAggregations: this.usedPreAggregations,
        };
      }
    }

    test('external=false when query was not served from CubeStore', async () => {
      const { app } = await createApiGateway(new AdapterApiMockWithFlags(false));

      const res = await request(app)
        .get('/cubejs-api/v1/load?query={"measures":["Foo.bar"]}')
        .set('Authorization', 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M')
        .expect(200);

      expect(res.body.external).toBe(false);
      // No pre-aggregation was used, so there is nothing to name.
      expect(res.body.usedPreAggregations).toBeUndefined();
    });

    // Pre-aggregation identity is reported to every API consumer so a client
    // can match a result to the build it is waiting on. Refresh key values and
    // the physical table name of the build are not: the former are rows of the
    // refresh key queries, which are often written without the security context
    // filtering the cube itself applies, and the latter describes storage
    // layout a data API consumer cannot query anyway.
    test('external=true exposes pre-aggregation identity only', async () => {
      const { app } = await createApiGateway(
        new AdapterApiMockWithFlags(true, {
          'Foo.fooMain': {
            preAggregationId: 'Foo.fooMain',
            targetTableName: 'stb_pre_aggs.foo_foo_main',
            lastUpdatedAt: 1712000000000,
            type: 'rollup',
            refreshKeyValues: [[{ max_updated_at: '2024-01-01T00:00:00.000Z' }]],
          },
        }),
      );

      const res = await request(app)
        .get('/cubejs-api/v1/load?query={"measures":["Foo.bar"]}')
        .set('Authorization', 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M')
        .expect(200);

      expect(res.body.external).toBe(true);
      expect(res.body.usedPreAggregations).toEqual({
        'Foo.fooMain': {
          preAggregationId: 'Foo.fooMain',
          lastUpdatedAt: 1712000000000,
          type: 'rollup',
        },
      });
    });

    test('the full pre-aggregation object is exposed under playground auth', async () => {
      const usedPreAggregations = {
        'Foo.fooMain': {
          preAggregationId: 'Foo.fooMain',
          targetTableName: 'stb_pre_aggs.foo_foo_main',
          lastUpdatedAt: 1712000000000,
          type: 'rollup',
          refreshKeyValues: [[{ max_updated_at: '2024-01-01T00:00:00.000Z' }]],
        },
      };
      const { app } = await createApiGateway(
        new AdapterApiMockWithFlags(true, usedPreAggregations),
        new DataSourceStorageMock(),
        {
          checkAuth: (req: Request) => {
            req.signedWithPlaygroundAuthSecret = true;
            req.securityContext = {};
            req.authInfo = {};
          },
        },
      );

      const res = await request(app)
        .get('/cubejs-api/v1/load?query={"measures":["Foo.bar"]}')
        .set('Authorization', 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.e30.t-IDcSemACt8x4iTMCda8Yhe3iZaWbvV5XKSTbuAn0M')
        .expect(200);

      expect(res.body.external).toBe(true);
      expect(res.body.usedPreAggregations).toEqual(usedPreAggregations);
    });
  });
});
