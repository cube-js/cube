// eslint-disable-next-line import/no-extraneous-dependencies
import express, { Application as ExpressApplication, RequestHandler } from 'express';
// eslint-disable-next-line import/no-extraneous-dependencies
import request from 'supertest';
import crypto from 'crypto';
import http from 'http';
import { AddressInfo } from 'net';
import jwt from 'jsonwebtoken';
import { pausePromise } from '@cubejs-backend/shared';
import { resetLogger } from '@cubejs-backend/native';

import { ApiGateway, ApiGatewayOptions, CubejsHandlerError, Request, RequestContext } from '../src';
import { AdapterApiMock, DataSourceStorageMock } from './mocks';
import { generateAuthToken } from './utils';

class ApiGatewayOpenAPI extends ApiGateway {
  protected isRunning: Promise<void> | null = null;

  public coerceForSqlQuery(query, context: RequestContext) {
    return super.coerceForSqlQuery(query, context);
  }

  public async startSQLServer(): Promise<void> {
    if (this.isRunning) {
      return this.isRunning;
    }

    this.isRunning = this.sqlServer.init({});

    return this.isRunning;
  }

  public async shutdownSQLServer(): Promise<void> {
    try {
      await this.sqlServer.shutdown('fast');
    } finally {
      this.isRunning = null;
    }

    // SQLServer changes logger for rust side with setupLogger in the constructor, but it leads
    // to a memory leak, that's why jest doesn't allow to shut down tests
    resetLogger(
      process.env.CUBEJS_LOG_LEVEL === 'trace' ? 'trace' : 'warn'
    );
  }
}

function createApiGateway(handler: RequestHandler, logger: () => any, options: Partial<ApiGatewayOptions>) {
  const adapterApi: any = new AdapterApiMock();
  const dataSourceStorage: any = new DataSourceStorageMock();

  class ApiGatewayFake extends ApiGatewayOpenAPI {
    public initApp(app: ExpressApplication) {
      const userMiddlewares: RequestHandler[] = [
        this.checkAuth,
        this.requestContextMiddleware,
      ];

      app.get('/test-auth-fake', userMiddlewares, handler);
      this.enableNativeApiGateway(app);

      app.use(this.handleErrorMiddleware);
    }
  }

  const apiGateway = new ApiGatewayFake('secret', <any>null, () => adapterApi, logger, {
    standalone: true,
    dataSourceStorage,
    basePath: '/cubejs-api',
    refreshScheduler: {},
    enforceSecurityChecks: true,
    ...options,
  });

  process.env.NODE_ENV = 'unknown';

  const app = express();
  apiGateway.initApp(app);

  return {
    apiGateway,
    app,
  };
}

describe('test authorization with native gateway', () => {
  let app: ExpressApplication;
  let apiGateway: ApiGatewayOpenAPI;

  const handlerMock = jest.fn(() => {
    // nothing, we are using it to verify that we don't got to express code
  });
  const loggerMock = jest.fn(() => {
    //
  });
  const checkAuthMock = jest.fn((req, token) => {
    jwt.verify(token, 'secret');

    return {
      security_context: {}
    };
  });

  beforeAll(async () => {
    const result = createApiGateway(handlerMock, loggerMock, {
      checkAuth: checkAuthMock,
      gatewayPort: 8585,
    });

    app = result.app;
    apiGateway = result.apiGateway;

    await result.apiGateway.startSQLServer();
  });

  beforeEach(() => {
    handlerMock.mockClear();
    loggerMock.mockClear();
    checkAuthMock.mockClear();
  });

  afterAll(async () => {
    await apiGateway.shutdownSQLServer();
  });

  it('default authorization - success', async () => {
    const token = generateAuthToken({ uid: 5, });

    await request(app)
      .get('/cubejs-api/v2/stream')
      .set('Authorization', `${token}`)
      .send()
      .expect(501);

    // No bad logs
    expect(loggerMock.mock.calls.length).toEqual(0);
    // We should not call js handler, request should go into rust code
    expect(handlerMock.mock.calls.length).toEqual(0);

    // Verify that we passed token to JS side
    expect(checkAuthMock.mock.calls.length).toEqual(1);
    expect(checkAuthMock.mock.calls[0][0].protocol).toEqual('http');
    expect(checkAuthMock.mock.calls[0][1]).toEqual(token);
  });

  it('default authorization - success (bearer prefix)', async () => {
    const token = generateAuthToken({ uid: 5, });

    await request(app)
      .get('/cubejs-api/v2/stream')
      .set('Authorization', `Bearer ${token}`)
      .send()
      .expect(501);

    // No bad logs
    expect(loggerMock.mock.calls.length).toEqual(0);
    // We should not call js handler, request should go into rust code
    expect(handlerMock.mock.calls.length).toEqual(0);

    // Verify that we passed token to JS side
    expect(checkAuthMock.mock.calls.length).toEqual(1);
    expect(checkAuthMock.mock.calls[0][0].protocol).toEqual('http');
    expect(checkAuthMock.mock.calls[0][1]).toEqual(token);
  });

  it('default authorization - wrong secret', async () => {
    const badToken = 'SUPER_LARGE_BAD_TOKEN_WHICH_IS_NOT_A_TOKEN';

    await request(app)
      .get('/cubejs-api/v2/stream')
      .set('Authorization', `${badToken}`)
      .send()
      .expect(401);

    // No bad logs
    expect(loggerMock.mock.calls.length).toEqual(0);
    // We should not call js handler, request should go into rust code
    expect(handlerMock.mock.calls.length).toEqual(0);

    // Verify that we passed token to JS side
    expect(checkAuthMock.mock.calls.length).toEqual(1);
    expect(checkAuthMock.mock.calls[0][0].protocol).toEqual('http');
    expect(checkAuthMock.mock.calls[0][1]).toEqual(badToken);
  });

  it('default authorization - missing auth header', async () => {
    await request(app)
      .get('/cubejs-api/v2/stream')
      .send()
      .expect(401);

    // No bad logs
    expect(loggerMock.mock.calls.length).toEqual(0);
    // We should not call js handler, request should go into rust code
    expect(handlerMock.mock.calls.length).toEqual(0);
  });
});

describe('test authorization', () => {
  test('default authorization', async () => {
    const loggerMock = jest.fn(() => {
      //
    });

    const expectSecurityContext = (securityContext) => {
      expect(securityContext.uid).toEqual(5);
      expect(securityContext.iat).toBeDefined();
      expect(securityContext.exp).toBeDefined();
    };

    const handlerMock = jest.fn((req, res) => {
      expectSecurityContext(req.context.authInfo);
      expectSecurityContext(req.context.securityContext);

      res.status(200).end();
    });

    const { app } = createApiGateway(handlerMock, loggerMock, {});

    const token = generateAuthToken({ uid: 5, });

    await request(app)
      .get('/test-auth-fake')
      .set('Authorization', `Authorization: ${token}`)
      .expect(200);

    // No bad logs
    expect(loggerMock.mock.calls.length).toEqual(0);
    expect(handlerMock.mock.calls.length).toEqual(1);

    expectSecurityContext(handlerMock.mock.calls[0][0].context.securityContext);
    // authInfo was deprecated, but should exists as computability
    expectSecurityContext(handlerMock.mock.calls[0][0].context.authInfo);
  });

  test('playground auth token', async () => {
    const loggerMock = jest.fn(() => {
      //
    });

    const expectSecurityContext = (securityContext) => {
      expect(securityContext.uid).toEqual(5);
      expect(securityContext.iat).toBeDefined();
      expect(securityContext.exp).toBeDefined();
    };

    const handlerMock = jest.fn((req, res) => {
      expectSecurityContext(req.context.authInfo);
      expectSecurityContext(req.context.securityContext);

      res.status(200).end();
    });

    const playgroundAuthSecret = 'playgroundSecret';
    const { app } = createApiGateway(handlerMock, loggerMock, {
      playgroundAuthSecret
    });

    const token = generateAuthToken({ uid: 5, }, {});
    const playgroundToken = generateAuthToken({ uid: 5, }, {}, playgroundAuthSecret);
    const badToken = generateAuthToken({ uid: 5, }, {}, 'bad');

    await request(app)
      .get('/test-auth-fake')
      .set('Authorization', `Authorization: ${token}`)
      .expect(200);

    await request(app)
      .get('/test-auth-fake')
      .set('Authorization', `Authorization: ${playgroundToken}`)
      .expect(200);

    await request(app)
      .get('/test-auth-fake')
      .set('Authorization', `Authorization: ${badToken}`)
      .expect(403);

    expect(loggerMock.mock.calls.length).toEqual(1);
    expect(handlerMock.mock.calls.length).toEqual(2);

    expectSecurityContext(handlerMock.mock.calls[0][0].context.securityContext);
    // authInfo was deprecated, but should exists as computability
    expectSecurityContext(handlerMock.mock.calls[0][0].context.authInfo);
  });

  describe('signedWithPlaygroundAuthSecret requires the dev-token scope', () => {
    const playgroundAuthSecret = 'playgroundSecret';
    const loggerMock = jest.fn(() => {
      //
    });

    // The playground secret signs every token a Cube Cloud deployment mints,
    // including ones handed to end users and external BI tools, so the
    // signature alone must not unlock the developer affordances gated on this
    // flag (hidden meta members, generated SQL, pre-aggregation debug info).
    const flagFor = async (payload: Record<string, any>) => {
      const seen: boolean[] = [];
      const handlerMock = jest.fn((req, res) => {
        seen.push(req.context.signedWithPlaygroundAuthSecret);
        res.status(200).end();
      });

      const { app } = createApiGateway(handlerMock, loggerMock, { playgroundAuthSecret });

      await request(app)
        .get('/test-auth-fake')
        .set('Authorization', `Authorization: ${generateAuthToken(payload, {}, playgroundAuthSecret)}`)
        .expect(200);

      return seen[0];
    };

    test('is false for a playground-signed token with no scope at all', async () => {
      expect(await flagFor({ uid: 5 })).toBe(false);
    });

    test('is false for a playground-signed token scoped to something else', async () => {
      expect(await flagFor({ uid: 5, scope: ['sql-runner', 'agents-config'] })).toBe(false);
    });

    test('is true for a playground-signed token carrying the dev-token scope', async () => {
      expect(await flagFor({ uid: 5, scope: ['dev-token'] })).toBe(true);
      // Alongside the service scopes it is minted with in practice.
      expect(await flagFor({ uid: 5, scope: ['sql-runner', 'dev-token'] })).toBe(true);
    });

    test('is false when scope is not an array of scope names', async () => {
      expect(await flagFor({ uid: 5, scope: 'dev-token' })).toBe(false);
      expect(await flagFor({ uid: 5, scope: { 'dev-token': true } })).toBe(false);
    });

    test('is false for a token signed with the main api secret, scope or not', async () => {
      const handlerMock = jest.fn((req, res) => {
        expect(req.context.signedWithPlaygroundAuthSecret).toBe(false);
        res.status(200).end();
      });

      const { app } = createApiGateway(handlerMock, loggerMock, { playgroundAuthSecret });

      await request(app)
        .get('/test-auth-fake')
        .set('Authorization', `Authorization: ${generateAuthToken({ uid: 5, scope: ['dev-token'] }, {})}`)
        .expect(200);

      expect(handlerMock.mock.calls.length).toEqual(1);
    });
  });

  test('default authorization with JWT token and securityContext in u', async () => {
    const loggerMock = jest.fn(() => {
      //
    });

    const expectSecurityContext = (securityContext) => {
      expect(securityContext.u).toEqual({
        uid: 5,
      });
      expect(securityContext.iat).toBeDefined();
      expect(securityContext.exp).toBeDefined();
    };

    const handlerMock = jest.fn((req, res) => {
      expectSecurityContext(req.context.securityContext);
      expectSecurityContext(req.context.authInfo);

      res.status(200).end();
    });

    const { app } = createApiGateway(handlerMock, loggerMock, {});

    const token = generateAuthToken({ u: { uid: 5, } });

    await request(app)
      .get('/test-auth-fake')
      .set('Authorization', `Authorization: ${token}`)
      .expect(200);

    expect(loggerMock.mock.calls.length).toEqual(0);
    expect(handlerMock.mock.calls.length).toEqual(1);
  });

  test('custom checkAuth with async flow', async () => {
    const loggerMock = jest.fn(() => {
      //
    });

    const expectSecurityContext = (securityContext) => {
      expect(securityContext.uid).toEqual(5);
      expect(securityContext.iat).toBeDefined();
      expect(securityContext.exp).toBeDefined();
    };

    const handlerMock = jest.fn((req, res) => {
      expectSecurityContext(req.context.securityContext);
      expectSecurityContext(req.context.authInfo);

      res.status(200).end();
    });

    const { app } = createApiGateway(handlerMock, loggerMock, {
      checkAuth: async (req: Request, auth?: string) => {
        if (auth) {
          await pausePromise(500);

          req.authInfo = jwt.verify(auth, 'secret');
        }
      }
    });

    const token = generateAuthToken({ uid: 5, });

    await request(app)
      .get('/test-auth-fake')
      .set('Authorization', `Authorization: ${token}`)
      .expect(200);

    expect(loggerMock.mock.calls.length).toEqual(1);
    expect(loggerMock.mock.calls[0]).toEqual([
      'AuthInfo Deprecation',
      {
        warning: 'authInfo was renamed to securityContext, please migrate: https://github.com/cube-js/cube.js/blob/master/DEPRECATION.md#checkauthmiddleware',
      }
    ]);

    expect(handlerMock.mock.calls.length).toEqual(1);

    expectSecurityContext(handlerMock.mock.calls[0][0].context.securityContext);
    // authInfo was deprecated, but should exists as computability
    expectSecurityContext(handlerMock.mock.calls[0][0].context.authInfo);
  });

  test('custom checkAuth with async flow and throw exception', async () => {
    const loggerMock = jest.fn(() => {
      //
    });

    const handlerMock = jest.fn((req, res) => {
      res.status(200).end();
    });

    const { app } = createApiGateway(handlerMock, loggerMock, {
      checkAuth: async () => {
        throw new CubejsHandlerError(555, 'unknown', 'unknown message');
      }
    });

    const token = generateAuthToken({ uid: 5, });

    const res = await request(app)
      .get('/test-auth-fake')
      .set('Authorization', `Authorization: ${token}`)
      .expect(555);

    expect(res.body).toMatchObject({
      error: 'unknown message'
    });
  });

  test('custom checkAuth with async flow and return', async () => {
    const loggerMock = jest.fn(() => {
      //
    });

    const expectSecurityContext = (securityContext) => {
      expect(securityContext.uid).toEqual(5);
      expect(securityContext.iat).toBeDefined();
      expect(securityContext.exp).toBeDefined();
    };

    const handlerMock = jest.fn((req, res) => {
      expectSecurityContext(req.context.securityContext);
      expectSecurityContext(req.context.authInfo);

      res.status(200).end();
    });

    const { app } = createApiGateway(handlerMock, loggerMock, {
      checkAuth: async (req: Request, auth?: string) => {
        if (auth) {
          await pausePromise(500);

          const securityContext = jwt.verify(auth, 'secret');

          req.securityContext = {
            uid: 'should not be visible',
          };

          return {
            security_context: securityContext,
          };
        }

        return {};
      }
    });

    const token = generateAuthToken({ uid: 5, });

    await request(app)
      .get('/test-auth-fake')
      .set('Authorization', `Authorization: ${token}`)
      .expect(200);

    expect(handlerMock.mock.calls.length).toEqual(1);

    expectSecurityContext(handlerMock.mock.calls[0][0].context.securityContext);
    // authInfo was deprecated, but should exist as computability
    expectSecurityContext(handlerMock.mock.calls[0][0].context.authInfo);
  });

  test('custom checkAuth with CubejsHandlerError fail in playground', async () => {
    const loggerMock = jest.fn(() => {
      //
    });

    const expectSecurityContext = (securityContext) => {
      expect(securityContext.uid).toEqual(5);
      expect(securityContext.iat).toBeDefined();
      expect(securityContext.exp).toBeDefined();
    };

    const handlerMock = jest.fn((req, res) => {
      expectSecurityContext(req.context.securityContext);
      expectSecurityContext(req.context.authInfo);

      res.status(200).end();
    });

    const playgroundAuthSecret = 'playgroundSecret';

    const token = generateAuthToken({ uid: 5, }, {});

    const { app } = createApiGateway(handlerMock, loggerMock, {
      playgroundAuthSecret,
      checkAuth: async (_req: Request, _auth?: string) => {
        throw new CubejsHandlerError(409, 'Error', 'Custom error');
      }
    });

    const res = await request(app)
      .get('/test-auth-fake')
      .set('Authorization', `Authorization: ${token}`)
      .expect(409);

    expect(res.body).toMatchObject({
      error: 'Custom error'
    });
  });

  test('custom checkAuth with deprecated authInfo', async () => {
    const loggerMock = jest.fn(() => {
      //
    });

    const EXPECTED_SECURITY_CONTEXT = {
      exp: 2475857705, iat: 1611857705, uid: 5
    };

    const handlerMock = jest.fn((req, res) => {
      expect(req.context.securityContext).toEqual(EXPECTED_SECURITY_CONTEXT);
      expect(req.context.authInfo).toEqual(EXPECTED_SECURITY_CONTEXT);

      res.status(200).end();
    });

    const { app } = createApiGateway(handlerMock, loggerMock, {
      checkAuth: (req: Request, auth?: string) => {
        if (auth) {
          req.authInfo = jwt.verify(auth, 'secret');
        }
      }
    });

    await request(app)
      .get('/test-auth-fake')
      // console.log(generateAuthToken({ uid: 5, }));
      .set('Authorization', 'Authorization: eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJ1aWQiOjUsImlhdCI6MTYxMTg1NzcwNSwiZXhwIjoyNDc1ODU3NzA1fQ.tTieqdIcxDLG8fHv8YWwfvg_rPVe1XpZKUvrCdzVn3g')
      .expect(200);

    expect(loggerMock.mock.calls.length).toEqual(1);
    expect(loggerMock.mock.calls[0]).toEqual([
      'AuthInfo Deprecation',
      {
        warning: 'authInfo was renamed to securityContext, please migrate: https://github.com/cube-js/cube.js/blob/master/DEPRECATION.md#checkauthmiddleware',
      }
    ]);

    expect(handlerMock.mock.calls.length).toEqual(1);

    expect(handlerMock.mock.calls[0][0].context.securityContext).toEqual(EXPECTED_SECURITY_CONTEXT);
    // authInfo was deprecated, but should exists as computability
    expect(handlerMock.mock.calls[0][0].context.authInfo).toEqual(EXPECTED_SECURITY_CONTEXT);
  });

  test('custom checkAuth with securityContext (not object)', async () => {
    const loggerMock = jest.fn(() => {
      //
    });

    const EXPECTED_SECURITY_CONTEXT = 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJ1aWQiOjUsImlhdCI6MTYxMTg1NzcwNSwiZXhwIjoyNDc1ODU3NzA1fQ.tTieqdIcxDLG8fHv8YWwfvg_rPVe1XpZKUvrCdzVn3g';

    const handlerMock = jest.fn((req, res) => {
      expect(req.context.securityContext).toEqual(EXPECTED_SECURITY_CONTEXT);
      expect(req.context.authInfo).toEqual(EXPECTED_SECURITY_CONTEXT);

      res.status(200).end();
    });

    const { app } = createApiGateway(handlerMock, loggerMock, {
      checkAuth: (req: Request, auth?: string) => {
        if (auth) {
          // It must be object, but some users are using string for securityContext
          req.securityContext = auth;
        }
      }
    });

    await request(app)
      .get('/test-auth-fake')
      // console.log(generateAuthToken({ uid: 5, }));
      .set('Authorization', 'Authorization: eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJ1aWQiOjUsImlhdCI6MTYxMTg1NzcwNSwiZXhwIjoyNDc1ODU3NzA1fQ.tTieqdIcxDLG8fHv8YWwfvg_rPVe1XpZKUvrCdzVn3g')
      .expect(200);

    expect(loggerMock.mock.calls.length).toEqual(1);
    expect(loggerMock.mock.calls[0]).toEqual([
      'Security Context Should Be Object',
      {
        warning: 'Value of securityContext (previously authInfo) expected to be object, actual: string',
      }
    ]);

    expect(handlerMock.mock.calls.length).toEqual(1);

    expect(handlerMock.mock.calls[0][0].context.securityContext).toEqual(EXPECTED_SECURITY_CONTEXT);
    // authInfo was deprecated, but should exists as computability
    expect(handlerMock.mock.calls[0][0].context.authInfo).toEqual(EXPECTED_SECURITY_CONTEXT);
  });

  test('coerceForSqlQuery multiple', async () => {
    const loggerMock = jest.fn(() => {
      //
    });

    const handlerMock = jest.fn();

    const { apiGateway } = createApiGateway(handlerMock, loggerMock, {});

    // handle null
    expect(
      apiGateway.coerceForSqlQuery(
        { timeDimensions: [] },
        { securityContext: null, requestId: 'XXX' }
      ).contextSymbols.securityContext
    ).toEqual({});
    // no warnings, done on checkAuth/checkAuthMiddleware level
    expect(loggerMock.mock.calls.length).toEqual(0);

    // handle string
    expect(
      apiGateway.coerceForSqlQuery(
        { timeDimensions: [] },
        { securityContext: 'AAABBBCCC', requestId: 'XXX' }
      ).contextSymbols.securityContext
    ).toEqual({});
    // no warnings, done on checkAuth/checkAuthMiddleware level
    expect(loggerMock.mock.calls.length).toEqual(0);

    /**
     * Original securityContext should not be changed by coerceForSqlQuery, because SubscriptionServer store it once
     * for all queries
     */
    const securityContext = { exp: 2475858836, iat: 1611858836, u: { uid: 5 } };

    // (move u to root)
    expect(
      apiGateway.coerceForSqlQuery(
        { timeDimensions: [] },
        { securityContext, requestId: 'XXX' }
      ).contextSymbols.securityContext
    ).toEqual({
      exp: 2475858836,
      iat: 1611858836,
      uid: 5,
    });

    // (move u to root)
    expect(
      apiGateway.coerceForSqlQuery(
        { timeDimensions: [] },
        { securityContext, requestId: 'XXX' }
      ).contextSymbols.securityContext
    ).toEqual({
      exp: 2475858836,
      iat: 1611858836,
      uid: 5,
    });

    expect(securityContext).toEqual({ exp: 2475858836, iat: 1611858836, u: { uid: 5 } });

    expect(loggerMock.mock.calls.length).toEqual(1);
    expect(loggerMock.mock.calls[0]).toEqual([
      'JWT U Property Deprecation',
      {
        warning: 'Storing security context in the u property within the payload is now deprecated, please migrate: https://github.com/cube-js/cube.js/blob/master/DEPRECATION.md#authinfo',
      }
    ]);
  });

  test('apiSecrets - accepts tokens signed by any secret in the list', async () => {
    const loggerMock = jest.fn(() => {
      //
    });
    const handlerMock = jest.fn((req, res) => {
      res.status(200).end();
    });

    const apiSecrets = ['outgoing-secret', 'current-secret', 'incoming-secret'];

    const { app } = createApiGateway(handlerMock, loggerMock, {
      apiSecrets,
    });

    for (const secret of apiSecrets) {
      const token = generateAuthToken({ uid: 5 }, {}, secret);
      // eslint-disable-next-line no-await-in-loop
      await request(app)
        .get('/test-auth-fake')
        .set('Authorization', `Authorization: ${token}`)
        .expect(200);
    }

    expect(handlerMock.mock.calls.length).toEqual(apiSecrets.length);
  });

  test('apiSecrets - rejects tokens not signed by any secret in the list', async () => {
    const loggerMock = jest.fn(() => {
      //
    });
    const handlerMock = jest.fn((req, res) => {
      res.status(200).end();
    });

    const { app } = createApiGateway(handlerMock, loggerMock, {
      apiSecrets: ['a', 'b', 'c'],
    });

    const badToken = generateAuthToken({ uid: 5 }, {}, 'not-in-list');

    await request(app)
      .get('/test-auth-fake')
      .set('Authorization', `Authorization: ${badToken}`)
      .expect(403);

    expect(handlerMock.mock.calls.length).toEqual(0);
  });

  test('apiSecrets - takes precedence over apiSecret when both are configured', async () => {
    const loggerMock = jest.fn(() => {
      //
    });
    const handlerMock = jest.fn((req, res) => {
      res.status(200).end();
    });

    // Base fixture's apiSecret='secret' must be ignored once apiSecrets is set.
    const { app } = createApiGateway(handlerMock, loggerMock, {
      apiSecrets: ['only-this-one'],
    });

    const oldSingularToken = generateAuthToken({ uid: 5 }, {}, 'secret');

    await request(app)
      .get('/test-auth-fake')
      .set('Authorization', `Authorization: ${oldSingularToken}`)
      .expect(403);

    const listedToken = generateAuthToken({ uid: 5 }, {}, 'only-this-one');

    await request(app)
      .get('/test-auth-fake')
      .set('Authorization', `Authorization: ${listedToken}`)
      .expect(200);

    expect(handlerMock.mock.calls.length).toEqual(1);
  });

  test('apiSecrets - empty array falls back to singular apiSecret', async () => {
    const loggerMock = jest.fn(() => {
      //
    });
    const handlerMock = jest.fn((req, res) => {
      res.status(200).end();
    });

    const { app } = createApiGateway(handlerMock, loggerMock, {
      apiSecrets: [],
    });

    const token = generateAuthToken({ uid: 5 }, {}, 'secret');

    await request(app)
      .get('/test-auth-fake')
      .set('Authorization', `Authorization: ${token}`)
      .expect(200);

    expect(handlerMock.mock.calls.length).toEqual(1);
  });

  test('apiSecrets - expired token signed by a listed secret is rejected', async () => {
    const loggerMock = jest.fn(() => {
      //
    });
    const handlerMock = jest.fn((req, res) => {
      res.status(200).end();
    });

    const { app } = createApiGateway(handlerMock, loggerMock, {
      apiSecrets: ['s1', 's2', 's3'],
    });

    const expiredToken = jwt.sign({ uid: 5 }, 's1', { expiresIn: '-1s' });

    await request(app)
      .get('/test-auth-fake')
      .set('Authorization', `Authorization: ${expiredToken}`)
      .expect(403);

    expect(handlerMock.mock.calls.length).toEqual(0);
  });

  test('apiSecrets - playground secret path is unaffected', async () => {
    const loggerMock = jest.fn(() => {
      //
    });
    const handlerMock = jest.fn((req, res) => {
      res.status(200).end();
    });

    const playgroundAuthSecret = 'playgroundSecret';

    const { app } = createApiGateway(handlerMock, loggerMock, {
      apiSecrets: ['outgoing', 'current'],
      playgroundAuthSecret,
    });

    const playgroundToken = generateAuthToken({ uid: 5 }, {}, playgroundAuthSecret);

    await request(app)
      .get('/test-auth-fake')
      .set('Authorization', `Authorization: ${playgroundToken}`)
      .expect(200);

    const apiToken = generateAuthToken({ uid: 5 }, {}, 'current');

    await request(app)
      .get('/test-auth-fake')
      .set('Authorization', `Authorization: ${apiToken}`)
      .expect(200);

    expect(handlerMock.mock.calls.length).toEqual(2);
  });

  test('apiSecrets - coexists with playgroundAuthSecret (both sources active)', async () => {
    const loggerMock = jest.fn(() => {
      //
    });
    const handlerMock = jest.fn((req, res) => {
      res.status(200).end();
    });

    const playgroundAuthSecret = 'playgroundSecret';

    // Base fixture's singular apiSecret='secret' is shadowed by apiSecrets.
    const { app } = createApiGateway(handlerMock, loggerMock, {
      apiSecrets: ['outgoing', 'current'],
      playgroundAuthSecret,
    });

    // A token signed by the playground secret is accepted via the system path.
    const playgroundToken = generateAuthToken({ uid: 5 }, {}, playgroundAuthSecret);
    await request(app)
      .get('/test-auth-fake')
      .set('Authorization', `Authorization: ${playgroundToken}`)
      .expect(200);

    // A token signed by any listed secret is accepted via the main path.
    for (const secret of ['outgoing', 'current']) {
      const apiToken = generateAuthToken({ uid: 5 }, {}, secret);
      // eslint-disable-next-line no-await-in-loop
      await request(app)
        .get('/test-auth-fake')
        .set('Authorization', `Authorization: ${apiToken}`)
        .expect(200);
    }

    // The singular apiSecret is shadowed by apiSecrets and is not a playground
    // secret either, so a token signed with it is rejected by both paths.
    const shadowedSingularToken = generateAuthToken({ uid: 5 }, {}, 'secret');
    await request(app)
      .get('/test-auth-fake')
      .set('Authorization', `Authorization: ${shadowedSingularToken}`)
      .expect(403);

    // A token signed by neither the playground secret nor any listed secret.
    const strangerToken = generateAuthToken({ uid: 5 }, {}, 'not-anywhere');
    await request(app)
      .get('/test-auth-fake')
      .set('Authorization', `Authorization: ${strangerToken}`)
      .expect(403);

    expect(handlerMock.mock.calls.length).toEqual(3);
  });

  test('coerceForSqlQuery claimsNamespace', async () => {
    const loggerMock = jest.fn(() => {
      //
    });

    const handlerMock = jest.fn();

    const { apiGateway } = createApiGateway(handlerMock, loggerMock, {
      jwt: {
        claimsNamespace: 'http://localhost:4000'
      }
    });

    // handle null
    expect(
      apiGateway.coerceForSqlQuery(
        { timeDimensions: [] },
        { securityContext: {}, requestId: 'XXX' }
      ).contextSymbols.securityContext
    ).toEqual({});
    // no warnings, done on checkAuth/checkAuthMiddleware level
    expect(loggerMock.mock.calls.length).toEqual(0);

    // handle ok
    expect(
      apiGateway.coerceForSqlQuery(
        { timeDimensions: [] },
        { securityContext: { 'http://localhost:4000': { uid: 5 } }, requestId: 'XXX' }
      ).contextSymbols.securityContext
    ).toEqual({ uid: 5 });
    // no warnings, done on checkAuth/checkAuthMiddleware level
    expect(loggerMock.mock.calls.length).toEqual(0);
  });

  test('extendContext receives securityContext from checkAuth', async () => {
    const loggerMock = jest.fn(() => {
      //
    });

    const extendContextMock = jest.fn((req) => ({
      securityContext: {
        ...req.securityContext,
        extendedField: 'added_by_extend_context',
      }
    }));

    const expectSecurityContext = (securityContext) => {
      expect(securityContext.uid).toEqual(5);
      expect(securityContext.extendedField).toEqual('added_by_extend_context');
      expect(securityContext.iat).toBeDefined();
      expect(securityContext.exp).toBeDefined();
    };

    const handlerMock = jest.fn((req, res) => {
      expectSecurityContext(req.context.securityContext);
      res.status(200).end();
    });

    const { app } = createApiGateway(handlerMock, loggerMock, {
      extendContext: extendContextMock,
    });

    const token = generateAuthToken({ uid: 5 });

    await request(app)
      .get('/test-auth-fake')
      .set('Authorization', `Authorization: ${token}`)
      .expect(200);

    expect(handlerMock.mock.calls.length).toEqual(1);
    expect(extendContextMock.mock.calls.length).toEqual(1);

    // should receive securityContext from checkAuth
    expect(extendContextMock.mock.calls[0][0].securityContext).toMatchObject({
      uid: 5,
      iat: expect.any(Number),
      exp: expect.any(Number),
    });
    expectSecurityContext(handlerMock.mock.calls[0][0].context.securityContext);
  });

  test('extendContext with custom checkAuth returning securityContext', async () => {
    const loggerMock = jest.fn(() => {
      //
    });

    const checkAuthMock = jest.fn(async (req: Request, auth?: string) => {
      if (auth) {
        const decoded = jwt.verify(auth, 'secret') as any;
        return {
          security_context: {
            ...decoded,
            tenantId: 'tenant_123',
            customField: 'from_check_auth',
          }
        };
      }
      return {};
    });

    const extendContextMock = jest.fn((req) => {
      // should receive securityContext from checkAuth
      expect(req.securityContext).toBeDefined();
      expect(req.securityContext.customField).toEqual('from_check_auth');
      
      return {
        securityContext: {
          ...req.securityContext,
          extendedField: 'from_extend_context',
        }
      };
    });

    const handlerMock = jest.fn((req, res) => {
      expect(req.context.securityContext.customField).toEqual('from_check_auth');
      expect(req.context.securityContext.extendedField).toEqual('from_extend_context');
      res.status(200).end();
    });

    const { app } = createApiGateway(handlerMock, loggerMock, {
      checkAuth: checkAuthMock,
      extendContext: extendContextMock,
    });

    const token = generateAuthToken({ uid: 5 });

    await request(app)
      .get('/test-auth-fake')
      .set('Authorization', `Authorization: ${token}`)
      .expect(200);

    expect(checkAuthMock.mock.calls.length).toEqual(1);
    expect(extendContextMock.mock.calls.length).toEqual(1);
    expect(handlerMock.mock.calls.length).toEqual(1);
    expect(extendContextMock.mock.calls[0][0].securityContext).toMatchObject({
      uid: 5,
      tenantId: 'tenant_123',
      customField: 'from_check_auth',
    });
  });
});

describe('test authorization with JWKs', () => {
  let server: http.Server;
  let jwkUrl: string;

  const rsa = crypto.generateKeyPairSync('rsa', { modulusLength: 2048 });
  const ec = crypto.generateKeyPairSync('ec', { namedCurve: 'P-256' });
  const rsaWithoutAlg = crypto.generateKeyPairSync('rsa', { modulusLength: 2048 });
  const rsaEnc = crypto.generateKeyPairSync('rsa', { modulusLength: 2048 });

  beforeAll(async () => {
    const jwks = {
      keys: [
        { ...rsa.publicKey.export({ format: 'jwk' }), kid: 'rsa-kid', alg: 'RS256', use: 'sig' },
        { ...ec.publicKey.export({ format: 'jwk' }), kid: 'ec-kid', alg: 'ES256', use: 'sig' },
        { ...rsaWithoutAlg.publicKey.export({ format: 'jwk' }), kid: 'rsa-no-alg-kid' },
        { ...rsaEnc.publicKey.export({ format: 'jwk' }), kid: 'rsa-enc-kid', alg: 'RSA-OAEP', use: 'enc' },
      ],
    };

    server = http.createServer((_req, res) => {
      res.setHeader('Content-Type', 'application/json');
      res.end(JSON.stringify(jwks));
    });

    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    jwkUrl = `http://127.0.0.1:${(<AddressInfo>server.address()).port}/.well-known/jwks.json`;
  });

  afterAll(async () => {
    await new Promise((resolve) => server.close(resolve));
  });

  const createJwksApiGateway = () => {
    const loggerMock = jest.fn(() => {
      //
    });
    const handlerMock = jest.fn((req, res) => {
      res.status(200).json(req.context.securityContext);
    });

    return {
      ...createApiGateway(handlerMock, loggerMock, {
        jwt: {
          jwkUrl,
          algorithms: ['RS256', 'PS256', 'ES256'],
        },
      }),
      handlerMock,
      loggerMock,
    };
  };

  // The response only says "Invalid token", the reason goes to the log
  const loggedErrorTypes = (loggerMock: jest.Mock) => loggerMock.mock.calls.map((call: any[]) => call[0]);

  test.each([
    ['RSA', 'rsa-kid', 'RS256', rsa.privateKey],
    ['EC', 'ec-kid', 'ES256', ec.privateKey],
    ['RSA without alg', 'rsa-no-alg-kid', 'RS256', rsaWithoutAlg.privateKey],
    ['RSA without alg (PS256)', 'rsa-no-alg-kid', 'PS256', rsaWithoutAlg.privateKey],
  ] as const)('accepts a token signed with the %s key from JWKs', async (_name, kid, algorithm, privateKey) => {
    const { app, apiGateway, handlerMock } = createJwksApiGateway();

    try {
      const token = jwt.sign({ uid: 5 }, privateKey, { algorithm, keyid: kid, expiresIn: '1h' });

      const res = await request(app)
        .get('/test-auth-fake')
        .set('Authorization', `Bearer ${token}`)
        .expect(200);

      expect(res.body.uid).toEqual(5);
      expect(handlerMock.mock.calls.length).toEqual(1);
    } finally {
      apiGateway.release();
    }
  });

  test('rejects a token whose kid points to a different key', async () => {
    const { app, apiGateway, handlerMock } = createJwksApiGateway();

    try {
      const token = jwt.sign({ uid: 5 }, ec.privateKey, { algorithm: 'ES256', keyid: 'rsa-kid', expiresIn: '1h' });

      await request(app)
        .get('/test-auth-fake')
        .set('Authorization', `Bearer ${token}`)
        .expect(403);

      expect(handlerMock.mock.calls.length).toEqual(0);
    } finally {
      apiGateway.release();
    }
  });

  test('rejects a token whose algorithm differs from the one declared by the JWK', async () => {
    const { app, apiGateway, handlerMock, loggerMock } = createJwksApiGateway();

    try {
      const token = jwt.sign({ uid: 5 }, rsa.privateKey, { algorithm: 'PS256', keyid: 'rsa-kid', expiresIn: '1h' });

      const res = await request(app)
        .get('/test-auth-fake')
        .set('Authorization', `Bearer ${token}`)
        .expect(403);

      expect(res.body.error).toEqual('Invalid token');
      expect(loggedErrorTypes(loggerMock)).toContain(
        'Unable to verify, JWK with kid: "rsa-kid" is not intended for algorithm: "PS256"'
      );
      expect(handlerMock.mock.calls.length).toEqual(0);
    } finally {
      apiGateway.release();
    }
  });

  test('rejects a token signed with a key that is not declared for signatures', async () => {
    const { app, apiGateway, handlerMock, loggerMock } = createJwksApiGateway();

    try {
      const token = jwt.sign({ uid: 5 }, rsaEnc.privateKey, { algorithm: 'RS256', keyid: 'rsa-enc-kid', expiresIn: '1h' });

      const res = await request(app)
        .get('/test-auth-fake')
        .set('Authorization', `Bearer ${token}`)
        .expect(403);

      expect(res.body.error).toEqual('Invalid token');
      expect(loggedErrorTypes(loggerMock)).toContain(
        'Unable to verify, JWK with kid: "rsa-enc-kid" not found'
      );
      expect(handlerMock.mock.calls.length).toEqual(0);
    } finally {
      apiGateway.release();
    }
  });

  test('rejects a token with an unknown kid', async () => {
    const { app, apiGateway, handlerMock } = createJwksApiGateway();

    try {
      const token = jwt.sign({ uid: 5 }, rsa.privateKey, { algorithm: 'RS256', keyid: 'unknown-kid', expiresIn: '1h' });

      await request(app)
        .get('/test-auth-fake')
        .set('Authorization', `Bearer ${token}`)
        .expect(403);

      expect(handlerMock.mock.calls.length).toEqual(0);
    } finally {
      apiGateway.release();
    }
  });
});
