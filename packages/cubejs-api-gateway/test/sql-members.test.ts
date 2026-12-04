import express from 'express';
import jwt from 'jsonwebtoken';
import request from 'supertest';
import { ApiGateway } from '../src';
import { SQLServer, SQLServerConstructorOptions } from '../src/sql-server';
import { compilerApi, AdapterApiMock, DataSourceStorageMock } from './mocks';

// Taken off the SQLServer surface rather than imported from the native
// package, which would load the binary just to read a type
type SqlMembersResponse = Awaited<ReturnType<SQLServer['getSqlMembers']>>;

const logger = (type: any, message: any) => console.log({ type, ...message });

const OK_RESPONSE: SqlMembersResponse = {
  status: 'ok',
  scans: [{
    measures: ['orders_view.total'],
    dimensions: ['orders_view.channel'],
    timeDimensions: [{ dimension: 'orders_view.created_at', granularity: 'quarter' }],
    segments: [],
    filters: [],
  }],
};

/**
 * Stands in for the native layer: records what the gateway passed down and
 * answers with whatever the test asked for.
 */
class SqlServerMock extends SQLServer {
  public calls: { method: string, args: any[] }[] = [];

  public response: SqlMembersResponse = OK_RESPONSE;

  /** Thrown instead of answering, the way an internal native failure is. */
  public failure: Error | null = null;

  public async getSqlMembers(sqlQuery: string, securityContext?: unknown) {
    this.calls.push({ method: 'getSqlMembers', args: [sqlQuery, securityContext] });

    return this.failure ? Promise.reject(this.failure) : Promise.resolve(this.response);
  }

  public async getSqlFilters(sqlQuery: string, securityContext?: unknown): Promise<any> {
    this.calls.push({ method: 'getSqlFilters', args: [sqlQuery, securityContext] });

    return { status: 'ok', filters: [] };
  }
}

class TestApiGateway extends ApiGateway {
  protected createSQLServerInstance(options: SQLServerConstructorOptions): SQLServer {
    return new SqlServerMock(this, options);
  }

  // Read back off the gateway: the base constructor builds the server, and a
  // field declared here would be defined after that and clear it
  public get sqlServerMock(): SqlServerMock {
    return this.getSQLServer() as SqlServerMock;
  }
}

function createApp(scopes: string[]) {
  const gateway = new TestApiGateway('secret', compilerApi, async () => new AdapterApiMock(), logger, {
    standalone: true,
    dataSourceStorage: new DataSourceStorageMock(),
    basePath: '/cubejs-api',
    refreshScheduler: {},
    contextToApiScopes: async () => scopes,
  } as any);
  const app = express();
  gateway.initApp(app);

  return { app, gateway };
}

describe('sql members endpoint', () => {
  // An empty claim set signed with the secret the gateway is built with
  const AUTH_TOKEN = jwt.sign({}, 'secret', { algorithm: 'HS256', noTimestamp: true });
  const SQL = 'SELECT channel, MEASURE(total) FROM orders_view GROUP BY 1';
  let nodeEnv: string | undefined;

  beforeAll(() => {
    nodeEnv = process.env.NODE_ENV;
    process.env.NODE_ENV = 'production';
  });

  afterAll(() => {
    process.env.NODE_ENV = nodeEnv;
  });

  test('GET reads the query from the query string, with the meta scope alone', async () => {
    const { app, gateway } = createApp(['meta']);

    const res = await request(app)
      .get('/cubejs-api/v1/sql-members')
      .query({ query: SQL })
      .set('Authorization', AUTH_TOKEN)
      .expect(200);

    expect(res.body).toEqual(OK_RESPONSE);
    expect(gateway.sqlServerMock.calls).toEqual([{ method: 'getSqlMembers', args: [SQL, {}] }]);
  });

  test('POST reads the query from the body, for SQL longer than a URL allows', async () => {
    const { app, gateway } = createApp(['meta']);
    const longSql = `${SQL} ${'-- padding\n'.repeat(1000)}`;

    const res = await request(app)
      .post('/cubejs-api/v1/sql-members')
      .set('Authorization', AUTH_TOKEN)
      .send({ query: longSql })
      .expect(200);

    expect(res.body).toEqual(OK_RESPONSE);
    expect(gateway.sqlServerMock.calls).toEqual([{ method: 'getSqlMembers', args: [longSql, {}] }]);
  });

  test('both routes require the meta scope before anything reaches the native layer', async () => {
    const { app, gateway } = createApp(['data', 'sql']);

    const answers = [
      await request(app).get('/cubejs-api/v1/sql-members').query({ query: SQL }).set('Authorization', AUTH_TOKEN),
      await request(app).post('/cubejs-api/v1/sql-members').send({ query: SQL }).set('Authorization', AUTH_TOKEN),
    ];

    for (const res of answers) {
      expect(res.status).toBe(403);
      expect(res.body.error).toBe('API scope is missing: meta');
    }
    expect(gateway.sqlServerMock.calls).toHaveLength(0);
  });

  test('the sql scope is not needed, unlike for /v1/sql-filters', async () => {
    const { app, gateway } = createApp(['meta']);

    const filters = await request(app)
      .get('/cubejs-api/v1/sql-filters')
      .query({ query: SQL })
      .set('Authorization', AUTH_TOKEN);
    const members = await request(app)
      .get('/cubejs-api/v1/sql-members')
      .query({ query: SQL })
      .set('Authorization', AUTH_TOKEN);

    expect(filters.status).toBe(403);
    expect(filters.body.error).toBe('API scope is missing: sql');
    expect(members.status).toBe(200);
    expect(gateway.sqlServerMock.calls.map(({ method }) => method)).toEqual(['getSqlMembers']);
  });

  test('a missing or empty query is a bad request', async () => {
    const { app, gateway } = createApp(['meta']);

    const answers = [
      await request(app).get('/cubejs-api/v1/sql-members').set('Authorization', AUTH_TOKEN),
      await request(app).get('/cubejs-api/v1/sql-members').query({ query: '  ' }).set('Authorization', AUTH_TOKEN),
      await request(app).post('/cubejs-api/v1/sql-members').send({}).set('Authorization', AUTH_TOKEN),
      await request(app).post('/cubejs-api/v1/sql-members').send({ query: 1 }).set('Authorization', AUTH_TOKEN),
    ];

    for (const res of answers) {
      expect(res.status).toBe(400);
      expect(res.body.error).toBe('query parameter must be a non-empty string');
    }
    expect(gateway.sqlServerMock.calls).toHaveLength(0);
  });

  test('a query that does not plan is a bad request with the planner\'s message', async () => {
    const { app, gateway } = createApp(['meta']);
    gateway.sqlServerMock.response = {
      status: 'error',
      error: 'Failed to plan the query: Error during planning: Invalid identifier \'chanel\'',
    };

    const res = await request(app)
      .post('/cubejs-api/v1/sql-members')
      .set('Authorization', AUTH_TOKEN)
      .send({ query: 'SELECT chanel FROM orders_view' })
      .expect(400);

    expect(res.body.status).toBe('error');
    expect(res.body.error).toBe(gateway.sqlServerMock.response.error);
    expect(res.body.requestId).toBeDefined();
  });

  test('a failure thrown by the native layer is not a bad request', async () => {
    const { app, gateway } = createApp(['meta']);
    gateway.sqlServerMock.failure = new Error('planner fault');

    const res = await request(app)
      .get('/cubejs-api/v1/sql-members')
      .query({ query: SQL })
      .set('Authorization', AUTH_TOKEN);

    expect(res.status).toBe(500);
  });
});
