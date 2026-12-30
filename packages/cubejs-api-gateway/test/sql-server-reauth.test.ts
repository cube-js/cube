import { registerInterface } from '@cubejs-backend/native';
import type { SessionContext, SQLInterfaceOptions } from '@cubejs-backend/native';
import { ApiGateway, SQLServer } from '../src';

jest.mock('@cubejs-backend/native', () => ({
  ...jest.requireActual('@cubejs-backend/native'),
  setupLogger: jest.fn(),
  registerInterface: jest.fn(),
}));

const request = { id: 'request-id', meta: { protocol: 'postgres', apiType: 'sql' } };
const session: SessionContext = {
  user: 'alice',
  superuser: false,
  securityContext: { signedInWith: 'token' },
};

describe('SQLServer session re-authentication', () => {
  const checkSqlAuth = jest.fn(async () => ({ password: null, securityContext: {} }));
  let options: SQLInterfaceOptions;

  beforeEach(async () => {
    checkSqlAuth.mockClear();

    const apiGateway = <ApiGateway><unknown>{
      log: () => undefined,
      contextByReq: async (_req: unknown, securityContext: unknown, requestId: string) => ({ securityContext, requestId }),
    };
    await new SQLServer(apiGateway, {}).init({ checkSqlAuth, canSwitchSqlUser: async () => true });
    [[options]] = jest.mocked(registerInterface).mock.calls.slice(-1);
  });

  test('passes no session on sign-in', async () => {
    await options.checkSqlAuth({ request, user: 'alice', password: 'secret' });

    expect(checkSqlAuth).toHaveBeenCalledWith(request, 'alice', 'secret');
  });

  test('passes the session when it is authenticated again', async () => {
    await options.checkSqlAuth({ request, user: 'alice', password: null, session });

    expect(checkSqlAuth).toHaveBeenCalledWith({ ...request, session }, 'alice', null);
  });

  test('passes the session when __user switches the user of a query', async () => {
    const event = { request: { ...request, meta: { ...request.meta, changeUser: 'bob' } }, session, event: 'Test' };
    await options.logLoadEvent({ ...event, properties: {} });

    expect(checkSqlAuth).toHaveBeenCalledWith(expect.objectContaining({ session }), 'bob', null);
  });
});
