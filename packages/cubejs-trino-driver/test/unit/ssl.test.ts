import { EventEmitter } from 'events';

import { TrinoDriver } from '../../src';

const mockHttpsRequest: jest.Mock = jest.fn();

jest.mock('@cubejs-backend/schema-compiler', () => ({
  TrinoQuery: class { },
}));

jest.mock('follow-redirects/https', () => ({
  Agent: jest.requireActual('https').Agent,
  request: (...args: any[]) => mockHttpsRequest(...args),
}));

// Answers every request with an empty 200 response, as Trino does for HEAD /v1/statement
const respondOk = (_opts: any, onResponse: (res: any) => void) => {
  const res: any = new EventEmitter();
  res.statusCode = 200;
  res.setEncoding = () => res;

  const req: any = new EventEmitter();
  req.end = () => {
    process.nextTick(() => {
      onResponse(res);
      res.emit('end');
    });
  };

  return req;
};

describe('TrinoDriver SSL', () => {
  beforeEach(() => {
    mockHttpsRequest.mockReset().mockImplementation(respondOk);
  });

  it('passes SSL options to the https agent on testConnection()', async () => {
    const ca = '-----BEGIN CERTIFICATE-----\nMIIC...\n-----END CERTIFICATE-----';
    const driver = new TrinoDriver({
      host: 'trino.local',
      port: '8443',
      ssl: { ca, rejectUnauthorized: false },
    });

    await driver.testConnection();

    expect(mockHttpsRequest).toHaveBeenCalledTimes(1);
    const [options] = mockHttpsRequest.mock.calls[0];
    expect(options).toMatchObject({ method: 'HEAD', host: 'trino.local', port: '8443', path: '/v1/statement' });
    expect(options.agents.https.options).toMatchObject({
      ca,
      rejectUnauthorized: false,
    });
  });
});
