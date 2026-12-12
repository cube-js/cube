// eslint-disable-next-line import/no-extraneous-dependencies
import { afterAll, beforeAll, describe, expect, jest, test } from '@jest/globals';
import { createServer, Server } from 'net';
import cubejs from '@cubejs-client/core';
import WebSocketTransport from '@cubejs-client/ws-transport';

// https://github.com/cube-js/cube/issues/6891
// A WebSocketTransport pointed at a server that is down or doesn't speak WebSockets
// leaves every request pending forever instead of rejecting it.
describe('WebSocketTransport against an unreachable server', () => {
  jest.setTimeout(30 * 1000);

  let closedPort: number;
  let notWsServer: Server;
  let notWsPort: number;

  beforeAll(async () => {
    // Grab a free port, then release it so connections to it are refused.
    const probe = createServer();
    await new Promise<void>((resolve) => probe.listen(0, '127.0.0.1', () => resolve()));
    closedPort = (probe.address() as any).port;
    await new Promise<void>((resolve) => probe.close(() => resolve()));

    // A TCP server that drops every connection, like an endpoint with WebSockets disabled.
    notWsServer = createServer((socket) => socket.destroy());
    await new Promise<void>((resolve) => notWsServer.listen(0, '127.0.0.1', () => resolve()));
    notWsPort = (notWsServer.address() as any).port;
  });

  afterAll(async () => {
    await new Promise<void>((resolve) => notWsServer.close(() => resolve()));
  });

  const settleWithin = async (apiUrl: string, ms: number) => {
    const transport = new WebSocketTransport({ authorization: 'token', apiUrl });
    const api = cubejs('token', { transport, apiUrl });

    let timer: NodeJS.Timeout | undefined;
    const timeout = new Promise<'pending'>((resolve) => {
      timer = setTimeout(() => resolve('pending'), ms);
    });

    try {
      return await Promise.race([
        api.load({ measures: ['Orders.count'] }).then(() => 'resolved', () => 'rejected'),
        timeout,
      ]);
    } finally {
      clearTimeout(timer);
      await transport.close().catch(() => undefined);
    }
  };

  test('load() rejects when the connection is refused', async () => {
    expect(await settleWithin(`ws://127.0.0.1:${closedPort}/`, 15 * 1000)).toBe('rejected');
  });

  test('load() rejects when the server closes the connection without a handshake', async () => {
    expect(await settleWithin(`ws://127.0.0.1:${notWsPort}/`, 15 * 1000)).toBe('rejected');
  });
});
