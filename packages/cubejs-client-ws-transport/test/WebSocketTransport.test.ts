import type { AddressInfo } from 'net';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import WebSocket from 'ws';
import { CubeApi } from '@cubejs-client/core';

import WebSocketTransport from '../src/index';

class TestTransport extends WebSocketTransport {
  public sendMessage(message: Parameters<WebSocketTransport['sendMessage']>[0]) {
    return super.sendMessage(message);
  }

  public initSocket() {
    return super.initSocket();
  }

  public get socket() {
    return this.ws;
  }
}

const sleep = (ms: number) => new Promise(resolve => setTimeout(resolve, ms));

// Longer than the transport's 100 ms send delay, plus a connection's handshake
const SETTLE_MS = 400;

const query = { measures: ['Orders.count'] };

const loadResponse = {
  queryType: 'regularQuery',
  results: [{
    query,
    data: [{ 'Orders.count': '1' }],
    annotation: { measures: { 'Orders.count': { type: 'number' } }, dimensions: {}, segments: {}, timeDimensions: {} },
  }],
};

type Server = {
  apiUrl: string,
  connections: number,
  open: Set<WebSocket>,
  received: any[],
  onRequest: (socket: WebSocket, message: any) => void,
  close: () => Promise<void>,
};

async function startServer(): Promise<Server> {
  const wss = new WebSocket.Server({ port: 0 });
  await new Promise(resolve => wss.once('listening', resolve));

  const server: Server = {
    apiUrl: `ws://localhost:${(wss.address() as AddressInfo).port}/`,
    connections: 0,
    open: wss.clients,
    received: [],
    onRequest: (socket, message) => {
      socket.send(JSON.stringify({ messageId: message.messageId, status: 200, message: loadResponse }));
    },
    // ws 7 terminates the open connections on close
    close: () => new Promise(resolve => wss.close(() => resolve())),
  };

  wss.on('connection', (socket) => {
    server.connections++;
    socket.on('message', (data) => {
      const message = JSON.parse(data.toString());
      server.received.push(message);

      if ('authorization' in message) {
        socket.send(JSON.stringify({ handshake: true }));
      } else if (message.method) {
        server.onRequest(socket, message);
      }
    });
  });

  return server;
}

describe('WebSocketTransport', () => {
  let server: Server;
  let transport: TestTransport;

  beforeEach(async () => {
    server = await startServer();
    transport = new TestTransport({ apiUrl: server.apiUrl, authorization: 'token' });
  });

  afterEach(async () => {
    await transport.close();
    await server.close();
  });

  describe('close', () => {
    it('holds right after load()', async () => {
      const api = new CubeApi({ apiUrl: server.apiUrl, transport });

      await api.load(query);
      await transport.close();
      await sleep(SETTLE_MS);

      expect(server.connections).toBe(1);
      expect(server.open.size).toBe(0);
      // close() sends the unsubscribe that load() queued before closing
      expect(server.received).toContainEqual({ unsubscribe: 1 });
    });

    it('holds right after unsubscribe()', async () => {
      const api = new CubeApi({ apiUrl: server.apiUrl, transport });

      await new Promise<void>((resolve) => {
        const subscription = api.subscribe(query, {}, async () => {
          await subscription.unsubscribe();
          resolve();
        });
      });
      await transport.close();
      await sleep(SETTLE_MS);

      expect(server.connections).toBe(1);
      expect(server.open.size).toBe(0);
    });

    it('closes a connecting socket that has a message queued', async () => {
      transport.sendMessage({ unsubscribe: 1 });
      transport.initSocket();

      await transport.close();
      await sleep(SETTLE_MS);

      expect(server.open.size).toBe(0);
      expect(server.received).not.toContainEqual({ unsubscribe: 1 });
    });

    it('reconnects while a subscription is active', async () => {
      const api = new CubeApi({ apiUrl: server.apiUrl, transport });
      let results = 0;
      let subscription: { unsubscribe: () => Promise<void> } | undefined;

      await new Promise<void>((resolve) => {
        subscription = api.subscribe(query, {}, () => {
          results++;
          resolve();
        });
      });
      try {
        await transport.close();
        await sleep(SETTLE_MS);

        expect(server.connections).toBe(2);
        expect(server.open.size).toBe(1);
        // The new connection subscribes again
        expect(results).toBe(2);
      } finally {
        // An active subscription would keep reconnecting to the closed server after the test
        await subscription!.unsubscribe();
      }
    });

    it('opens a new connection for a request after close()', async () => {
      const api = new CubeApi({ apiUrl: server.apiUrl, transport });

      await api.load(query);
      await transport.close();
      const resultSet = await api.load(query);
      await sleep(SETTLE_MS);

      expect(resultSet.rawData()).toEqual([{ 'Orders.count': '1' }]);
      expect(server.connections).toBe(2);
    });
  });

  describe('unsubscribe', () => {
    it('reaches the server when called within 100 ms of a subscription result', async () => {
      const api = new CubeApi({ apiUrl: server.apiUrl, transport });

      await new Promise<void>((resolve) => {
        const subscription = api.subscribe(query, {}, async () => {
          // The subscription has re-queued its request, which the server already has
          await subscription.unsubscribe();
          resolve();
        });
      });
      await sleep(SETTLE_MS);

      expect(server.received).toContainEqual({ unsubscribe: 1 });
    });

    it('reaches the server when the heartbeat sent the request while it was queued', async () => {
      await transport.initSocket();

      const request = transport.request('load', { query });
      request.subscribe(async response => response);
      transport.socket.reconcile();
      await request.unsubscribe!();
      await sleep(SETTLE_MS);

      expect(server.received).toContainEqual(expect.objectContaining({ messageId: 1, method: 'load' }));
      expect(server.received).toContainEqual({ unsubscribe: 1 });
    });

    it('cancels a request that was never sent without sending anything', async () => {
      await transport.initSocket();

      const request = transport.request('load', { query });
      request.subscribe(async response => response);
      await request.unsubscribe!();
      await sleep(SETTLE_MS);

      expect(server.received.filter(m => !('authorization' in m))).toEqual([]);
    });
  });

  it('opens no connection to unsubscribe after the server closes with 1009', async () => {
    server.onRequest = socket => socket.close(1009, 'Message too big');

    const request = transport.request('load', { query });
    const result: any = await request.subscribe(async response => response);
    expect(await result.json()).toEqual({ error: 'Message too big' });

    await request.unsubscribe!();
    await sleep(SETTLE_MS);

    expect(server.connections).toBe(1);
    expect(server.open.size).toBe(0);
  });
});
