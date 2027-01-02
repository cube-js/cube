import type { AddressInfo } from 'net';
import { afterEach, describe, expect, it } from 'vitest';
import WebSocket from 'ws';

import WebSocketTransport from '../src/index';

const sleep = (ms: number) => new Promise(resolve => setTimeout(resolve, ms));

const query = { measures: ['Orders.count'] };

describe('Reconnect', () => {
  let server: WebSocket.Server | undefined;
  let unsubscribe: (() => Promise<void>) | undefined;
  let connections: number;

  const listen = async (port: number, onMessage: (socket: WebSocket, message: any) => void) => {
    connections = 0;
    server = new WebSocket.Server({ port });
    server.on('connection', (socket) => {
      connections++;
      socket.on('message', data => onMessage(socket, JSON.parse(data.toString())));
    });
    await new Promise(resolve => server!.once('listening', resolve));
    return (server.address() as AddressInfo).port;
  };

  const stop = async () => {
    server?.clients.forEach(client => client.terminate());
    await new Promise(resolve => (server ? server.close(resolve) : resolve(undefined)));
    server = undefined;
  };

  const respond = (socket: WebSocket, message: any) => {
    if ('authorization' in message) {
      socket.send(JSON.stringify({ handshake: true }));
    } else if ('method' in message) {
      socket.send(JSON.stringify({ messageId: message.messageId, status: 200, message: 'result' }));
    }
  };

  // Counts the sockets the transport opens, the failed ones included
  class CountingTransport extends WebSocketTransport {
    public sockets = 0;

    protected initSocket() {
      if (!this.ws) {
        this.sockets++;
      }
      return super.initSocket();
    }
  }

  const start = (port: number, method = 'load') => {
    const transport = new CountingTransport({ apiUrl: `ws://localhost:${port}/`, authorization: 'token' });
    const results: unknown[] = [];
    const request = transport.request(method, { query });
    request.subscribe(async (response, next) => {
      results.push(await response.json());
      return next();
    });
    unsubscribe = async () => {
      await request.unsubscribe!();
      // Lets the transport send the unsubscribe before the server stops
      await sleep(150);
      await transport.close();
    };
    return { transport, results };
  };

  afterEach(async () => {
    await unsubscribe?.();
    unsubscribe = undefined;
    await stop();
  });

  it('waits between attempts while the server is unreachable, and then gets the result', async () => {
    const port = await listen(0, respond);
    await stop();

    const { transport, results } = start(port);
    await sleep(2000);
    expect(transport.sockets).toBeGreaterThan(1);
    expect(transport.sockets).toBeLessThanOrEqual(6);

    await listen(port, respond);
    await expect.poll(() => results, { timeout: 5000 }).toEqual(['result']);
  }, 10000);

  it('waits between attempts when the server closes each connection after the handshake', async () => {
    const port = await listen(0, (socket, message) => {
      respond(socket, message);
      socket.close();
    });

    // Nothing but the handshake is sent before the server closes the connection
    start(port);
    await sleep(2000);
    expect(connections).toBeGreaterThan(1);
    expect(connections).toBeLessThanOrEqual(6);
  });

  it('reconnects right away with a new token after an outage', async () => {
    const port = await listen(0, respond);
    await stop();

    const { transport, results } = start(port);
    await sleep(2000);

    // The query is still running when the token changes
    const tokens: string[] = [];
    await listen(port, (socket, message) => {
      if ('authorization' in message) {
        tokens.push(message.authorization);
      }
      if ('authorization' in message || tokens.includes('new token')) {
        respond(socket, message);
      }
    });
    await expect.poll(() => tokens, { timeout: 5000 }).toEqual(['token']);

    transport.authorization = 'new token';
    // At least 1000 ms if it counted as one more failed attempt
    await expect.poll(() => results, { timeout: 800 }).toEqual(['result']);
  }, 10000);

  it('keeps a connecting socket when the token changes, and sends the new token', async () => {
    const tokens: string[] = [];
    let upgrades = 0;
    let accept: (() => void) | undefined;
    server = new WebSocket.Server({
      port: 0,
      verifyClient: (_info: unknown, callback: (accepted: boolean) => void) => {
        upgrades++;
        accept = () => callback(true);
      },
    });
    server.on('connection', (socket) => {
      socket.on('message', (data) => {
        const message = JSON.parse(data.toString());
        if ('authorization' in message) {
          tokens.push(message.authorization);
        }
        respond(socket, message);
      });
    });
    await new Promise(resolve => server!.once('listening', resolve));

    const { transport, results } = start((server.address() as AddressInfo).port);
    await expect.poll(() => upgrades).toBe(1);
    transport.authorization = 'new token';
    await sleep(100);
    accept!();

    await expect.poll(() => results).toEqual(['result']);
    expect(tokens).toEqual(['new token']);
    expect(upgrades).toBe(1);
  });

  it('reconnects right away after a connection that worked', async () => {
    const port = await listen(0, respond);

    const { results } = start(port, 'subscribe');
    await expect.poll(() => results).toHaveLength(1);

    const startedAt = Date.now();
    for (let drops = 1; drops <= 5; drops++) {
      server!.clients.forEach(client => client.terminate());
      await expect.poll(() => results, { timeout: 5000 }).toHaveLength(drops + 1);
    }

    // With delays that grow from drop to drop, it would take at least 3750 ms
    expect(Date.now() - startedAt).toBeLessThan(3000);
    expect(connections).toBe(6);
  }, 10000);
});
