import type { AddressInfo } from 'net';
import { afterEach, describe, expect, it, vi } from 'vitest';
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

  // The attempts then come 0, 500, 1500, 3500 and 7500 ms after the first one
  const withoutJitter = () => vi.spyOn(Math, 'random').mockReturnValue(1);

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
    vi.useRealTimers();
    vi.restoreAllMocks();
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

  it('connects right away for a new request during the delay', async () => {
    withoutJitter();
    const port = await listen(0, respond);
    await stop();

    const { transport, results } = start(port);
    await sleep(2000);
    await listen(port, respond);

    const response = await new Promise<any>((resolve) => {
      // About 1500 ms if it waited for the next attempt
      const timer = setTimeout(() => resolve(undefined), 800);
      transport.request('load', { query }).subscribe(async (result) => {
        clearTimeout(timer);
        resolve(result);
      });
    });
    expect(await response?.json()).toBe('result');
    await expect.poll(() => results).toEqual(['result']);
  });

  it('does not carry the delay over to a request made after everything was unsubscribed', async () => {
    withoutJitter();
    const port = await listen(0, respond);
    await stop();

    const { transport } = start(port);
    await sleep(2000);
    await unsubscribe!();
    const socketsBefore = transport.sockets;
    await sleep(2000);
    // The next attempt would have been 1500 ms later
    expect(transport.sockets).toBe(socketsBefore);

    const request = transport.request('load', { query });
    unsubscribe = async () => request.unsubscribe!();
    request.subscribe(async () => undefined);
    // After 100, 100 and 600 ms, and only the first of them if the delay were still 4000 ms
    await sleep(900);
    expect(transport.sockets).toBe(socketsBefore + 3);
  }, 10000);

  it('does not send a message that was too big again, even with another request', async () => {
    const methods: string[] = [];
    const port = await listen(0, (socket, message) => {
      if ('method' in message) {
        methods.push(message.method);
      }
      if (message.method === 'subscribe') {
        socket.close(1009, 'Max payload size exceeded');
      } else {
        respond(socket, message);
      }
    });

    const { transport, results } = start(port, 'subscribe');
    await expect.poll(() => results, { interval: 5 }).toEqual([{ error: 'Max payload size exceeded' }]);
    await sleep(500);
    expect(connections).toBe(1);

    const loadResults: unknown[] = [];
    const big = transport.request('subscribe', { query });
    big.subscribe(async (_error, next) => {
      const load = transport.request('load', { query });
      load.subscribe(async (response) => {
        loadResults.push(await response.json());
        await load.unsubscribe!();
      });
      return next();
    });
    await expect.poll(() => loadResults).toEqual(['result']);
    await sleep(300);
    expect(methods).toEqual(['subscribe', 'subscribe', 'load']);
  });

  it('does not send a request queued when a message was too big', async () => {
    const queries: unknown[] = [];
    const sockets: WebSocket[] = [];
    const port = await listen(0, (socket, message) => {
      sockets.push(socket);
      if ('method' in message) {
        queries.push(message.params.query);
      }
      respond(socket, message);
    });

    const { transport, results } = start(port, 'subscribe');
    await expect.poll(() => results).toHaveLength(1);

    const loadResults: unknown[] = [];
    transport.request('subscribe', { query: 'queued' }).subscribe(async () => {
      const load = transport.request('load', { query: 'next' });
      load.subscribe(async (response) => {
        loadResults.push(await response.json());
        await load.unsubscribe!();
      });
    });
    sockets[0].close(1009, 'Max payload size exceeded');

    await expect.poll(() => loadResults).toEqual(['result']);
    await sleep(300);
    expect(queries).toEqual([query, 'next']);
  });

  it('close() right after unsubscribe() closes a socket that is still connecting', async () => {
    let upgrades = 0;
    server = new WebSocket.Server({
      port: 0,
      verifyClient: (_info: unknown, callback: (accepted: boolean) => void) => {
        upgrades++;
        setTimeout(() => callback(true), upgrades === 1 ? 0 : 200);
      },
    });
    server.on('connection', (socket) => {
      socket.on('message', (data) => {
        const message = JSON.parse(data.toString());
        if ('method' in message) {
          // The transport then reconnects
          socket.terminate();
        } else {
          respond(socket, message);
        }
      });
    });
    await new Promise(resolve => server!.once('listening', resolve));

    const transport = new CountingTransport({
      apiUrl: `ws://localhost:${(server.address() as AddressInfo).port}/`,
      authorization: 'token',
    });
    const request = transport.request('subscribe', { query });
    request.subscribe(async () => undefined);
    await expect.poll(() => upgrades).toBe(2);

    await request.unsubscribe!();
    await transport.close();
    await sleep(500);
    expect(transport.sockets).toBe(2);
    expect(server.clients.size).toBe(0);
  });

  it('reconnects right away with a new token after an outage', async () => {
    withoutJitter();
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
    // 4000 ms if it counted as one more failed attempt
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

  it('waits between attempts when one request gets a response and another one closes the connection', async () => {
    const port = await listen(0, (socket, message) => {
      if (message.method === 'load') {
        socket.close(1011);
      } else {
        respond(socket, message);
      }
    });

    const { transport, results } = start(port, 'subscribe');
    const load = transport.request('load', { query });
    load.subscribe(async () => undefined);
    await sleep(2000);
    await load.unsubscribe!();

    expect(results.length).toBeGreaterThan(1);
    expect(connections).toBeGreaterThan(1);
    expect(connections).toBeLessThanOrEqual(6);
  });

  it('reconnects right away after connections that stayed up', async () => {
    const port = await listen(0, respond);

    const { results } = start(port, 'subscribe');
    await expect.poll(() => results).toHaveLength(1);

    vi.useFakeTimers({ toFake: ['Date'] });
    const startedAt = performance.now();
    for (let drops = 1; drops <= 5; drops++) {
      vi.setSystemTime(Date.now() + 11000);
      server!.clients.forEach(client => client.terminate());
      await expect.poll(() => results, { timeout: 5000 }).toHaveLength(drops + 1);
    }

    // With delays that grow from drop to drop, it would take at least 3750 ms
    expect(performance.now() - startedAt).toBeLessThan(3000);
    expect(connections).toBe(6);
  }, 10000);
});
