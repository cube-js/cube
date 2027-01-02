import type { AddressInfo } from 'net';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import WebSocket from 'ws';
import { CubeApi } from '@cubejs-client/core';

import WebSocketTransport from '../src/index';

const sleep = (ms: number) => new Promise(resolve => setTimeout(resolve, ms));

const query = { measures: ['Orders.count'] };

const loadResponse = {
  queryType: 'regularQuery',
  results: [{
    query,
    data: [{ 'Orders.count': '1' }],
    annotation: { measures: { 'Orders.count': { type: 'number' } }, dimensions: {}, segments: {}, timeDimensions: {} },
  }],
};

const continueWait = { error: 'Continue wait' };

describe('Continue wait', () => {
  let server: WebSocket.Server;
  let transport: WebSocketTransport;
  let requests: any[];
  // Called for every request, with its number starting from 1
  let onRequest: (reply: (message: unknown) => void, requestNumber: number) => void;

  const createApi = (heartBeatInterval: number) => {
    const apiUrl = `ws://localhost:${(server.address() as AddressInfo).port}/`;
    transport = new WebSocketTransport({ apiUrl, authorization: 'token', heartBeatInterval });
    return new CubeApi({ apiUrl, transport });
  };

  beforeEach(async () => {
    requests = [];
    server = new WebSocket.Server({ port: 0 });
    server.on('connection', (socket) => {
      socket.on('message', (data) => {
        const message = JSON.parse(data.toString());
        if ('authorization' in message) {
          socket.send(JSON.stringify({ handshake: true }));
        } else if ('method' in message) {
          requests.push(message);
          onRequest(
            reply => socket.send(JSON.stringify({ messageId: message.messageId, status: 200, message: reply })),
            requests.length
          );
        }
      });
    });
    await new Promise(resolve => server.once('listening', resolve));
  });

  afterEach(async () => {
    await transport.close();
    await new Promise(resolve => server.close(resolve));
  });

  it('load() sends the request again without waiting for the heartbeat', async () => {
    onRequest = (reply, requestNumber) => reply(requestNumber < 3 ? continueWait : loadResponse);

    const resultSet = await createApi(60).load(query);

    expect(resultSet.rawData()).toEqual([{ 'Orders.count': '1' }]);
    expect(requests).toHaveLength(3);
    // The server recognizes a retry by these
    expect(requests[1]).toEqual(requests[0]);
    expect(requests[2]).toEqual(requests[0]);
  });

  it('the heartbeat does not repeat a load() the server is still working on', async () => {
    onRequest = (reply) => {
      // Within four heartbeats: after that the transport takes the connection for a dead one
      setTimeout(() => reply(loadResponse), 500);
    };

    await createApi(0.2).load(query);

    expect(requests).toHaveLength(1);
  });

  it('a late retry is not sent when the heartbeat has sent the request again', async () => {
    onRequest = (reply, requestNumber) => {
      if (requestNumber === 1) {
        reply(continueWait);
      }
    };

    createApi(0.5);
    const request = transport.request('load', { query });
    // As when the token function takes longer than a heartbeat
    request.subscribe(async (_response, next) => {
      await sleep(700);
      return next();
    });
    await sleep(1200);
    await request.unsubscribe!();

    expect(requests).toHaveLength(2);
  });

  it('load() with `subscribe: true` repeats after a result only on the heartbeat', async () => {
    onRequest = reply => reply(loadResponse);

    const subscription: any = createApi(1).load(query, { subscribe: true }, () => undefined);
    await sleep(800);
    expect(requests).toHaveLength(1);

    await sleep(800);
    await subscription.unsubscribe();
    expect(requests).toHaveLength(2);
  });

  it('subscribe() leaves running the query again to the server', async () => {
    onRequest = (reply) => {
      reply(continueWait);
      setTimeout(() => reply(loadResponse), 300);
    };

    const subscription = await new Promise<{ unsubscribe: () => Promise<void> }>((resolve, reject) => {
      const created = createApi(60).subscribe(query, {}, (error) => (error ? reject(error) : resolve(created)));
    });
    await sleep(300);
    await subscription.unsubscribe();

    expect(requests).toHaveLength(1);
  });

  it('the heartbeat still refreshes a subscription', async () => {
    onRequest = reply => reply(loadResponse);

    const subscription = createApi(0.2).subscribe(query, {}, () => undefined);
    await sleep(1000);
    await subscription.unsubscribe();

    expect(requests.length).toBeGreaterThan(1);
  });
});
