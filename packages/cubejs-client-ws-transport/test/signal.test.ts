import type { AddressInfo } from 'net';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import WebSocket from 'ws';
import { CubeApi } from '@cubejs-client/core';

import WebSocketTransport from '../src/index';

const query = { measures: ['Orders.count'] };

const loadResponse = {
  queryType: 'regularQuery',
  results: [{
    query,
    data: [{ 'Orders.count': '1' }],
    annotation: { measures: { 'Orders.count': { type: 'number' } }, dimensions: {}, segments: {}, timeDimensions: {} },
  }],
};

const allowedParams = ['query', 'queryType', 'cache'];

describe('signal', () => {
  let server: WebSocket.Server;
  let transport: WebSocketTransport;
  let cubeApi: CubeApi;
  let requests: any[];
  let unsubscribed: number[];
  let onRequest: (reply: (message: unknown) => void, requestNumber: number) => void;

  beforeEach(async () => {
    requests = [];
    unsubscribed = [];
    onRequest = () => undefined;
    server = new WebSocket.Server({ port: 0 });
    server.on('connection', (socket) => {
      socket.on('message', (data) => {
        const message = JSON.parse(data.toString());
        if ('authorization' in message) {
          socket.send(JSON.stringify({ handshake: true }));
        } else if ('unsubscribe' in message) {
          unsubscribed.push(message.unsubscribe);
        } else {
          const reply = (body: unknown, status = 200) => socket.send(
            JSON.stringify({ messageId: message.messageId, status, message: body })
          );
          requests.push(message);

          // As strict as the message schema of the API gateway
          const unrecognized = Object.keys(message.params).find(key => !allowedParams.includes(key));
          if (unrecognized) {
            reply({ error: `params: Unrecognized key: "${unrecognized}"` }, 400);
          } else {
            onRequest(reply, requests.length);
          }
        }
      });
    });
    await new Promise(resolve => server.once('listening', resolve));

    const apiUrl = `ws://localhost:${(server.address() as AddressInfo).port}/`;
    transport = new WebSocketTransport({ apiUrl, authorization: 'token' });
    cubeApi = new CubeApi({ apiUrl, transport });
  });

  afterEach(async () => {
    await transport.close();
    await new Promise(resolve => server.close(resolve));
  });

  it('load() with a signal returns its result and stops listening to the signal', async () => {
    onRequest = reply => reply(loadResponse);
    const { signal } = new AbortController();
    const removeEventListener = vi.spyOn(signal, 'removeEventListener');

    const resultSet = await cubeApi.load(query, { signal });

    expect(resultSet.rawData()).toEqual([{ 'Orders.count': '1' }]);
    expect(removeEventListener).toHaveBeenCalledWith('abort', expect.any(Function));
  });

  it('an abort rejects a pending load() and unsubscribes from it once', async () => {
    const controller = new AbortController();
    onRequest = () => controller.abort();

    await expect(cubeApi.load(query, { signal: controller.signal })).rejects.toThrow('aborted');

    await vi.waitFor(() => expect(unsubscribed).toEqual([requests[0].messageId]));

    // The connection still works, and nothing else was sent for the aborted request
    onRequest = reply => reply(loadResponse);
    await cubeApi.load(query);
    expect(requests).toHaveLength(2);
    expect(unsubscribed.filter(id => id === requests[0].messageId)).toHaveLength(1);
  });

  it('an abort between retries after Continue wait rejects load()', async () => {
    const controller = new AbortController();
    onRequest = reply => reply({ error: 'Continue wait' });

    await expect(cubeApi.load(query, {
      signal: controller.signal,
      progressCallback: () => controller.abort(),
    })).rejects.toThrow('aborted');

    expect(requests).toHaveLength(1);
  });

  it('a signal aborted before the call sends nothing', async () => {
    await expect(cubeApi.load(query, { signal: AbortSignal.abort() })).rejects.toThrow('aborted');

    onRequest = reply => reply(loadResponse);
    await cubeApi.load(query);
    expect(requests).toHaveLength(1);
  });

  it('a timeout signal rejects with timeout', async () => {
    await expect(cubeApi.load(query, { signal: AbortSignal.timeout(200) })).rejects.toThrow('timeout');
  });

  it('an abort ends a subscription with one error', async () => {
    const controller = new AbortController();
    let push: (message: unknown) => void = () => undefined;
    onRequest = (reply) => {
      push = reply;
      reply(loadResponse);
    };
    const callback = vi.fn();

    cubeApi.subscribe(query, { signal: controller.signal }, callback);
    await vi.waitFor(() => expect(callback).toHaveBeenCalledTimes(1));
    expect(callback.mock.calls[0][0]).toBeNull();

    // An unsubscribe less than 100 ms after a result only takes the repeated message off the queue
    await new Promise(resolve => setTimeout(resolve, 200));
    controller.abort();
    await vi.waitFor(() => expect(unsubscribed).toEqual([requests[0].messageId]));
    push(loadResponse);

    onRequest = reply => reply(loadResponse);
    await cubeApi.load(query);
    expect(callback).toHaveBeenCalledTimes(2);
    expect(callback.mock.calls[1][0].message).toBe('aborted');
  });
});
