import { Readable } from 'stream';

import { WebSocketConnection } from '../src/WebSocketConnection';
import { ConnectionError, MessageTooLargeError, QueryError } from '../src/errors';
import { QueryResultFormat } from '../codegen';
import { buildErrorMessage, buildResultMessage, MockConnection, MockCubeStoreServer } from './mock-cubestore-server';

// Messages of these tests carry JSON instead of Arrow.
jest.mock('@cubejs-backend/native', () => ({
  // eslint-disable-next-line global-require
  parseCubestoreResultMessage: async (message: Buffer) => require('./mock-cubestore-server').readJsonResult(message),
}));

class TestConnection extends WebSocketConnection {
  public webSocket: WebSocketConnection['webSocket'] = null;

  protected readonly heartBeatInterval = 1000;
}

const sleep = (ms: number) => new Promise(resolve => { setTimeout(resolve, ms); });

const read = async (stream: Readable) => {
  const rows: any[] = [];

  for await (const row of stream) {
    rows.push(row);
  }

  return rows;
};

const closed = (stream: Readable) => new Promise(resolve => { stream.once('close', resolve); });

describe('Streamed results', () => {
  let server: MockCubeStoreServer;
  let connection: TestConnection;

  beforeEach(async () => {
    server = await MockCubeStoreServer.start();
    connection = new TestConnection(server.url);
  });

  afterEach(async () => {
    connection.close();
    await server.stop();
  });

  const stream = () => connection.queryStream('SELECT 1', [], { responseFormat: QueryResultFormat.Arrow }, 1);

  const send = ({ ws }: MockConnection, messageId: number, rows: number[], isLast: boolean) => {
    ws.send(buildResultMessage(messageId, Buffer.from(JSON.stringify(rows)), isLast));
  };

  const inFlight = () => Object.keys(connection.webSocket!.sentMessages);

  it('are read to the end', async () => {
    server.handler = ({ messageId }, client) => {
      send(client, messageId, [1, 2], false);
      send(client, messageId, [], false);
      send(client, messageId, [3], false);
      send(client, messageId, [], true);
    };

    expect(await read(stream())).toEqual([1, 2, 3]);
    expect(server.received[0].streamWindow).toBeGreaterThan(0);
    await server.waitFor(() => server.controls.length === 3, 5000, 'credits');
    expect(server.controls.every(({ credit, cancel }) => credit === 1 && !cancel)).toBe(true);
    expect(inFlight()).toEqual([]);
  });

  it('come in one message from an older Cube Store', async () => {
    server.handler = ({ messageId }, client) => send(client, messageId, [1, 2], true);

    expect(await read(stream())).toEqual([1, 2]);
    await sleep(100);
    expect(server.controls).toEqual([]);
  });

  it('are not asked for by ordinary queries', async () => {
    server.handler = ({ messageId }, client) => send(client, messageId, [1], true);

    await connection.query('SELECT 1', [], { responseFormat: QueryResultFormat.Arrow });
    expect(server.received[0].streamWindow).toBe(0);
  });

  it('get no credit until they are read', async () => {
    server.handler = ({ messageId }, client) => {
      for (let i = 0; i < 4; i++) {
        send(client, messageId, [i, i, i, i], false);
      }
    };
    const rows = stream();
    rows.read(0);
    await server.waitFor(() => server.controls.length > 0, 5000, 'the first credit');
    await sleep(200);
    expect(server.controls.length).toBe(1);

    rows.destroy();
    await closed(rows);
    await server.waitFor(() => server.controls.length > 1, 5000, 'a cancellation');
    expect(server.controls[1]).toMatchObject({ credit: 0, cancel: true });

    // Messages that were on their way are dropped, and the connection stays.
    const [{ messageId }] = server.received;
    send(server.connection(0), messageId, [4], false);
    server.connection(0).ws.send(buildErrorMessage(messageId, 'cancelled'));
    server.handler = (message, client) => send(client, message.messageId, [5], true);
    expect(await read(stream())).toEqual([5]);
    expect(server.connections.length).toBe(1);
    expect(inFlight()).toEqual([]);
  });

  it('can be cancelled before the first message', async () => {
    server.handler = () => undefined;
    const rows = stream();
    rows.read(0);
    await server.waitForMessages(1);
    rows.destroy();
    await closed(rows);
    // An older Cube Store would close the connection on this message
    await sleep(100);
    expect(server.controls).toEqual([]);

    const [{ messageId }] = server.received;
    send(server.connection(0), messageId, [1], false);
    send(server.connection(0), messageId, [2], false);
    await server.waitFor(() => server.controls.length > 0, 5000, 'a cancellation');
    await sleep(100);
    expect(server.controls).toMatchObject([{ credit: 0, cancel: true }]);
  });

  it('fail in the middle', async () => {
    server.handler = ({ messageId }, client) => {
      send(client, messageId, [1], false);
      setTimeout(() => client.ws.send(buildErrorMessage(messageId, 'lost a worker')), 100);
    };

    const error = await read(stream()).catch(e => e);
    expect(error).toBeInstanceOf(QueryError);
    expect(error.message).toContain('lost a worker');
    expect(inFlight()).toEqual([]);
  });

  it('fail when the connection is lost after some rows', async () => {
    server.handler = ({ messageId }, client) => {
      send(client, messageId, [1], false);
      setTimeout(() => client.ws.terminate(), 200);
    };

    await expect(read(stream())).rejects.toThrow(ConnectionError);
    await sleep(1500);
    expect(server.received.length).toBe(1);
  });

  it('are not blamed for an oversized answer to another query', async () => {
    process.env.CUBEJS_CUBESTORE_MAX_MESSAGE_SIZE = String(1024 * 1024);

    try {
      connection = new TestConnection(server.url);
    } finally {
      delete process.env.CUBEJS_CUBESTORE_MAX_MESSAGE_SIZE;
    }

    server.handler = ({ messageId }, client) => {
      send(client, messageId, [1], false);
      setTimeout(() => client.ws.send(Buffer.alloc(2 * 1024 * 1024)), 200);
    };

    const error = await read(stream()).catch(e => e);
    expect(error.message).toBe('Cube Store connection was lost while the query result was being read');
    expect(error.cause).toBeInstanceOf(MessageTooLargeError);
  });

  it('are read to the end over a connection closed meanwhile', async () => {
    process.env.CUBEJS_CUBESTORE_NO_HEART_BEAT_TIMEOUT = '2';

    try {
      connection = new TestConnection(server.url);
    } finally {
      delete process.env.CUBEJS_CUBESTORE_NO_HEART_BEAT_TIMEOUT;
    }

    let queryId = 0;
    server.handler = ({ messageId, streamWindow }, client) => {
      if (!streamWindow) {
        queryId = messageId;
        return;
      }

      const parts = [1, 2, 3, 4, 5];
      const sendNext = () => {
        const part = parts.shift()!;

        if (!parts.length) {
          // Late, so it must be ignored
          send(client, queryId, [0], true);
        }

        send(client, messageId, [part], !parts.length);

        if (parts.length) {
          setTimeout(sendNext, 1000);
        }
      };
      sendNext();
    };
    const rows = read(stream());
    const unanswered = connection.query('SELECT 1', [], { responseFormat: QueryResultFormat.Arrow }).catch(e => e);
    await server.waitForMessages(2);
    connection.close();

    // Heartbeats every second, so the one at 3 seconds is past the timeout
    expect(await rows).toEqual([1, 2, 3, 4, 5]);
    expect((await unanswered).message).toContain('1 message(s) still unanswered');
    await sleep(100);
    expect(connection.webSocket).toBeNull();
  }, 30000);

  it('are not asked for again if the reader left while the connection was lost', async () => {
    server.handler = (_message, client) => client.ws.terminate();
    const rows = stream();
    rows.read(0);
    await server.waitForMessages(1);
    await sleep(100);
    rows.destroy();
    await closed(rows);

    // Queries are sent again on this connection after a second
    await server.waitFor(() => server.connections.length > 1, 5000, 'a new connection');
    await sleep(200);
    expect(server.received.length).toBe(1);
    expect(inFlight()).toEqual([]);
  });

  it('start over when the connection is lost before any row', async () => {
    server.handler = ({ messageId }, client) => {
      if (client.index === 0) {
        client.ws.terminate();
      } else {
        send(client, messageId, [1], false);
        send(client, messageId, [2], true);
      }
    };

    expect(await read(stream())).toEqual([1, 2]);
    expect(server.received.length).toBe(2);
  });
});
