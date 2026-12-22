import { createServer, Server, Socket, AddressInfo } from 'net';
import { RedshiftDriver } from '../src';

const AUTH_ERROR = 'password authentication failed for user "test"';

function authErrorResponse(): Buffer {
  const fields = Buffer.from(`SFATAL\0C28P01\0M${AUTH_ERROR}\0\0`);
  const header = Buffer.alloc(5);
  header.write('E');
  header.writeInt32BE(fields.length + 4, 1);

  return Buffer.concat([header, fields]);
}

// AuthenticationOk followed by ReadyForQuery
const LOGIN_OK = Buffer.from('R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I');

class TestRedshiftDriver extends RedshiftDriver {
  public async connectThroughPool(): Promise<void> {
    await this.pool.release(await this.pool.acquire());
  }
}

describe('RedshiftDriver connections', () => {
  const sockets: Socket[] = [];
  let server: Server | undefined;

  async function listen(onStartup: (socket: Socket) => void): Promise<number> {
    const created = createServer((socket) => {
      sockets.push(socket);
      socket.on('error', () => undefined);
      socket.once('data', () => onStartup(socket));
    });
    server = created;
    await new Promise<void>((resolve) => { created.listen(0, '127.0.0.1', resolve); });

    return (created.address() as AddressInfo).port;
  }

  async function close(): Promise<void> {
    sockets.splice(0).forEach((socket) => socket.destroy());
    const current = server;
    server = undefined;
    if (current) {
      await new Promise<void>((resolve) => { current.close(() => resolve()); });
    }
  }

  function createDriver(port: number, acquireTimeoutMillis = 1000): TestRedshiftDriver {
    return new TestRedshiftDriver({
      host: '127.0.0.1',
      port,
      user: 'test',
      password: 'wrong',
      database: 'test',
      ssl: false,
      acquireTimeoutMillis,
    });
  }

  afterEach(close);

  test('connects without running a query, which Redshift would bill', async () => {
    const received: Buffer[] = [];
    const port = await listen((socket) => {
      socket.on('data', (data) => received.push(data));
      socket.write(LOGIN_OK);
    });

    await createDriver(port).testConnection();

    // Only the Terminate message
    expect(Buffer.concat(received).toString()).toBe('X\0\0\0\x04');
  });

  test('reports the authentication error for a wrong password', async () => {
    const port = await listen((socket) => socket.end(authErrorResponse()));

    await expect(createDriver(port).testConnection()).rejects.toThrow(AUTH_ERROR);
  });

  test('reports a connection failure when the host refuses the connection', async () => {
    const port = await listen(() => undefined);
    await close();

    await expect(createDriver(port).testConnection()).rejects.toThrow('ECONNREFUSED');
  });

  test('reports a connection failure when the host never answers', async () => {
    const port = await listen(() => undefined);

    await expect(createDriver(port).testConnection()).rejects.toThrow('timeout expired');
  }, 5000);

  test('lets the pool finish a connection slower than the acquire timeout', async () => {
    const port = await listen((socket) => { setTimeout(() => socket.write(LOGIN_OK), 600); });
    const driver = createDriver(port, 400);

    await expect(driver.connectThroughPool()).rejects.toThrow('ResourceRequest timed out');
    await driver.connectThroughPool();
    await driver.release();
  });
});
