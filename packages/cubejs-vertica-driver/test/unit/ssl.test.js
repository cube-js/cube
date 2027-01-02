/* globals describe, beforeAll, afterAll, afterEach, test, expect */
const { execFileSync } = require('child_process');
const crypto = require('crypto');
const fs = require('fs');
const net = require('net');
const os = require('os');
const path = require('path');
const tls = require('tls');
const { VerticaDriver } = require('../../src/VerticaDriver');

let certDir;
const fixture = (name) => path.join(certDir, name);

// Two CAs, and a server certificate for `localhost` and a client certificate,
// both signed by the first one.
function generateCertificates(dir) {
  const openssl = (...args) => execFileSync('openssl', args, { cwd: dir, stdio: 'pipe' });
  const caExtensions = ['-addext', 'basicConstraints=critical,CA:TRUE', '-addext', 'keyUsage=critical,keyCertSign'];

  openssl('req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '1', '-subj', '/CN=Test CA', '-keyout', 'ca.key', '-out', 'ca.crt', ...caExtensions);
  openssl('req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '1', '-subj', '/CN=Other CA', '-keyout', 'other-ca.key', '-out', 'other-ca.crt', ...caExtensions);
  openssl('req', '-newkey', 'rsa:2048', '-nodes', '-subj', '/CN=localhost', '-keyout', 'server.key', '-out', 'server.csr');
  fs.writeFileSync(path.join(dir, 'server.ext'), 'subjectAltName=DNS:localhost\nbasicConstraints=CA:FALSE\nextendedKeyUsage=serverAuth\n');
  openssl('x509', '-req', '-in', 'server.csr', '-CA', 'ca.crt', '-CAkey', 'ca.key', '-CAcreateserial', '-days', '1', '-extfile', 'server.ext', '-out', 'server.crt');
  openssl('req', '-newkey', 'rsa:2048', '-nodes', '-subj', '/CN=cube', '-keyout', 'client.key', '-out', 'client.csr');
  fs.writeFileSync(path.join(dir, 'client.ext'), 'basicConstraints=CA:FALSE\nextendedKeyUsage=clientAuth\n');
  openssl('x509', '-req', '-in', 'client.csr', '-CA', 'ca.crt', '-CAkey', 'ca.key', '-CAcreateserial', '-days', '1', '-extfile', 'client.ext', '-out', 'client.crt');
  // CUBEJS_DB_SSL_KEY accepts only PKCS#1 and SEC1 keys, not the PKCS#8 that OpenSSL 3 writes.
  const clientKey = crypto.createPrivateKey(fs.readFileSync(path.join(dir, 'client.key')));
  fs.writeFileSync(path.join(dir, 'client.key'), clientKey.export({ type: 'pkcs1', format: 'pem' }));
}

// Keep the shell's Cube variables and the V_* variables that vertica-nodejs
// reads, such as V_TLS_MODE, out of the tests.
const shellVerticaEnv = Object.fromEntries(
  Object.entries(process.env).filter(([key]) => key.startsWith('V_') || key.startsWith('CUBEJS_'))
);

beforeAll(() => {
  Object.keys(shellVerticaEnv).forEach((key) => delete process.env[key]);
  certDir = fs.mkdtempSync(path.join(os.tmpdir(), 'vertica-ssl-'));
  generateCertificates(certDir);
});

afterAll(() => {
  Object.assign(process.env, shellVerticaEnv);
  fs.rmSync(certDir, { recursive: true, force: true });
});

// Vertica, like Postgres, asks for TLS with an 8-byte SSLRequest message.
const SSL_REQUEST_CODE = 80877103;

// Speaks just enough of Vertica's protocol to record how a client opens a
// connection: in plain text, or with a TLS request and handshake. It then
// drops the connection, so the client's query always fails.
async function startStubServer({ requireClientCert = false, supportsTls = true } = {}) {
  const events = [];
  const server = net.createServer((socket) => {
    socket.on('error', () => undefined);
    socket.once('data', (data) => {
      if (data.length === 8 && data.readInt32BE(4) === SSL_REQUEST_CODE) {
        events.push('ssl request');
        if (!supportsTls) {
          socket.end('N');
          return;
        }
        socket.write('S');

        const secureSocket = new tls.TLSSocket(socket, {
          isServer: true,
          key: fs.readFileSync(fixture('server.key')),
          cert: fs.readFileSync(fixture('server.crt')),
          ...(requireClientCert && {
            requestCert: true,
            rejectUnauthorized: true,
            ca: fs.readFileSync(fixture('ca.crt')),
          }),
        });
        secureSocket.on('error', () => undefined);
        secureSocket.once('secure', () => {
          events.push('tls handshake');
          const clientName = secureSocket.getPeerCertificate().subject?.CN;
          if (clientName) {
            events.push(`client certificate ${clientName}`);
          }
        });
        secureSocket.once('data', () => {
          events.push('startup over tls');
          secureSocket.destroy();
        });
      } else {
        events.push('plain-text startup');
        socket.destroy();
      }
    });
  });

  await new Promise((resolve) => server.listen(0, resolve));

  return {
    port: server.address().port,
    events,
    close: () => new Promise((resolve) => server.close(resolve)),
  };
}

describe('VerticaDriver SSL', () => {
  let stub;
  let driver;
  let envKeys = [];

  // getEnv() keeps a reference to process.env, so set the variables in place.
  const connect = async (env, config = {}, stubOptions = {}) => {
    stub = await startStubServer(stubOptions);
    const vars = env(stub.port);
    envKeys = Object.keys(vars);
    Object.assign(process.env, vars);
    driver = new VerticaDriver(typeof config === 'function' ? config(stub.port) : config);
    return driver.testConnection().then(() => undefined, (e) => e);
  };

  afterEach(async () => {
    envKeys.forEach((key) => delete process.env[key]);
    if (driver) {
      await driver.release();
      driver = undefined;
    }
    if (stub) {
      await stub.close();
      stub = undefined;
    }
  });

  const defaultEnv = (port) => ({
    CUBEJS_DB_HOST: 'localhost',
    CUBEJS_DB_PORT: `${port}`,
    CUBEJS_DB_USER: 'cube',
  });

  test('connects in plain text without CUBEJS_DB_SSL', async () => {
    await connect(defaultEnv);

    expect(stub.events).toEqual(['plain-text startup']);
  });

  test('connects over TLS with CUBEJS_DB_SSL=true', async () => {
    await connect((port) => ({ ...defaultEnv(port), CUBEJS_DB_SSL: 'true' }));

    expect(stub.events).toEqual(['ssl request', 'tls handshake', 'startup over tls']);
  });

  test('fails when the server does not support TLS', async () => {
    const error = await connect(
      (port) => ({ ...defaultEnv(port), CUBEJS_DB_SSL: 'true' }),
      {},
      { supportsTls: false }
    );

    expect(error.message).toBe('The server does not support TLS connections');
    expect(stub.events).toEqual(['ssl request']);
  });

  test('verifies the certificate against CUBEJS_DB_SSL_CA', async () => {
    await connect((port) => ({
      ...defaultEnv(port),
      CUBEJS_DB_SSL: 'true',
      CUBEJS_DB_SSL_REJECT_UNAUTHORIZED: 'true',
      CUBEJS_DB_SSL_CA: fixture('ca.crt'),
    }));

    expect(stub.events).toEqual(['ssl request', 'tls handshake', 'startup over tls']);
  });

  test('rejects a certificate signed by another CA', async () => {
    const error = await connect((port) => ({
      ...defaultEnv(port),
      CUBEJS_DB_SSL: 'true',
      CUBEJS_DB_SSL_REJECT_UNAUTHORIZED: 'true',
      CUBEJS_DB_SSL_CA: fixture('other-ca.crt'),
    }));

    expect(error.message).toMatch(/self[- ]signed|unable to verify/i);
    expect(stub.events).not.toContain('startup over tls');
  });

  test('rejects a certificate issued for another host name', async () => {
    const error = await connect((port) => ({
      ...defaultEnv(port),
      CUBEJS_DB_HOST: '127.0.0.1',
      CUBEJS_DB_SSL: 'true',
      CUBEJS_DB_SSL_REJECT_UNAUTHORIZED: 'true',
      CUBEJS_DB_SSL_CA: fixture('ca.crt'),
    }));

    expect(error.message).toMatch(/altnames/);
    expect(stub.events).not.toContain('startup over tls');
  });

  test('keeps the verification that V_TLS_MODE asks for when CUBEJS_DB_SSL is also set', async () => {
    const error = await connect((port) => ({
      ...defaultEnv(port),
      CUBEJS_DB_HOST: '127.0.0.1',
      CUBEJS_DB_SSL: 'true',
      V_TLS_MODE: 'verify-full',
      V_TLS_TRUSTED_CERTS: fixture('ca.crt'),
    }));

    expect(error.message).toMatch(/altnames/);
    expect(stub.events).not.toContain('startup over tls');
  });

  test('keeps the verification that a connection string asks for when CUBEJS_DB_SSL is also set', async () => {
    const error = await connect(
      (port) => ({ ...defaultEnv(port), CUBEJS_DB_SSL: 'true' }),
      (port) => ({ connectionString: `vertica://cube@127.0.0.1:${port}/db?tls_mode=verify-full` })
    );

    expect(error).toBeDefined();
    expect(stub.events).not.toContain('startup over tls');
  });

  test('uses CUBEJS_DB_SSL when V_TLS_MODE is disable', async () => {
    await connect((port) => ({ ...defaultEnv(port), CUBEJS_DB_SSL: 'true', V_TLS_MODE: 'disable' }));

    expect(stub.events).toEqual(['ssl request', 'tls handshake', 'startup over tls']);
  });

  test('presents the client certificate from CUBEJS_DB_SSL_CERT and CUBEJS_DB_SSL_KEY', async () => {
    await connect((port) => ({
      ...defaultEnv(port),
      CUBEJS_DB_SSL: 'true',
      CUBEJS_DB_SSL_CERT: fixture('client.crt'),
      CUBEJS_DB_SSL_KEY: fixture('client.key'),
    }), {}, { requireClientCert: true });

    expect(stub.events).toEqual(['ssl request', 'tls handshake', 'client certificate cube', 'startup over tls']);
  });

  test('reads the variables of a named data source', async () => {
    await connect((port) => ({
      CUBEJS_DATASOURCES: 'default,vertica',
      CUBEJS_DS_VERTICA_DB_HOST: 'localhost',
      CUBEJS_DS_VERTICA_DB_PORT: `${port}`,
      CUBEJS_DS_VERTICA_DB_USER: 'cube',
      CUBEJS_DS_VERTICA_DB_SSL: 'true',
      CUBEJS_DS_VERTICA_DB_SSL_REJECT_UNAUTHORIZED: 'true',
      CUBEJS_DS_VERTICA_DB_SSL_CA: fixture('ca.crt'),
    }), { dataSource: 'vertica' });

    expect(stub.events).toEqual(['ssl request', 'tls handshake', 'startup over tls']);
  });
});
