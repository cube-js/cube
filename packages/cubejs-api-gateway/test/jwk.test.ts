import crypto from 'crypto';
import http from 'http';
import { AddressInfo } from 'net';
import jwt from 'jsonwebtoken';

import { createJWKsFetcher, jwkToPublicKeyPem } from '../src/jwk';

type KeyCase = {
  name: string,
  alg: jwt.Algorithm,
  generate: () => crypto.KeyPairKeyObjectResult,
};

const keyCases: KeyCase[] = [
  { name: 'RSA 2048', alg: 'RS256', generate: () => crypto.generateKeyPairSync('rsa', { modulusLength: 2048 }) },
  { name: 'EC P-256', alg: 'ES256', generate: () => crypto.generateKeyPairSync('ec', { namedCurve: 'P-256' }) },
  { name: 'EC P-384', alg: 'ES384', generate: () => crypto.generateKeyPairSync('ec', { namedCurve: 'P-384' }) },
  { name: 'EC P-521', alg: 'ES512', generate: () => crypto.generateKeyPairSync('ec', { namedCurve: 'P-521' }) },
];

describe('jwkToPublicKeyPem', () => {
  test.each(keyCases)('$name public JWK converts to SPKI PEM that verifies tokens', (keyCase) => {
    const { publicKey, privateKey } = keyCase.generate();
    const jwk = { ...publicKey.export({ format: 'jwk' }), kid: 'test-kid', alg: keyCase.alg, use: 'sig' };

    const pem = jwkToPublicKeyPem(jwk);

    expect(pem).toEqual(publicKey.export({ type: 'spki', format: 'pem' }));
    expect(pem.startsWith('-----BEGIN PUBLIC KEY-----\n')).toBe(true);

    const token = jwt.sign({ uid: 5 }, privateKey, { algorithm: keyCase.alg, keyid: 'test-kid' });
    expect(jwt.verify(token, pem, { algorithms: [keyCase.alg] })).toMatchObject({ uid: 5 });
  });

  test.each(keyCases)('$name private JWK yields the public key PEM', (keyCase) => {
    const { publicKey, privateKey } = keyCase.generate();

    expect(jwkToPublicKeyPem(privateKey.export({ format: 'jwk' })))
      .toEqual(publicKey.export({ type: 'spki', format: 'pem' }));
  });

  test.each([
    ['symmetric key', { kty: 'oct', k: 'c2VjcmV0' }],
    ['RSA key without components', { kty: 'RSA' }],
    ['EC key without coordinates', { kty: 'EC', crv: 'P-256' }],
    ['EC key with unknown curve', { kty: 'EC', crv: 'P-999', x: 'AA', y: 'AA' }],
    ['key without kty', {}],
  ])('throws for %s', (_name, jwk) => {
    expect(() => jwkToPublicKeyPem(<crypto.JsonWebKey>jwk)).toThrow();
  });
});

describe('createJWKsFetcher', () => {
  let server: http.Server;
  let url: string;
  let jwks: Record<string, unknown>;

  beforeAll(async () => {
    server = http.createServer((_req, res) => {
      res.setHeader('Content-Type', 'application/json');
      res.end(JSON.stringify(jwks));
    });

    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    url = `http://127.0.0.1:${(<AddressInfo>server.address()).port}/.well-known/jwks.json`;
  });

  afterAll(async () => {
    await new Promise((resolve) => server.close(resolve));
  });

  test('resolves RSA and EC keys by kid as PEM', async () => {
    const rsa = keyCases[0].generate();
    const ec = keyCases[1].generate();

    jwks = {
      keys: [
        { ...rsa.publicKey.export({ format: 'jwk' }), kid: 'rsa-kid', alg: 'RS256', use: 'sig' },
        { ...ec.publicKey.export({ format: 'jwk' }), kid: 'ec-kid', alg: 'ES256', use: 'sig' },
      ],
    };

    const fetcher = createJWKsFetcher({}, { onBackgroundException: jest.fn() });

    try {
      expect(await fetcher.getJWKbyKid(url, 'rsa-kid')).toEqual({
        pem: rsa.publicKey.export({ type: 'spki', format: 'pem' }),
        alg: 'RS256',
      });
      expect(await fetcher.getJWKbyKid(url, 'ec-kid')).toEqual({
        pem: ec.publicKey.export({ type: 'spki', format: 'pem' }),
        alg: 'ES256',
      });
      expect(await fetcher.getJWKbyKid(url, 'unknown-kid')).toBeNull();
    } finally {
      fetcher.release();
    }
  });

  test('leaves alg undefined when the JWK does not declare it', async () => {
    const rsa = keyCases[0].generate();

    jwks = {
      keys: [{ ...rsa.publicKey.export({ format: 'jwk' }), kid: 'rsa-kid' }],
    };

    const fetcher = createJWKsFetcher({}, { onBackgroundException: jest.fn() });

    try {
      expect(await fetcher.getJWKbyKid(url, 'rsa-kid')).toEqual({
        pem: rsa.publicKey.export({ type: 'spki', format: 'pem' }),
        alg: undefined,
      });
    } finally {
      fetcher.release();
    }
  });

  test('skips keys that are not declared for signatures', async () => {
    const sig = keyCases[0].generate();
    const enc = keyCases[0].generate();

    jwks = {
      keys: [
        { ...enc.publicKey.export({ format: 'jwk' }), kid: 'enc-kid', alg: 'RSA-OAEP', use: 'enc' },
        { ...sig.publicKey.export({ format: 'jwk' }), kid: 'sig-kid', alg: 'RS256', use: 'sig' },
      ],
    };

    const fetcher = createJWKsFetcher({ jwkRefetchWindow: 60 * 60 * 1000 }, { onBackgroundException: jest.fn() });

    try {
      expect(await fetcher.getJWKbyKid(url, 'enc-kid')).toBeNull();
      expect(await fetcher.getJWKbyKid(url, 'sig-kid')).toMatchObject({ alg: 'RS256' });
    } finally {
      fetcher.release();
    }
  });

  test('rejects when the JWKS contains an unsupported key', async () => {
    jwks = {
      keys: [{ kty: 'oct', k: 'c2VjcmV0', kid: 'oct-kid' }],
    };

    const fetcher = createJWKsFetcher({}, { onBackgroundException: jest.fn() });

    try {
      await expect(fetcher.getJWKbyKid(url, 'oct-kid')).rejects.toThrow();
    } finally {
      fetcher.release();
    }
  });
});
