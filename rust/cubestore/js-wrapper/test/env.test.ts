import { buildCubeStoreEnv } from '../src/process';

describe('buildCubeStoreEnv', () => {
  it('binds every port to loopback by default', () => {
    const env = buildCubeStoreEnv({});

    expect(env.CUBESTORE_BIND_ADDR).toBe('127.0.0.1:13306');
    expect(env.CUBESTORE_HTTP_BIND_ADDR).toBe('127.0.0.1:3030');
    expect(env.CUBESTORE_STATUS_BIND_ADDR).toBe('127.0.0.1:3031');
  });

  it('keeps the HTTP and status ports set by the user', () => {
    const env = buildCubeStoreEnv({ CUBESTORE_HTTP_PORT: '4040', CUBESTORE_STATUS_PORT: '4041' });

    expect(env.CUBESTORE_HTTP_BIND_ADDR).toBe('127.0.0.1:4040');
    expect(env.CUBESTORE_STATUS_BIND_ADDR).toBe('127.0.0.1:4041');
  });

  it('keeps bind addresses set by the user', () => {
    const env = buildCubeStoreEnv({
      CUBESTORE_BIND_ADDR: '0.0.0.0:13306',
      CUBESTORE_HTTP_BIND_ADDR: '0.0.0.0:3030',
      CUBESTORE_STATUS_BIND_ADDR: '0.0.0.0:3031',
    });

    expect(env.CUBESTORE_BIND_ADDR).toBe('0.0.0.0:13306');
    expect(env.CUBESTORE_HTTP_BIND_ADDR).toBe('0.0.0.0:3030');
    expect(env.CUBESTORE_STATUS_BIND_ADDR).toBe('0.0.0.0:3031');
  });

  it('treats an empty bind address as unset', () => {
    const env = buildCubeStoreEnv({ CUBESTORE_HTTP_BIND_ADDR: '' });

    expect(env.CUBESTORE_HTTP_BIND_ADDR).toBe('127.0.0.1:3030');
  });
});
