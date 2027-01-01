import fs from 'fs';
import path from 'path';
import { downloadAndExtractFile } from '@cubejs-backend/shared';
import { JDBC_DRIVER_JAR_NAME, resolveJDBCDriver } from '../src/installer';

jest.mock('@cubejs-backend/shared', () => ({
  ...jest.requireActual('@cubejs-backend/shared'),
  downloadAndExtractFile: jest.fn(),
}));

const download = downloadAndExtractFile as jest.MockedFunction<typeof downloadAndExtractFile>;

describe('resolveJDBCDriver', () => {
  beforeEach(() => {
    download.mockReset();
    jest.spyOn(fs, 'existsSync').mockReturnValue(false);
    jest.spyOn(console, 'log').mockImplementation(() => undefined);
  });

  afterEach(() => {
    jest.restoreAllMocks();
  });

  it('downloads the driver once for concurrent calls', async () => {
    download.mockImplementation(() => new Promise((resolve) => {
      setImmediate(resolve);
    }));

    const paths = await Promise.all([resolveJDBCDriver(), resolveJDBCDriver(), resolveJDBCDriver()]);

    expect(download).toHaveBeenCalledTimes(1);
    expect(new Set(paths).size).toBe(1);
    expect(path.basename(paths[0])).toBe(JDBC_DRIVER_JAR_NAME);
  });

  it('downloads again after a failed download', async () => {
    download.mockRejectedValueOnce(new Error('unexpected response'));
    await expect(Promise.all([resolveJDBCDriver(), resolveJDBCDriver()])).rejects.toThrow('unexpected response');

    download.mockResolvedValueOnce(undefined);
    await expect(resolveJDBCDriver()).resolves.toContain(JDBC_DRIVER_JAR_NAME);
    expect(download).toHaveBeenCalledTimes(2);
  });
});
