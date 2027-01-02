import { DatabricksDriver, DatabricksDriverConfiguration } from '../src/DatabricksDriver';
import { UnloadOptions } from '@cubejs-backend/base-driver';
import { ContainerClient, BlobServiceClient } from '@azure/storage-blob';

jest.mock('@azure/storage-blob', () => ({
  ...jest.requireActual('@azure/storage-blob'),
  generateBlobSASQueryParameters: jest.fn().mockReturnValue('test')
}));

// Capture the config the S3 client is constructed with so we can assert that
// empty OIDC credentials are not forwarded (which would yield
// `AuthorizationHeaderMalformed`) — see CUB-3000.
const s3ClientConfigs: any[] = [];
jest.mock('@aws-sdk/client-s3', () => ({
  S3: jest.fn().mockImplementation((config: any) => {
    s3ClientConfigs.push(config);
    return {
      listObjectsV2: jest.fn().mockResolvedValue({ Contents: [{ Key: 'product/part-0.csv' }] }),
    };
  }),
  GetObjectCommand: jest.fn().mockImplementation((input: any) => ({ input })),
}));
jest.mock('@aws-sdk/s3-request-presigner', () => ({
  getSignedUrl: jest.fn().mockResolvedValue('https://signed.example/product/part-0.csv'),
}));

jest.spyOn(ContainerClient.prototype, 'listBlobsFlat').mockImplementation(
  jest.fn().mockReturnValue([{ name: 'product.csv/test.csv' }])
);
jest.spyOn(BlobServiceClient.prototype, 'getUserDelegationKey').mockImplementation(
  jest.fn().mockReturnValue('mockKey')
);

class TestDatabricksDriver extends DatabricksDriver {
  public get testConfig(): DatabricksDriverConfiguration {
    return this.config;
  }
}

describe('DatabricksDriver', () => {
  const mockTableName = 'product';
  const mockSql = `SELECT * FROM ${mockTableName}`;
  const mockParams = [1];
  const mockOptions: UnloadOptions = {
    maxFileSize: 3,
    query: {
      sql: mockSql,
      params: mockParams,
    },
  };
  let databricksDriver: DatabricksDriver;
  const mockUnloadWithSql = jest.fn().mockResolvedValue('mockType');

  beforeAll(() => {
    process.env.CUBEJS_DB_DATABRICKS_ACCEPT_POLICY = 'true';
    process.env.CUBEJS_DB_DATABRICKS_URL = 'jdbc:databricks://adb-123456789.10.azuredatabricks.net:443;httpPath=/sql/1.0/warehouses/abc123def456';
    process.env.CUBEJS_DB_EXPORT_BUCKET_TYPE = 'azure';
    process.env.CUBEJS_DB_EXPORT_BUCKET = 'wasbs://cube-export@mock.blob.core.windows.net';
    process.env.CUBEJS_DB_EXPORT_BUCKET_AZURE_KEY = 'azure-key';
    process.env.CUBEJS_DB_EXPORT_BUCKET_AZURE_TENANT_ID = 'azure-tenant-id';
    process.env.CUBEJS_DB_EXPORT_BUCKET_AZURE_CLIENT_ID = 'azure-client-id';
    process.env.CUBEJS_DB_EXPORT_BUCKET_AZURE_CLIENT_SECRET = 'azure-client-sceret';
    process.env.CUBEJS_DB_DATABRICKS_TOKEN = 'token';
  });

  afterEach(() => {
    jest.clearAllMocks();
  });

  test('should get signed URLs of unloaded csv files by azure storage shared key', async () => {
    databricksDriver = new DatabricksDriver();
    databricksDriver['unloadWithSql'] = mockUnloadWithSql;

    const result = await databricksDriver.unload(mockTableName, mockOptions);
    expect(mockUnloadWithSql).toHaveBeenCalledWith(mockTableName, mockSql, mockParams);
    expect(result.csvFile).toBeTruthy();
  });

  test('should get signed URLs of unloaded csv files by azure client secret', async () => {
    process.env.CUBEJS_DB_EXPORT_BUCKET_AZURE_KEY = '';
    databricksDriver = new DatabricksDriver();
    databricksDriver['unloadWithSql'] = mockUnloadWithSql;

    const result = await databricksDriver.unload(mockTableName, mockOptions);
    expect(mockUnloadWithSql).toHaveBeenCalledWith(mockTableName, mockSql, mockParams);
    expect(result.csvFile).toBeTruthy();
  });

  describe('batch size', () => {
    afterEach(() => {
      delete process.env.CUBEJS_JDBC_BATCH_SIZE;
    });

    test('defaults to 1024', () => {
      expect(new TestDatabricksDriver().testConfig.batchSize).toBe(1024);
    });

    test('is read from CUBEJS_JDBC_BATCH_SIZE once, when the driver is created', () => {
      process.env.CUBEJS_JDBC_BATCH_SIZE = '4096';
      const driver = new TestDatabricksDriver();
      process.env.CUBEJS_JDBC_BATCH_SIZE = '256';

      expect(driver.testConfig.batchSize).toBe(4096);
    });

    test('prefers the value passed in the config', () => {
      process.env.CUBEJS_JDBC_BATCH_SIZE = '4096';

      expect(new TestDatabricksDriver({ batchSize: 512 }).testConfig.batchSize).toBe(512);
    });
  });

  describe('poll interval', () => {
    afterEach(() => {
      delete process.env.CUBEJS_DB_POLL_MAX_INTERVAL;
    });

    // JDBC queries block until they return, so the driver has nothing to poll.
    test('does not read CUBEJS_DB_POLL_MAX_INTERVAL', () => {
      process.env.CUBEJS_DB_POLL_MAX_INTERVAL = 'abc';

      expect(new TestDatabricksDriver().testConfig).not.toHaveProperty('pollInterval');
    });
  });

  describe('connection properties', () => {
    const baseUrl = 'jdbc:databricks://adb-123456789.10.azuredatabricks.net:443;httpPath=/sql/1.0/warehouses/abc123def456';

    afterEach(() => {
      process.env.CUBEJS_DB_DATABRICKS_URL = baseUrl;
    });

    test('pins geospatial support off', () => {
      expect(new TestDatabricksDriver().testConfig.properties.EnableGeoSpatialSupport).toBe('0');
    });

    test.each([
      ['EnableGeoSpatialSupport=1'],
      ['enablegeospatialsupport=1'],
      ['EnableGeoSpatialSupport=1;ConnCatalog=main'],
      ['ConnCatalog=main;EnableGeoSpatialSupport=1'],
      ['EnableGeoSpatialSupport=0;EnableGeoSpatialSupport=1'],
    ])('rejects "%s" instead of silently ignoring it', (param) => {
      process.env.CUBEJS_DB_DATABRICKS_URL = `${baseUrl};${param}`;

      expect(() => new TestDatabricksDriver()).toThrow(/EnableGeoSpatialSupport=1/);
    });

    test.each([
      ['EnableGeoSpatialSupport=0'],
      ['EnableGeoSpatialSupport='],
      ['EnableGeoSpatialSupport=10'],
      ['EnableGeoSpatialSupport=true'],
      ['EnableGeoSpatialSupport=0;EnableGeoSpatialSupport=0'],
    ])('drops "%s" from the URL and keeps the pin', (param) => {
      process.env.CUBEJS_DB_DATABRICKS_URL = `${baseUrl};${param}`;

      const { url, properties } = new TestDatabricksDriver().testConfig;

      expect(url).not.toMatch(/geospatial/i);
      expect(properties.EnableGeoSpatialSupport).toBe('0');
    });

    // A space *before* the '=' makes it a different (unknown) parameter to the driver, which can
    // neither enable the feature nor collide with the pin.
    test.each([
      ['EnableGeoSpatialSupport = 1'],
      ['EnableGeoSpatialSupport =1'],
    ])('leaves the inert "%s" alone and keeps the pin', (param) => {
      process.env.CUBEJS_DB_DATABRICKS_URL = `${baseUrl};${param}`;

      const { url, properties } = new TestDatabricksDriver().testConfig;

      expect(url).toBe(`${baseUrl};${param}`);
      expect(properties.EnableGeoSpatialSupport).toBe('0');
    });

    // A space *after* the '=' leaves the name intact, so the entry would collide with the pinned
    // property while its ' 1' value still reads as off.
    test.each([
      ['EnableGeoSpatialSupport= 1'],
      ['EnableGeoSpatialSupport=1 '],
    ])('drops the colliding "%s" and keeps the pin', (param) => {
      process.env.CUBEJS_DB_DATABRICKS_URL = `${baseUrl};${param}`;

      const { url, properties } = new TestDatabricksDriver().testConfig;

      expect(url).toBe(baseUrl);
      expect(properties.EnableGeoSpatialSupport).toBe('0');
    });

    test('leaves the rest of the URL intact', () => {
      process.env.CUBEJS_DB_DATABRICKS_URL = `${baseUrl};EnableGeoSpatialSupport=0;ConnCatalog=main`;

      expect(new TestDatabricksDriver().testConfig.url).toBe(`${baseUrl};ConnCatalog=main`);
    });
  });

  describe('s3 export bucket', () => {
    beforeEach(() => {
      s3ClientConfigs.length = 0;
      process.env.CUBEJS_DB_EXPORT_BUCKET_TYPE = 's3';
      process.env.CUBEJS_DB_EXPORT_BUCKET = 's3://cube-export';
      process.env.CUBEJS_DB_EXPORT_BUCKET_AWS_REGION = 'us-east-1';
    });

    afterAll(() => {
      // Restore the azure bucket config the other tests rely on.
      process.env.CUBEJS_DB_EXPORT_BUCKET_TYPE = 'azure';
      process.env.CUBEJS_DB_EXPORT_BUCKET = 'wasbs://cube-export@mock.blob.core.windows.net';
      delete process.env.CUBEJS_DB_EXPORT_BUCKET_AWS_KEY;
      delete process.env.CUBEJS_DB_EXPORT_BUCKET_AWS_SECRET;
      delete process.env.CUBEJS_DB_EXPORT_BUCKET_AWS_REGION;
    });

    // CUB-3000: OIDC / workload identity — no static keys configured.
    test('omits credentials when no static keys are set so the SDK uses the default chain', async () => {
      delete process.env.CUBEJS_DB_EXPORT_BUCKET_AWS_KEY;
      delete process.env.CUBEJS_DB_EXPORT_BUCKET_AWS_SECRET;

      databricksDriver = new DatabricksDriver();
      databricksDriver['unloadWithSql'] = mockUnloadWithSql;

      const result = await databricksDriver.unload(mockTableName, mockOptions);

      expect(result.csvFile).toBeTruthy();
      expect(s3ClientConfigs).toHaveLength(1);
      expect(s3ClientConfigs[0].credentials).toBeUndefined();
      expect(s3ClientConfigs[0].region).toBe('us-east-1');
    });

    test('passes static credentials through when configured', async () => {
      process.env.CUBEJS_DB_EXPORT_BUCKET_AWS_KEY = 'AKIAEXAMPLE';
      process.env.CUBEJS_DB_EXPORT_BUCKET_AWS_SECRET = 'secretexample';

      databricksDriver = new DatabricksDriver();
      databricksDriver['unloadWithSql'] = mockUnloadWithSql;

      const result = await databricksDriver.unload(mockTableName, mockOptions);

      expect(result.csvFile).toBeTruthy();
      expect(s3ClientConfigs).toHaveLength(1);
      expect(s3ClientConfigs[0].credentials).toEqual({
        accessKeyId: 'AKIAEXAMPLE',
        secretAccessKey: 'secretexample',
      });
    });
  });
});
