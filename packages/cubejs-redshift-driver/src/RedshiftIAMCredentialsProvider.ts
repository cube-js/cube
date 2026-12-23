import { RedshiftClient, GetClusterCredentialsWithIAMCommand } from '@aws-sdk/client-redshift';
import { RedshiftServerlessClient, GetCredentialsCommand } from '@aws-sdk/client-redshift-serverless';
import { fromTemporaryCredentials } from '@aws-sdk/credential-providers';
import { RedshiftCredentialsProvider } from './RedshiftCredentialsProvider';

export interface RedshiftIAMCredentialProviderOptions {
  region?: string;
  assumeRoleArn?: string;
  assumeRoleExternalId?: string;
  /**
   * Provisioned cluster. Mutually exclusive with `workgroupName`.
   */
  clusterIdentifier?: string;
  /**
   * Redshift Serverless workgroup. Mutually exclusive with `clusterIdentifier`.
   */
  workgroupName?: string;
  dbName?: string;
}

interface CachedCredentials {
  user: string;
  password: string;
  expiration: Date;
}

// Refresh 1m before expiry
const REFRESH_BUFFER_MS = 60 * 1000;

// AWS defaults to 15m and allows up to 1h, both for provisioned clusters and Serverless
const CREDENTIALS_DURATION_SECONDS = 1800;

export class RedshiftIAMCredentialsProvider implements RedshiftCredentialsProvider {
  protected readonly region: string;

  protected readonly clusterIdentifier?: string;

  protected readonly workgroupName?: string;

  protected readonly dbName: string;

  protected readonly awsCredentials?: ReturnType<typeof fromTemporaryCredentials>;

  protected cached: CachedCredentials | null = null;

  protected inflightRefresh: Promise<CachedCredentials> | null = null;

  public constructor(options: RedshiftIAMCredentialProviderOptions) {
    if (!options.region) {
      throw new Error('CUBEJS_DB_REDSHIFT_AWS_REGION is required for IAM authentication');
    }

    if (options.clusterIdentifier && options.workgroupName) {
      throw new Error(
        'CUBEJS_DB_REDSHIFT_CLUSTER_IDENTIFIER and CUBEJS_DB_REDSHIFT_WORKGROUP_NAME can not be used together: ' +
        'set the first one for a provisioned cluster or the second one for Redshift Serverless'
      );
    }

    if (!options.clusterIdentifier && !options.workgroupName) {
      throw new Error(
        'CUBEJS_DB_REDSHIFT_CLUSTER_IDENTIFIER or CUBEJS_DB_REDSHIFT_WORKGROUP_NAME is required for IAM authentication'
      );
    }

    if (!options.dbName) {
      throw new Error(
        'CUBEJS_DB_NAME is required for IAM authentication'
      );
    }

    this.region = options.region;
    this.clusterIdentifier = options.clusterIdentifier;
    this.workgroupName = options.workgroupName;
    this.dbName = options.dbName;

    if (options.assumeRoleArn) {
      this.awsCredentials = fromTemporaryCredentials({
        params: {
          RoleArn: options.assumeRoleArn,
          ...(options.assumeRoleExternalId && { ExternalId: options.assumeRoleExternalId }),
        },
      });
    }
  }

  public getDbName(): string {
    return this.dbName;
  }

  public async getCredentials(): Promise<{ user: string; password: string }> {
    return this.resolveCredentials();
  }

  protected isExpired(): boolean {
    if (!this.cached) {
      return true;
    }

    return (this.cached.expiration.getTime() - Date.now()) < REFRESH_BUFFER_MS;
  }

  protected async resolveCredentials(): Promise<CachedCredentials> {
    if (this.cached && !this.isExpired()) {
      return this.cached;
    }

    // Concurrency guard
    if (this.inflightRefresh) {
      return this.inflightRefresh;
    }

    this.inflightRefresh = this.refreshCredentials().finally(() => {
      this.inflightRefresh = null;
    });

    return this.inflightRefresh;
  }

  protected async refreshCredentials(): Promise<CachedCredentials> {
    this.cached = this.workgroupName
      ? await this.fetchServerlessCredentials(this.workgroupName)
      : await this.fetchClusterCredentials();

    return this.cached;
  }

  protected async fetchClusterCredentials(): Promise<CachedCredentials> {
    const client = new RedshiftClient(this.getClientConfig());

    const response = await client.send(new GetClusterCredentialsWithIAMCommand({
      ClusterIdentifier: this.clusterIdentifier,
      DbName: this.dbName,
      DurationSeconds: CREDENTIALS_DURATION_SECONDS,
    }));

    if (!response.DbUser || !response.DbPassword || !response.Expiration) {
      throw new Error('GetClusterCredentialsWithIAM returned incomplete response');
    }

    return {
      user: response.DbUser,
      password: response.DbPassword,
      expiration: response.Expiration,
    };
  }

  protected async fetchServerlessCredentials(workgroupName: string): Promise<CachedCredentials> {
    const client = new RedshiftServerlessClient(this.getClientConfig());

    const response = await client.send(new GetCredentialsCommand({
      workgroupName,
      dbName: this.dbName,
      durationSeconds: CREDENTIALS_DURATION_SECONDS,
    }));

    if (!response.dbUser || !response.dbPassword || !response.expiration) {
      throw new Error('Redshift Serverless GetCredentials returned incomplete response');
    }

    return {
      user: response.dbUser,
      password: response.dbPassword,
      expiration: response.expiration,
    };
  }

  protected getClientConfig() {
    return {
      region: this.region,
      ...(this.awsCredentials && { credentials: this.awsCredentials }),
    };
  }
}
