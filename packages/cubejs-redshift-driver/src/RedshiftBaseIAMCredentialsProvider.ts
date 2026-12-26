import { fromTemporaryCredentials } from '@aws-sdk/credential-providers';
import { RedshiftCredentialsProvider } from './RedshiftCredentialsProvider';

export interface RedshiftBaseIAMCredentialProviderOptions {
  region?: string;
  assumeRoleArn?: string;
  assumeRoleExternalId?: string;
  dbName?: string;
}

export interface RedshiftIAMCredentials {
  user: string;
  password: string;
  expiration: Date;
}

// Refresh 1m before expiry
const REFRESH_BUFFER_MS = 60 * 1000;

export abstract class RedshiftBaseIAMCredentialsProvider implements RedshiftCredentialsProvider {
  // AWS defaults to 15m and allows up to 1h, both for provisioned clusters and Serverless
  protected static readonly CREDENTIALS_DURATION_SECONDS = 1800;

  protected readonly region: string;

  protected readonly dbName: string;

  protected readonly awsCredentials?: ReturnType<typeof fromTemporaryCredentials>;

  protected cached: RedshiftIAMCredentials | null = null;

  protected inflightRefresh: Promise<RedshiftIAMCredentials> | null = null;

  public constructor(options: RedshiftBaseIAMCredentialProviderOptions) {
    if (!options.region) {
      throw new Error('CUBEJS_DB_REDSHIFT_AWS_REGION is required for IAM authentication');
    }

    if (!options.dbName) {
      throw new Error(
        'CUBEJS_DB_NAME is required for IAM authentication'
      );
    }

    this.region = options.region;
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

  protected abstract fetchCredentials(): Promise<RedshiftIAMCredentials>;

  public getDbName(): string {
    return this.dbName;
  }

  public async getCredentials(): Promise<{ user: string; password: string }> {
    return this.resolveCredentials();
  }

  protected getClientConfig() {
    return {
      region: this.region,
      ...(this.awsCredentials && { credentials: this.awsCredentials }),
    };
  }

  protected isExpired(): boolean {
    if (!this.cached) {
      return true;
    }

    return (this.cached.expiration.getTime() - Date.now()) < REFRESH_BUFFER_MS;
  }

  protected async resolveCredentials(): Promise<RedshiftIAMCredentials> {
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

  protected async refreshCredentials(): Promise<RedshiftIAMCredentials> {
    this.cached = await this.fetchCredentials();

    return this.cached;
  }
}
