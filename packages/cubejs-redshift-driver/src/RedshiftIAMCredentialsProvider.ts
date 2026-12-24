import { RedshiftClient, GetClusterCredentialsWithIAMCommand } from '@aws-sdk/client-redshift';
import {
  RedshiftBaseIAMCredentialsProvider,
  RedshiftBaseIAMCredentialProviderOptions,
  RedshiftIAMCredentials,
} from './RedshiftBaseIAMCredentialsProvider';

export interface RedshiftIAMCredentialProviderOptions extends RedshiftBaseIAMCredentialProviderOptions {
  clusterIdentifier: string;
}

/**
 * IAM authentication for provisioned clusters.
 */
export class RedshiftIAMCredentialsProvider extends RedshiftBaseIAMCredentialsProvider {
  protected readonly clusterIdentifier: string;

  public constructor(options: RedshiftIAMCredentialProviderOptions) {
    super(options);

    if (!options.clusterIdentifier) {
      throw new Error(
        'CUBEJS_DB_REDSHIFT_CLUSTER_IDENTIFIER is required for IAM authentication'
      );
    }

    this.clusterIdentifier = options.clusterIdentifier;
  }

  protected override async fetchCredentials(): Promise<RedshiftIAMCredentials> {
    const client = new RedshiftClient(this.getClientConfig());

    const response = await client.send(new GetClusterCredentialsWithIAMCommand({
      ClusterIdentifier: this.clusterIdentifier,
      DbName: this.dbName,
      DurationSeconds: RedshiftBaseIAMCredentialsProvider.CREDENTIALS_DURATION_SECONDS,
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
}
