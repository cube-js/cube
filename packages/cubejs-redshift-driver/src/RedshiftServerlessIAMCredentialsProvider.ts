import { RedshiftServerlessClient, GetCredentialsCommand } from '@aws-sdk/client-redshift-serverless';
import {
  RedshiftBaseIAMCredentialsProvider,
  RedshiftBaseIAMCredentialProviderOptions,
  RedshiftIAMCredentials,
} from './RedshiftBaseIAMCredentialsProvider';

export interface RedshiftServerlessIAMCredentialProviderOptions extends RedshiftBaseIAMCredentialProviderOptions {
  workgroupName: string;
}

/**
 * IAM authentication for Redshift Serverless workgroups.
 */
export class RedshiftServerlessIAMCredentialsProvider extends RedshiftBaseIAMCredentialsProvider {
  protected readonly workgroupName: string;

  public constructor(options: RedshiftServerlessIAMCredentialProviderOptions) {
    super(options);

    if (!options.workgroupName) {
      throw new Error(
        'CUBEJS_DB_REDSHIFT_WORKGROUP_NAME is required for IAM authentication'
      );
    }

    this.workgroupName = options.workgroupName;
  }

  protected override async fetchCredentials(): Promise<RedshiftIAMCredentials> {
    const client = new RedshiftServerlessClient(this.getClientConfig());

    const response = await client.send(new GetCredentialsCommand({
      workgroupName: this.workgroupName,
      dbName: this.dbName,
      durationSeconds: RedshiftBaseIAMCredentialsProvider.CREDENTIALS_DURATION_SECONDS,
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
}
