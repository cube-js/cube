import { Storage } from '@google-cloud/storage';

export type GoogleStorageClientConfig = {
  credentials: any,
};

/**
 * Whether the provided GCS credentials are usable. Empty string / undefined
 * (no credentials configured, e.g. OIDC / workload identity) and an empty
 * object are treated as absent so the Google SDK falls back to Application
 * Default Credentials (which honors `GOOGLE_APPLICATION_CREDENTIALS`, including
 * workload-identity-federation `external_account` config files).
 */
export function hasGCSCredentials(credentials: any): boolean {
  if (!credentials) {
    return false;
  }
  if (typeof credentials === 'object' && Object.keys(credentials).length === 0) {
    return false;
  }
  return true;
}

/**
 * Stands in for a project ID with Application Default Credentials. Reading a
 * bucket needs no project, but with an `external_account` config the Google SDK
 * looks one up through the Cloud Resource Manager API, and fails when the service
 * account can't access it. Any ID skips the lookup, and it isn't sent to Google.
 */
const PLACEHOLDER_PROJECT_ID = 'cube';

/**
 * Returns an array of signed GCS URLs of the unloaded csv files.
 */
export async function extractFilesFromGCS(
  gcsConfig: GoogleStorageClientConfig,
  bucketName: string,
  tableName: string
): Promise<string[]> {
  const storage = new Storage(
    hasGCSCredentials(gcsConfig.credentials)
      ? { credentials: gcsConfig.credentials, projectId: gcsConfig.credentials.project_id }
      : { projectId: PLACEHOLDER_PROJECT_ID }
  );

  const bucket = storage.bucket(bucketName);
  const [files] = await bucket.getFiles({ prefix: `${tableName}/` });

  if (files.length) {
    const csvFiles = await Promise.all(files.map(async (file) => {
      const [url] = await file.getSignedUrl({
        action: 'read',
        expires: new Date(new Date().getTime() + 60 * 60 * 1000)
      });
      return url;
    }));

    return csvFiles;
  } else {
    throw new Error('No CSV files were obtained from the bucket');
  }
}
