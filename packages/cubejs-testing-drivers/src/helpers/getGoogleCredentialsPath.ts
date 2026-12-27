import fs from 'fs-extra';
import path from 'path';

export const GOOGLE_CREDENTIALS_FILE = 'gcp-credentials.json';

/**
 * Writes the service account key to the `./.temp` folder, for tests that read
 * GCS with Application Default Credentials, and returns its path.
 */
export function getGoogleCredentialsPath(): string {
  const key = process.env.DRIVERS_TESTS_CUBEJS_DB_EXPORT_GCS_CREDENTIALS;
  if (!key) {
    throw new Error('Env variable DRIVERS_TESTS_CUBEJS_DB_EXPORT_GCS_CREDENTIALS must be defined');
  }

  const file = path.resolve(process.cwd(), './.temp', GOOGLE_CREDENTIALS_FILE);
  fs.writeFileSync(file, Buffer.from(key, 'base64'));
  return file;
}
