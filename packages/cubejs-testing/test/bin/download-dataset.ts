/* eslint-disable no-restricted-syntax */
import { createCancelablePromise, downloadAndExtractFile, withTimeoutRace } from '@cubejs-backend/shared';
import { retryWithBackoff } from '@cubejs-backend/testing-shared';
import path from 'path';

import { getDataSetDescription, DataSetSchema } from './utils';

// GitHub often answers 503 "Backend.max_conn reached" for a few seconds
const RETRY = { attempts: 5, delay: 2000 };

// A request whose connection drops or stalls can stay pending forever, so each attempt gets a limit.
// It normally takes a few seconds.
const ATTEMPT_TIMEOUT = 60 * 1000;

async function downloadDataSet(schema: DataSetSchema) {
  for (const file of schema.files) {
    await retryWithBackoff(
      () => withTimeoutRace(
        createCancelablePromise(
          () => downloadAndExtractFile(`https://github.com/cube-js/testing-fixtures/raw/master/${file}`, {
            cwd: path.resolve(path.join(__dirname, '..', '..', '..', 'birdbox-fixtures', 'datasets')),
            showProgress: true,
          })
        ),
        ATTEMPT_TIMEOUT,
      ),
      { label: file, ...RETRY },
    );
  }
}

(async () => {
  const schema = await retryWithBackoff(
    () => getDataSetDescription('minimal', ATTEMPT_TIMEOUT),
    { label: 'dataset.json', ...RETRY },
  );
  await downloadDataSet(schema);
  // An abandoned attempt can still hold its connection
  process.exit();
})();
