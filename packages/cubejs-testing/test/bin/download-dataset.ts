/* eslint-disable no-restricted-syntax */
import { downloadAndExtractFile } from '@cubejs-backend/shared';
import { retryWithBackoff } from '@cubejs-backend/testing-shared';
import path from 'path';

import { getDataSetDescription, DataSetSchema } from './utils';

// GitHub often answers 503 "Backend.max_conn reached" for a few seconds
const RETRY = { attempts: 5, delay: 2000 };

async function downloadDataSet(schema: DataSetSchema) {
  for (const file of schema.files) {
    await retryWithBackoff(
      () => downloadAndExtractFile(`https://github.com/cube-js/testing-fixtures/raw/master/${file}`, {
        cwd: path.resolve(path.join(__dirname, '..', '..', '..', 'birdbox-fixtures', 'datasets')),
        showProgress: true,
      }),
      { label: file, ...RETRY },
    );
  }
}

(async () => {
  const schema = await retryWithBackoff(
    () => getDataSetDescription('minimal'),
    { label: 'dataset.json', ...RETRY },
  );
  await downloadDataSet(schema);
})();
