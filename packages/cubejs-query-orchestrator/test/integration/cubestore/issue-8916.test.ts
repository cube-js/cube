// https://github.com/cube-js/cube/issues/8916
//
// A rollup pre-aggregation that contains only `count_distinct_approx` measures (no dimensions,
// no other measures) never builds: Cube creates the external table with HLL columns only, e.g.
//   CREATE TABLE dev_pre_aggregations.my_cube_test_main_... (`my_cube_test__mes` HLL_POSTGRES)
// and Cube Store rejects it with
//   Sort key size can't be 0 for default, columns: [Column { name: "my_cube_test__mes", ... }]
// because the default index excludes Bytes/HyperLogLog columns from its sort key and refuses
// to create an index with an empty sort key. Expected: the pre-aggregation table is created.
//
// Needs a running Cube Store (CUBEJS_CUBESTORE_HOST / CUBEJS_CUBESTORE_PORT), or
// CUBEJS_TESTING_CUBESTORE_AUTO_PROVISIONING=true.

import { CubeStoreDevDriver, CubeStoreDriver, CubeStoreHandler } from '@cubejs-backend/cubestore-driver';

let cubeStoreDriver: CubeStoreDriver | undefined;
let cubeStoreHandler: CubeStoreHandler | undefined;

if ((process.env.CUBEJS_TESTING_CUBESTORE_AUTO_PROVISIONING || 'false') === 'true') {
  cubeStoreHandler = new CubeStoreHandler({
    stdout: (data) => console.log(data.toString().trim()),
    stderr: (data) => console.log(data.toString().trim()),
    onRestart: (code) => console.log({ warning: `Instance exit with ${code}, restarting` }),
  });
}

const getDriver = (): CubeStoreDriver => {
  if (!cubeStoreDriver) {
    cubeStoreDriver = cubeStoreHandler ? new CubeStoreDevDriver(cubeStoreHandler) : new CubeStoreDriver({});
  }

  return cubeStoreDriver;
};

describe('Issue #8916: pre-aggregation with only count_distinct_approx measures', () => {
  jest.setTimeout(60 * 1000);

  const schema = 'issue_8916';
  const suffix = Date.now();

  beforeAll(async () => {
    if (cubeStoreHandler) {
      await cubeStoreHandler.acquire();
    }

    await getDriver().createSchemaIfNotExists(schema);
  });

  afterAll(async () => {
    if (cubeStoreDriver) {
      await cubeStoreDriver.query(`DROP SCHEMA IF EXISTS ${schema}`, []).catch((): void => undefined);
      await cubeStoreDriver.release();
    }

    if (cubeStoreHandler) {
      await cubeStoreHandler.release(true);
    }
  });

  it('sanity: creates a table with an HLL measure and a dimension', async () => {
    const table = `${schema}.with_dimension_${suffix}`;

    await getDriver().createTable(table, [
      { name: 'my_cube_test__abc', type: 'int' },
      { name: 'my_cube_test__mes', type: 'HLL_POSTGRES' },
    ]);

    const rows = await getDriver().query<{ cnt: string }>(`SELECT count(*) AS cnt FROM ${table}`, []);
    expect(Number(rows[0].cnt)).toBe(0);
  });

  it('creates a table that only has count_distinct_approx (HLL) measure columns', async () => {
    const table = `${schema}.only_hll_${suffix}`;

    await getDriver().createTable(table, [
      { name: 'my_cube_test__mes', type: 'HLL_POSTGRES' },
    ]);

    const rows = await getDriver().query<{ cnt: string }>(`SELECT count(*) AS cnt FROM ${table}`, []);
    expect(Number(rows[0].cnt)).toBe(0);
  });
});
