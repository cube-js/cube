import { ClickHouseQuery } from '../../../src/adapter/ClickHouseQuery';
import { expectedLinkAddresses, queryLinkAddresses } from '../utils/links-params';
import { ClickHouseDbRunner } from './ClickHouseDbRunner';

describe('Links with params', () => {
  jest.setTimeout(200000);

  const dbRunner = new ClickHouseDbRunner();

  afterAll(async () => {
    await dbRunner.tearDown();
  });

  it('builds URL-encoded addresses', async () => {
    expect(await queryLinkAddresses(dbRunner, ClickHouseQuery)).toEqual(expectedLinkAddresses);
  });
});
