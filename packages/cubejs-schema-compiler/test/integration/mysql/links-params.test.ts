import { MysqlQuery } from '../../../src/adapter/MysqlQuery';
import { expectedLinkAddresses, queryLinkAddresses } from '../utils/links-params';
import { MySqlDbRunner } from './MySqlDbRunner';

describe('Links with params', () => {
  jest.setTimeout(200000);

  const dbRunner = new MySqlDbRunner();

  afterAll(async () => {
    await dbRunner.tearDown();
  });

  it('builds URL-encoded addresses', async () => {
    expect(await queryLinkAddresses(dbRunner, MysqlQuery)).toEqual(expectedLinkAddresses);
  });
});
