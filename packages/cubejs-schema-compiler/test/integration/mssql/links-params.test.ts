import { MssqlQuery } from '../../../src/adapter/MssqlQuery';
import { expectedLinkAddresses, queryLinkAddresses } from '../utils/links-params';
import { dbRunner } from './MSSqlDbRunner';

describe('Links with params', () => {
  jest.setTimeout(200000);

  afterAll(async () => {
    await dbRunner.tearDown();
  });

  it('builds URL-encoded addresses', async () => {
    expect(await queryLinkAddresses(dbRunner, MssqlQuery)).toEqual(expectedLinkAddresses);
  });
});
