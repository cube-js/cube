import { PostgresQuery } from '../../../src/adapter/PostgresQuery';
import { expectedLinkAddresses, queryLinkAddresses } from '../utils/links-params';
import { dbRunner } from './PostgresDBRunner';

describe('Links with params', () => {
  jest.setTimeout(200000);

  afterAll(async () => {
    await dbRunner.tearDown();
  });

  it('builds URL-encoded addresses', async () => {
    expect(await queryLinkAddresses(dbRunner, PostgresQuery)).toEqual(expectedLinkAddresses);
  });
});
