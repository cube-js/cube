/**
 * @license MIT License
 * @copyright Cube Dev, Inc.
 * @fileoverview castNumerics with every response format
 */

import { CubeApi, Query, ResponseFormat, ResultSet } from '../src/index.js';
import { ITransport } from '../src/HttpTransport.js';
import { DescriptiveQueryRequest, DescriptiveQueryResponse, NumericCastedData } from './helpers.js';

const rows: Record<string, any>[] = DescriptiveQueryResponse.results[0].data;
const members = Object.keys(rows[0]);

const formatData = (responseFormat?: string) => {
  if (responseFormat === 'compact') {
    return { members, dataset: rows.map((row) => members.map((m) => row[m])) };
  }
  if (responseFormat === 'columnar') {
    return { members, columns: members.map((m) => rows.map((row) => row[m])) };
  }
  return rows.map((row) => ({ ...row }));
};

// Answers each query the way Cube does: in the response format the query asks for.
const stubTransport = (): ITransport<any> => ({
  authorization: '',
  request: (_method, { query }: any) => {
    const queries = Array.isArray(query) ? query : [query];
    const body = {
      ...DescriptiveQueryResponse,
      queryType: queries.length > 1 ? 'blendingQuery' : 'regularQuery',
      results: queries.map((q) => ({
        ...DescriptiveQueryResponse.results[0],
        query: { ...DescriptiveQueryResponse.results[0].query, responseFormat: q.responseFormat },
        data: formatData(q.responseFormat),
      })),
    };
    return {
      subscribe: async (callback) => callback({
        status: 200,
        text: async () => JSON.stringify(body),
      } as any, () => new Promise<never>(() => undefined)), // no further updates
      unsubscribe: async () => undefined,
    };
  },
});

const query = DescriptiveQueryRequest as Query;
const formats: ResponseFormat[] = ['default', 'compact', 'columnar'];

const cases = formats.flatMap((format) => [
  { format, on: 'client', clientCast: true, callOptions: {} },
  { format, on: 'call', clientCast: false, callOptions: { castNumerics: true } },
]);

const makeApi = (castNumerics: boolean) => new CubeApi({
  transport: stubTransport(),
  apiUrl: 'http://localhost:4000/cubejs-api/v1',
  castNumerics,
});

describe('castNumerics', () => {
  test.each(cases)('load: $format format, castNumerics on the $on', async ({ format, clientCast, callOptions }) => {
    const resultSet = await makeApi(clientCast).load(query, callOptions, undefined, format);

    expect(resultSet.rawData()).toEqual(NumericCastedData);
  });

  test.each(cases)('load with 2 queries: $format format, castNumerics on the $on', async ({ format, clientCast, callOptions }) => {
    const resultSet = await makeApi(clientCast).load([query, query], callOptions, undefined, format);

    const results = resultSet.decompose();
    expect(results).toHaveLength(2);
    results.forEach((result) => expect(result.rawData()).toEqual(NumericCastedData));
  });

  test.each(cases)('subscribe: $format format, castNumerics on the $on', async ({ format, clientCast, callOptions }) => {
    const resultSet = await new Promise<ResultSet<any>>((resolve, reject) => {
      makeApi(clientCast).subscribe(query, callOptions, (error, result) => {
        if (error) {
          reject(error);
        } else {
          resolve(result!);
        }
      }, format);
      setTimeout(() => reject(new Error('The callback was not called')), 1000);
    });

    expect(resultSet.rawData()).toEqual(NumericCastedData);
  });

  test.each(formats)('load without castNumerics: %s format keeps the strings', async (format) => {
    const resultSet = await makeApi(false).load(query, {}, undefined, format);

    expect(resultSet.rawData()).toEqual(rows);
  });
});
