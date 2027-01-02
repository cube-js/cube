/**
 * @license MIT License
 * @copyright Cube Dev, Inc.
 * @fileoverview castNumerics with every response format
 */

import { CubeApi, Query, ResponseFormat, ResultSet, UnsubscribeObj } from '../src/index.js';
import { ITransport } from '../src/HttpTransport.js';
import { DescriptiveQueryRequest, DescriptiveQueryResponse } from './helpers.js';

const baseResult = DescriptiveQueryResponse.results[0];

// What castNumerics should return: a numeric measure (with a null) and a numeric dimension as numbers
const castRows: Record<string, any>[] = baseResult.data.map((row, i) => ({
  ...row,
  'base_orders.count': i === 0 ? null : Number(row['base_orders.count']),
  'base_orders.amount': i * 2.5,
}));

// What Cube sends: the same values, numbers as strings
const rows: Record<string, any>[] = castRows.map((row) => ({
  ...row,
  'base_orders.count': row['base_orders.count'] === null ? null : String(row['base_orders.count']),
  'base_orders.amount': String(row['base_orders.amount']),
}));

const annotation = {
  ...baseResult.annotation,
  dimensions: {
    ...baseResult.annotation.dimensions,
    'base_orders.amount': { title: 'Base Orders Amount', shortTitle: 'Amount', type: 'number' },
  },
};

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

let receivedFormats: (string | undefined)[] = [];

// Answers the way the API gateway does: in the query's response format for a single query,
// and in the default format for an array of queries
const stubTransport = (): ITransport<any> => ({
  authorization: '',
  request: (_method, { query }: any) => {
    const queries = Array.isArray(query) ? query : [query];
    const replyFormat = Array.isArray(query) ? undefined : query.responseFormat;
    receivedFormats.push(...queries.map((q) => q.responseFormat));
    const body = {
      ...DescriptiveQueryResponse,
      queryType: queries.length > 1 ? 'blendingQuery' : 'regularQuery',
      results: queries.map((q) => ({
        ...baseResult,
        annotation,
        query: { ...baseResult.query, responseFormat: q.responseFormat },
        data: formatData(replyFormat),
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
const sentFormat = (format: ResponseFormat) => (format === 'default' ? undefined : format);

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
  beforeEach(() => {
    receivedFormats = [];
  });

  test.each(cases)('load: $format format, castNumerics on the $on', async ({ format, clientCast, callOptions }) => {
    const resultSet = await makeApi(clientCast).load(query, callOptions, undefined, format);

    expect(receivedFormats).toEqual([sentFormat(format)]);
    expect(resultSet.rawData()).toEqual(castRows);
  });

  test.each(cases.filter((c) => c.format === 'default'))('load with 2 queries: castNumerics on the $on', async ({ format, clientCast, callOptions }) => {
    const resultSet = await makeApi(clientCast).load([query, query], callOptions, undefined, format);

    expect(receivedFormats).toEqual([sentFormat(format), sentFormat(format)]);
    const results = resultSet.decompose();
    expect(results).toHaveLength(2);
    results.forEach((result) => expect(result.rawData()).toEqual(castRows));
  });

  test.each(['compact', 'columnar'] as const)('load: %s format set on the query', async (format) => {
    const resultSet = await makeApi(true).load({ ...query, responseFormat: format });

    expect(receivedFormats).toEqual([format]);
    expect(resultSet.rawData()).toEqual(castRows);
  });

  test.each(cases)('subscribe: $format format, castNumerics on the $on', async ({ format, clientCast, callOptions }) => {
    let timer: ReturnType<typeof setTimeout> | undefined;
    let subscription: UnsubscribeObj | undefined;
    try {
      const resultSet = await new Promise<ResultSet<any>>((resolve, reject) => {
        timer = setTimeout(() => reject(new Error('The callback was not called')), 1000);
        subscription = makeApi(clientCast).subscribe(query, callOptions, (error, result) => {
          if (error) {
            reject(error);
          } else {
            resolve(result!);
          }
        }, format);
      });

      expect(receivedFormats).toEqual([sentFormat(format)]);
      expect(resultSet.rawData()).toEqual(castRows);
    } finally {
      clearTimeout(timer);
      await subscription?.unsubscribe();
    }
  });

  test.each(formats)('load without castNumerics: %s format keeps the strings', async (format) => {
    const resultSet = await makeApi(false).load(query, {}, undefined, format);

    expect(receivedFormats).toEqual([sentFormat(format)]);
    expect(resultSet.rawData()).toEqual(rows);
  });
});
