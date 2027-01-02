import { v4 as uuidv4 } from 'uuid';
import ResultSet from './ResultSet.js';
import SqlQuery from './SqlQuery.js';
import Meta from './Meta.js';
import ProgressResult from './ProgressResult.js';
import HttpTransport, { ErrorResponse, ITransport, TransportOptions } from './HttpTransport.js';
import RequestError from './RequestError.js';
import {
  CacheMode,
  DeeplyReadonly,
  DimensionFormat,
  ExtractTimeMembers,
  LoadResponse,
  MeasureFormat,
  MetaResponse,
  PivotQuery,
  ProgressResponse,
  Query,
  QueryOrder,
  QueryType,
  TransformedQuery,
  UsedPreAggregation
} from './types.js';

export type LoadMethodCallback<T> = (error: Error | null, resultSet: T) => void;

export type LoadMethodOptions = {
  /**
   * Key to store the current request's MUTEX inside the `mutexObj`. MUTEX object is used to reject orphaned queries results when new queries are sent. For example: if two queries are sent with the same `mutexKey` only the last one will return results.
   */
  mutexKey?: string;
  /**
   * Object to store MUTEX
   */
  mutexObj?: { [key: string]: any };
  /**
   * Pass `true` to use continuous fetch behavior.
   */
  subscribe?: boolean;
  /**
   * A Cube API instance. If not provided will be taken from `CubeProvider`
   */
  // eslint-disable-next-line no-use-before-define
  cubeApi?: CubeApi;
  /**
   * If enabled, all members of the 'number' type will be automatically converted to numerical values on the client side
   */
  castNumerics?: boolean;
  /**
   * Function that receives `ProgressResult` on each `Continue wait` message.
   */
  progressCallback?(result: ProgressResult): void;
  /**
   * Server-side cache policy for query execution. Does not control client-side caching.
   */
  cache?: CacheMode;
  /**
   * AbortSignal to cancel requests
   */
  signal?: AbortSignal;

  /**
   * Client provided request ID, if client wants to track request on their own.
   * For security, it must be unique and unpredictable, e.g., a random UUID.
   * When omitted, a random UUID is generated.
   */
  baseRequestId?: string;
};

export type ExtractMembers<T extends DeeplyReadonly<Query>> =
  | (T extends { dimensions: readonly (infer Names)[]; } ? Names : never)
  | (T extends { measures: readonly (infer Names)[]; } ? Names : never)
  | (T extends { timeDimensions: (infer U); } ? ExtractTimeMembers<U> : never);

// If we can't infer any members at all, then return any.
export type SingleQueryRecordType<T extends DeeplyReadonly<Query>> = ExtractMembers<T> extends never
  ? any
  : { [K in string & ExtractMembers<T>]: string | number | boolean | null };

export type QueryArrayRecordType<T extends DeeplyReadonly<Query[]>> =
  T extends readonly [infer First, ...infer Rest]
    ? SingleQueryRecordType<DeeplyReadonly<First>> | QueryArrayRecordType<Rest & DeeplyReadonly<Query[]>>
    : never;

export type QueryRecordType<T extends DeeplyReadonly<Query | Query[]>> =
  T extends DeeplyReadonly<Query[]> ? QueryArrayRecordType<T> :
    T extends DeeplyReadonly<Query> ? SingleQueryRecordType<T> :
      never;

export interface UnsubscribeObj {
  /**
   * Allows to stop requests in-flight in long polling or web socket subscribe loops.
   * It doesn't cancel any submitted requests to the underlying databases.
   */
  unsubscribe(): Promise<void>;
}

/**
 * @deprecated use DryRunResponse
 */
export type TDryRunResponse = {
  queryType: QueryType;
  normalizedQueries: Query[];
  pivotQuery: PivotQuery;
  queryOrder: Array<{ [k: string]: QueryOrder }>;
  transformedQueries: TransformedQuery[];
};

export type DryRunResponse = {
  queryType: QueryType;
  normalizedQueries: Query[];
  pivotQuery: PivotQuery;
  queryOrder: Array<{ [k: string]: QueryOrder }>;
  transformedQueries: TransformedQuery[];
};

export type MetaMethodOptions = LoadMethodOptions & {
  /**
   * Request views only — the response's `cubes` array then contains only entries
   * whose `type` is `view`. Over HTTP, servers predating the flag ignore it and
   * return the full model, so callers should not assume the response is filtered;
   * over `WebSocketTransport` such servers reject the message with a 400.
   */
  onlyViews?: boolean;
};

/**
 * How the SQL API binds a parameter value: as a literal of that type, or with
 * `expr`, as a SQL expression given in a string. An `expr` value is SQL, not
 * data, so untrusted input belongs in a literal type.
 */
export type CubeSqlParamType = 'number' | 'string' | 'time' | 'boolean' | 'expr';

/**
 * A value for one `:name` placeholder in a SQL API query.
 */
export type CubeSqlParam = {
  /** The placeholder's name, without the leading colon. */
  name: string;
  value: string | number | boolean | null;
  type: CubeSqlParamType;
};

/**
 * One `:name` placeholder of a SQL API query, with the type its surroundings
 * expect. `unknown` when nothing around it settles the type; never `expr`,
 * which is a binding choice rather than something a query implies.
 */
export type CubeSqlParamDescription = {
  name: string;
  type: Exclude<CubeSqlParamType, 'expr'> | 'unknown';
};

export type CubeSqlOptions = LoadMethodOptions & {
  /**
   * Query timeout in milliseconds
   */
  timeout?: number;
  /**
   * IANA time zone name (e.g. `America/Los_Angeles`) to run the query in,
   * same as `query.timezone` in the REST API's `/v1/load`. Passed through
   * verbatim. When omitted, the deployment's default time zone is used.
   */
  timezone?: string;
  /**
   * Values for the query's `:name` placeholders, bound by the server rather
   * than spliced into the SQL text. Servers older than 1.8.23 reject a request
   * that carries this field, so it is sent only when set.
   */
  params?: CubeSqlParam[];
};

export type CubeSqlSchemaColumn = {
  name: string;
  // eslint-disable-next-line camelcase
  column_type: string;
  format?: DimensionFormat | MeasureFormat;
};

/**
 * Metadata the SQL API reports alongside the schema, describing the result as a
 * whole rather than its columns. Optional throughout: a deployment older than the
 * field, or a query that hit no pre-aggregation, simply omits it.
 */
export type CubeSqlResultMetadata = {
  lastRefreshTime?: string;
  /**
   * Whether the result was served from the external (pre-aggregation) store.
   * Only ever reported as `true`; absent means "not external, or not reported".
   */
  external?: boolean;
  /**
   * Pre-aggregations this result was served from, keyed by pre-aggregation table
   * name. Absent when the query hit none. Carries identity only, so a client can
   * match a result to the pre-aggregation build behind it.
   */
  usedPreAggregations?: Record<string, UsedPreAggregation>;
};

export type CubeSqlResult = {
  schema: CubeSqlSchemaColumn[];
  data: (string | number | boolean | null)[][];
} & CubeSqlResultMetadata;

/**
 * Pick the result-level metadata out of a parsed SQL API schema line.
 *
 * Must cover every result-level field the writer puts on that line
 * (`node_export.rs`), and must leave an absent field absent rather than set it to
 * an explicit `undefined`. Shared by all three emitters — `cubeSql`, and
 * `cubeSqlStream` for both its per-chunk and trailing-buffer paths.
 */
function pickCubeSqlResultMetadata(parsed: any): CubeSqlResultMetadata {
  return {
    ...(parsed.lastRefreshTime ? { lastRefreshTime: parsed.lastRefreshTime } : {}),
    ...(parsed.external ? { external: parsed.external } : {}),
    ...(parsed.usedPreAggregations ? { usedPreAggregations: parsed.usedPreAggregations } : {}),
  };
}

export type CubeSqlStreamChunk = ({
  type: 'schema';
  schema: CubeSqlSchemaColumn[];
} & CubeSqlResultMetadata) | {
  type: 'data';
  data: (string | number | boolean | null)[];
} | {
  type: 'error';
  error: string;
};

interface BodyResponse {
  error?: string;
  [key: string]: any;
}

let mutexCounter = 0;

const MUTEX_ERROR = 'Mutex has been changed';

// Cube never answers 200 with an empty body, but Chrome reads one as an empty string, with no
// error, when it is longer than a string can be (about 512 MB)
const EMPTY_RESPONSE_MESSAGE = 'The response is empty or too large to read. If the result is large, limit the number of rows or select fewer columns.';

/** The message for a `response.text()` that threw. */
function readErrorMessage(error: any): string {
  // Node.js throws where Chrome returns an empty string
  if (error?.code === 'ERR_STRING_TOO_LONG') {
    return EMPTY_RESPONSE_MESSAGE;
  }

  if (error?.name === 'TimeoutError') {
    return 'timeout';
  }

  if (error?.name === 'AbortError') {
    return 'aborted';
  }

  return `Failed to read the response: ${error?.message || error}`;
}

function mutexPromise<T>(promise: Promise<T>): Promise<T | null> {
  return promise
    .then((result) => result)
    .catch((error) => {
      if (error !== MUTEX_ERROR) {
        throw error;
      }

      return null;
    });
}

export type ResponseFormat = 'compact' | 'columnar' | 'default' | undefined;

export type CubeApiOptions = {
  /**
   * URL of the REST API, such as `http://localhost:4000/cubejs-api/v1`. Required unless a `transport` is set.
   */
  apiUrl?: string;
  /**
   * Transport implementation to use. [HttpTransport](#http-transport) will be used by default.
   */
  transport?: ITransport<any>;
  method?: TransportOptions['method'];
  headers?: TransportOptions['headers'];
  pollInterval?: number;
  credentials?: TransportOptions['credentials'];
  parseDateMeasures?: boolean;
  castNumerics?: boolean;
  /**
   * How many network errors and HTTP 502 responses would be retried before returning to users. Default to 0.
   */
  networkErrorRetries?: number;
  /**
   * AbortSignal to cancel requests
   */
  signal?: AbortSignal;
  /**
   * Fetch timeout in milliseconds. Would be passed as AbortSignal.timeout()
   */
  fetchTimeout?: number;
  // `apiUrl` is optional above so that it can be read from either member below
} & ({ transport: ITransport<any> } | { apiUrl: string });

export type CubeApiToken = string | (() => Promise<string>) | undefined;

/**
 * Main class for accessing Cube API
 */
class CubeApi {
  private readonly apiToken: CubeApiToken | (CubeApiOptions & any[]);

  private readonly method: TransportOptions['method'];

  private readonly headers: TransportOptions['headers'];

  private readonly credentials: TransportOptions['credentials'];

  protected readonly transport: ITransport<any>;

  private readonly pollInterval: number;

  private readonly parseDateMeasures: boolean | undefined;

  private readonly castNumerics: boolean;

  private readonly networkErrorRetries: number;

  private updateAuthorizationPromise: Promise<any> | null;

  public constructor(apiToken: CubeApiToken, options: CubeApiOptions);

  public constructor(options: CubeApiOptions);

  /**
   * Creates an instance of the `CubeApi`. The API entry point.
   *
   * ```js
   * import cube from '@cubejs-client/core';
   * const cubeApi = cube(
   *   'CUBE-API-TOKEN',
   *   { apiUrl: 'http://localhost:4000/cubejs-api/v1' }
   * );
   * ```
   *
   * You can also pass an async function or a promise that will resolve to the API token
   *
   * ```js
   * import cube from '@cubejs-client/core';
   * const cubeApi = cube(
   *   async () => await Auth.getJwtToken(),
   *   { apiUrl: 'http://localhost:4000/cubejs-api/v1' }
   * );
   * ```
   */
  public constructor(
    apiToken: CubeApiToken | CubeApiOptions,
    options?: CubeApiOptions
  ) {
    if (apiToken && !Array.isArray(apiToken) && typeof apiToken === 'object') {
      options = apiToken;
      apiToken = undefined;
    }

    if (options?.transport) {
      this.transport = options.transport;
    } else if (options?.apiUrl) {
      this.transport = new HttpTransport({
        authorization: typeof apiToken === 'string' ? apiToken : undefined,
        apiUrl: options.apiUrl,
        method: options.method,
        headers: options.headers || {},
        credentials: options.credentials,
        fetchTimeout: options.fetchTimeout,
        signal: options.signal
      });
    } else {
      throw new Error('The `apiUrl` option is required');
    }

    this.apiToken = apiToken;
    this.method = options.method;
    this.headers = options.headers || {};
    this.credentials = options.credentials;

    this.pollInterval = options.pollInterval || 5;
    this.parseDateMeasures = options.parseDateMeasures;
    this.castNumerics = typeof options.castNumerics === 'boolean' ? options.castNumerics : false;
    this.networkErrorRetries = options.networkErrorRetries || 0;

    this.updateAuthorizationPromise = null;
  }

  protected request(method: string, params?: any) {
    return this.transport.request(method, {
      ...params,
      baseRequestId: params?.baseRequestId || uuidv4(),
    });
  }

  private loadMethod(request: CallableFunction, toResult: CallableFunction, options?: LoadMethodOptions, callback?: CallableFunction) {
    const mutexValue = ++mutexCounter;
    if (typeof options === 'function' && !callback) {
      callback = options;
      options = undefined;
    }

    options = options || {};

    const mutexKey = options.mutexKey || 'default';
    if (options.mutexObj) {
      options.mutexObj[mutexKey] = mutexValue;
    }

    let isFirstResponse = true;
    let unsubscribed = false;
    let cancelAuthorizationRetry: (() => void) | null = null;

    // The same precedence as in HttpTransport
    const signal = options.signal || this.transport.signal;

    const isSuperseded = () => !!options?.mutexObj && options.mutexObj[mutexKey] !== mutexValue;

    // Returns false if the token function failed and the callback took the error
    const authorize = async () => {
      try {
        await this.updateTransportAuthorization();
        return true;
      } catch (e) {
        if (!callback) {
          throw e;
        }
        if (!unsubscribed && !isSuperseded()) {
          callback(e);
        }
        return false;
      }
    };

    // `unsubscribe()` ends this wait early
    const waitForAuthorizationRetry = () => new Promise<void>(resolve => {
      const timer = setTimeout(resolve, this.pollInterval * 1000);
      cancelAuthorizationRetry = () => {
        clearTimeout(timer);
        resolve();
      };
    });

    // Resolves to null if there is no token, or `unsubscribe()` was called before the request
    const sendRequest = async () => {
      while (!await authorize()) {
        if (!options?.subscribe || unsubscribed || signal?.aborted || isSuperseded()) {
          return null;
        }
        await waitForAuthorizationRetry();
        if (unsubscribed || isSuperseded()) {
          return null;
        }
      }
      return unsubscribed ? null : request();
    };

    const requestPromise = sendRequest();

    const checkMutex = async () => {
      const requestInstance = await requestPromise;

      if (isSuperseded()) {
        unsubscribed = true;
        if (requestInstance.unsubscribe) {
          await requestInstance.unsubscribe();
        }
        throw MUTEX_ERROR;
      }
    };

    let networkRetries = this.networkErrorRetries;

    const loadImpl = async (response: Response | ErrorResponse, next: CallableFunction) => {
      const requestInstance = await requestPromise;

      const subscribeNext = async () => {
        if (options?.subscribe && !unsubscribed) {
          if (requestInstance.unsubscribe) {
            return next();
          } else if (signal?.aborted) {
            // Every later poll would fail with the same signal
            return null;
          } else {
            await new Promise<void>(resolve => setTimeout(() => resolve(), this.pollInterval * 1000));
            return next();
          }
        }
        return null;
      };

      const continueWait = async (wait: boolean = false) => {
        if (!unsubscribed) {
          if (wait) {
            await new Promise<void>(resolve => setTimeout(() => resolve(), this.pollInterval * 1000));
          }
          return next();
        }
        return null;
      };

      // A poll is a new request, so it needs a new token. A persistent connection sends the next result
      // by itself, and a new token makes it reconnect, so its first response doesn't ask for one
      if (options?.subscribe && !(isFirstResponse && requestInstance.unsubscribe)) {
        // The response came with the previous token, so it's used even if there is no new one
        if (!await authorize() && unsubscribed) {
          return null;
        }
      }

      isFirstResponse = false;

      // A retry with an aborted signal can't succeed
      if (!signal?.aborted && (('status' in response && response.status === 502) ||
        ('error' in response && response.error?.toLowerCase() === 'network error')) &&
        --networkRetries >= 0
      ) {
        await checkMutex();
        return continueWait(true);
      }

      // From here we're sure that response is only fetch Response
      response = (response as Response);
      let body: BodyResponse = {};
      let text = '';
      let unreadable: string | null = null;
      try {
        text = await response.text();
        if (!text) {
          unreadable = EMPTY_RESPONSE_MESSAGE;
        }
      } catch (e) {
        unreadable = readErrorMessage(e);
      }
      try {
        body = JSON.parse(text);
      } catch (_) {
        body.error = text;
      }

      if (body.error?.includes('Continue wait')) {
        await checkMutex();
        if (options?.progressCallback) {
          options.progressCallback(new ProgressResult(body as ProgressResponse));
        }
        return continueWait();
      }

      await checkMutex();
      if (!options?.subscribe && requestInstance.unsubscribe) {
        await requestInstance.unsubscribe();
      }

      let result;
      let error: Error | null = null;
      if (response.status !== 200) {
        // An abort fails the body of an error response, so there is no other message
        const abortMessage = signal?.aborted ? unreadable : null;
        error = new RequestError(body.error || (response as any).error || abortMessage || '', body, response.status);
      } else if (unreadable) {
        error = new RequestError(unreadable, body, response.status);
      } else {
        try {
          result = toResult(body);
        } catch (e) {
          error = e as Error;
        }
      }

      if (error) {
        if (callback) {
          callback(error);
        } else {
          throw error;
        }
      } else if (callback) {
        callback(null, result);
      } else {
        return result;
      }

      return subscribeNext();
    };

    const promise: Promise<any> = requestPromise
      .then(requestInstance => requestInstance && mutexPromise(requestInstance.subscribe(loadImpl)));

    if (callback) {
      return {
        unsubscribe: async () => {
          unsubscribed = true;
          cancelAuthorizationRetry?.();

          const requestInstance = await requestPromise;
          if (requestInstance?.unsubscribe) {
            return requestInstance.unsubscribe();
          }
          return null;
        }
      };
    } else {
      return promise;
    }
  }

  private async updateTransportAuthorization() {
    if (this.updateAuthorizationPromise) {
      await this.updateAuthorizationPromise;
      return;
    }

    const tokenFetcher = this.apiToken;

    if (typeof tokenFetcher === 'function') {
      this.updateAuthorizationPromise = (async () => {
        const token = await tokenFetcher();

        if (this.transport.authorization !== token) {
          this.transport.authorization = token;
        }
      })();

      // Cleared here and not in the function above, which ends before the assignment if the
      // token function throws synchronously
      try {
        await this.updateAuthorizationPromise;
      } finally {
        this.updateAuthorizationPromise = null;
      }
    }
  }

  /**
   * Add system properties to a query object.
   */
  private patchQueryInternal(query: DeeplyReadonly<Query>, responseFormat: ResponseFormat): DeeplyReadonly<Query> {
    if (
      (responseFormat === 'compact' || responseFormat === 'columnar') &&
      query.responseFormat !== responseFormat
    ) {
      return {
        ...query,
        responseFormat,
      };
    } else {
      return query;
    }
  }

  /**
   * Process result fetched from the gateway#load method according
   * to the network protocol.
   */
  protected loadResponseInternal(response: LoadResponse<any>, options: LoadMethodOptions | null = {}): ResultSet<any> {
    // A 200 that isn't a load response, e.g. a non-JSON body like "[object Blob]" (#6149)
    if (!Array.isArray(response?.results)) {
      const body = (response as BodyResponse);
      throw new RequestError(body.error || `Invalid load response: ${JSON.stringify(response)}`, response, 200);
    }

    if (
      response.results.length
    ) {
      if (options?.castNumerics) {
        response.results.forEach((result) => {
          const numericMembers = Object.entries({
            ...result.annotation.measures,
            ...result.annotation.dimensions,
          }).reduce<string[]>((acc, [k, v]) => {
            if (v.type === 'number') {
              acc.push(k);
            }
            return acc;
          }, []);

          result.data = result.data.map((row) => {
            numericMembers.forEach((key) => {
              if (row[key] != null) {
                row[key] = Number(row[key]);
              }
            });

            return row;
          });
        });
      }

      if (response.results[0].query.responseFormat &&
        response.results[0].query.responseFormat === 'compact') {
        response.results.forEach((result, j) => {
          const data: Record<string, any>[] = [];
          const { dataset, members } = result.data as unknown as { dataset: any[]; members: string[] };
          dataset.forEach((r) => {
            const row: Record<string, any> = {};
            members.forEach((m, i) => {
              row[m] = r[i];
            });
            data.push(row);
          });
          response.results[j].data = data;
        });
      } else if (response.results[0].query.responseFormat &&
        response.results[0].query.responseFormat === 'columnar') {
        response.results.forEach((result, j) => {
          const { columns, members } = result.data as unknown as { columns: any[][]; members: string[] };
          const rowCount = columns[0]?.length ?? 0;
          const data: Record<string, any>[] = [];
          for (let i = 0; i < rowCount; i++) {
            const row: Record<string, any> = {};
            members.forEach((m, k) => {
              row[m] = columns[k][i];
            });
            data.push(row);
          }
          response.results[j].data = data;
        });
      }
    }

    return new ResultSet(response, {
      parseDateMeasures: this.parseDateMeasures
    });
  }

  public load<QueryType extends DeeplyReadonly<Query | Query[]>>(
    query: QueryType,
    options?: LoadMethodOptions,
  ): Promise<ResultSet<QueryRecordType<QueryType>>>;

  public load<QueryType extends DeeplyReadonly<Query | Query[]>>(
    query: QueryType,
    options?: LoadMethodOptions,
    callback?: LoadMethodCallback<ResultSet<QueryRecordType<QueryType>>>,
  ): UnsubscribeObj;

  public load<QueryType extends DeeplyReadonly<Query | Query[]>>(
    query: QueryType,
    options?: LoadMethodOptions,
    callback?: LoadMethodCallback<ResultSet<any>>,
    responseFormat?: string
  ): Promise<ResultSet<QueryRecordType<QueryType>>>;

  /**
   * Fetch data for the passed `query`.
   *
   * ```js
   * import cube from '@cubejs-client/core';
   * import Chart from 'chart.js';
   * import chartjsConfig from './toChartjsData';
   *
   * const cubeApi = cube('CUBEJS_TOKEN');
   *
   * const resultSet = await cubeApi.load({
   *  measures: ['Stories.count'],
   *  timeDimensions: [{
   *    dimension: 'Stories.time',
   *    dateRange: ['2015-01-01', '2015-12-31'],
   *    granularity: 'month'
   *   }]
   * });
   *
   * const context = document.getElementById('myChart');
   * new Chart(context, chartjsConfig(resultSet));
   * ```
   * @param query - [Query object](/product/apis-integrations/rest-api/query-format)
   * @param options
   * @param callback
   * @param responseFormat
   */
  public load<QueryType extends DeeplyReadonly<Query | Query[]>>(query: QueryType, options?: LoadMethodOptions, callback?: CallableFunction, responseFormat: ResponseFormat = 'default') {
    [query, options] = this.prepareQueryOptions(query, options, responseFormat);

    const params: Record<string, unknown> = {
      query,
      queryType: 'multi',
      signal: options?.signal,
      baseRequestId: options?.baseRequestId,
    };

    if (options?.cache) {
      params.cache = options.cache;
    }

    return this.loadMethod(
      () => this.request('load', params),
      (response: any) => this.loadResponseInternal(response, options),
      options,
      callback
    );
  }

  private prepareQueryOptions<QueryType extends DeeplyReadonly<Query | Query[]>>(query: QueryType, options?: LoadMethodOptions | null, responseFormat: ResponseFormat = 'default'): [query: QueryType, options: LoadMethodOptions] {
    options = {
      castNumerics: this.castNumerics,
      ...options
    };

    if (responseFormat === 'compact' || responseFormat === 'columnar') {
      if (Array.isArray(query)) {
        const patched = query.map((q) => this.patchQueryInternal(q, responseFormat));
        return [patched as unknown as QueryType, options];
      } else {
        const patched = this.patchQueryInternal(query as DeeplyReadonly<Query>, responseFormat);
        return [patched as QueryType, options];
      }
    }

    return [query, options];
  }

  /**
   * Allows you to fetch data and receive updates over time. See [Real-Time Data Fetch](/product/apis-integrations/rest-api/real-time-data-fetch)
   *
   * ```js
   * // Subscribe to a query's updates
   * const subscription = await cubeApi.subscribe(
   *   {
   *     measures: ['Logs.count'],
   *     timeDimensions: [
   *       {
   *         dimension: 'Logs.time',
   *         granularity: 'hour',
   *         dateRange: 'last 1440 minutes',
   *       },
   *     ],
   *   },
   *   options,
   *   (error, resultSet) => {
   *     if (!error) {
   *       // handle the update
   *     }
   *   }
   * );
   *
   * // Unsubscribe from a query's updates
   * subscription.unsubscribe();
   * ```
   */
  public subscribe<QueryType extends DeeplyReadonly<Query | Query[]>>(
    query: QueryType,
    options: LoadMethodOptions | null,
    callback: LoadMethodCallback<ResultSet<QueryRecordType<QueryType>>>,
    responseFormat: ResponseFormat = 'default'
  ): UnsubscribeObj {
    [query, options] = this.prepareQueryOptions(query, options, responseFormat);
    return this.loadMethod(
      () => this.request('subscribe', {
        query,
        queryType: 'multi',
        signal: options?.signal,
        baseRequestId: options?.baseRequestId,
      }),
      (response: any) => this.loadResponseInternal(response, options),
      { ...options, subscribe: true },
      callback
    ) as UnsubscribeObj;
  }

  public sql(query: DeeplyReadonly<Query | Query[]>, options?: LoadMethodOptions): Promise<SqlQuery>;

  public sql(query: DeeplyReadonly<Query | Query[]>, options?: LoadMethodOptions, callback?: LoadMethodCallback<SqlQuery>): UnsubscribeObj;

  /**
   * Get generated SQL string for the given `query`.
   */
  public sql(query: DeeplyReadonly<Query | Query[]>, options?: LoadMethodOptions, callback?: LoadMethodCallback<SqlQuery>): Promise<SqlQuery> | UnsubscribeObj {
    return this.loadMethod(
      () => this.request('sql', {
        query,
        signal: options?.signal,
        baseRequestId: options?.baseRequestId,
      }),
      (response: any) => (Array.isArray(response) ? response.map((body) => new SqlQuery(body)) : new SqlQuery(response)),
      options,
      callback
    );
  }

  public meta(options?: MetaMethodOptions): Promise<Meta>;

  public meta(options?: MetaMethodOptions, callback?: LoadMethodCallback<Meta>): UnsubscribeObj;

  /**
   * Get meta description of cubes available for querying.
   *
   * Pass `onlyViews: true` to request views only — the response's `cubes` array
   * then contains only entries whose `type` is `view`.
   *
   * ```js
   * const meta = await cubeApi.meta({ onlyViews: true });
   * ```
   *
   * Compatibility note: over HTTP, servers predating the flag ignore it and return
   * the full model, so callers should not assume the response is filtered. Over
   * `WebSocketTransport` such servers reject the message with a 400 instead, since
   * they validate `meta` params strictly.
   */
  public meta(options?: MetaMethodOptions, callback?: LoadMethodCallback<Meta>): Promise<Meta> | UnsubscribeObj {
    return this.loadMethod(
      () => this.request('meta', {
        signal: options?.signal,
        baseRequestId: options?.baseRequestId,
        ...(options?.onlyViews ? { onlyViews: true } : {}),
      }),
      (body: MetaResponse) => new Meta(body),
      options,
      callback
    );
  }

  public dryRun(query: DeeplyReadonly<Query | Query[]>, options?: LoadMethodOptions): Promise<DryRunResponse>;

  public dryRun(query: DeeplyReadonly<Query | Query[]>, options: LoadMethodOptions, callback?: LoadMethodCallback<DryRunResponse>): UnsubscribeObj;

  /**
   * Get query related meta without query execution
   */
  public dryRun(query: DeeplyReadonly<Query | Query[]>, options?: LoadMethodOptions, callback?: LoadMethodCallback<DryRunResponse>): Promise<DryRunResponse> | UnsubscribeObj {
    return this.loadMethod(
      () => this.request('dry-run', {
        query,
        signal: options?.signal,
        baseRequestId: options?.baseRequestId,
      }),
      (response: DryRunResponse) => response,
      options,
      callback
    );
  }

  public cubeSqlParams(sqlQuery: string, options?: LoadMethodOptions): Promise<CubeSqlParamDescription[]>;

  public cubeSqlParams(sqlQuery: string, options: LoadMethodOptions, callback?: LoadMethodCallback<CubeSqlParamDescription[]>): UnsubscribeObj;

  /**
   * List the `:name` placeholders of a SQL API query in the order they first
   * appear, each with the type its surroundings expect. Plans the query without
   * running it. Needs a server of 1.8.23 or later.
   */
  public cubeSqlParams(sqlQuery: string, options?: LoadMethodOptions, callback?: LoadMethodCallback<CubeSqlParamDescription[]>): Promise<CubeSqlParamDescription[]> | UnsubscribeObj {
    return this.loadMethod(
      () => this.request('cubesql/params', {
        query: sqlQuery,
        method: 'POST',
        signal: options?.signal,
        baseRequestId: options?.baseRequestId,
      }),
      (response: { params: CubeSqlParamDescription[] }) => response.params,
      options,
      callback
    );
  }

  public cubeSql(sqlQuery: string, options?: CubeSqlOptions): Promise<CubeSqlResult>;

  public cubeSql(sqlQuery: string, options?: CubeSqlOptions, callback?: LoadMethodCallback<CubeSqlResult>): UnsubscribeObj;

  /**
   * Execute a Cube SQL query against Cube SQL interface and return the results.
   */
  public cubeSql(sqlQuery: string, options?: CubeSqlOptions, callback?: LoadMethodCallback<CubeSqlResult>): Promise<CubeSqlResult> | UnsubscribeObj {
    return this.loadMethod(
      () => {
        const cubesqlParams: Record<string, unknown> = {
          query: sqlQuery,
          method: 'POST',
          signal: options?.signal,
          fetchTimeout: options?.timeout,
          baseRequestId: options?.baseRequestId,
          throwContinueWait: true,
        };

        if (options?.cache) {
          cubesqlParams.cache = options.cache;
        }

        if (options?.timezone) {
          cubesqlParams.timezone = options.timezone;
        }

        if (options?.params) {
          cubesqlParams.params = options.params;
        }

        const request = this.request('cubesql', cubesqlParams);

        return request;
      },
      (response: any) => {
        // TODO: The response is sending both errors and successful results as `error`
        if (!response || !response.error) {
          throw new Error('Invalid response format');
        }

        // Check if this is a timeout or abort error from transport
        if (response.error === 'timeout') {
          const timeoutMs = options?.timeout || 5 * 60 * 1000;
          throw new Error(`CubeSQL query timed out after ${timeoutMs}ms`);
        }

        if (response.error === 'aborted') {
          throw new Error('CubeSQL query was aborted');
        }

        const [schema, ...data] = response.error.split('\n');

        let parsedSchema: any;
        try {
          parsedSchema = JSON.parse(schema);
        } catch (err) {
          // Schema line isn't valid JSON — the whole `error` payload is a real error.
          throw new Error(response.error);
        }

        const rows: any[] = [];

        for (const line of data) {
          if (line.trim().length) {
            let parsed: any;
            try {
              parsed = JSON.parse(line);
            } catch (err) {
              // A non-JSON line after a valid schema means a malformed payload — fall
              // back to surfacing the raw response rather than dropping rows silently.
              throw new Error(response.error);
            }

            // The stream can interleave an error chunk after the schema (e.g. a
            // post-processing/cast error surfaced mid-result). Such a line has no
            // `data`, so the previous `JSON.parse(d).data` concat pushed an `undefined`
            // "phantom" row and silently swallowed the failure. Surface it instead —
            // matching how `cubeSqlStream` classifies `error` chunks.
            if (parsed.error) {
              throw new Error(parsed.error);
            }

            if (parsed.data) {
              // Append rows one at a time instead of spreading the whole chunk as
              // call arguments (`rows.push(...parsed.data)`). A large single-chunk
              // result (e.g. 130k+ rows) otherwise exceeds V8's argument-count
              // limit and throws "RangeError: Maximum call stack size exceeded".
              for (let i = 0; i < parsed.data.length; i++) {
                rows.push(parsed.data[i]);
              }
            }
          }
        }

        return {
          schema: parsedSchema.schema,
          data: rows,
          ...pickCubeSqlResultMetadata(parsedSchema),
        };
      },
      options,
      callback
    );
  }

  /**
   * Execute a Cube SQL query against Cube SQL interface and return streaming results as an async generator.
   * The server returns JSONL (JSON Lines) format with schema first, then data rows.
   */
  public async* cubeSqlStream(sqlQuery: string, options?: CubeSqlOptions): AsyncGenerator<CubeSqlStreamChunk> {
    if (!this.transport.requestStream) {
      throw new Error('Transport does not support streaming');
    }

    const streamResponse = this.transport.requestStream('cubesql', {
      method: 'POST',
      signal: options?.signal,
      fetchTimeout: options?.timeout,
      baseRequestId: uuidv4(),
      params: {
        query: sqlQuery,
        cache: options?.cache,
        timezone: options?.timezone,
        params: options?.params,
      }
    });

    const decoder = new TextDecoder();
    let buffer = '';

    try {
      const stream = await streamResponse.stream();

      for await (const chunk of stream) {
        buffer += decoder.decode(chunk, { stream: true });

        const lines = buffer.split('\n');
        buffer = lines.pop() || '';

        for (const line of lines) {
          if (line.trim()) {
            try {
              const parsed = JSON.parse(line);

              if (parsed.schema) {
                yield {
                  type: 'schema' as const,
                  schema: parsed.schema,
                  ...pickCubeSqlResultMetadata(parsed),
                };
              } else if (parsed.data) {
                yield {
                  type: 'data' as const,
                  data: parsed.data
                };
              } else if (parsed.error) {
                yield {
                  type: 'error' as const,
                  error: parsed.error
                };
              }
            } catch (parseError) {
              yield {
                type: 'error' as const,
                error: `Failed to parse JSON line: ${line}`
              };
            }
          }
        }
      }

      if (buffer.trim()) {
        try {
          const parsed = JSON.parse(buffer);

          if (parsed.schema) {
            yield {
              type: 'schema' as const,
              schema: parsed.schema,
              ...pickCubeSqlResultMetadata(parsed),
            };
          } else if (parsed.data) {
            yield {
              type: 'data' as const,
              data: parsed.data
            };
          } else if (parsed.error) {
            yield {
              type: 'error' as const,
              error: parsed.error
            };
          }
        } catch (parseError) {
          yield {
            type: 'error' as const,
            error: `Failed to parse remaining JSON: ${buffer}`
          };
        }
      }
    } catch (error: any) {
      if (error.name === 'AbortError') {
        throw new Error('aborted');
      }
      throw error;
    } finally {
      if (streamResponse.unsubscribe) {
        await streamResponse.unsubscribe();
      }
    }
  }
}

// The two-argument form goes last, so that `Parameters<typeof cube>` is `[apiToken, options]`.
function cube(options: CubeApiOptions): CubeApi;
function cube(apiToken: CubeApiToken, options: CubeApiOptions): CubeApi;
function cube(...args: [CubeApiToken, CubeApiOptions] | [CubeApiOptions]): CubeApi {
  return args.length === 1 ? new CubeApi(args[0]) : new CubeApi(args[0], args[1]);
}

export default cube;

export { CubeApi };
export { default as Meta } from './Meta.js';
export { default as SqlQuery } from './SqlQuery.js';
export { default as RequestError } from './RequestError.js';
export { default as ProgressResult } from './ProgressResult.js';
export { default as ResultSet } from './ResultSet.js';
export * from './HttpTransport.js';
export * from './utils.js';
export * from './time.js';
export * from './types.js';
// We don't export it for now, because size of builds for cjs/umd users will be affected
// export * from './format.js';
