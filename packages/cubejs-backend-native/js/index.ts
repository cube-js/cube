/* eslint-disable import/no-dynamic-require,global-require */
import fs from 'fs';
import path from 'path';
import { Writable } from 'stream';
import type { Request as ExpressRequest } from 'express';
import { CacheMode } from '@cubejs-backend/shared';
import { NativeQueryResultRef, ResultWrapper } from './ResultWrapper';
import { ColumnarChunkBuilder } from './ColumnarChunkBuilder';
import { pipeToWriter } from './pipe-to-writer';

export * from './ResultWrapper';

export interface BaseMeta {
  // postgres or mysql
  protocol: string,
  // always sql
  apiType: string,
  // Application name, for example Metabase
  appName?: string,
}

export interface LoadRequestMeta extends BaseMeta {
  // Security Context switching
  changeUser?: string,
}

export interface Request<Meta> {
  id: string,
  meta: Meta,
}

export interface CheckAuthResponse {
  securityContext: any,
}

export interface CheckSQLAuthResponse {
  password: string | null,
  superuser: boolean,
  securityContext: any,
  skipPasswordCheck?: boolean,
}

export interface ContextToApiScopesPayload {
  securityContext: any,
}

export type ContextToApiScopesResponse = string[];

// What the native gateway sends, as serialized from GatewayCheckAuthRequest
export interface CheckAuthPayloadRequest {
  protocol: string,
  // Client's address, named like Express's req.ip; omitted when the transport doesn't know it
  ip?: string,
}

export interface CheckAuthPayload {
  request: CheckAuthPayloadRequest,
  token: string,
}

export interface CheckSQLAuthPayload {
  request: Request<undefined>,
  user: string | null,
  password: string | null,
}

export interface SessionContext {
  user: string | null,
  superuser: boolean,
  securityContext: any,
}

export interface LoadPayload {
  request: Request<LoadRequestMeta>,
  session: SessionContext,
  query: any,
}

export interface SqlPayload {
  request: Request<LoadRequestMeta>,
  session: SessionContext,
  query: any,
  memberToAlias: Record<string, string>,
  expressionParams: string[],
  /** When false, the SQL may read a Cube Store pre-aggregation; cubesql allows it when it
   * can render the SQL on top in the Cube Store dialect */
  disableExternalPreAggregations?: boolean,
}

export interface PreAggregationMatchPayload {
  request: Request<LoadRequestMeta>,
  session: SessionContext,
  /** Cube queries the rewrite plans to read from a pre-aggregation */
  queries: any[],
}

export interface PreAggregationMatchResponse {
  /** For each query, in order: whether a Cube Store pre-aggregation would serve it */
  matches: boolean[],
}

export interface SqlApiLoadPayload {
  request: Request<LoadRequestMeta>;
  session: SessionContext;
  query: any;
  queryKey: any;
  sqlQuery: any;
  /** `sqlQuery` reads Cube Store pre-aggregations, so it runs on Cube Store */
  external?: boolean;
  /** Descriptions of the pre-aggregations `sqlQuery` reads, from the `sql` calls it was built on */
  preAggregations?: any[];
  /** The watermark queries of the refresh groups whose params `sqlQuery` holds, from the `sql` calls it was built on */
  watermarks?: Record<string, any>;
  /** The time zone and schema `watermarks` were generated for */
  watermarkScope?: { timezone?: string, preAggregationsSchema: string };
  streaming: boolean;
  cacheMode: CacheMode;
}

export interface LogLoadEventPayload {
  request: Request<LoadRequestMeta>,
  session: SessionContext,
  event: string,
  properties: any,
}

export interface MetaPayload {
  request: Request<undefined>,
  session: SessionContext,
  onlyCompilerId?: boolean,
}

export interface CanSwitchUserPayload {
  session: SessionContext,
  user: string,
}

export type SQLInterfaceOptions = {
  pgPort?: number,
  contextToApiScopes: (payload: ContextToApiScopesPayload) => ContextToApiScopesResponse | Promise<ContextToApiScopesResponse>,
  checkAuth: (payload: CheckAuthPayload) => CheckAuthResponse | Promise<CheckAuthResponse>,
  checkSqlAuth: (payload: CheckSQLAuthPayload) => CheckSQLAuthResponse | Promise<CheckSQLAuthResponse>,
  sql: (payload: SqlPayload) => unknown | Promise<unknown>,
  preAggregationMatch: (payload: PreAggregationMatchPayload) => unknown | Promise<unknown>,
  meta: (payload: MetaPayload) => unknown | Promise<unknown>,
  stream: (payload: LoadPayload) => unknown | Promise<unknown>,
  sqlApiLoad: (payload: SqlApiLoadPayload) => unknown | Promise<unknown>,
  logLoadEvent: (payload: LogLoadEventPayload) => unknown | Promise<unknown>,
  sqlGenerators: (paramsJson: string) => unknown | Promise<unknown>,
  canSwitchUserForSession: (payload: CanSwitchUserPayload) => unknown | Promise<unknown>,
  // gateway options
  gatewayPort?: number,
  /** Development mode as server-core resolved it (resolveDevMode); the native side can
   * only read CUBEJS_DEV_MODE, which is not the whole rule */
  devServer?: boolean,
};

export interface TransformConfig {
  fileName: string;
  fileContent: string;
  transpilers: string[];
  compilerId: string;
  jinjaUsed?: boolean;
  metaData?: {
    cubeNames: string[];
    cubeSymbols: Record<string, Record<string, boolean>>;
    contextSymbols: Record<string, string>;
    stage: 0 | 1 | 2 | 3;
  }
}

export interface TransformResponse {
  code: string;
  errors: string[];
  warnings: string[];
}

export type DBResponsePrimitive =
  null |
  boolean |
  number |
  string;

// TODO type this better, to make it proper disjoint union
export type Sql4SqlOk = {
  sql: string,
  values: Array<string | null>,
};
export type Sql4SqlError = { error: string };
export type Sql4SqlCommon = {
  query_type: {
    regular: boolean;
    post_processing: boolean;
    pushdown: boolean;
  }
};

export type Sql4SqlResponse = Sql4SqlCommon & (Sql4SqlOk | Sql4SqlError);

export type QueryConvertResponse = {
  status: 'ok' | 'error';
  query: any;
  error?: string;
};

export type SqlFilterItem = {
  member?: string;
  operator?: string;
  values?: string[];
  and?: SqlFilterItem[];
  or?: SqlFilterItem[];
};

export type SqlFiltersResponse = {
  status: 'ok' | 'error';
  sql?: string;
  filters?: SqlFilterItem[];
  error?: string;
};

let loadedNative: any = null;

export function loadNative() {
  if (loadedNative) {
    return loadedNative;
  }

  // Development version
  if (fs.existsSync(path.join(__dirname, '/../../index.node'))) {
    loadedNative = require(path.join(__dirname, '/../../index.node'));
    return loadedNative;
  }

  if (fs.existsSync(path.join(__dirname, '/../../native/index.node'))) {
    loadedNative = require(path.join(__dirname, '/../../native/index.node'));
    return loadedNative;
  }

  throw new Error(
    `Unable to load @cubejs-backend/native, probably your system (${process.arch}-${process.platform}) with Node.js ${process.version} is not supported.`,
  );
}

function wrapNativeFunctionWithChannelCallback(
  fn: (extra: any) => unknown | Promise<unknown>,
) {
  return async (extra: any, channel: any) => {
    try {
      const result = await fn(JSON.parse(extra));

      if (process.env.CUBEJS_NATIVE_INTERNAL_DEBUG) {
        console.debug('[js] channel.resolve', {
          result,
        });
      }

      if (!result) {
        channel.resolve('');
      } else {
        channel.resolve(JSON.stringify(result));
      }
    } catch (e: any) {
      if (process.env.CUBEJS_NATIVE_INTERNAL_DEBUG) {
        console.debug('[js] channel.reject', {
          e,
        });
      }

      try {
        channel.reject(e.message || 'Unknown JS exception');
      } catch (rejectErr: unknown) {
        if (process.env.CUBEJS_NATIVE_INTERNAL_DEBUG) {
          console.debug('[js] channel.reject exception', {
            e: rejectErr,
          });
        }
      }

      // throw e;
    }
  };
}

function wrapRawNativeFunctionWithChannelCallback(
  fn: (extra: any) => unknown | Promise<unknown>,
) {
  return async (extra: any, channel: any) => {
    try {
      const result = await fn(extra);

      if (process.env.CUBEJS_NATIVE_INTERNAL_DEBUG) {
        console.debug('[js] channel.resolve', {
          result,
        });
      }
      channel.resolve(result);
    } catch (e: any) {
      if (process.env.CUBEJS_NATIVE_INTERNAL_DEBUG) {
        console.debug('[js] channel.reject', {
          e,
        });
      }

      try {
        channel.reject(e.message || e.toString());
      } catch (error) {
        if (process.env.CUBEJS_NATIVE_INTERNAL_DEBUG) {
          console.debug('[js] channel.reject exception', {
            e: error,
          });
        }
      }

      // throw e;
    }
  };
}

const errorString = (err: any) => err.error ||
  err.message ||
  err.stack?.toString() ||
  (typeof err === 'string' ? err.toString() : JSON.stringify(err));

// TODO: Refactor - define classes
function wrapNativeFunctionWithStream(
  fn: (extra: any) => unknown | Promise<unknown>,
) {
  const chunkLength = parseInt(
    process.env.CUBEJS_DB_QUERY_STREAM_HIGH_WATER_MARK || '8192',
    10,
  );
  return async (extra: any, writerOrChannel: any) => {
    let response: any;

    try {
      response = await fn(JSON.parse(extra));
      if (response && response.stream) {
        writerOrChannel.start();

        const chunkBuilder = new ColumnarChunkBuilder(chunkLength);
        const writable = new Writable({
          objectMode: true,
          highWaterMark: chunkLength,
          write(row: any, encoding: BufferEncoding, callback: (error?: (Error | null)) => void) {
            chunkBuilder.push(row);
            if (chunkBuilder.count() < chunkLength) {
              callback(null);
            } else {
              const toSend = chunkBuilder.toBuffer();
              chunkBuilder.reset();
              writerOrChannel.chunk(toSend, callback);
            }
          },
          final(callback: (error?: (Error | null)) => void) {
            const end = (err: any) => {
              if (err) {
                callback(err);
              } else {
                writerOrChannel.end(callback);
              }
            };
            if (!chunkBuilder.isEmpty()) {
              const toSend = chunkBuilder.toBuffer();
              chunkBuilder.reset();
              writerOrChannel.chunk(toSend, end);
            } else {
              end(null);
            }
          },
          destroy(error: Error | null, callback: (error: (Error | null)) => void) {
            if (error) {
              writerOrChannel.reject(errorString(error));
            }
            callback(null);
          },
        });
        pipeToWriter(response.stream, writable);
      } else if (response.error) {
        writerOrChannel.reject(errorString(response));
      } else if (response.isWrapper) { // Native wrapped result
        writerOrChannel.resolve(response);
      } else {
        writerOrChannel.resolve(JSON.stringify(response));
      }
    } catch (e: any) {
      if (!!response && !!response.stream) {
        response.stream.destroy(e);
      }

      try {
        writerOrChannel.reject(errorString(e));
      } catch (rejectError) {
        // This is async function, just for usability, it's return value is not expected anywhere
        // Rust part does not care for returned promises, so we should take care here to avoid unhandled rejections
        // `writerOrChannel.reject` can throw when channel is already dropped by Rust side
        // This can happen directly, when drop happened between creating channel and calling `reject`,
        // or indirectly, when drop happened between creating channel and calling `resolve`, resolve raised an exception
        // that was caught here
        // There's nothing we can do, or should do with this: there's nobody to respond to
        if (process.env.CUBEJS_NATIVE_INTERNAL_DEBUG) {
          console.debug('[js] writerOrChannel.reject exception', {
            e: rejectError,
          });
        }
      }
    }
  };
}

type LogLevel = 'error' | 'warn' | 'info' | 'debug' | 'trace';

export const setupLogger = (logger: (extra: any) => unknown, logLevel: LogLevel, prodLogger: boolean = false): void => {
  const native = loadNative();
  native.setupLogger({ logger: wrapNativeFunctionWithChannelCallback(logger), logLevel, prodLogger });
};

/// Reset local to default implementation, which uses STDOUT
export const resetLogger = (logLevel: LogLevel): void => {
  const native = loadNative();
  native.resetLogger({ logLevel });
};

export const isFallbackBuild = (): boolean => {
  const native = loadNative();
  return native.isFallbackBuild();
};

/** The statement with its string literals replaced by 'redacted', as cubesql logs it. */
export const redactSqlLiterals = (sql: string): string => {
  const native = loadNative();
  return native.redactSqlLiterals(sql);
};

export type SqlInterfaceInstance = { __typename: 'sqlinterfaceinstance' };

export const registerInterface = async (options: SQLInterfaceOptions): Promise<SqlInterfaceInstance> => {
  if (typeof options !== 'object' && options == null) {
    throw new Error('Argument options must be an object');
  }

  if (typeof options.contextToApiScopes !== 'function') {
    throw new Error('options.contextToApiScopes must be a function');
  }

  if (typeof options.checkAuth !== 'function') {
    throw new Error('options.checkAuth must be a function');
  }

  if (typeof options.checkSqlAuth !== 'function') {
    throw new Error('options.checkSqlAuth must be a function');
  }

  if (typeof options.meta !== 'function') {
    throw new Error('options.meta must be a function');
  }

  if (typeof options.stream !== 'function') {
    throw new Error('options.stream must be a function');
  }

  if (typeof options.sqlApiLoad !== 'function') {
    throw new Error('options.sqlApiLoad must be a function');
  }

  if (typeof options.sqlGenerators !== 'function') {
    throw new Error('options.sqlGenerators must be a function');
  }

  if (typeof options.sql !== 'function') {
    throw new Error('options.sql must be a function');
  }

  if (typeof options.preAggregationMatch !== 'function') {
    throw new Error('options.preAggregationMatch must be a function');
  }

  const native = loadNative();
  return native.registerInterface({
    ...options,
    contextToApiScopes: wrapNativeFunctionWithChannelCallback(options.contextToApiScopes),
    checkAuth: wrapNativeFunctionWithChannelCallback(options.checkAuth),
    checkSqlAuth: wrapNativeFunctionWithChannelCallback(options.checkSqlAuth),
    sql: wrapNativeFunctionWithChannelCallback(options.sql),
    preAggregationMatch: wrapNativeFunctionWithChannelCallback(options.preAggregationMatch),
    meta: wrapNativeFunctionWithChannelCallback(options.meta),
    stream: wrapNativeFunctionWithStream(options.stream),
    sqlApiLoad: wrapNativeFunctionWithStream(options.sqlApiLoad),
    sqlGenerators: wrapRawNativeFunctionWithChannelCallback(options.sqlGenerators),
    logLoadEvent: wrapRawNativeFunctionWithChannelCallback(options.logLoadEvent),
    canSwitchUserForSession: wrapRawNativeFunctionWithChannelCallback(options.canSwitchUserForSession),
  });
};

export type ShutdownMode = 'fast' | 'semifast' | 'smart';

export const shutdownInterface = async (instance: SqlInterfaceInstance, shutdownMode: ShutdownMode): Promise<void> => {
  const native = loadNative();

  await native.shutdownInterface(instance, shutdownMode);
};

export interface SqlResponseStream {
  write(chunk: Buffer): boolean;
  end(chunk?: Buffer): unknown;
  on(event: 'close' | 'drain', listener: () => void): unknown;
}

/**
 * Layout of the `data` chunks of a `/v1/cubesql` response: `default` sends
 * rows (`[[row0], [row1], ...]`), `columnar` sends one array per schema column
 * (`[[col0], [col1], ...]`).
 */
export type SqlResponseFormat = 'default' | 'columnar';

/**
 * Type of a SQL API parameter value: an `expr` is SQL, any other type is a literal.
 */
export type SqlParamValueType = 'number' | 'string' | 'time' | 'boolean' | 'expr';

/**
 * Value of a `:name` parameter of a SQL API query, e.g.
 * `{ name: 'status', value: 'shipped', type: 'string' }`; `null` is SQL `NULL` whatever the type.
 */
export interface SqlParam {
  name: string;
  value: string | number | boolean | null;
  type: SqlParamValueType;
}

export type SqlParams = SqlParam[];

export const execSql = async (instance: SqlInterfaceInstance, sqlQuery: string, stream: SqlResponseStream, securityContext?: any, cacheMode: CacheMode = 'stale-if-slow', timezone?: string, throwContinueWait?: boolean, requestId?: string, responseFormat?: SqlResponseFormat, params?: SqlParams): Promise<void> => {
  const native = loadNative();

  await native.execSql(instance, sqlQuery, stream, securityContext ? JSON.stringify(securityContext) : null, cacheMode, timezone, throwContinueWait, requestId, responseFormat, params ? JSON.stringify(params) : null);
};

/** Cube type of a parameter; `unknown` when nothing around it implies a simple one. */
export type SqlParamType = 'number' | 'string' | 'time' | 'boolean' | 'unknown';

export interface SqlParamDescription {
  name: string;
  type: SqlParamType;
}

export type SqlParamsResponse = { params: SqlParamDescription[] } | { error: string };

/**
 * The `:name` parameters of a SQL API query in the order they first appear, each with
 * the type its surroundings expect, or `{ error }` when the query is invalid.
 */
export const describeSqlParams = async (instance: SqlInterfaceInstance, sqlQuery: string, securityContext?: unknown): Promise<SqlParamsResponse> => {
  const native = loadNative();

  return native.describeSqlParams(instance, sqlQuery, securityContext ? JSON.stringify(securityContext) : null);
};

// TODO parse result from native code
export const sql4sql = async (instance: SqlInterfaceInstance, sqlQuery: string, disablePostProcessing: boolean, securityContext?: unknown): Promise<Sql4SqlResponse> => {
  const native = loadNative();

  return native.sql4sql(instance, sqlQuery, disablePostProcessing, securityContext ? JSON.stringify(securityContext) : null);
};

export const rest4sql = async (instance: SqlInterfaceInstance, sqlQuery: string, securityContext?: unknown): Promise<QueryConvertResponse> => {
  const native = loadNative();

  return native.rest4sql(instance, sqlQuery, securityContext ? JSON.stringify(securityContext) : null);
};

export const getSqlFilters = async (instance: SqlInterfaceInstance, sqlQuery: string, securityContext?: unknown): Promise<SqlFiltersResponse> => {
  const native = loadNative();

  return native.getSqlFilters(instance, sqlQuery, securityContext ? JSON.stringify(securityContext) : null);
};

export const addSqlFilters = async (instance: SqlInterfaceInstance, sqlQuery: string, filters: SqlFilterItem[], securityContext?: unknown): Promise<SqlFiltersResponse> => {
  const native = loadNative();

  return native.addSqlFilters(instance, sqlQuery, JSON.stringify(filters), securityContext ? JSON.stringify(securityContext) : null);
};

export const setSqlFilters = async (instance: SqlInterfaceInstance, sqlQuery: string, filters: SqlFilterItem[], securityContext?: unknown): Promise<SqlFiltersResponse> => {
  const native = loadNative();

  return native.setSqlFilters(instance, sqlQuery, JSON.stringify(filters), securityContext ? JSON.stringify(securityContext) : null);
};

export const deleteSqlFilters = async (instance: SqlInterfaceInstance, sqlQuery: string, filters: SqlFilterItem[], securityContext?: unknown): Promise<SqlFiltersResponse> => {
  const native = loadNative();

  return native.deleteSqlFilters(instance, sqlQuery, JSON.stringify(filters), securityContext ? JSON.stringify(securityContext) : null);
};

export const replaceSqlFilters = async (instance: SqlInterfaceInstance, sqlQuery: string, oldFilters: SqlFilterItem[], newFilters: SqlFilterItem[], securityContext?: unknown): Promise<SqlFiltersResponse> => {
  const native = loadNative();

  return native.replaceSqlFilters(instance, sqlQuery, JSON.stringify(oldFilters), JSON.stringify(newFilters), securityContext ? JSON.stringify(securityContext) : null);
};

/**
 * Native planner state shared by the queries against one compiled data model,
 * such as the compiled SQL templates of each dialect. Opaque on the JS side.
 */
export type ModelContext = { readonly __brand: 'ModelContext' };

/** A row-level filter of an access policy, as the schema compiler prepares it. */
export type NativeAccessPolicyFilter = {
  memberReference?: string;
  operator?: string;
  values?: (securityContext: unknown) => unknown;
  and?: NativeAccessPolicyFilter[];
  or?: NativeAccessPolicyFilter[];
};

type NativeAccessPolicyMembers = {
  includesMembers: string[];
  excludesMembers: string[];
};

/** An access policy of a cube or view; its functions take the security context. */
export type NativeAccessPolicy = {
  cubeName: string;
  group?: string;
  groups?: string[];
  conditions?: ((securityContext: unknown) => unknown)[];
  memberLevel?: NativeAccessPolicyMembers;
  memberMasking?: NativeAccessPolicyMembers;
  rowLevel?: {
    allowAll?: boolean;
    filters?: NativeAccessPolicyFilter[];
  };
};

/** What a compiled data model hands the native planner once, for every query against it. */
export type NativeModelContextOptions = {
  accessPolicies?: NativeAccessPolicy[];
};

export const newModelContext = (options: NativeModelContextOptions = {}): ModelContext => loadNative().newModelContext(options);

/**
 * Mirrors `BaseQueryOptions` in `cubesqlplanner/src/cube_bridge/base_query_options.rs`. Nested
 * structures and schema-compiler objects are `unknown`: the planner validates them on deserialization.
 */
export type NativeQueryOptions = {
  /** Member names or member expression definitions. */
  measures?: (string | object)[];
  dimensions?: (string | object)[];
  segments?: (string | object)[];
  timeDimensions?: unknown[];
  timezone?: string;
  filters?: unknown[];
  order?: unknown[];
  limit?: string | null;
  rowLimit?: string | null;
  offset?: string | null;
  ungrouped?: boolean;
  exportAnnotatedSql: boolean;
  preAggregationQuery?: boolean;
  preAggregationsMatchOnly?: boolean;
  useOriginalSqlPreAggregationsInPreAggregation?: boolean;
  totalQuery?: boolean;
  cubestoreSupportMultistage?: boolean;
  multiStageLeafMerge?: boolean;
  multiStageScanSharing?: boolean;
  cubestoreUnionFullKeyAggregate?: boolean;
  unionFullKeyAggregate?: boolean;
  maxMultiStageDepth?: number;
  maxMultiStageStages?: number;
  maxMemberResolutionDepth?: number;
  disableExternalPreAggregations: boolean;
  preAggregationId?: string | null;
  convertTzForRawTimeDimension?: boolean;
  maskedMembers?: unknown[];
  userGroups?: string[];
  memberToAlias?: Record<string, string>;
  /** The data source whose dialect builds the query: its compiled templates are cached under it. `null` doesn't cache. */
  dataSource?: string | null;
  joinHints?: (string | string[])[];
  subqueryJoins?: unknown[];
  cubeEvaluator: unknown;
  baseTools: unknown;
  joinGraph: unknown;
  securityContext: unknown;
};

export const buildSqlAndParams = (queryOptions: NativeQueryOptions, modelContext: ModelContext): any[] => {
  const native = loadNative();
  return native.buildSqlAndParams(queryOptions, modelContext);
};

export type ResultRow = Record<string, string>;

/** Read without copying: don't mutate, detach or transfer `message` until the promise settles. */
export const parseCubestoreResultMessage = async (message: Readonly<Buffer>): Promise<ResultWrapper> => {
  const native = loadNative();

  const msg = await native.parseCubestoreResultMessage(message) as NativeQueryResultRef;
  return new ResultWrapper(msg);
};

export const getCubestoreResult = (ref: NativeQueryResultRef): ResultRow[] => {
  const native = loadNative();

  return native.getCubestoreResult(ref);
};

/**
 * Transform and prepare single query final result data that is sent to the client.
 *
 * @param transformDataObj Data needed to transform raw query results
 * @param rows Raw data received from the source DB via driver or reference to a native CubeStore response result
 * @param resultData Final query result structure without actual data
 * @return {Promise<ArrayBuffer>} ArrayBuffer with json-serialized data which should be directly sent to the client
 */
export const getFinalQueryResult = (transformDataObj: Object, rows: any, resultData: Object): Promise<ArrayBuffer> => {
  const native = loadNative();

  return native.getFinalQueryResult(transformDataObj, rows, resultData);
};

/**
 * Transform and prepare multiple query final results data into a single response structure.
 *
 * @param transformDataArr Array of data needed to transform raw query results
 * @param rows Array of raw data received from the source DB via driver or reference to native CubeStore response results
 * @param responseData Final combined query result structure without actual data
 * @return {Promise<ArrayBuffer>} ArrayBuffer with json-serialized data which should be directly sent to the client
 */
export const getFinalQueryResultMulti = (transformDataArr: Object[], rows: any[], responseData: Object): Promise<ArrayBuffer> => {
  const native = loadNative();

  return native.getFinalQueryResultMulti(transformDataArr, rows, responseData);
};

export const transpileJs = async (transpileRequests: TransformConfig[]): Promise<TransformResponse[]> => {
  const native = loadNative();

  if (native.transpileJs) {
    return native.transpileJs(transpileRequests);
  }

  throw new Error('TranspileJs native implementation not found!');
};

export const transpileYaml = async (transpileRequests: TransformConfig[]): Promise<TransformResponse[]> => {
  const native = loadNative();

  if (native.transpileYaml) {
    return native.transpileYaml(transpileRequests);
  }

  throw new Error('TranspileYaml native implementation not found!');
};

export interface PyConfiguration {
  repositoryFactory?: (ctx: unknown) => Promise<unknown>,
  logger?: (msg: string, params: Record<string, any>) => void,
  checkAuth?: (req: unknown, authorization: string) => Promise<{ security_context?: unknown }>
  extendContext?: (req: unknown) => Promise<unknown>
  queryRewrite?: (query: unknown, ctx: unknown) => Promise<unknown>
  contextToApiScopes?: () => Promise<string[]>
  scheduledRefreshContexts?: (ctx: unknown) => Promise<string[]>
  scheduledRefreshTimeZones?: (ctx: unknown) => Promise<string[]>
  contextToGroups?: (ctx: unknown) => Promise<string[]>
}

function simplifyExpressRequest(req: ExpressRequest) {
  // Req is a large object, let's simplify it
  // Important: Dont pass circular references
  return {
    url: req.url,
    method: req.method,
    headers: req.headers,
    ip: req.ip,

    // req.securityContext is an extension of request done by api-gateway
    // But its typings currently live in api-gateway package, which has native-backend (this package) as it's dependency
    // TODO extract typings to separate package and drop as any
    ...(Object.hasOwn(req, 'securityContext') ? { securityContext: (req as any).securityContext } : {}),
  };
}

export const pythonLoadConfig = async (content: string, options: { fileName: string }): Promise<PyConfiguration> => {
  if (isFallbackBuild()) {
    throw new Error('Python is not supported in fallback build');
  }

  const native = loadNative();
  const config = await native.pythonLoadConfig(content, options);

  if (config.checkAuth) {
    const nativeCheckAuth = config.checkAuth;
    config.checkAuth = async (req: ExpressRequest, authorization: string) => {
      const nativeResult = await nativeCheckAuth(
        simplifyExpressRequest(req),
        authorization,
      );
      const securityContext = nativeResult?.security_context;
      return {
        ...(securityContext ? { security_context: securityContext } : {})
      };
    };
  }

  if (config.extendContext) {
    const nativeExtendContext = config.extendContext;
    config.extendContext = async (req: ExpressRequest) => nativeExtendContext(
      simplifyExpressRequest(req),
    );
  }

  if (config.repositoryFactory) {
    const nativeRepositoryFactory = config.repositoryFactory;
    config.repositoryFactory = (ctx: any) => ({
      dataSchemaFiles: async () => nativeRepositoryFactory(
        ctx,
      ),
    });
  }

  if (config.logger) {
    const nativeLogger = config.logger;
    config.logger = (msg: string, params: Record<string, any>) => {
      nativeLogger(msg, params).catch((e: any) => {
        console.error(e);
      });
    };
  }

  return config;
};

export type PythonCtx = {
  __type: 'PythonCtx'
} & {
  filters: Record<string, Function>
  functions: Record<string, Function>
  variables: Record<string, any>
};

export type JinjaEngineOptions = {
  debugInfo?: boolean,
  filters: Record<string, Function>,
  workers: number
};

export interface JinjaEngine {
  loadTemplate(templateName: string, templateContent: string): void;

  renderTemplate(templateName: string, context: unknown, pythonContext: Record<string, any> | null): Promise<string>;
}

export class NativeInstance {
  protected native: any | null = null;

  protected getNative(): any {
    if (this.native) {
      return this.native;
    }

    this.native = loadNative();

    return this.native;
  }

  public newJinjaEngine(options: JinjaEngineOptions): JinjaEngine {
    return this.getNative().newJinjaEngine(options);
  }

  public loadPythonContext(fileName: string, content: unknown): Promise<PythonCtx> {
    if (isFallbackBuild()) {
      throw new Error(
        'Python (loadPythonContext) is not supported because you are using the fallback build of native extension. Read more: ' +
        'https://github.com/cube-js/cube/blob/master/packages/cubejs-backend-native/README.md#supported-architectures-and-platforms',
      );
    }

    return this.getNative().pythonLoadModel(fileName, content);
  }
}
