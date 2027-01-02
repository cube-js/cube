/* eslint-disable no-restricted-syntax */
import * as stream from 'stream';
import crypto from 'crypto';
import { assertNever } from 'assert-never';
import jwt, { Algorithm as JWTAlgorithm } from 'jsonwebtoken';
import R from 'ramda';
import { v4 as uuidv4 } from 'uuid';
import bodyParser from 'body-parser';
import { graphqlHTTP } from 'express-graphql';
import structuredClone from '@ungap/structured-clone';
import {
  getEnv,
  resolveDevMode,
  getRealType,
  parseUtcIntoLocalDate,
  QueryAlias,
  CacheMode,
  LoggerFn,
  watermarkParamGroup,
} from '@cubejs-backend/shared';
import {
  ResultArrayWrapper,
  ResultMultiWrapper,
  ResultWrapper,
  redactSqlLiterals,
  rowsToColumnar,
} from '@cubejs-backend/native';
import type { SqlFilterItem, SqlFiltersResponse } from '@cubejs-backend/native';
import type {
  Application as ExpressApplication,
  ErrorRequestHandler,
  NextFunction,
  RequestHandler,
  Request as ExpressRequest,
  Response as ExpressResponse,
} from 'express';
import { createProxyMiddleware } from 'http-proxy-middleware';

import type { QueryBody, RefreshGroupPartitionStatus } from '@cubejs-backend/query-orchestrator';
import {
  QueryType,
  ApiScopes,
} from './types/strings';
import {
  QueryTypeEnum, ResultType
} from './types/enums';
import {
  BaseRequest,
  RequestContext,
  ExtendedRequestContext,
  Request,
  QueryRewriteFn,
  SecurityContextExtractorFn,
  ExtendContextFn,
  ResponseResultFn,
  QueryRequest,
  PreAggsJobsRequest,
  PreAggsSelector,
  PreAggJob,
  PreAggJobStatusItem,
  PreAggJobDryRunItem,
  PreAggJobStatusResponse,
  SqlApiRequest,
  MetaResponseResultFn,
  RequestQuery,
  QueryConvertRequest,
} from './types/request';
import {
  CheckAuthInternalOptions,
  JWTOptions,
  CheckAuthFn,
  ContextToApiScopesFn,
} from './types/auth';
import {
  Query,
  NormalizedQuery,
  MemberExpression,
  ParsedMemberExpression,
} from './types/query';
import {
  UserBackgroundContext,
  ApiGatewayOptions,
} from './types/gateway';
import {
  RequestLoggerMiddlewareFn,
  ContextRejectionMiddlewareFn,
  ContextAcceptorFn,
} from './interfaces';
import { getRequestIdFromRequest, requestParser } from './request-parser';
import { UserError } from './user-error';
import { assertSafeCompiledMemberExpression } from './member-expression-security';
import { CubejsHandlerError } from './cubejs-handler-error';
import { SubscriptionServer, WebSocketSendMessageFn } from './ws/subscription-server';
import { LocalSubscriptionStore } from './ws/local-subscription-store';
import {
  getPivotQuery,
  cubeSqlRequestSchema,
  cubeSqlParamsRequestSchema,
  getQueryGranularity,
  isSerializedMemberExpression,
  normalizeQuery,
  normalizeQueryCancelPreAggregations,
  normalizeQueryPreAggregationPreview,
  normalizeQueryPreAggregations,
  parseInputMemberExpression,
  preAggsJobsRequestSchema,
  remapToQueryAdapterFormat,
} from './query';
import { cachedHandler } from './cached-handler';
import { createJWKsFetcher } from './jwk';
import { SQLServer, SQLServerConstructorOptions } from './sql-server';
import { getJsonQueryFromGraphQLQuery, makeSchema } from './graphql';
import { ConfigItem, prepareAnnotation } from './helpers/prepare-annotation';
import {
  transformCube,
  transformMeasure,
  transformDimension,
  transformSegment,
  transformJoins,
  transformPreAggregations,
} from './helpers/transform-meta-extended';

type HandleErrorOptions = {
  e: any,
  res: ResponseResultFn,
  context?: any,
  query?: any,
  /** The redacted twin of `query`, for the log sink to swap in when log redaction is on */
  redactedQuery?: any,
  requestStarted?: Date
};

/**
 * `dimension`, the legacy name of `member` that /v1/load takes, is renamed, and
 * a number or a boolean in `values` is carried as its string form, as /v1/load
 * does. Any other shape is left to the native layer, which refuses it in-band.
 */
function normalizeSqlFilter(source: unknown): SqlFilterItem {
  if (typeof source !== 'object' || source === null) {
    return source as SqlFilterItem;
  }

  const { dimension, ...filter } = source as Record<string, any>;
  if (filter.member == null && dimension != null) {
    filter.member = dimension;
  }

  if (Array.isArray(filter.values)) {
    filter.values = filter.values.map(
      (value: unknown) => (typeof value === 'number' || typeof value === 'boolean' ? String(value) : value)
    );
  }

  for (const group of ['and', 'or']) {
    if (Array.isArray(filter[group])) {
      filter[group] = filter[group].map(normalizeSqlFilter);
    }
  }

  return filter;
}

function assertSqlFilterArray(filters: unknown, name: string): SqlFilterItem[] {
  if (!Array.isArray(filters)) {
    throw new UserError(`${name} parameter must be an array of filters`);
  }

  return filters.map(normalizeSqlFilter);
}

function userAsyncHandler(handler: (req: Request & { context: ExtendedRequestContext }, res: ExpressResponse) => Promise<void>) {
  return (req: ExpressRequest, res: ExpressResponse, next: NextFunction) => {
    handler(req as any, res).catch(next);
  };
}

function systemAsyncHandler(handler: (req: Request & { context: ExtendedRequestContext }, res: ExpressResponse) => Promise<void>) {
  return (req: ExpressRequest, res: ExpressResponse, next: NextFunction) => {
    handler(req as any, res).catch(next);
  };
}

const DEV_TOKEN_SCOPE = 'dev-token';

/**
 * A query that hit no pre-aggregation reports nothing rather than an empty
 * object, so the key is simply absent from the response. Applied to the dev
 * mode object as well, otherwise `'usedPreAggregations' in response` would
 * answer differently in dev mode and in production. The Rust side normalizes
 * the same way in `is_reportable_used_pre_aggregations`.
 */
function nonEmptyUsedPreAggregations(
  usedPreAggregations: Record<string, any> | undefined
): Record<string, any> | undefined {
  return usedPreAggregations && Object.keys(usedPreAggregations).length > 0
    ? usedPreAggregations
    : undefined;
}

/**
 * Fields of `usedPreAggregations` that are safe to report to any client: the
 * identity of the pre-aggregation a result was served from, so the client can
 * match the result to a build it is watching.
 *
 * `refreshKeyValues` is deliberately left out. Those are raw rows of the
 * refresh key queries - typically aggregates such as `MAX(updated_at)` or
 * `COUNT(*)` - and a `refreshKey.sql` is often written without the security
 * context filtering that the cube itself applies, so the values can describe
 * data the caller cannot otherwise reach.
 *
 * `targetTableName` is left out too. It names the physical table of one
 * specific build, down to the content and structure version hashes, which a
 * data API consumer cannot query anyway; `preAggregationId` plus the entry key
 * identify the pre-aggregation and `lastUpdatedAt` dates the build.
 *
 * The full object, including both, is still returned in dev mode and to the
 * Playground.
 */
function publicUsedPreAggregations(
  usedPreAggregations: Record<string, any> | undefined
): Record<string, any> | undefined {
  const used = nonEmptyUsedPreAggregations(usedPreAggregations);
  if (!used) {
    return undefined;
  }

  const publicFields = ['preAggregationId', 'lastUpdatedAt', 'type'];

  return Object.fromEntries(
    Object.entries(used).map(([tableName, usage]) => [
      tableName,
      // Undefined fields are dropped rather than kept: the native result
      // pipeline deserializes a JS `undefined` into a JSON `null`, so leaving
      // them in would put `"preAggregationId": null` on the wire.
      Object.fromEntries(
        publicFields
          .filter((field) => usage?.[field] !== undefined)
          .map((field) => [field, usage[field]])
      ),
    ])
  );
}

/**
 * Descriptions the pushed-down SQL reads, one per table: a rollup read by several cube
 * queries has its name swapped in once, so one read over different periods is read whole.
 * Copies them, as a cube query's descriptions are shared through the SQL cache.
 */
function mergePreAggregationDescriptions(
  ...descriptions: (any[] | undefined)[]
): any[] {
  const merged: any[] = [];

  for (const description of descriptions.flatMap((d) => d || [])) {
    const known = description?.tableName !== undefined &&
      merged.find((m) => m.tableName === description.tableName);
    if (!known) {
      merged.push({ ...description });
    } else if (JSON.stringify(known) !== JSON.stringify(description)) {
      // As the schema compiler merges usages: the rollup falls back only if every usage may (a rollup
      // join or lambda leg may not), checked against the range all of them read
      const [knownRange, range] = [known.matchedTimeDimensionDateRange, description.matchedTimeDimensionDateRange];
      if (known.fallbackToSourceOutsideBuildRange && description.fallbackToSourceOutsideBuildRange) {
        const unresolved = known.dateRangeUnresolved || description.dateRangeUnresolved || Boolean(knownRange) !== Boolean(range);
        if (knownRange && range && !unresolved) {
          known.matchedTimeDimensionDateRange = [
            knownRange[0] < range[0] ? knownRange[0] : range[0],
            knownRange[1] > range[1] ? knownRange[1] : range[1],
          ];
        } else {
          // Undated usages read whatever is built; a usage without a resolved range may read outside it
          delete known.matchedTimeDimensionDateRange;
          if (unresolved) {
            known.dateRangeUnresolved = true;
          }
        }
      } else {
        // Every usage of either description reads every partition
        delete known.matchedTimeDimensionDateRange;
        delete known.fallbackToSourceOutsideBuildRange;
        delete known.dateRangeUnresolved;
      }
      const usages = Object.entries<any>({ ...known.usageMapping, ...description.usageMapping });
      if (usages.length > 0) {
        known.usageMapping = Object.fromEntries(usages.map(([suffix, usage]) => [suffix, { ...usage, dateRange: undefined }]));
      }
    }
  }
  return merged;
}

function hasDevTokenScope(securityContext: unknown): boolean {
  if (typeof securityContext !== 'object' || securityContext === null) {
    return false;
  }

  const { scope } = <Record<string, any>>securityContext;

  return Array.isArray(scope) && scope.includes(DEV_TOKEN_SCOPE);
}

// Prepared CheckAuthFn, default or from config: always async
type PreparedCheckAuthFn = (ctx: any, authorization?: string) => Promise<{
  securityContext: any;
}>;

class ApiGateway {
  protected readonly refreshScheduler: any;

  protected readonly scheduledRefreshContexts: ApiGatewayOptions['scheduledRefreshContexts'];

  protected readonly scheduledRefreshTimeZones: ApiGatewayOptions['scheduledRefreshTimeZones'];

  protected readonly basePath: string;

  protected readonly queryRewrite: QueryRewriteFn;

  protected readonly subscriptionStore: any;

  protected readonly devServer: boolean;

  protected readonly enforceSecurityChecks: boolean;

  protected readonly standalone: boolean;

  protected readonly extendContext?: ExtendContextFn;

  protected readonly dataSourceStorage: any;

  public readonly checkAuthFn: PreparedCheckAuthFn;

  public readonly checkAuthSystemFn: PreparedCheckAuthFn;

  public readonly contextToApiScopesFn: ContextToApiScopesFn;

  public readonly contextToApiScopesDefFn: ContextToApiScopesFn =
    async () => ['graphql', 'meta', 'data', 'sql'];

  protected readonly requestLoggerMiddleware: RequestLoggerMiddlewareFn;

  protected readonly securityContextExtractor: SecurityContextExtractorFn;

  protected readonly contextRejectionMiddleware: ContextRejectionMiddlewareFn;

  protected readonly wsContextAcceptor: ContextAcceptorFn;

  protected readonly releaseListeners: (() => any)[] = [];

  protected readonly playgroundAuthSecret?: string;

  protected readonly apiSecrets?: string[];

  // eslint-disable-next-line @typescript-eslint/no-unused-vars
  protected readonly event: (name: string, props?: object) => void;

  protected readonly sqlServer: SQLServer;

  public constructor(
    protected readonly apiSecret: string,
    /**
     * It actually returns a Promise<CompilerApi>
     */
    protected readonly compilerApi: (ctx: RequestContext) => Promise<any>,
    /**
     * It actually returns a Promise<OrchestratorApi>
     */
    protected readonly adapterApi: (ctx: RequestContext) => Promise<any>,
    protected readonly logger: LoggerFn,
    protected readonly options: ApiGatewayOptions,
  ) {
    this.dataSourceStorage = options.dataSourceStorage;
    this.refreshScheduler = options.refreshScheduler;
    this.scheduledRefreshContexts = options.scheduledRefreshContexts;
    this.scheduledRefreshTimeZones = options.scheduledRefreshTimeZones;
    this.standalone = options.standalone;
    this.basePath = options.basePath;
    this.playgroundAuthSecret = options.playgroundAuthSecret;
    this.apiSecrets = options.apiSecrets && options.apiSecrets.length > 0
      ? options.apiSecrets
      : undefined;

    this.queryRewrite = options.queryRewrite || (async (query) => query);
    this.subscriptionStore = options.subscriptionStore || new LocalSubscriptionStore();
    this.devServer = resolveDevMode(options.devServer);
    // `||`, not `??`: master's semantics, where an explicit `false` cannot disable auth
    // outside dev mode. server-core never passes this key, so the `!devServer` default
    // is reached either way - `??` would only loosen it for direct gateway embedders
    this.enforceSecurityChecks = options.enforceSecurityChecks || !this.devServer;
    this.extendContext = options.extendContext;

    this.checkAuthFn = this.createCheckAuthFn(options);
    this.checkAuthSystemFn = this.createCheckAuthSystemFn();
    this.contextToApiScopesFn = this.createContextToApiScopesFn(options);
    this.securityContextExtractor = this.createSecurityContextExtractor(options.jwt);
    this.requestLoggerMiddleware = options.requestLoggerMiddleware || this.requestLogger;
    this.contextRejectionMiddleware = options.contextRejectionMiddleware || (async (req, res, next) => next());
    this.wsContextAcceptor = options.wsContextAcceptor || (() => ({ accepted: true }));
    // eslint-disable-next-line @typescript-eslint/no-empty-function
    this.event = options.event || function dummyEvent() {};
    this.sqlServer = this.createSQLServerInstance({
      gatewayPort: options.gatewayPort,
      devServer: this.devServer,
    });
  }

  public getSQLServer(): SQLServer {
    return this.sqlServer;
  }

  protected createSQLServerInstance(options: SQLServerConstructorOptions): SQLServer {
    return new SQLServer(this, {
      gatewayPort: options.gatewayPort,
      devServer: options.devServer,
    });
  }

  public initApp(app: ExpressApplication) {
    const userMiddlewares: RequestHandler[] = [
      this.checkAuth,
      this.requestContextMiddleware,
      this.contextRejectionMiddleware,
      this.logNetworkUsage,
      this.requestLoggerMiddleware
    ];

    /** **************************************************************
     * No scope                                              *
     *************************************************************** */

    // @todo Should we pass requestLoggerMiddleware?

    const guestMiddlewares = [];

    app.get('/readyz', guestMiddlewares, cachedHandler(this.readiness));
    app.get('/livez', guestMiddlewares, cachedHandler(this.liveness));

    /** **************************************************************
     * graphql scope                                                 *
     *************************************************************** */

    app.use(
      `${this.basePath}/graphql`,
      userMiddlewares,
      userAsyncHandler(async (req, res) => {
        await this.assertApiScope(
          'graphql',
          req?.context?.securityContext
        );

        const compilerApi = await this.getCompilerApi(req.context);

        // Built from the caller's visibility-patched meta so introspection doesn't list members
        // their access policies hide. The compiler id carries the visibility mask, so callers
        // with the same visible members share a schema.
        const { cubes, compilerId } = await compilerApi.metaConfig(req.context, {
          requestId: req.context.requestId,
          includeCompilerId: true,
        });
        let schema = compilerApi.getGraphQLSchema(compilerId);
        if (!schema) {
          schema = makeSchema(cubes);
          compilerApi.setGraphQLSchema(compilerId, schema);
        }
        return graphqlHTTP({
          schema,
          context: {
            req,
            res,
            apiGateway: this
          },
          graphiql: this.devServer
            ? { headerEditorEnabled: true }
            : false,
          extensions: () => (res as any).extensions || {},
        })(req, res);
      })
    );

    /** **************************************************************
     * data scope                                                    *
     *************************************************************** */

    app.get(`${this.basePath}/v1/load`, userMiddlewares, userAsyncHandler(async (req: any, res) => {
      await this.load({
        query: req.query.query,
        context: req.context,
        res: this.resToResultFn(res),
        queryType: req.query.queryType,
        cacheMode: req.query.cache,
      });
    }));

    const jsonParser = bodyParser.json({ limit: getEnv('maxRequestSize') });
    app.post(`${this.basePath}/v1/load`, jsonParser, userMiddlewares, userAsyncHandler(async (req, res) => {
      await this.load({
        query: req.body.query,
        context: req.context,
        res: this.resToResultFn(res),
        queryType: req.body.queryType,
        cacheMode: req.body.cache,
      });
    }));

    app.get(`${this.basePath}/v1/subscribe`, userMiddlewares, userAsyncHandler(async (req: any, res) => {
      await this.load({
        query: req.query.query,
        context: req.context,
        res: this.resToResultFn(res),
        queryType: req.query.queryType,
        cacheMode: req.query.cache,
      });
    }));

    app.post(`${this.basePath}/v1/subscribe`, jsonParser, userMiddlewares, userAsyncHandler(async (req: any, res) => {
      await this.load({
        query: req.body.query,
        context: req.context,
        res: this.resToResultFn(res),
        queryType: req.body.queryType,
        cacheMode: req.body.cache,
      });
    }));

    app.get(`${this.basePath}/v1/sql`, userMiddlewares, userAsyncHandler(async (req: any, res) => {
      // TODO parse req.query with zod/joi/...

      if (req.query.format === 'sql') {
        await this.sql4sql({
          query: req.query.query,
          disablePostProcessing: req.query.disable_post_processing === 'true',
          context: req.context,
          res: this.resToResultFn(res)
        });
        return;
      }

      await this.sql({
        query: req.query.query,
        context: req.context,
        res: this.resToResultFn(res)
      });
    }));

    app.post(`${this.basePath}/v1/sql`, jsonParser, userMiddlewares, userAsyncHandler(async (req, res) => {
      // TODO parse req.body with zod/joi/...

      if (req.body.format === 'sql') {
        await this.sql4sql({
          query: req.body.query,
          disablePostProcessing: req.body.disable_post_processing,
          context: req.context,
          res: this.resToResultFn(res)
        });
        return;
      }

      await this.sql({
        query: req.body.query,
        context: req.context,
        res: this.resToResultFn(res)
      });
    }));

    // Guarded by `sql`, as `/v1/sql` is, and `meta`: asserted in the handler
    app.get(`${this.basePath}/v1/sql-filters`, userMiddlewares, userAsyncHandler(async (req: any, res) => {
      await this.getSqlFilters({
        query: req.query.query,
        context: req.context,
        res: this.resToResultFn(res)
      });
    }));

    app.post(`${this.basePath}/v1/sql-filters`, jsonParser, userMiddlewares, userAsyncHandler(async (req, res) => {
      await this.modifySqlFilters({
        query: req.body.query,
        add: req.body.add,
        set: req.body.set,
        delete: req.body.delete,
        replace: req.body.replace,
        context: req.context,
        res: this.resToResultFn(res)
      });
    }));

    app.get(`${this.basePath}/v1/dry-run`, userMiddlewares, userAsyncHandler(async (req: any, res) => {
      await this.dryRun({
        query: req.query.query,
        context: req.context,
        res: this.resToResultFn(res)
      });
    }));

    app.post(`${this.basePath}/v1/dry-run`, jsonParser, userMiddlewares, userAsyncHandler(async (req, res) => {
      await this.dryRun({
        query: req.body.query,
        context: req.context,
        res: this.resToResultFn(res)
      });
    }));

    app.post(`${this.basePath}/v1/convert-query`, jsonParser, userMiddlewares, userAsyncHandler(async (req, res) => {
      await this.convertQuery({
        payload: req.body,
        context: req.context,
        res: this.resToResultFn(res)
      });
    }));

    app.delete(`${this.basePath}/v1/running-query/:requestId`, userMiddlewares, userAsyncHandler(async (req: any, res) => {
      await this.cancelQuery({
        requestId: req.params.requestId,
        context: req.context,
        res: this.resToResultFn(res),
      });
    }));

    /** **************************************************************
     * meta scope                                                    *
     *************************************************************** */

    app.get(
      `${this.basePath}/v1/meta`,
      userMiddlewares,
      userAsyncHandler(async (req, res) => {
        const onlyViews = req.query.onlyViews === 'true';
        if ('extended' in req.query) {
          await this.metaExtended({
            context: req.context,
            res: this.resToResultFn(res),
            onlyViews,
          });
        } else {
          await this.meta({
            context: req.context,
            res: this.resToResultFn(res),
            onlyViews,
          });
        }
      })
    );

    // Named for GraphQL but guarded by `meta`: it only reads the data model
    // metadata to translate a query string, and executes nothing.
    app.post(`${this.basePath}/v1/graphql-to-json`, jsonParser, userMiddlewares, userAsyncHandler(async (req: any, res) => {
      await this.assertApiScope(
        'meta',
        req?.context?.securityContext
      );

      const { query, variables } = req.body;
      const compilerApi = await this.getCompilerApi(req.context);

      const metaConfig = await compilerApi.metaConfig(req.context, {
        requestId: req.context.requestId,
      });

      try {
        const jsonQuery = getJsonQueryFromGraphQLQuery(query, metaConfig, variables);
        res.json({ jsonQuery });
      } catch (e: any) {
        const stack = this.devServer ? e.stack : undefined;
        this.logger('GraphQL to JSON error', {
          error: (stack || e).toString(),
        });
        res.json({ jsonQuery: null });
      }
    }));

    app.post(
      `${this.basePath}/v1/cubesql`,
      userMiddlewares,
      userAsyncHandler(async (req, res) => {
        const { query } = req.body;

        const requestStarted = new Date();

        res.setHeader('Content-Type', 'application/json');
        res.setHeader('Transfer-Encoding', 'chunked');

        try {
          await this.assertApiScope('data', req.context?.securityContext);

          const { error, value: body } = cubeSqlRequestSchema.validate(req.body);
          if (error) {
            throw new UserError(`Invalid query format: ${error.message || error.toString()}`);
          }

          await this.sqlServer.execSql(body.query, res, req.context?.securityContext, body.cache, body.timezone, body.throwContinueWait, req.context?.requestId, body.responseFormat, body.params);
        } catch (e: any) {
          const { headersSent } = res;
          if (!headersSent) {
            // Quickfix for https://github.com/cube-js/cube/issues/10450,
            // Right now, it's too complicated to fix the issue correctly, because
            // native side control stream, without understanding that it's Express.response
            res.removeHeader('Transfer-Encoding');
          }

          this.handleError({
            e,
            query: {
              sql: query,
            },
            redactedQuery: this.redactedSqlForLog(query),
            context: req.context,
            // Rows are already streamed: end the stream with an error line, as the native side does
            res: headersSent ? (message) => {
              if (!res.writableEnded) {
                res.end(`${JSON.stringify(message)}\n`);
              }
            } : this.resToResultFn(res),
            requestStarted
          });
        }
      })
    );

    app.post(
      `${this.basePath}/v1/cubesql/params`,
      userMiddlewares,
      userAsyncHandler(async (req, res) => {
        const requestStarted = new Date();

        try {
          // The scopes running the query needs; planning reads the data model as `meta`
          await this.assertApiScope('data', req.context?.securityContext);
          await this.assertApiScope('meta', req.context?.securityContext);

          const { error, value: body } = cubeSqlParamsRequestSchema.validate(req.body);
          if (error) {
            throw new UserError(`Invalid query format: ${error.message || error.toString()}`);
          }

          const result = await this.sqlServer.describeSqlParams(body.query, req.context?.securityContext);
          if ('error' in result) {
            throw new UserError(result.error);
          }
          res.json({ params: result.params });
        } catch (e: any) {
          this.handleError({
            e,
            query: {
              sql: req.body?.query,
            },
            redactedQuery: this.redactedSqlForLog(req.body?.query),
            context: req.context,
            res: this.resToResultFn(res),
            requestStarted
          });
        }
      })
    );

    // Used by Rollup Designer
    app.post(
      `${this.basePath}/v1/pre-aggregations/can-use`,
      userMiddlewares,
      userAsyncHandler(async (req, res) => {
        await this.assertApiScope(
          'meta',
          req?.context?.securityContext
        );

        const { transformedQuery, references } = req.body;
        const compilerApi = await this.getCompilerApi(req.context as RequestContext);
        const canUsePreAggregationForTransformedQuery = compilerApi.canUsePreAggregationForTransformedQuery(
          transformedQuery,
          references,
        );

        res.json({ canUsePreAggregationForTransformedQuery });
      })
    );

    /** **************************************************************
     * jobs scope                                                    *
     *************************************************************** */

    app.post(
      `${this.basePath}/v1/pre-aggregations/jobs`,
      userMiddlewares,
      userAsyncHandler(this.preAggregationsJobs.bind(this)),
    );

    /** **************************************************************
     * Private API (no scopes)                                       *
     *************************************************************** */

    if (this.playgroundAuthSecret) {
      const systemMiddlewares: RequestHandler[] = [
        this.checkAuthSystemMiddleware,
        this.checkDevTokenScopeMiddleware,
        this.requestContextMiddleware,
        this.contextRejectionMiddleware,
        this.requestLoggerMiddleware
      ];

      app.get('/cubejs-system/v1/context', systemMiddlewares, this.createSystemContextHandler(this.basePath));

      app.get('/cubejs-system/v1/pre-aggregations', systemMiddlewares, systemAsyncHandler(async (req, res) => {
        await this.getPreAggregations({
          cacheOnly: !!req.query.cacheOnly,
          metaOnly: !!req.query.metaOnly,
          context: req.context,
          res: this.resToResultFn(res)
        });
      }));

      app.get('/cubejs-system/v1/pre-aggregations/security-contexts', systemMiddlewares, systemAsyncHandler(async (req, res) => {
        const contexts = this.scheduledRefreshContexts ? await this.scheduledRefreshContexts() : [];
        this.resToResultFn(res)({
          securityContexts: contexts
            .map(ctx => ctx && (ctx.securityContext || ctx.authInfo))
            .filter(ctx => ctx)
        });
      }));

      app.get('/cubejs-system/v1/pre-aggregations/timezones', systemMiddlewares, systemAsyncHandler(async (req, res) => {
        this.resToResultFn(res)({
          timezones: this.scheduledRefreshTimeZones ? await this.scheduledRefreshTimeZones(req.context) : []
        });
      }));

      app.post('/cubejs-system/v1/pre-aggregations/partitions', jsonParser, systemMiddlewares, systemAsyncHandler(async (req, res) => {
        await this.getPreAggregationPartitions({
          query: req.body.query,
          context: req.context,
          res: this.resToResultFn(res)
        });
      }));

      app.post('/cubejs-system/v1/pre-aggregations/preview', jsonParser, systemMiddlewares, systemAsyncHandler(async (req, res) => {
        await this.getPreAggregationPreview({
          query: req.body.query,
          context: req.context,
          res: this.resToResultFn(res)
        });
      }));

      app.post('/cubejs-system/v1/pre-aggregations/build', jsonParser, systemMiddlewares, systemAsyncHandler(async (req, res) => {
        await this.buildPreAggregations({
          query: req.body.query,
          context: req.context,
          res: this.resToResultFn(res)
        });
      }));

      app.post('/cubejs-system/v1/pre-aggregations/queue', jsonParser, systemMiddlewares, systemAsyncHandler(async (req, res) => {
        await this.getPreAggregationsInQueue({
          context: req.context,
          res: this.resToResultFn(res)
        });
      }));

      app.post('/cubejs-system/v1/pre-aggregations/cancel', jsonParser, systemMiddlewares, systemAsyncHandler(async (req, res) => {
        await this.cancelPreAggregationsFromQueue({
          query: req.body.query,
          context: req.context,
          res: this.resToResultFn(res)
        });
      }));
    }

    if (getEnv('nativeApiGateway')) {
      this.enableNativeApiGateway(app);
    }

    app.use(this.handleErrorMiddleware);
  }

  protected enableNativeApiGateway(app: ExpressApplication) {
    const proxyMiddleware = createProxyMiddleware<Request, Response>({
      target: `http://127.0.0.1:${this.sqlServer.getNativeGatewayPort()}/v2`,
      changeOrigin: true,
    });

    app.use(
      `${this.basePath}/v2`,
      proxyMiddleware as any
    );
  }

  public initSubscriptionServer(sendMessage: WebSocketSendMessageFn) {
    return new SubscriptionServer(this, sendMessage, this.subscriptionStore, this.wsContextAcceptor);
  }

  protected duration(requestStarted) {
    return requestStarted && (new Date().getTime() - requestStarted.getTime());
  }

  private filterVisibleItemsInMeta(context: RequestContext, cubes: any[]) {
    const isDevMode = this.devServer;
    function visibilityFilter(item) {
      return isDevMode || context.signedWithPlaygroundAuthSecret || item.isVisible;
    }

    return cubes
      .map((cube) => ({
        config: {
          ...cube.config,
          measures: cube.config.measures?.filter(visibilityFilter),
          dimensions: cube.config.dimensions?.filter(visibilityFilter),
          segments: cube.config.segments?.filter(visibilityFilter),
        },
      })).filter(cube => cube.config.measures?.length || cube.config.dimensions?.length || cube.config.segments?.length);
  }

  /**
   * Recursively filters a (possibly nested) view group so that only visible
   * views are exposed. A view group is dropped (returns null) when neither it
   * nor any of its nested groups contains a visible view, preventing leaks of
   * restricted view names.
   */
  private filterVisibleViewGroup(group: any, visibleCubeNames: Set<string>): any | null {
    const views = (group.views || []).filter((v: string) => visibleCubeNames.has(v));
    const includes = (group.includes || [])
      .map((include: any) => {
        if (typeof include === 'string') {
          return visibleCubeNames.has(include) ? include : null;
        }
        return this.filterVisibleViewGroup(include, visibleCubeNames);
      })
      .filter((include: any) => include !== null);

    if (views.length === 0 && includes.length === 0) {
      return null;
    }

    // Explicit projection (rather than spreading `group`) so internal fields
    // added to the compiled view group in the future don't leak into the meta
    // response by accident.
    return {
      name: group.name,
      title: group.title,
      description: group.description,
      views,
      includes,
    };
  }

  public async meta({ context, res, includeCompilerId, onlyCompilerId, onlyViews }: {
    context: RequestContext,
    res: MetaResponseResultFn,
    includeCompilerId?: boolean,
    onlyCompilerId?: boolean,
    onlyViews?: boolean,
  }) {
    const requestStarted = new Date();

    try {
      await this.assertApiScope('meta', context.securityContext);
      const compilerApi = await this.getCompilerApi(context);
      const metaConfig = await compilerApi.metaConfig(context, {
        requestId: context.requestId,
        includeCompilerId: includeCompilerId || onlyCompilerId,
        includeViewGroups: true,
      });
      if (onlyCompilerId) {
        const response: { cubes: any[], viewGroups?: any[], compilerId?: string } = {
          cubes: [],
          compilerId: metaConfig.compilerId
        };
        res(response);
        return;
      }
      const cubesConfig = onlyViews
        ? metaConfig.cubes.filter((c: any) => c.config?.type === 'view')
        : metaConfig.cubes;
      const cubes = this.filterVisibleItemsInMeta(context, cubesConfig).map(cube => cube.config);
      const visibleCubeNames = new Set(cubes.map(c => c.name));
      const viewGroups = (metaConfig.viewGroups || [])
        .map(group => this.filterVisibleViewGroup(group, visibleCubeNames))
        .filter(group => group !== null);
      const response: { cubes: any[], viewGroups?: any[], compilerId?: string } = { cubes };
      if (viewGroups.length > 0) {
        response.viewGroups = viewGroups;
      }
      if (includeCompilerId) {
        response.compilerId = metaConfig.compilerId;
      }
      res(response);
    } catch (e: any) {
      this.handleError({
        e,
        context,
        // @ts-ignore
        res,
        requestStarted,
      });
    }
  }

  public async metaExtended({ context, res, onlyViews }: {
    context: ExtendedRequestContext,
    res: ResponseResultFn,
    onlyViews?: boolean,
  }) {
    const requestStarted = new Date();

    try {
      await this.assertApiScope('meta', context.securityContext);
      const compilerApi = await this.getCompilerApi(context);
      const metaConfigExtended = await compilerApi.metaConfigExtended(context, {
        requestId: context.requestId,
      });
      const { metaConfig, cubeDefinitions } = metaConfigExtended;

      const filteredMetaConfig = onlyViews
        ? metaConfig.filter((c: any) => c.config?.type === 'view')
        : metaConfig;
      const cubes = this.filterVisibleItemsInMeta(context, filteredMetaConfig)
        .map((meta) => meta.config)
        .map((cube) => ({
          ...transformCube(cube, cubeDefinitions),
          measures: cube.measures?.map((measure) => ({
            ...transformMeasure(measure, cubeDefinitions),
          })),
          dimensions: cube.dimensions?.map((dimension) => ({
            ...transformDimension(dimension, cubeDefinitions),
          })),
          segments: cube.segments?.map((segment) => ({
            ...transformSegment(segment, cubeDefinitions),
          })),
          joins: transformJoins(cubeDefinitions[cube.name]?.joins),
          preAggregations: transformPreAggregations(cubeDefinitions[cube.name]?.preAggregations),
        }));

      await res({ cubes });
    } catch (e: any) {
      this.handleError({
        e,
        context,
        res,
        requestStarted,
      });
    }
  }

  public async getPreAggregations({ cacheOnly, metaOnly, context, res }: { cacheOnly?: boolean, metaOnly?: boolean, context: RequestContext, res: ResponseResultFn }) {
    const requestStarted = new Date();

    try {
      const compilerApi = await this.getCompilerApi(context);
      const preAggregations = await compilerApi.preAggregations();

      const refreshTimezones = this.scheduledRefreshTimeZones ? await this.scheduledRefreshTimeZones(context) : [];
      const preAggregationsWithRefreshSql = await this.refreshScheduler()
        .preAggregationsWithRefreshSql(
          context,
          normalizeQueryPreAggregations(
            {
              timezones: refreshTimezones.length > 0 ? refreshTimezones : undefined,
              preAggregations: preAggregations.map(p => ({
                id: p.id,
                cacheOnly,
                metaOnly
              }))
            },
          )
        );

      res({ preAggregations: preAggregationsWithRefreshSql });
    } catch (e: any) {
      this.handleError({
        e, context, res, requestStarted
      });
    }
  }

  public async getPreAggregationPartitions(
    { query, context, res }: { query: any, context: RequestContext, res: ResponseResultFn }
  ) {
    const requestStarted = new Date();

    try {
      const refreshTimezones = this.scheduledRefreshTimeZones ? await this.scheduledRefreshTimeZones(context) : [];
      query = normalizeQueryPreAggregations(
        this.parseQueryParam(query),
        { timezones: refreshTimezones.length > 0 ? refreshTimezones : undefined }
      );
      const orchestratorApi = await this.getAdapterApi(context);
      const compilerApi = await this.getCompilerApi(context);

      const preAggregationPartitions = await this.refreshScheduler()
        .preAggregationPartitions(
          context,
          query
        );

      const preAggregationPartitionsWithoutError = preAggregationPartitions.filter(p => !p?.errors?.length);

      const versionEntriesResult = preAggregationPartitions &&
        await orchestratorApi.getPreAggregationVersionEntries(
          context,
          preAggregationPartitionsWithoutError,
          compilerApi.preAggregationsSchema
        );

      const checkExpand = (path: string | RegExp) => !query.expand ||
        (path instanceof RegExp
          ? query.expand.some((p: string) => path.test(p))
          : query.expand.includes(path));

      // Which table each partition's refresh groups serve
      const refreshGroupPartitions = !checkExpand('partitions.refreshGroupSnapshots') ? [] : preAggregationPartitionsWithoutError
        .flatMap(({ partitions }) => partitions)
        .filter(partition => partition?.refreshGroups?.length && versionEntriesResult?.structureVersionsByTableName[partition.tableName]);
      const refreshGroupStatuses = new Map(refreshGroupPartitions.length ? R.zip(
        refreshGroupPartitions,
        await orchestratorApi.getRefreshGroupPartitionStatuses(refreshGroupPartitions.map(partition => ({
          refreshGroups: partition.refreshGroups,
          partitionTableName: partition.tableName,
          structureVersion: versionEntriesResult.structureVersionsByTableName[partition.tableName],
          versionEntries: versionEntriesResult.versionEntriesByTableName[partition.tableName] || [],
          timezone: partition.timezone,
          preAggregationsSchema: partition.sourcePreAggregationsSchema || partition.preAggregationsSchema,
        }))),
      ) : []);

      const mergePartitionsAndVersionEntries = () => ({ errors, preAggregation, partitions, invalidateKeyQueries, timezones }) => ({
        errors,
        invalidateKeyQueries,
        preAggregation,
        timezones,
        partitions: partitions.map(partition => ({
          ...(checkExpand('partitions.details') ? partition : {}),
          ...(checkExpand('partitions.meta') ? {
            dataSource: partition.dataSource,
            preAggregationId: partition.preAggregationId,
            tableName: partition.tableName,
            type: partition.type,
          } : {}),
          ...(checkExpand('partitions.versions') ? {
            versionEntries: versionEntriesResult?.versionEntriesByTableName[partition?.tableName] || [],
            structureVersion: versionEntriesResult?.structureVersionsByTableName[partition?.tableName] || [],
          } : {}),
          ...(checkExpand('partitions.refreshGroupSnapshots') && refreshGroupStatuses.has(partition) ? {
            refreshGroupSnapshots: refreshGroupStatuses.get(partition),
          } : {}),
        })),
      });

      await res({
        preAggregationPartitions: preAggregationPartitions.map(mergePartitionsAndVersionEntries())
      });
    } catch (e: any) {
      this.handleError({
        e, context, res, requestStarted
      });
    }
  }

  public async getPreAggregationPreview(
    { query, context, res }: { query: any, context: RequestContext, res: ResponseResultFn }
  ) {
    const requestStarted = new Date();

    try {
      query = normalizeQueryPreAggregationPreview(this.parseQueryParam(query));
      const { preAggregationId, versionEntry, timezone } = query;

      const orchestratorApi = await this.getAdapterApi(context);

      const preAggregationPartitions = await this.refreshScheduler()
        .preAggregationPartitions(
          context,
          {
            timezones: [timezone],
            preAggregations: [{ id: preAggregationId }]
          }
        );
      const { partitions } = (preAggregationPartitions?.[0] || {});
      const preAggregationPartition = partitions?.find(p => p?.tableName === versionEntry.table_name);

      await res({
        preview: preAggregationPartition && await orchestratorApi.getPreAggregationPreview(
          context,
          preAggregationPartition
        )
      });
    } catch (e: any) {
      this.handleError({
        e, context, res, requestStarted
      });
    }
  }

  public async buildPreAggregations(
    { query, context, res }: { query: any, context: RequestContext, res: ResponseResultFn }
  ) {
    const requestStarted = new Date();

    try {
      query = normalizeQueryPreAggregations(this.parseQueryParam(query));
      const result = await this.refreshScheduler()
        .buildPreAggregations(
          context,
          query
        );

      await res({ result });
    } catch (e: any) {
      this.handleError({
        e, context, res, requestStarted
      });
    }
  }

  /**
   * Entry point for the `/cubejs-system/v1/pre-aggregations/jobs` endpoint.
   * Post object example:
   * ```
   * {
   *   "action": "post",
   *   "selector": {
   *     "contexts": [
   *       {"securityContext": {"tenant": "t1"}},
   *       {"securityContext": {"tenant": "t2"}}
   *     ],
   *     "timezones": ["UTC"],
   *     "dataSources": ["default"],
   *     "cubes": ["Events"],
   *     "preAggregations": ["Events.TemporaryData"]
   *   }
   * }
   * // `"force": false` in the selector builds only partitions without their
   * // target version; `"dryRun": true` builds nothing and answers with each
   * // partition's status (`done`, `outdated` or `missing_partition`).
   * // or
   * {
   *   "action": "get",
   *   "tokens": [
   *     "ec1232ea3356f04f8be313fecf3deb4d",
   *     "48b75d5c466fa579c936dc451f498f69",
   *     "76509837091396dc204abb1016c48e75",
   *     "52264769f81f6ff62062a93d6f6fbdb2"
   *   ]
   * }
   * // or
   * {
   *   "action": "get",
   *   "resType": "object",
   *   "tokens": [
   *     "ec1232ea3356f04f8be313fecf3deb4d",
   *     "48b75d5c466fa579c936dc451f498f69",
   *     "76509837091396dc204abb1016c48e75",
   *     "52264769f81f6ff62062a93d6f6fbdb2"
   *   ]
   * }
   * ```
   */
  private async preAggregationsJobs(req: Request, res: ExpressResponse) {
    const response = this.resToResultFn(res);
    const requestStarted = new Date();
    const context = <RequestContext>req.context;
    const query = <PreAggsJobsRequest>req.body;
    let result;

    try {
      await this.assertApiScope('jobs', req?.context?.securityContext);

      if (!query || Object.keys(query).length === 0) {
        throw new UserError('No job description provided');
      }

      const { error, value } = preAggsJobsRequestSchema.validate(query);
      if (error) {
        throw new UserError(`Invalid Job query format: ${error.message || error.toString()}`);
      }

      switch (query.action) {
        case 'post':
          result = await this.preAggregationsJobsPOST(
            req,
            context,
            <PreAggsSelector>value.selector
          );
          if (result.length === 0) {
            throw new UserError(
              'A user\'s selector doesn\'t match any of the ' +
              'pre-aggregations defined in the data model.'
            );
          }
          break;
        case 'get':
          result = await this.preAggregationsJobsGET(
            req,
            context,
            <string[]>query.tokens,
            query.resType,
          );
          break;
        default:
          throw new Error(`The '${query.action}' action type doesn't supported.`);
      }
      this.event(`pre_aggregations_jobs_${query.action}`, {
        source: req.header('source') || 'unknown',
      });
      response(result, { status: 200 });
    } catch (e: any) {
      this.handleError({ e, context, query, res: response, requestStarted });
    }
  }

  /**
   * Post pre-aggregations build jobs entry point.
   */
  private async preAggregationsJobsPOST(
    req: Request,
    context: RequestContext,
    selector: PreAggsSelector,
  ): Promise<string[] | PreAggJobDryRunItem[]> {
    let jobs: (string | PreAggJobDryRunItem)[] = [];

    // There might be a few contexts but dateRange if present is still the same
    // so let's normalize it only once.
    // It's expected that selector.dateRange is provided in local time (without timezone)
    // At the same time it is ok to get timestamps with `Z` (in UTC).
    if (selector.dateRange) {
      const start = parseUtcIntoLocalDate([{ val: selector.dateRange[0] }], 'UTC');
      const end = parseUtcIntoLocalDate([{ val: selector.dateRange[1] }], 'UTC');
      if (!start || !end) {
        throw new UserError(`Cannot parse selector date range ${selector.dateRange}`);
      }
      selector.dateRange = [start, end];
    }

    const promise = Promise.all(
      selector.contexts.map(async (config) => {
        const ctx = await this.preAggregationsJobContext(req, config.securityContext, context.requestId);
        const _jobs = await this.postPreAggregationsBuildJobs(
          ctx,
          selector,
          { securityContext: config.securityContext },
        );
        return _jobs;
      })
    );
    const resolve = await promise;
    resolve.forEach((_jobs) => {
      jobs = jobs.concat(_jobs);
    });

    return <string[] | PreAggJobDryRunItem[]>jobs;
  }

  /**
   * Runs extendContext for the job's own security context; the caller's extensions are dropped.
   * Each job gets its own request object, as contextByReq sets req.securityContext.
   */
  protected async preAggregationsJobContext(
    req: Request,
    securityContext: any,
    requestId: string,
  ): Promise<RequestContext> {
    return this.contextByReq(Object.create(req), securityContext, requestId);
  }

  /**
   * Add pre-aggregations build job. Returns added jobs ids, or on a dry run
   * each partition's version status.
   */
  private async postPreAggregationsBuildJobs(
    context: RequestContext,
    selector: PreAggsSelector,
    jobContext: PreAggJob['context'],
  ): Promise<string[] | PreAggJobDryRunItem[]> {
    const compiler = await this.getCompilerApi(context);
    const { timezones, dateRange } = selector;
    const preaggs = await compiler.preAggregations({
      dataSources: selector.dataSources,
      cubes: selector.cubes,
      preAggregationIds: selector.preAggregations,
    });
    if (preaggs.length === 0) {
      return [];
    } else {
      const queryingOptions = {
        metadata: undefined,
        timezones,
        dateRange,
        preAggregations: preaggs.map(p => ({
          id: p.id,
          cacheOnly: false,
          partitions: undefined, // string[]
        })),
        forceBuildPreAggregations: selector.force ?? true,
        throwErrors: false,
      };

      if (selector.dryRun) {
        const jobs = await this
          .refreshScheduler()
          .getBuildJobsStatus(context, queryingOptions, jobContext);
        const refreshGroups = await this.refreshGroupsOfJobs(context, jobs);

        return jobs.map((job, i) => ({
          table: job.target,
          status: <PreAggJobDryRunItem['status']>job.status,
          selector: {
            cubes: [job.preagg.split('.')[0]],
            preAggregations: [job.preagg],
            contexts: [job.context],
            timezones: [job.timezone],
            dataSources: [job.dataSource],
          },
          ...(refreshGroups[i] ? { refreshGroupSnapshots: refreshGroups[i] } : {}),
        }));
      }

      return this
        .refreshScheduler()
        .postBuildJobs(context, queryingOptions, jobContext);
    }
  }

  /**
   * Get pre-aggregations build jobs entry point.
   */
  private async preAggregationsJobsGET(
    req: Request,
    context: RequestContext,
    tokens: string[],
    resType = 'array',
  ): Promise<PreAggJobStatusResponse> {
    const jobs: { job: PreAggJob | null, token: string }[] = await this
      .refreshScheduler()
      .getCachedBuildJobs(context, tokens);

    // A selector context posts one job per partition, so many tokens share a
    // security context: extend each distinct one once per request.
    const jobContexts = new Map<string, Promise<RequestContext>>();
    const jobContext = (securityContext: any): Promise<RequestContext> => {
      const key = JSON.stringify(securityContext);
      let ctx = jobContexts.get(key);
      if (!ctx) {
        ctx = this.preAggregationsJobContext(req, securityContext, context.requestId);
        jobContexts.set(key, ctx);
      }
      return ctx;
    };

    // Jobs this request found done, rather than read back as such: a job turns done in the poll
    // that finds it so, which records its groups, however the client polls the rest
    const doneJobs: { ctx: RequestContext, job: PreAggJob }[] = [];

    const response: PreAggJobStatusItem[] = await Promise.all(
      jobs.map(async ({ job, token }): Promise<PreAggJobStatusItem> => {
        if (!job) {
          return {
            token,
            status: 'not_found',
          };
        }

        const ctx = await jobContext(job.context.securityContext);
        const orchestrator = await this.getAdapterApi(ctx);
        const compiler = await this.getCompilerApi(ctx);
        // TODO(1.8): drop the fallback, no job posted by 1.7 can still be in the cache.
        const dataSource = job.dataSource || (await compiler.preAggregations())
          .find(pa => pa.id === job.preagg)?.dataSource;
        const selector: PreAggsSelector = {
          cubes: [job.preagg.split('.')[0]],
          preAggregations: [job.preagg],
          contexts: [job.context],
          timezones: [job.timezone],
          dataSources: [dataSource],
        };
        if (
          job.status.indexOf('done') === 0 ||
          job.status.indexOf('failure') === 0
        ) {
          // returning from the cache
          return {
            token,
            table: job.target,
            status: job.status,
            selector,
          };
        } else {
          // checking the queue
          const status = await this.getPreAggJobQueueStatus(
            orchestrator,
            job,
            dataSource,
          );
          if (status) {
            // returning queued status
            return {
              token,
              table: job.target,
              status,
              selector,
            };
          } else {
            // checking and fetching result status
            const s = await this.getPreAggJobResultStatus(
              ctx.requestId,
              orchestrator,
              compiler,
              job,
              dataSource,
              token,
            );
            if (s === 'done') {
              doneJobs.push({ ctx, job });
            }

            return {
              token,
              table: job.target,
              status: s,
              selector,
            };
          }
        }
      })
    );

    // What the refresh groups of each job's partition serve, read once per security context
    const jobsByContext = new Map<string, { ctx: Promise<RequestContext>, items: { item: PreAggJobStatusItem, job: PreAggJob }[] }>();
    jobs.forEach(({ job }, i) => {
      if (job && 'table' in response[i]) {
        const key = JSON.stringify(job.context.securityContext);
        const entry = jobsByContext.get(key) || { ctx: jobContext(job.context.securityContext), items: [] };
        entry.items.push({ item: response[i], job });
        jobsByContext.set(key, entry);
      }
    });
    await Promise.all([...jobsByContext.values()].map(async ({ ctx, items }) => {
      const refreshGroups = await this.refreshGroupsOfJobs(await ctx, items.map(({ job }) => job));
      items.forEach(({ item }, i) => {
        if (refreshGroups[i] && 'table' in item) {
          item.refreshGroupSnapshots = refreshGroups[i];
        }
      });
    }));

    if (doneJobs.length) {
      // Not awaited: it doesn't change the statuses, and checking a whole group takes a while
      this.updateRefreshGroupsOfJobs(doneJobs);
    }

    if (resType === 'object') {
      return response.reduce(
        (prev, current) => ({
          [current.token]: { ...current, token: undefined },
          ...prev
        }),
        {}
      );
    }

    return response;
  }

  /**
   * What the refresh groups of each job's partition serve; undefined for a pre-aggregation in no
   * group. Jobs of one security context.
   */
  protected async refreshGroupsOfJobs(
    ctx: RequestContext,
    jobs: Pick<PreAggJob, 'refreshGroups' | 'refreshGroupsSchema' | 'table' | 'structure' | 'timezone'>[],
  ): Promise<(RefreshGroupPartitionStatus | undefined)[]> {
    const grouped = jobs.map((job, i) => ({ job, i }))
      .filter(({ job }) => job.refreshGroups?.length && job.refreshGroupsSchema);
    if (!grouped.length) {
      return jobs.map(() => undefined);
    }

    const orchestrator = await this.getAdapterApi(ctx);
    const statuses = await orchestrator.getRefreshGroupPartitionStatuses(grouped.map(({ job }) => ({
      refreshGroups: job.refreshGroups!,
      partitionTableName: job.table,
      structureVersion: job.structure,
      timezone: job.timezone,
      preAggregationsSchema: job.refreshGroupsSchema!,
    })));
    const result: (RefreshGroupPartitionStatus | undefined)[] = jobs.map(() => undefined);
    grouped.forEach(({ i }, n) => {
      result[i] = statuses[n];
    });
    return result;
  }

  /**
   * Records the tables of the refresh groups of finished jobs' pre-aggregations, as a refresh
   * worker does after each pass: a deployment can build them through jobs alone. Logs errors.
   */
  protected async updateRefreshGroupsOfJobs(doneJobs: { ctx: RequestContext, job: PreAggJob }[]) {
    const byContext = new Map<string, { ctx: RequestContext, jobs: PreAggJob[] }>();

    for (const { ctx, job } of doneJobs) {
      const key = JSON.stringify(job.context.securityContext);
      byContext.set(key, { ctx, jobs: (byContext.get(key)?.jobs || []).concat([job]) });
    }

    await Promise.all([...byContext.values()].map(async ({ ctx, jobs }) => {
      try {
        const compiler = await this.getCompilerApi(ctx);
        const refreshGroupById = new Map((await compiler.preAggregations())
          .filter(p => p.preAggregation.refreshGroup)
          .map(p => [p.id, ([] as string[]).concat(p.preAggregation.refreshGroup)]));
        const grouped = jobs.filter(job => refreshGroupById.has(job.preagg));
        if (grouped.length) {
          await this.refreshScheduler().updateRefreshGroupSnapshotsAfterJobs(
            ctx,
            R.uniq(grouped.map(job => job.timezone)),
            R.uniq(grouped.flatMap(job => refreshGroupById.get(job.preagg)!)),
          );
        }
      } catch (e: any) {
        this.log({
          type: 'Refresh Group Snapshot Error',
          error: e.stack || e.toString(),
        }, ctx);
      }
    }));
  }

  /**
   * Returns PreAggJob status if it still in queue, false otherwise.
   */
  private async getPreAggJobQueueStatus(
    orchestrator: any,
    job: PreAggJob,
    dataSource?: string,
  ): Promise<false | string> {
    let inQueue = false;
    let status: string = 'n/a';
    const queuedList = await orchestrator.getPreAggregationQueueStates(dataSource);
    queuedList.forEach((item) => {
      if (
        item.queryHandler &&
        item.queryHandler === 'query' &&
        item.query &&
        item.query.requestId === job.request &&
        item.query.newVersionEntry.table_name === job.table &&
        item.query.newVersionEntry.structure_version === job.structure &&
        item.query.newVersionEntry.content_version === job.content &&
        item.query.newVersionEntry.last_updated_at === job.updated
      ) {
        inQueue = true;
        switch (<string>item.status[0]) {
          case 'toProcess':
            status = 'scheduled';
            break;
          case 'active':
            status = 'processing';
            break;
          default:
            status = <string>item.status[0];
            break;
        }
      }
    });
    return inQueue ? status : false;
  }

  /**
   * Returns PreAggJob execution status.
   */
  private async getPreAggJobResultStatus(
    requestId: string,
    orchestrator: any,
    compiler: any,
    job: PreAggJob,
    dataSource: string | undefined,
    token: string,
  ): Promise<string> {
    const preaggs = await compiler.preAggregations();
    const preagg = preaggs.find(pa => pa.id === job.preagg);
    if (preagg) {
      // The target names the schema of its table, which for an external pre-aggregation
      // is Cube Store's. Table names have no dots, schema names may
      const schemaEnd = job.target.lastIndexOf('.');
      const [, status]: [boolean, string] =
        await orchestrator.isPartitionExist(
          requestId,
          preagg.preAggregation.external,
          dataSource,
          schemaEnd > 0 ? job.target.substring(0, schemaEnd) : compiler.preAggregationsSchema,
          job.target,
          job.key,
          token,
        );

      return status;
    }

    return 'pre_agg_not_found';
  }

  public async getPreAggregationsInQueue(
    { context, res }: { context: RequestContext, res: ResponseResultFn }
  ) {
    const requestStarted = new Date();

    try {
      const orchestratorApi = await this.getAdapterApi(context);
      await res({
        result: await orchestratorApi.getPreAggregationQueueStates()
      });
    } catch (e: any) {
      this.handleError({
        e, context, res, requestStarted
      });
    }
  }

  public async cancelPreAggregationsFromQueue(
    { query, context, res }: { query: any, context: RequestContext, res: ResponseResultFn }
  ) {
    const requestStarted = new Date();

    try {
      const { queryKeys, dataSource } = normalizeQueryCancelPreAggregations(this.parseQueryParam(query));
      const orchestratorApi = await this.getAdapterApi(context);
      await res({
        result: await orchestratorApi.cancelPreAggregationQueriesFromQueue(queryKeys, dataSource)
      });
    } catch (e: any) {
      this.handleError({
        e, context, res, requestStarted
      });
    }
  }

  public async cancelQuery(
    { requestId, context, res }: { requestId: string, context: RequestContext, res: ResponseResultFn }
  ) {
    const requestStarted = new Date();

    try {
      const orchestratorApi = await this.getAdapterApi(context);
      const cancelled = await orchestratorApi.cancelQueryByRequestId(requestId);
      await res({
        result: cancelled
      });
    } catch (e: any) {
      this.handleError({
        e, context, res, requestStarted
      });
    }
  }

  /**
   * Convert incoming query parameter (JSON fetched from the HTTP) to
   * an array of query type and array of normalized queries.
   */
  protected async getNormalizedQueries(
    inputQuery: Record<string, any> | Record<string, any>[],
    context: RequestContext,
    persistent = false,
    memberExpressions: boolean = false,
    cacheMode?: CacheMode,
  ): Promise<[QueryType, NormalizedQuery[], NormalizedQuery[]]> {
    let query = this.parseQueryParam(inputQuery);

    let queryType: QueryType = QueryTypeEnum.REGULAR_QUERY;
    if (!Array.isArray(query)) {
      query = this.compareDateRangeTransformer(query);
      if (Array.isArray(query)) {
        queryType = QueryTypeEnum.COMPARE_DATE_RANGE_QUERY;
      }
    } else {
      queryType = QueryTypeEnum.BLENDING_QUERY;
    }

    const queries: Query[] = Array.isArray(query) ? query : [query];

    const queryRewriteId = uuidv4();
    this.log({
      type: 'Query Rewrite',
      queryRewriteId,
      query
    }, context);

    const startTime = new Date().getTime();
    const compilerApi = await this.getCompilerApi(context);
    // The data model is read only for queries it takes to tell their paths apart
    let resolver: ReturnType<ApiGateway['memberPathResolver']> | undefined;
    const normalize = async (q: Query, allowMemberExpressions: boolean) => {
      const resolve = this.hasLongMemberPaths(q)
        ? await (resolver ??= this.memberPathResolver(context, compilerApi))
        : undefined;
      return this.checkMemberPaths(
        normalizeQuery(q, persistent, cacheMode, this.granularitySplitter(resolve), allowMemberExpressions),
        resolve
      );
    };

    const queryNormalizationResult: Array<{
      normalizedQuery: NormalizedQuery,
      hasExpressionsInQuery: boolean
    }> = await Promise.all(queries.map(async (currentQuery) => {
      const hasExpressionsInQuery = this.hasExpressionsInQuery(currentQuery);

      if (hasExpressionsInQuery && !memberExpressions) {
        throw new UserError('Expressions are not allowed in this context');
      }

      if ((currentQuery as any).maskedMembers) {
        throw new UserError('maskedMembers cannot be provided in the query');
      }

      if ((currentQuery as any).subQueryFilters) {
        throw new UserError('subQueryFilters cannot be provided in the query');
      }

      let normalizedQuery = await normalize(currentQuery, memberExpressions);
      if (hasExpressionsInQuery) {
        normalizedQuery = this.parseMemberExpressionsInQuery(normalizedQuery);
      }

      return {
        normalizedQuery,
        hasExpressionsInQuery
      };
    }));

    let normalizedQueries: NormalizedQuery[] = await Promise.all(
      queryNormalizationResult.map(
        async ({ normalizedQuery, hasExpressionsInQuery }) => {
          let evaluatedQuery: Query | NormalizedQuery = normalizedQuery;

          if (hasExpressionsInQuery) {
            // We need to parse/eval all member expressions early as applyRowLevelSecurity
            // needs to access the full SQL query in order to evaluate rules
            evaluatedQuery = this.evalMemberExpressionsInQuery(normalizedQuery);
          }

          // First apply cube/view level security policies
          const { query: queryWithRlsFilters, denied } = await compilerApi.applyRowLevelSecurity(
            normalizedQuery,
            evaluatedQuery,
            context
          );
          // Then apply user-supplied queryRewrite
          let rewrittenQuery = !denied ? await this.queryRewrite(
            queryWithRlsFilters,
            context
          ) : queryWithRlsFilters;

          if (!rewrittenQuery || typeof rewrittenQuery !== 'object') {
            throw new UserError(
              `queryRewrite must return the query, but it returned ${rewrittenQuery === null ? 'null' : typeof rewrittenQuery}`
            );
          }

          // `queryRewrite` may return a new query object without the cache mode, or one it
          // returns for every request: a copy keeps this request's cache mode out of the next one
          rewrittenQuery = { ...rewrittenQuery, cacheMode: rewrittenQuery.cacheMode ?? normalizedQuery.cacheMode };
          rewrittenQuery.maskedMembers = queryWithRlsFilters.maskedMembers;
          // Policy filters name members by path, so these hold no member expressions to parse
          rewrittenQuery.subQueryFilters = queryWithRlsFilters.subQueryFilters;

          // applyRowLevelSecurity may add new filters which may contain raw member expressions
          // if that's the case, we should run an extra pass of parsing here to make sure
          // nothing breaks down the road
          if (hasExpressionsInQuery || this.hasExpressionsInQuery(rewrittenQuery)) {
            rewrittenQuery = this.parseMemberExpressionsInQuery(rewrittenQuery);
            rewrittenQuery = this.evalMemberExpressionsInQuery(rewrittenQuery);
          }

          // Row-level security and `queryRewrite` may add member expressions to any query
          return normalize(rewrittenQuery, true);
        }
      )
    );

    this.log({
      type: 'Query Rewrite completed',
      queryRewriteId,
      normalizedQueries: normalizedQueries.map(q => this.sanitizeQueryForLogging(q)),
      duration: Date.now() - startTime,
      query
    }, context);

    normalizedQueries = normalizedQueries.map(q => remapToQueryAdapterFormat(q));

    if (normalizedQueries.some((currentQuery) => !currentQuery)) {
      throw new Error('queryTransformer returned null query. Please check your queryTransformer implementation');
    }

    if (queryType === QueryTypeEnum.BLENDING_QUERY) {
      const queryGranularity = getQueryGranularity(normalizedQueries);

      if (queryGranularity.length > 1) {
        throw new UserError('Data blending query granularities must match');
      }
      if (queryGranularity.length === 0) {
        throw new UserError('Data blending query without granularity is not supported');
      }
    }

    return [queryType, normalizedQueries, queryNormalizationResult.map((it) => remapToQueryAdapterFormat(it.normalizedQuery))];
  }

  protected async sql4sql({
    query,
    disablePostProcessing,
    context,
    res,
  }: { query: string, disablePostProcessing: boolean } & BaseRequest) {
    try {
      await this.assertApiScope('sql', context.securityContext);

      const result = await this.sqlServer.sql4sql(query, disablePostProcessing, context.securityContext);

      await res({ sql: result });
    } catch (e: any) {
      this.handleError({
        e,
        context,
        query,
        res,
      });
    }
  }

  /**
   * An in-band `{ status: 'error' }` is a 400; `in_band_or_thrown` in the
   * native layer decides which failures are in-band.
   */
  protected async resSqlFilters(
    result: SqlFiltersResponse,
    res: ResponseResultFn,
    { query, context, requestStarted }: { query: string, context: any, requestStarted: Date },
  ) {
    if (result.status === 'error') {
      this.log({
        type: 'UserError',
        query: { sql: query },
        redactedQuery: this.redactedSqlForLog(query),
        error: result.error,
        duration: this.duration(requestStarted),
      }, context);
      await res({ ...result, requestId: this.exposedRequestId(context) }, { status: 400 });
      return;
    }

    await res(result);
  }

  protected async getSqlFilters({
    query,
    context,
    res,
  }: { query: string } & BaseRequest) {
    const requestStarted = new Date();

    try {
      await this.assertApiScope('sql', context.securityContext);
      // Planning reads the data model, which the native layer asks for as `meta`
      await this.assertApiScope('meta', context.securityContext);

      if (typeof query !== 'string' || !query.trim()) {
        throw new UserError('query parameter must be a non-empty string');
      }

      const result = await this.sqlServer.getSqlFilters(query, context.securityContext);

      await this.resSqlFilters(result, res, { query, context, requestStarted });
    } catch (e: any) {
      this.handleError({
        e,
        context,
        query: { sql: query },
        redactedQuery: this.redactedSqlForLog(query),
        res,
        requestStarted,
      });
    }
  }

  /**
   * Rewrites the filters of a SQL API query with exactly one of `add`, `set`,
   * `delete` or `replace`. The semantics live in cubesql's `sql_filters` and are
   * documented in `docs-mintlify/scripts/core-data-extra.yaml`.
   */
  protected async modifySqlFilters({
    query,
    add,
    set,
    delete: deleteFilters,
    replace,
    context,
    res,
  }: { query: string, add?: unknown, set?: unknown, delete?: unknown, replace?: unknown } & BaseRequest) {
    const requestStarted = new Date();

    try {
      await this.assertApiScope('sql', context.securityContext);
      // Planning reads the data model, which the native layer asks for as `meta`
      await this.assertApiScope('meta', context.securityContext);

      if (typeof query !== 'string' || !query.trim()) {
        throw new UserError('query parameter must be a non-empty string');
      }

      const singleListOps = {
        add: (filters: SqlFilterItem[]) => this.sqlServer.addSqlFilters(query, filters, context.securityContext),
        set: (filters: SqlFilterItem[]) => this.sqlServer.setSqlFilters(query, filters, context.securityContext),
        delete: (filters: SqlFilterItem[]) => this.sqlServer.deleteSqlFilters(query, filters, context.securityContext),
      };
      const operands: Record<keyof typeof singleListOps, unknown> = { add, set, delete: deleteFilters };

      // A client may send its unused operations as null
      const isRequested = (op: unknown) => op !== undefined && op !== null;
      const requestedOps = [...Object.values(operands), replace].filter(isRequested);
      if (requestedOps.length !== 1) {
        throw new UserError('Exactly one of add, set, delete or replace parameters is required');
      }

      const name = (Object.keys(singleListOps) as (keyof typeof singleListOps)[])
        .find((op) => isRequested(operands[op]));

      let result: SqlFiltersResponse;

      if (name) {
        result = await singleListOps[name](assertSqlFilterArray(operands[name], name));
      } else {
        const { old: oldFilters, new: newFilters } = replace as Record<string, unknown>;
        result = await this.sqlServer.replaceSqlFilters(
          query,
          assertSqlFilterArray(oldFilters, 'replace.old'),
          assertSqlFilterArray(newFilters, 'replace.new'),
          context.securityContext,
        );
      }

      await this.resSqlFilters(result, res, { query, context, requestStarted });
    } catch (e: any) {
      this.handleError({
        e,
        context,
        query: { sql: query },
        redactedQuery: this.redactedSqlForLog(query),
        res,
        requestStarted,
      });
    }
  }

  public async sql({
    query,
    context,
    res,
    memberToAlias,
    exportAnnotatedSql,
    memberExpressions,
    expressionParams,
    disableExternalPreAggregations,
    disableLimitEnforcing,
  }: QueryRequest) {
    const requestStarted = new Date();

    try {
      await this.assertApiScope('sql', context.securityContext);

      const [queryType, normalizedQueries] =
        await this.getNormalizedQueries(query, context, disableLimitEnforcing, memberExpressions);

      const sqlQueries = await Promise.all<any>(
        normalizedQueries.map(async (normalizedQuery) => (await this.getCompilerApi(context)).getSql(
          this.coerceForSqlQuery({ ...normalizedQuery, memberToAlias, expressionParams, disableExternalPreAggregations }, context),
          {
            includeDebugInfo: this.devServer || context.signedWithPlaygroundAuthSecret,
            exportAnnotatedSql,
            includeTransformedQuery: true,
          }
        ))
      );

      const toQuery = (sqlQuery) => ({
        ...sqlQuery,
        order: R.fromPairs(sqlQuery.order.map(({ id: key, desc }) => [key, desc ? 'desc' : 'asc']))
      });

      await res(queryType === QueryTypeEnum.REGULAR_QUERY ?
        { sql: toQuery(sqlQueries[0]), dataSource: sqlQueries[0].dataSource } :
        sqlQueries.map((sqlQuery) => ({ sql: toQuery(sqlQuery), dataSource: sqlQuery.dataSource })));
    } catch (e: any) {
      this.handleError({
        e, context, query, res, requestStarted
      });
    }
  }

  /**
   * Resolves member paths through the data model's joins, so a path through a
   * join alias can be told apart from a time dimension with a granularity.
   */
  protected async memberPathResolver(context: RequestContext, compilerApi?: any) {
    const api = compilerApi ?? await this.getCompilerApi(context);
    if (typeof api?.getCompilers !== 'function') {
      return undefined;
    }
    const { cubeEvaluator } = await api.getCompilers({ requestId: context.requestId });
    if (typeof cubeEvaluator?.resolveMemberPath !== 'function') {
      return undefined;
    }
    return (path: string) => cubeEvaluator.resolveMemberPath(path);
  }

  /**
   * The member paths a query names, in its raw or normalized form. Only
   * `order` may name a time dimension with a granularity.
   */
  private memberPaths(query: Query | NormalizedQuery): { members: unknown[], order: unknown[] } {
    const filterMembers = (filters: any[] = []): unknown[] => filters.flatMap(
      f => (f.and || f.or ? filterMembers(f.and || f.or) : [f.member ?? f.dimension])
    );
    const { order } = query as { order?: unknown };
    const orderMembers = Array.isArray(order)
      ? order.map(o => (Array.isArray(o) ? o[0] : o?.id))
      : Object.keys(order || {});
    return {
      members: [
        ...(query.measures || []),
        ...(query.dimensions || []),
        ...(query.segments || []),
        ...(query.timeDimensions || []).map(td => td.dimension),
        ...filterMembers(query.filters),
      ].filter(m => !isSerializedMemberExpression(m)),
      order: orderMembers,
    };
  }

  /**
   * Whether the query names a member by a path longer than `cube.member`,
   * which takes the data model to read.
   */
  protected hasLongMemberPaths(query: Query | NormalizedQuery): boolean {
    const { members, order } = this.memberPaths(query);
    return [...members, ...order].some(path => typeof path === 'string' && path.split('.').length > 2);
  }

  /**
   * A member path is a cube or a cube instance reached through join aliases,
   * and a member; other join paths are not part of the query format.
   */
  protected checkMemberPaths(query: NormalizedQuery, resolve?: (path: string) => any): NormalizedQuery {
    if (!resolve) {
      return query;
    }

    const { members, order } = this.memberPaths(query);

    for (const path of [...members, ...order]) {
      const resolved = typeof path === 'string' ? resolve(path) : null;
      const memberPath = resolved && `${resolved.instancePath}.${resolved.member}`;
      if (resolved && resolved.fullPath !== memberPath) {
        throw new UserError(`'${path}' goes through joins that are not join aliases. Query it as '${memberPath}'`);
      }
      if (resolved?.granularity && members.includes(path)) {
        throw new UserError(`'${path}' names the '${resolved.granularity}' granularity of '${resolved.fullPath}'. Only dimensions and order can name a granularity; filter on '${resolved.fullPath}' instead`);
      }
    }
    return query;
  }

  protected granularitySplitter(resolve?: (path: string) => any) {
    return resolve && ((path: string) => {
      const resolved = resolve(path);
      if (!resolved) {
        return undefined;
      }
      return resolved.granularity ? { dimension: resolved.fullPath, granularity: resolved.granularity } : null;
    });
  }

  protected memberTarget(resolve?: (path: string) => any) {
    return resolve && ((path: string) => {
      const resolved = resolve(path);
      return resolved?.aliased ? resolved.targetPath : undefined;
    });
  }

  private hasExpressionsInQuery(query: Query): boolean {
    const arraysToCheck = [
      query.measures,
      query.dimensions,
      query.segments,
      (query.subqueryJoins ?? []).map(join => join.on),
    ];

    return arraysToCheck.some(array => array?.some(isSerializedMemberExpression));
  }

  protected parseMemberExpressionsInQuery<T extends Query>(query: T): T {
    return {
      ...query,
      measures: (query.measures || []).map(m => (typeof m === 'string' ? this.parseMemberExpression(m) : m)),
      dimensions: (query.dimensions || []).map(m => (typeof m === 'string' ? this.parseMemberExpression(m) : m)),
      segments: (query.segments || []).map(m => (typeof m === 'string' ? this.parseMemberExpression(m) : m)),
      subqueryJoins: (query.subqueryJoins ?? []).map(join => (typeof join.on === 'string' ? {
        ...join,
        on: this.parseMemberExpression(join.on),
      } : join)),
    };
  }

  private parseMemberExpression(memberExpression: string): string | ParsedMemberExpression {
    if (isSerializedMemberExpression(memberExpression)) {
      const obj = parseInputMemberExpression(JSON.parse(memberExpression));
      let expression: ParsedMemberExpression['expression'];
      switch (obj.expr.type) {
        case 'SqlFunction':
          expression = [
            ...obj.expr.cubeParams,
            `return \`${obj.expr.sql}\``,
          ];
          break;
        case 'PatchMeasure':
          expression = {
            type: 'PatchMeasure',
            sourceMeasure: obj.expr.sourceMeasure,
            replaceAggregationType: obj.expr.replaceAggregationType,
            addFilters: obj.expr.addFilters.map(filter => [
              ...filter.cubeParams,
              `return \`${filter.sql}\``,
            ]),
          };
          break;
        default:
          assertNever(obj.expr);
      }

      const groupingSet = obj.groupingSet ? {
        groupType: obj.groupingSet.groupType,
        id: obj.groupingSet.id,
        subId: obj.groupingSet.subId ? obj.groupingSet.subId : undefined
      } : undefined;

      return {
        cubeName: obj.cubeName,
        name: obj.alias,
        expressionName: obj.alias,
        expression,
        definition: memberExpression,
        groupingSet,
      };
    } else {
      return memberExpression;
    }
  }

  private evalMemberExpressionsInQuery(query: Query): Query {
    return {
      ...query,
      measures: (query.measures || []).map(m => (typeof m !== 'string' ? this.evalMemberExpression(m as ParsedMemberExpression) : m)),
      dimensions: (query.dimensions || []).map(m => (typeof m !== 'string' ? this.evalMemberExpression(m as ParsedMemberExpression) : m)),
      segments: (query.segments || []).map(m => (typeof m !== 'string' ? this.evalMemberExpression(m as ParsedMemberExpression) : m)),
      subqueryJoins: (query.subqueryJoins ?? []).map(join => (typeof join.on !== 'string' ? {
        ...join,
        on: this.evalMemberExpression(join.on as ParsedMemberExpression)
      } : join)),
    };
  }

  private evalMemberExpression(memberExpression: MemberExpression | ParsedMemberExpression): MemberExpression | ParsedMemberExpression {
    if (typeof memberExpression.expression === 'function') {
      return memberExpression;
    }

    if (Array.isArray(memberExpression.expression)) {
      // The only guard before eval: string-form and object-form members both land here.
      assertSafeCompiledMemberExpression(memberExpression.expression);
      return {
        ...memberExpression,
        expression: Function.constructor.apply(null, memberExpression.expression),
      };
    }

    if (memberExpression.expression.type === 'PatchMeasure') {
      return {
        ...memberExpression,
        expression: {
          ...memberExpression.expression,
          addFilters: memberExpression.expression.addFilters.map(filter => {
            assertSafeCompiledMemberExpression(filter);
            return {
              sql: Function.constructor.apply(null, filter),
            };
          }),
        }
      };
    }

    throw new Error(`Unexpected member expression to evaluate: ${memberExpression}`);
  }

  /**
   * Which of `queries` a Cube Store pre-aggregation would serve, in order: cubesql asks
   * before it renders SQL for Cube Store. Matching only, with the normalization `sql` gets.
   */
  public async preAggregationMatch({ queries, context, res }: {
    queries: Query[],
    context: RequestContext,
    res: ResponseResultFn,
  }) {
    const requestStarted = new Date();

    try {
      await this.assertApiScope('sql', context.securityContext);

      const compilerApi = await this.getCompilerApi(context);
      const matches = await Promise.all(queries.map(async (query) => {
        const [, normalizedQueries] = await this.getNormalizedQueries(query, context, true, true);
        const results = await Promise.all(normalizedQueries.map(async (normalizedQuery) => {
          const sqlQuery = await compilerApi.getSql(
            this.coerceForSqlQuery({ ...normalizedQuery, disableExternalPreAggregations: false }, context),
            { preAggregationsOnly: true },
          );
          // A lambda rollup unioned with source data loads fresh rows with the filters of
          // one cube query, which the pushed-down SQL does not have in general. Neither can
          // it run one cube query on the source when it reads outside a rollup's build range.
          return Boolean(sqlQuery.external) &&
            !(sqlQuery.preAggregations || []).some((p: any) => p.unionWithSourceData || p.fallbackToSourceOutsideBuildRange);
        }));
        return results.every(Boolean);
      }));

      await res({ matches });
    } catch (e: any) {
      this.handleError({
        e, context, query: queries, res, requestStarted
      });
    }
  }

  public async sqlGenerators({ context, res }: { context: RequestContext, res: ResponseResultFn }) {
    const requestStarted = new Date();

    try {
      const compilerApi = await this.getCompilerApi(context);
      const query = {
        requestId: context.requestId,
      };
      const memberToDataSource: Record<string, string> = await compilerApi.memberToDataSource(query);

      const dataSources = new Set(Object.values(memberToDataSource));
      const compilers = await compilerApi.getCompilers({ requestId: context.requestId });
      const dataSourceToSqlGenerator = (await Promise.all(
        [...dataSources].map(async dataSource => {
          const sqlGenerator = await compilerApi.createQueryByDataSource(compilers, query, dataSource);
          if (!sqlGenerator) {
            throw new Error(`Can't find dialect for '${dataSource}' data source`);
          }

          return { [dataSource]: sqlGenerator };
        })
      )).reduce((a, b) => ({ ...a, ...b }), {});

      // Cube Store is not a data source of the model, but SQL pushed down over a rollup
      // is rendered in its dialect, so it needs templates of its own. cubesql plans such
      // SQL only for scans whose members fit a rollup, so the rollups' members go along
      const anySqlGenerator: any = Object.values(dataSourceToSqlGenerator)[0];
      const externalPreAggregationMembers = getEnv('sqlPushDownPreAggregations') ?
        await compilerApi.externalPreAggregationMembers() :
        [];
      const externalSqlGenerator = anySqlGenerator?.externalQueryClass && externalPreAggregationMembers.length > 0 ?
        anySqlGenerator.externalQuery() :
        undefined;

      await res({
        memberToDataSource,
        dataSourceToSqlGenerator,
        externalSqlGenerator,
        externalPreAggregationMembers,
      });
    } catch (e: any) {
      this.handleError({
        e, context, res, requestStarted
      });
    }
  }

  protected createSecurityContextExtractor(options?: JWTOptions): SecurityContextExtractorFn {
    if (options?.claimsNamespace) {
      return (ctx: Readonly<RequestContext>) => {
        if (typeof ctx.securityContext === 'object' && ctx.securityContext !== null) {
          if (<string>options.claimsNamespace in ctx.securityContext) {
            return ctx.securityContext[<string>options.claimsNamespace];
          }
        }

        return {};
      };
    }

    let checkAuthDeprecationShown: boolean = false;

    return (ctx: Readonly<RequestContext>) => {
      let securityContext: any = {};

      if (typeof ctx.securityContext === 'object' && ctx.securityContext !== null) {
        if (ctx.securityContext.u) {
          if (!checkAuthDeprecationShown) {
            this.logger('JWT U Property Deprecation', {
              warning: (
                'Storing security context in the u property within the payload is now deprecated, please migrate: ' +
                'https://github.com/cube-js/cube.js/blob/master/DEPRECATION.md#authinfo'
              )
            });

            checkAuthDeprecationShown = true;
          }

          securityContext = {
            ...ctx.securityContext,
            ...ctx.securityContext.u,
          };

          delete securityContext.u;
        } else {
          securityContext = ctx.securityContext;
        }
      }

      return securityContext;
    };
  }

  protected coerceForSqlQuery(query, context: Readonly<RequestContext>) {
    return {
      ...query,
      timeDimensions: query.timeDimensions || [],
      contextSymbols: {
        securityContext: this.securityContextExtractor(context),
      },
      requestId: context.requestId
    };
  }

  protected async convertQuery({ payload, context, res }: QueryConvertRequest) {
    try {
      await this.assertApiScope('sql', context.securityContext);

      if (payload.input !== 'sql') {
        throw new Error(`Unexpected input parameter value '${payload.input}'`);
      }

      if (payload.output !== 'rest') {
        throw new Error(`Unexpected output parameter value '${payload.output}'`);
      }

      if (typeof payload.query !== 'string' || !payload.query.trim()) {
        throw new Error('query parameter must be a non-empty string');
      }

      const result = await this.sqlServer.rest4sql(payload.query, context.securityContext);

      await res(result);
    } catch (e: any) {
      this.handleError({
        e,
        context,
        query: payload,
        res,
      });
    }
  }

  protected async dryRun({ query, context, res }: QueryRequest) {
    const requestStarted = new Date();

    try {
      await this.assertApiScope('data', context.securityContext);

      const [queryType, _, normalizedQueries] = await this.getNormalizedQueries(query, context, undefined, undefined);

      const sqlQueries = await Promise.all<any>(
        normalizedQueries.map(async (normalizedQuery) => (await this.getCompilerApi(context)).getSql(
          this.coerceForSqlQuery(normalizedQuery, context),
          {
            includeDebugInfo: this.devServer || context.signedWithPlaygroundAuthSecret,
            includeTransformedQuery: true,
          }
        ))
      );

      await res({
        queryType,
        normalizedQueries,
        queryOrder: sqlQueries.map((sqlQuery) => R.fromPairs(
          sqlQuery.order.map(({ id: member, desc }) => [member, desc ? 'desc' : 'asc'])
        )),
        transformedQueries: sqlQueries.map((sqlQuery) => sqlQuery.canUseTransformedQuery),
        pivotQuery: getPivotQuery(queryType, normalizedQueries)
      });
    } catch (e: any) {
      this.handleError({
        e, context, query, res, requestStarted
      });
    }
  }

  /**
   * Returns an array of sqlQuery objects for specified normalized
   * queries.
   * @internal
   */
  private async getSqlQueriesInternal(
    context: RequestContext,
    normalizedQueries: (NormalizedQuery)[],
  ): Promise<Array<any>> {
    const sqlQueries = await Promise.all(
      normalizedQueries.map(
        async (normalizedQuery, index) => {
          const loadRequestSQLStarted = new Date();
          const sqlQueryRaw = await (await this.getCompilerApi(context))
            .getSql(
              this.coerceForSqlQuery(normalizedQuery, context),
              // Only the dev/Playground load response returns the transformed query.
              { includeTransformedQuery: this.devServer || !!context.signedWithPlaygroundAuthSecret }
            );
          const sqlQuery = this.sanitizeSqlQuery(sqlQueryRaw);

          this.log({
            type: 'Load Request SQL',
            duration: this.duration(loadRequestSQLStarted),
            query: this.sanitizeQueryForLogging(normalizedQueries[index]),
            sqlQuery
          }, context);

          return sqlQuery;
        }
      )
    );
    return sqlQueries;
  }

  private sanitizeSqlQuery(sqlQuery: any): any {
    if (sqlQuery.canUseTransformedQuery) {
      // Keep only granularityHierarchies related to the query time dimensions
      const tdArr = sqlQuery.canUseTransformedQuery.timeDimensions.map(([m, _g]) => m);
      if (tdArr.length > 0) {
        sqlQuery.canUseTransformedQuery.granularityHierarchies =
          Object.fromEntries(
            Object.entries(sqlQuery.canUseTransformedQuery.granularityHierarchies)
              .filter(
                ([key]) => tdArr.some((prefix: string) => key.startsWith(prefix))
              )
          );
      } else {
        sqlQuery.canUseTransformedQuery.granularityHierarchies = {};
      }
    }

    return sqlQuery;
  }

  private sanitizeQueryForLogging(query: NormalizedQuery): NormalizedQuery {
    const res: NormalizedQuery = { ...query };
    delete res.cacheMode;
    return res;
  }

  /**
   * Execute query and return adapter's result.
   * @internal
   */
  private async getSqlResponseInternal(
    context: RequestContext,
    normalizedQuery: NormalizedQuery,
    sqlQuery: any,
  ): Promise<ResultWrapper> {
    const queries: QueryBody[] = [{
      ...sqlQuery,
      query: sqlQuery.sql[0],
      values: sqlQuery.sql[1],
      cacheMode: normalizedQuery.cacheMode,
      requestId: context.requestId,
      context,
      persistent: false,
    }];
    if (normalizedQuery.total) {
      const normalizedTotal = structuredClone(normalizedQuery);
      normalizedTotal.totalQuery = true;

      delete normalizedTotal.order;

      normalizedTotal.limit = null;
      normalizedTotal.rowLimit = null;
      normalizedTotal.offset = null;

      const [totalQuery] = await this.getSqlQueriesInternal(
        context,
        [normalizedTotal],
      );
      queries.push({
        ...totalQuery,
        query: totalQuery.sql[0],
        values: totalQuery.sql[1],
        cacheMode: normalizedTotal.cacheMode,
        requestId: context.requestId,
        context
      });
    }
    const [response, total] = await Promise.all(
      queries.map(async (query) => {
        const res = await (await this.getAdapterApi(context))
          .executeQuery(query);
        return res;
      })
    );
    response.total = normalizedQuery.total
      ? Number(total.data[0][QueryAlias.TOTAL_COUNT])
      : undefined;
    // The total is a part of the result, so a total served stale because its query
    // was too slow makes the whole result slow
    response.slowQuery = Boolean(response.slowQuery || total?.slowQuery);

    return this.wrapAdapterQueryResultIfNeeded(response);
  }

  /**
   * Wraps the adapter's response in unified ResultWrapper if it comes from
   * a common driver (not a Cubestore's one, cause Cubestore Driver internally creates ResultWrapper)
   * @param res Adapter's response
   * @private
   */
  private wrapAdapterQueryResultIfNeeded(res: any): ResultWrapper {
    res.data = new ResultWrapper(res.data);

    return res;
  }

  /**
   * Prepare adapter's result and other transform parameters for a final
   * result object.
   * @internal
   */
  private prepareResultTransformData(
    context: RequestContext,
    queryType: QueryType,
    normalizedQuery: NormalizedQuery,
    sqlQuery: any,
    annotation: {
      measures: {
        [index: string]: unknown;
      };
      dimensions: {
        [index: string]: unknown;
      };
      segments: {
        [index: string]: unknown;
      };
      timeDimensions: {
        [index: string]: unknown;
      };
    },
    response: any,
    responseType?: ResultType,
  ): ResultWrapper {
    const resultWrapper = response.data;

    const transformDataParams = {
      aliasToMemberNameMap: sqlQuery.aliasNameToMember,
      annotation: {
        ...annotation.measures,
        ...annotation.dimensions,
        ...annotation.timeDimensions
      } as { [member: string]: ConfigItem },
      query: normalizedQuery,
      queryType,
      resType: responseType,
    };

    const resObj = {
      query: normalizedQuery,
      lastRefreshTime: response.lastRefreshTime?.toISOString(),
      // Identity of the pre-aggregations behind this result, so a client can
      // join it to the build it is waiting on. The dev-mode block below
      // replaces it with the unredacted object.
      usedPreAggregations: publicUsedPreAggregations(response.usedPreAggregations),
      ...(
        this.devServer ||
          context.signedWithPlaygroundAuthSecret
          ? {
            refreshKeyValues: response.refreshKeyValues,
            usedPreAggregations: nonEmptyUsedPreAggregations(response.usedPreAggregations),
            transformedQuery: sqlQuery.canUseTransformedQuery,
            requestId: context.requestId,
          }
          : null
      ),
      annotation,
      dataSource: response.dataSource,
      dbType: response.dbType,
      extDbType: response.extDbType,
      external: response.external,
      slowQuery: Boolean(response.slowQuery),
      total: normalizedQuery.total ? response.total : null,
    };

    resultWrapper.setTransformData(transformDataParams);
    resultWrapper.setRootResultObject(resObj);

    return resultWrapper;
  }

  /**
   * Returns stream object which will be used to stream results from
   * the data source if applicable, returns `null` otherwise.
   */
  public async stream(context: RequestContext, query: Query): Promise<null | {
    originalQuery: Query;
    normalizedQuery: NormalizedQuery;
    streamingQuery: unknown;
    stream: stream.Writable;
  }> {
    const requestStarted = new Date();

    try {
      this.log({ type: 'Load Request', query, streaming: true }, context);
      const [, normalizedQueries] = await this.getNormalizedQueries(query, context, true);
      const sqlQuery = (await this.getSqlQueriesInternal(
        context,
        normalizedQueries.map(q => ({ ...q, disableExternalPreAggregations: true }))
      ))[0];
      const q: QueryBody = {
        ...sqlQuery,
        query: sqlQuery.sql[0],
        values: sqlQuery.sql[1],
        cacheMode: 'stale-if-slow',
        requestId: context.requestId,
        context,
        persistent: true,
        forceNoCache: true,
      };
      const _stream = {
        originalQuery: query,
        normalizedQuery: normalizedQueries[0],
        streamingQuery: q,
        stream: await (await this.getAdapterApi(context)).streamQuery(q),
      };
      return _stream;
    } catch (err: any) {
      const e = err.message === 'Continue wait' ? { error: 'Continue wait' } : err;
      this.handleError({
        e,
        context,
        query,
        res: (errorObj) => {
          throw errorObj;
        },
        requestStarted
      });
      return null;
    }
  }

  /**
   * Data queries APIs (`/load`, `/subscribe`) entry point. Used by
   * `CubejsApi#load` and `CubejsApi#subscribe` methods to fetch the
   * data.
   */
  public async load(request: QueryRequest) {
    let query: Query | Query[] | undefined;
    const {
      context,
      res,
      apiType = 'rest',
      cacheMode,
      ...props
    } = request;
    const requestStarted = new Date();

    try {
      await this.assertApiScope('data', context.securityContext);

      query = this.parseQueryParam(request.query);
      let resType: ResultType = ResultType.DEFAULT;

      if (!Array.isArray(query) && query.responseFormat) {
        resType = query.responseFormat;
      }

      this.log({
        type: 'Load Request',
        apiType,
        query
      }, context);

      const [queryType, normalizedQueries] =
        await this.getNormalizedQueries(query, context, false, false, cacheMode);

      if (
        queryType !== QueryTypeEnum.REGULAR_QUERY &&
        props.queryType == null
      ) {
        throw new UserError(
          `'${queryType
          }' query type is not supported by the client.` +
          'Please update the client.'
        );
      }

      let metaConfigResult = await (await this
        .getCompilerApi(context)).metaConfig(request.context, {
        requestId: context.requestId
      });

      metaConfigResult = this.filterVisibleItemsInMeta(context, metaConfigResult);
      const memberTarget = this.memberTarget(
        normalizedQueries.some(q => this.hasLongMemberPaths(q)) ? await this.memberPathResolver(context) : undefined
      );

      const sqlQueries = await this.getSqlQueriesInternal(context, normalizedQueries);

      const results = await Promise.all(
        normalizedQueries.map(async (normalizedQuery, index) => {
          const response = await this.getSqlResponseInternal(
            context,
            normalizedQuery,
            sqlQueries[index],
          );

          const annotation = prepareAnnotation(
            metaConfigResult, normalizedQuery, memberTarget
          );

          return this.prepareResultTransformData(
            context,
            queryType,
            normalizedQuery,
            sqlQueries[index],
            annotation,
            response,
            resType,
          );
        })
      );

      // The orchestrator flags a result served stale because its query was too
      // slow on the response, never on the compiled SQL
      const slowQuery = results.some(r => r.getRootResultObject()[0].slowQuery);

      // A request may consist of several queries; the oldest refresh time
      // defines the freshness of the whole result
      const lastRefreshTimestamps = results
        .map((r: any) => r.getRootResultObject()[0].lastRefreshTime)
        .filter(Boolean)
        .map((t: string) => new Date(t).getTime());

      this.log(
        {
          type: 'Load Request Success',
          query,
          duration: this.duration(requestStarted),
          apiType,
          isPlayground: Boolean(
            context.signedWithPlaygroundAuthSecret
          ),
          queries: results.length,
          queriesWithPreAggregations:
            results.filter(
              (r: any) => Object.keys(r.getRootResultObject()[0].usedPreAggregations || {}).length
            ).length,
          // Have to omit because data could be processed natively
          // so it is not known at this point
          // queriesWithData:
          //   results.filter((r: any) => r.data?.length).length,
          dbType: results.map(r => r.getRootResultObject()[0].dbType),
          lastRefreshTime: lastRefreshTimestamps.length
            ? new Date(Math.min(...lastRefreshTimestamps)).toISOString()
            : undefined,
        },
        context,
      );

      if (props.queryType === 'multi') {
        // We prepare the final JSON result on the native side
        const resultMulti = new ResultMultiWrapper(results, { queryType, slowQuery });
        await res(resultMulti);
      } else {
        // We prepare the full final JSON result on the native side
        await res(results[0]);
      }
    } catch (e: any) {
      this.handleError({
        e, context, query, res, requestStarted
      });
    }
  }

  public async sqlApiLoad(request: SqlApiRequest) {
    let query: Query | Query[] | null = null;
    const {
      context,
      res,
      cacheMode,
    } = request;
    const requestStarted = new Date();

    try {
      await this.assertApiScope('data', context.securityContext);

      query = this.parseQueryParam(request.query);

      const [queryType, normalizedQueries] =
        await this.getNormalizedQueries(query, context, request.streaming, request.memberExpressions, cacheMode);

      const compilerApi = await this.getCompilerApi(context);
      let metaConfigResult = await compilerApi.metaConfig(request.context, {
        requestId: context.requestId
      });

      metaConfigResult = this.filterVisibleItemsInMeta(context, metaConfigResult);
      const memberTarget = this.memberTarget(
        normalizedQueries.some(q => this.hasLongMemberPaths(q)) ? await this.memberPathResolver(context) : undefined
      );

      // A pushed down `sqlQuery` is rendered in the dialect of the data source it runs
      // on, so its cube query can only read a Cube Store rollup when cubesql rendered the
      // SQL on top for Cube Store and says so with `external`
      const external = Boolean(request.sqlQuery && request.external);
      // Streamed queries run in the data source, so they can't read a Cube Store rollup
      const disableExternalPreAggregations = Boolean(request.streaming) || (Boolean(request.sqlQuery) && !external);
      const sqlQueries = await this
        .getSqlQueriesInternal(
          context,
          normalizedQueries.map(q => ({ ...q, disableExternalPreAggregations }))
        );

      let results: any[];

      const streamResponse = async (sqlQuery) => {
        const q: QueryBody = {
          ...sqlQuery,
          query: sqlQuery.query || sqlQuery.sql[0],
          values: sqlQuery.values || sqlQuery.sql[1],
          cacheMode: 'stale-if-slow',
          requestId: context.requestId,
          context,
          persistent: true,
          forceNoCache: true,
        };

        const adapterApi = await this.getAdapterApi(context);

        return {
          stream: await adapterApi.streamQuery(q),
        };
      };

      if (request.sqlQuery) {
        // The SQL is built over cube queries compiled apart, its subqueries' included: each
        // reports the watermark queries of the refresh groups whose params its SQL holds
        const watermarks = Object.assign({}, request.watermarks || {}, ...sqlQueries.map(q => q.watermarks || {}));
        // Only WATERMARKS renders a watermark param: one in the pushed-down SQL must come from
        // a cube query it is built over, or it could read any refresh group's watermark
        if ((request.sqlQuery[1] || []).some(param => {
          const groupId = watermarkParamGroup(param);
          return groupId !== undefined && !Object.prototype.hasOwnProperty.call(watermarks, groupId);
        })) {
          throw new UserError('The SQL query holds a watermark param no cube query renders');
        }
        // The SQL can be built over several cube queries, and `sqlQueries[0]` describes
        // one of them: the rollups the others read come along with the request
        const preAggregations = mergePreAggregationDescriptions(
          sqlQueries[0].preAggregations,
          request.preAggregations,
        );
        const finalQuery: QueryBody = {
          query: request.sqlQuery[0],
          values: request.sqlQuery[1],
          cacheMode: request.cacheMode,
          requestId: context.requestId,
          context,
          ...sqlQueries[0],
          // The version of one cube query without rollups, not of the SQL built over it: a
          // rollup that falls back fails the SQL outside its build range rather than miss rows
          sourceFallbackQuery: undefined,
          sourceFallbackError: preAggregations.some(p => p.fallbackToSourceOutsideBuildRange)
            ? 'the SQL API can\'t run pushed-down SQL on the data source'
            : undefined,
          // TODO Can we just pass through data? Ensure hidden members can't be queried
          aliasNameToMember: null,
          ...(external ? { external: true } : {}),
          preAggregations,
          // ...and so do the watermarks of the refresh groups the others read
          watermarks,
          // One request's cube queries, its subqueries' included, share its time zone and schema
          watermarkScope: sqlQueries.find(q => q.watermarkScope)?.watermarkScope || request.watermarkScope,
        };

        if (request.streaming) {
          results = [await streamResponse(finalQuery)];
        } else {
          const adapterApi = await this.getAdapterApi(context);
          const response = await adapterApi.executeQuery(finalQuery);

          const annotation = prepareAnnotation(
            metaConfigResult, normalizedQueries[0], memberTarget
          );

          // TODO Can we just pass through data? Ensure hidden members can't be queried
          results = [{
            /**
             * I am still working on improving cpu/memory performance of moving results from ResultWrapper
             * into RecordBatch on a rust side. Right now, it's slower then doing transpose and JSON serialize on JS side +
             * deserializing on Rust.
             *
             * Right now, it's a temporary solution, which means it will probably outlive us all.
             *
             * TODO(ovr): You must finish it, move to ResultWrapper after optimizing it.
             */
            data: rowsToColumnar(response.data),
            annotation,
            // Freshness metadata has to travel with the pushed-down result too,
            // otherwise the SQL API reports "unknown" for every query cubesql
            // hands over as pre-generated SQL.
            lastRefreshTime: response.lastRefreshTime?.toISOString(),
            // Same reason as `lastRefreshTime` above: the pre-aggregation
            // identity has to travel with the pushed-down result too, or a
            // cubesql query that goes through pre-generated SQL can never tell
            // the client which pre-aggregation it read.
            //
            // Always the redacted projection, with no dev mode override unlike
            // `prepareResultTransformData`: this branch serves the SQL API,
            // which is not a Playground path, and its result object carries
            // none of the other dev-only fields either.
            usedPreAggregations: publicUsedPreAggregations(response.usedPreAggregations),
            external: response.external,
          }];
        }

        await res(request.streaming ? results[0] : { results });
      } else {
        results = await Promise.all(
          normalizedQueries.map(async (normalizedQuery, index) => {
            const annotation = prepareAnnotation(
              metaConfigResult, normalizedQuery, memberTarget
            );

            if (request.streaming) {
              return streamResponse(sqlQueries[index]);
            }

            const response = await this.getSqlResponseInternal(
              context,
              normalizedQuery,
              sqlQueries[index],
            );

            return this.prepareResultTransformData(
              context,
              queryType,
              normalizedQuery,
              sqlQueries[index],
              annotation,
              response,
              ResultType.COLUMNAR,
            );
          })
        );

        if (request.streaming) {
          await res(results[0]);
        } else {
          // We prepare the final json result on native side
          const resultArray = new ResultArrayWrapper(results);
          await res(resultArray);
        }
      }
    } catch (e: any) {
      this.handleError({
        e, context, query, res, requestStarted
      });
    }
  }

  public async subscribe({
    subscribe, subscriptionState, ...request
  }: QueryRequest & {
    subscribe?: (state: { resultHash?: string }) => Promise<void>,
    subscriptionState: () => Promise<{ resultHash?: string } | undefined | null>,
  }) {
    const { query, context, res } = request;
    const requestStarted = new Date();

    try {
      this.log({
        type: 'Subscribe',
        query
      }, context);

      let result: any = null;
      let error: any = null;

      if (!subscribe) {
        await this.load(request);
        return;
      }

      // TODO subscribe to refreshKeys instead of constantly firing load
      await this.load({
        ...request,
        res: (message, opts) => {
          if (!Array.isArray(message) && 'error' in message && message.error) {
            error = { message, opts };
          } else {
            result = { message, opts };
          }
        },
      });

      const resultHash = result ? this.subscriptionResultHash(result) : undefined;
      const state = await subscriptionState();

      // The query is still running, so the client keeps the result it has. Without the hash, the next result would be
      // sent even if it is the same. `Continue wait` isn't sent, as a client that shows progress on it would wait for
      // a result that may never come.
      if (state?.resultHash && error?.message.error === 'Continue wait') {
        await subscribe({ resultHash: state.resultHash });
        return;
      }

      if (result && (!state || state.resultHash !== resultHash)) {
        // We prepare the full final JSON result on the native side
        await res(result.message, result.opts);
      } else if (error) {
        // We prepare the full final JSON result on the native side
        await res(error.message, error.opts);
      }

      await subscribe({ resultHash });
    } catch (e: any) {
      this.handleError({
        e, context, query, res, requestStarted
      });
    }
  }

  public async unsubscribe({ context, res, unsubscribe }) {
    try {
      this.log({
        type: 'Unsubscribe',
      }, context);

      await unsubscribe();
    } catch (e: any) {
      this.handleError({
        e, context, res
      });
    }
  }

  /**
   * Hash of the subscription result used to detect unchanged results between ticks.
   * Stored instead of the result itself so that subscriptions don't retain the
   * native result and its materialized JS rows.
   */
  protected subscriptionResultHash(result: { message: any, opts: any }): string {
    return crypto.createHash('sha1').update(JSON.stringify(result)).digest('hex');
  }

  protected resToResultFn(res: ExpressResponse) {
    return async (message, { status }: { status?: number } = {}) => {
      if (status) {
        res.status(status);
      }

      if (message.isWrapper) {
        res.set('Content-Type', 'application/json');
        res.send(Buffer.from(await message.getFinalResult()));
      } else {
        res.json(message);
      }
    };
  }

  protected parseQueryParam(query: RequestQuery | 'undefined'): Query | Query[] {
    if (!query || query === 'undefined') {
      throw new UserError('Query param is required');
    }

    if (typeof query === 'string') {
      try {
        return JSON.parse(query) as Query | Query[];
      } catch (e: any) {
        throw new UserError(`Unable to decode query param as JSON, error: ${e.message}`);
      }
    }

    return query as Query | Query[];
  }

  protected async getCompilerApi(context: RequestContext) {
    return this.compilerApi(context);
  }

  protected async getAdapterApi(context: RequestContext) {
    return this.adapterApi(context);
  }

  public async contextByReq(req: Request, securityContext, requestId: string): Promise<ExtendedRequestContext> {
    req.securityContext = securityContext;

    const extensions = typeof this.extendContext === 'function' ? await this.extendContext(req) : {};

    return {
      securityContext,
      // Deprecated, but let's allow it for now.
      authInfo: securityContext,
      signedWithPlaygroundAuthSecret: Boolean(req.signedWithPlaygroundAuthSecret),
      requestId,
      ...extensions,
    };
  }

  protected handleErrorMiddleware: ErrorRequestHandler = async (e, req: Request, res, next) => {
    this.handleError({
      e,
      context: (<any>req).context,
      res: this.resToResultFn(res),
      requestStarted: req.requestStarted || new Date(),
    });

    next(e);
  };

  /**
   * The redacted twin of a SQL API statement for the log sink, the same one
   * cubesql attaches to its own events. Nothing when redaction is off, when
   * the body carried no statement (validation failed on it) or when redaction failed.
   */
  private redactedSqlForLog(query: unknown): { sql: string } | undefined {
    if (!getEnv('logRedaction', this.devServer) || typeof query !== 'string') {
      return undefined;
    }

    // Fails open: a redaction failure must not replace the error being logged.
    // With no twin, the log sink drops the statement instead of writing it.
    try {
      return { sql: redactSqlLiterals(query) };
    } catch {
      return undefined;
    }
  }

  protected exposedRequestId(context?: any): string | undefined {
    return this.devServer || context?.signedWithPlaygroundAuthSecret ? context?.requestId : undefined;
  }

  public handleError({
    e, context, query, redactedQuery, res, requestStarted
  }: HandleErrorOptions) {
    const requestId = this.exposedRequestId(context);
    const stack = this.devServer ? e.stack : undefined;

    const plainError = e.plainMessages;
    const loggedQuery = {
      query: this.sanitizeQueryForLogging(query),
      ...(redactedQuery ? { redactedQuery } : {}),
    };

    if (e instanceof CubejsHandlerError) {
      this.log({
        type: e.type,
        ...loggedQuery,
        error: e.message,
        duration: this.duration(requestStarted)
      }, context);
      res({ error: e.message, stack, requestId, plainError }, { status: e.status });
    } else if (e.error === 'Continue wait') {
      this.log({
        type: 'Continue wait',
        ...loggedQuery,
        error: e.message,
        duration: this.duration(requestStarted),
      }, context);
      res({ error: e.message || e.error.message || e.error.toString(), requestId }, { status: 200 });
    } else if (e.error) {
      this.log({
        type: 'Orchestrator error',
        ...loggedQuery,
        error: e.error,
        duration: this.duration(requestStarted),
      }, context);
      res({ error: e.message || e.error.message || e.error.toString(), requestId }, { status: 400 });
    } else if (e.type === 'UserError') {
      this.log({
        type: e.type,
        ...loggedQuery,
        error: e.message,
        duration: this.duration(requestStarted)
      }, context);
      res(
        {
          type: e.type,
          error: e.message,
          plainError,
          stack,
          requestId
        },
        { status: 400 }
      );
    } else {
      this.log({
        type: 'Internal Server Error',
        query,
        ...(redactedQuery ? { redactedQuery } : {}),
        error: stack || e.toString(),
        duration: this.duration(requestStarted)
      }, context);
      res({ error: e.toString(), stack, requestId, plainError, }, { status: 500 });
    }
  }

  protected wrapCheckAuth(fn: CheckAuthFn): PreparedCheckAuthFn {
    // We dont need to span all logs with deprecation message
    let warningShowed = false;
    // securityContext should be object
    let showWarningAboutNotObject = false;

    return async (req, auth) => {
      const result = await fn(req, auth);

      // checkAuth from config can return new security context, e.g from Python config
      if (result?.security_context) {
        req.securityContext = result?.security_context;
      }

      // We renamed authInfo to securityContext, but users can continue to use both ways
      if (req.securityContext && !req.authInfo) {
        req.authInfo = req.securityContext;
      } else if (req.authInfo) {
        if (!warningShowed) {
          this.logger('AuthInfo Deprecation', {
            warning: (
              'authInfo was renamed to securityContext, please migrate: ' +
              'https://github.com/cube-js/cube.js/blob/master/DEPRECATION.md#checkauthmiddleware'
            )
          });

          warningShowed = true;
        }

        req.securityContext = req.authInfo;
      }

      if ((typeof req.securityContext !== 'object' || req.securityContext === null) && !showWarningAboutNotObject) {
        this.logger('Security Context Should Be Object', {
          warning: (
            `Value of securityContext (previously authInfo) expected to be object, actual: ${getRealType(req.securityContext)}`
          )
        });

        showWarningAboutNotObject = true;
      }

      return {
        securityContext: req.securityContext
      };
    };
  }

  protected createDefaultCheckAuth(options?: JWTOptions, internalOptions?: CheckAuthInternalOptions): PreparedCheckAuthFn {
    type VerifyTokenFn = (auth: string) => Promise<object | string> | object | string;

    const verifyToken = (auth, secret) => jwt.verify(auth, secret, {
      algorithms: <JWTAlgorithm[] | undefined>options?.algorithms,
      issuer: options?.issuer,
      audience: options?.audience,
      subject: options?.subject,
    });

    // `options.key` wins (used by the playground/system path), then the
    // rotation list (`CUBEJS_API_SECRETS`), then the singular `apiSecret`.
    let candidateSecrets: string[];
    if (options?.key) {
      candidateSecrets = [options.key];
    } else if (this.apiSecrets && this.apiSecrets.length > 0) {
      candidateSecrets = this.apiSecrets;
    } else if (this.apiSecret) {
      candidateSecrets = [this.apiSecret];
    } else {
      candidateSecrets = [];
    }

    // Default implementation: accept the token if any configured secret
    // verifies it. Token-level failures (expiry, nbf) reproduce for every
    // secret, so surface them immediately rather than shadowing the real
    // cause with a later "invalid signature".
    let checkAuthFn: VerifyTokenFn = (auth) => {
      let lastError: any;

      for (const candidate of candidateSecrets) {
        try {
          return verifyToken(auth, candidate);
        } catch (e: any) {
          lastError = e;
          if (e?.name === 'TokenExpiredError' || e?.name === 'NotBeforeError') {
            throw e;
          }
        }
      }

      if (lastError) {
        throw lastError;
      }

      // No secret configured at all — reproduce the upstream JWT error.
      return verifyToken(auth, undefined);
    };

    if (options?.jwkUrl) {
      const jwks = createJWKsFetcher(options, {
        onBackgroundException: (e) => {
          this.logger('JWKs Background Fetching Error', {
            error: e.message,
          });
        },
      });

      this.releaseListeners.push(jwks.release);

      // Precache JWKs response to speedup first auth
      if (options.jwkUrl && typeof options.jwkUrl === 'string') {
        jwks.fetchOnly(options.jwkUrl).catch((e) => this.logger('JWKs Prefetching Error', {
          error: e.message,
        }));
      }

      checkAuthFn = async (auth) => {
        const decoded = <Record<string, any> | null>jwt.decode(auth, { complete: true });
        if (!decoded) {
          throw new CubejsHandlerError(
            403,
            'Forbidden',
            'Unable to decode JWT key'
          );
        }

        if (!decoded.header || !decoded.header.kid) {
          throw new CubejsHandlerError(
            403,
            'Forbidden',
            'JWT without kid inside headers'
          );
        }

        const jwk = await jwks.getJWKbyKid(
          typeof options.jwkUrl === 'function' ? await options.jwkUrl(decoded) : <string>options.jwkUrl,
          decoded.header.kid
        );
        if (!jwk) {
          throw new CubejsHandlerError(
            403,
            'Forbidden',
            `Unable to verify, JWK with kid: "${decoded.header.kid}" not found`
          );
        }

        if (jwk.alg && decoded.header.alg !== jwk.alg) {
          throw new CubejsHandlerError(
            403,
            'Forbidden',
            `Unable to verify, JWK with kid: "${decoded.header.kid}" is not intended for algorithm: "${decoded.header.alg}"`
          );
        }

        return verifyToken(auth, jwk.pem);
      };
    }

    return async (req, auth) => {
      if (auth) {
        try {
          req.securityContext = await checkAuthFn(auth);
          req.signedWithPlaygroundAuthSecret =
            Boolean(internalOptions?.isPlaygroundCheckAuth) && hasDevTokenScope(req.securityContext);
        } catch (e: any) {
          if (this.enforceSecurityChecks) {
            throw new CubejsHandlerError(403, 'Forbidden', 'Invalid token', e);
          }
        }
      } else if (this.enforceSecurityChecks) {
        // @todo Move it to 401 or 400
        throw new CubejsHandlerError(403, 'Forbidden', 'Authorization header isn\'t set');
      }

      return {
        securityContext: req.securityContext
      };
    };
  }

  protected createCheckAuthFn(options: ApiGatewayOptions): PreparedCheckAuthFn {
    const mainCheckAuthFn = options.checkAuth
      ? this.wrapCheckAuth(options.checkAuth)
      : this.createDefaultCheckAuth(options.jwt);

    if (this.playgroundAuthSecret) {
      const systemCheckAuthFn = this.createCheckAuthSystemFn();

      return async (ctx, authorization) => {
        // TODO: separate two auth workflows
        try {
          await mainCheckAuthFn(ctx, authorization);
        } catch (mainAuthError) {
          try {
            await systemCheckAuthFn(ctx, authorization);
          } catch (playgroundAuthError) {
            throw mainAuthError;
          }
        }

        return {
          securityContext: ctx.securityContext,
        };
      };
    }

    return (ctx, authorization) => mainCheckAuthFn(ctx, authorization);
  }

  protected createCheckAuthSystemFn(): PreparedCheckAuthFn {
    const systemCheckAuthFn = this.createDefaultCheckAuth(
      {
        key: this.playgroundAuthSecret,
        algorithms: ['HS256']
      },
      { isPlaygroundCheckAuth: true }
    );

    return async (ctx, authorization) => {
      await systemCheckAuthFn(ctx, authorization);

      return {
        securityContext: ctx.securityContext
      };
    };
  }

  protected createContextToApiScopesFn(
    options: ApiGatewayOptions,
  ): ContextToApiScopesFn {
    return options.contextToApiScopes
      ? async (securityContext?: any, defaultApiScopes?: ApiScopes[]) => {
        const scopes = options.contextToApiScopes &&
            await options.contextToApiScopes(
              securityContext,
              defaultApiScopes,
            );
        if (!scopes || !Array.isArray(scopes)) {
          throw new Error(
            'A user-defined contextToApiScopes function returns an inconsistent type.'
          );
        } else {
          scopes.forEach((p) => {
            if (['graphql', 'meta', 'data', 'sql', 'jobs'].indexOf(p) === -1) {
              throw new Error(
                `A user-defined contextToApiScopes function returns a wrong scope: ${p}`
              );
            }
          });
        }
        return scopes;
      }
      : async () => {
        const defaultApiScope = getEnv('defaultApiScope');
        if (defaultApiScope) {
          return defaultApiScope;
        } else {
          return this.contextToApiScopesDefFn();
        }
      };
  }

  protected async assertApiScope(
    scope: ApiScopes,
    securityContext?: any,
  ): Promise<void> {
    const scopes =
      await this.contextToApiScopesFn(
        securityContext || {},
        getEnv('defaultApiScope') || await this.contextToApiScopesDefFn(),
      );
    const permited = scopes.indexOf(scope) >= 0;
    if (!permited) {
      throw new CubejsHandlerError(
        403,
        'Forbidden',
        `API scope is missing: ${scope}`
      );
    }
  }

  protected extractAuthorizationHeaderWithSchema(req: Request) {
    const authHeader = req.headers?.['x-cube-authorization'] || req.headers?.authorization;

    if (typeof authHeader === 'string') {
      const parts = authHeader.split(' ', 2);
      if (parts.length === 1) {
        return parts[0];
      }

      return parts[1];
    }

    return undefined;
  }

  protected async checkAuthWrapper(checkAuthFn: PreparedCheckAuthFn, req: Request, res: ExpressResponse, next) {
    const token = this.extractAuthorizationHeaderWithSchema(req);

    try {
      await checkAuthFn(req, token);
      if (next) {
        next();
      }
    } catch (e: unknown) {
      if (e instanceof CubejsHandlerError) {
        const error = e.originalError || e;
        const stack = this.devServer ? error.stack : undefined;
        this.log({
          type: error.message,
          url: req.url,
          token,
          error: stack || error.toString()
        }, <any>req);

        res.status(e.status).json({ error: e.message });
      } else if (e instanceof Error) {
        const stack = this.devServer ? e.stack : undefined;
        this.log({
          type: 'Auth Error',
          token,
          error: stack || e.toString()
        }, <any>req);

        res.status(500).json({
          error: e.toString(),
          stack,
        });
      }
    }
  }

  protected checkAuth: RequestHandler = async (req, res, next) => {
    await this.checkAuthWrapper(this.checkAuthFn, req, res, next);
  };

  protected checkAuthSystemMiddleware: RequestHandler = async (req, res, next) => {
    await this.checkAuthWrapper(this.checkAuthSystemFn, req, res, next);
  };

  protected checkDevTokenScopeMiddleware: RequestHandler = (req: Request, res, next) => {
    if (!hasDevTokenScope(req.securityContext)) {
      res.status(403).json({ error: `API scope is missing: ${DEV_TOKEN_SCOPE}` });
      return;
    }

    next();
  };

  protected requestContextMiddleware: RequestHandler = async (req: Request, res: ExpressResponse, next: NextFunction) => {
    try {
      req.context = await this.contextByReq(req, req.securityContext, getRequestIdFromRequest(req));
      req.requestStarted = new Date();
      if (next) {
        next();
      }
    } catch (e: any) {
      if (next) {
        next(e);
      } else {
        throw e;
      }
    }
  };

  protected requestLogger: RequestHandler = async (req: Request, res: ExpressResponse, next: NextFunction) => {
    const details = requestParser(req, res);

    this.log({ type: 'REST API Request', ...details }, req.context);

    if (next) {
      next();
    }
  };

  protected logNetworkUsage: RequestHandler = async (req: Request, res: ExpressResponse, next: NextFunction) => {
    this.log({
      type: 'Incoming network usage',
      service: 'api-http',
      bytes: Buffer.byteLength(req.url + req.rawHeaders.join('\n')) + (Number(req.get('content-length')) || 0),
      path: req.path,
    }, req.context);
    res.on('finish', () => {
      this.log({
        type: 'Outgoing network usage',
        service: 'api-http',
        bytes: Number(res.get('content-length')) || 0,
        path: req.path,
      }, req.context);
    });
    if (next) {
      next();
    }
  };

  protected compareDateRangeTransformer(query) {
    let queryCompareDateRange;
    let compareDateRangeTDIndex;

    (query.timeDimensions || []).forEach((td, index) => {
      if (td.compareDateRange != null) {
        if (queryCompareDateRange != null) {
          throw new UserError('compareDateRange can only exist for one timeDimension');
        }

        queryCompareDateRange = td.compareDateRange;
        compareDateRangeTDIndex = index;
      }
    });

    if (queryCompareDateRange == null) {
      return query;
    }

    return queryCompareDateRange.map((dateRange) => ({
      ...R.clone(query),
      timeDimensions: query.timeDimensions.map((td, index) => {
        if (compareDateRangeTDIndex === index) {
          // eslint-disable-next-line @typescript-eslint/no-unused-vars
          const { compareDateRange, ...timeDimension } = td;
          return {
            ...timeDimension,
            dateRange
          };
        }

        return td;
      })
    }));
  }

  public log(event: { type: string, [key: string]: any }, context?: Partial<RequestContext>) {
    const { type, ...restParams } = event;

    this.logger(type, {
      ...restParams,
      ...(!context ? undefined : {
        securityContext: context.securityContext,
        requestId: context.requestId,
        ...(!context.appName ? undefined : { appName: context.appName }),
        ...(!context.protocol ? undefined : { protocol: context.protocol }),
        ...(!context.apiType ? undefined : { apiType: context.apiType }),
      })
    });
  }

  protected healthResponse(res: ExpressResponse, health: 'HEALTH' | 'DOWN') {
    res.status(health === 'HEALTH' ? 200 : 500).json({
      health,
    });
  }

  protected createSystemContextHandler = (basePath: string): RequestHandler => {
    const body: Readonly<Record<string, any>> = {
      basePath,
      dockerVersion: getEnv('dockerImageVersion') || null,
      serverCoreVersion: this.options.serverCoreVersion || null
    };

    return (req, res) => {
      res.status(200).json(body);
    };
  };

  private logProbeError(e: any, type: string): void {
    const stack = this.devServer ? (e as Error).stack : undefined;
    this.log({
      type,
      driverType: e.driverType,
      error: stack || (e as Error).toString(),
    });
  }

  protected readiness: RequestHandler = async (req, res) => {
    let health: 'HEALTH' | 'DOWN' = 'HEALTH';

    if (this.standalone) {
      try {
        const orchestratorApi = await this.adapterApi({} as any);

        // todo: test other data sources
        orchestratorApi.addDataSeenSource('default');
        await orchestratorApi.testConnection();
        await orchestratorApi.testOrchestratorConnections();
      } catch (e: any) {
        this.logProbeError(e, 'Internal Server Error on readiness probe');
        health = 'DOWN';
      }
    }

    return this.healthResponse(res, health);
  };

  protected liveness: RequestHandler = async (req, res) => {
    let health: 'HEALTH' | 'DOWN' = 'HEALTH';

    try {
      await this.dataSourceStorage.testConnections();
      // @todo Optimize this moment?
      await this.dataSourceStorage.testOrchestratorConnections();
    } catch (e: any) {
      this.logProbeError(e, 'Internal Server Error on liveness probe');
      health = 'DOWN';
    }

    return this.healthResponse(res, health);
  };

  public release() {
    for (const releaseListener of this.releaseListeners) {
      releaseListener();
    }
  }
}
export {
  type UserBackgroundContext,
  type ApiGatewayOptions,
  ApiGateway,
};
