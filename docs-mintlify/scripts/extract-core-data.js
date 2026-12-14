/* eslint-disable */
// Extractor: builds the Core Data REST (JSON) API reference for the Mintlify docs
// from the OSS gateway OpenAPI spec.
//
// Unlike the Platform API specs (which live in the private cubejs-enterprise
// repo), the source for the Core Data REST API is in THIS monorepo at
// packages/cubejs-api-gateway/openspec.yml, so the default path points there.
// Override with the SRC_SPEC env var or a CLI path arg if needed:
//
//   node scripts/extract-core-data.js
//   SRC_SPEC=/path/to/openspec.yml node scripts/extract-core-data.js
//
// Scope (minimal): the upstream spec currently documents POST /v1/load and
// GET /v1/meta. The remaining REST endpoints (sql, convert-query, cubesql,
// running-query, pre-aggregations/jobs, metadata, health) stay as prose in
// reference/core-data-apis/rest-api/reference.mdx until the upstream spec covers
// them — add them to PATHS below as the spec grows.
const fs = require('fs');
const path = require('path');
const yaml = require('js-yaml');

const DEFAULT_SRC = path.join(
  __dirname, '..', '..', 'packages', 'cubejs-api-gateway', 'openspec.yml'
);
const srcArg = process.argv[2] || process.env.SRC_SPEC || DEFAULT_SRC;
const SRC = path.resolve(srcArg);
if (!fs.existsSync(SRC)) {
  console.error(`Source spec not found: ${SRC}`);
  process.exit(1);
}
const OUT = path.join(__dirname, '..', 'api-reference', 'core-data.yaml');

// Allowlist of source paths to extract from the upstream spec.
const PATHS = ['/v1/load', '/v1/meta'];
const TAG = 'Data';
const METHODS = ['get', 'post', 'put', 'patch', 'delete'];

// Properties the upstream spec carries only for the SQL API (cubeclient is generated
// from it), which the REST (JSON) API rejects. Dropped before the schema closure, so
// schemas only they reference are dropped too.
const SQL_API_ONLY_PROPERTIES = {
  V1LoadRequestQuery: ['subqueryJoins'],
};

// Cleaner page titles than the upstream summaries (keyed by "METHOD path").
const SUMMARY_OVERRIDES = {
  'POST /v1/load': 'JSON query',
};

// Final output order of paths (extracted + hand-authored).
const PATH_ORDER = ['/v1/load', '/v1/cubesql', '/v1/meta'];

// Endpoints not yet in the upstream openspec.yml, hand-authored here. Keep them
// in sync with reference/core-data-apis/rest-api/reference.mdx; remove an entry
// once the upstream spec covers it (then add its path to PATHS instead).
const EXTRA_PATHS = {
  '/v1/cubesql': {
    post: {
      operationId: 'cubesqlV1',
      summary: 'SQL query',
      description:
        'Run a SQL query against the Cube [SQL API](/reference/core-data-apis/sql-api) ' +
        'and stream the results. The response is newline-delimited JSON: the first line ' +
        'carries the `schema` (column names and types), optionally `lastRefreshTime`, and ' +
        'optionally `usedPreAggregations` naming the pre-aggregations the result was served ' +
        'from; ' +
        'each subsequent line carries a `data` chunk with one or more result rows.',
      requestBody: {
        required: true,
        content: {
          'application/json': {
            schema: {
              type: 'object',
              required: ['query'],
              properties: {
                query: { type: 'string', description: 'The SQL query to run.' },
                timezone: {
                  type: 'string',
                  description:
                    'Time zone for the query in TZ database name format, e.g. America/Los_Angeles.',
                },
                params: {
                  type: 'array',
                  items: {
                    type: 'object',
                    required: ['name', 'value', 'type'],
                    properties: {
                      name: { type: 'string' },
                      value: {
                        oneOf: [
                          { type: 'string', nullable: true },
                          { type: 'number', nullable: true },
                          { type: 'boolean', nullable: true },
                        ],
                      },
                      type: {
                        type: 'string',
                        enum: ['number', 'string', 'time', 'boolean', 'expr'],
                      },
                    },
                  },
                  description:
                    'Values of the `:name` parameters in `query`, e.g. ' +
                    '`[{"name": "status", "value": "shipped", "type": "string"}]`. `number`, ' +
                    '`string`, `time` (an ISO 8601 timestamp string) and `boolean` values are ' +
                    'literals of that type; a `time` offset is converted to UTC, and a `time` ' +
                    'without one is UTC. An `expr` value is a SQL expression, which can\'t ' +
                    'contain subqueries or parameters. A `null` value is SQL `NULL` of any type. ' +
                    'Names are case-sensitive: `:Status` takes the `Status` value. Each name may ' +
                    'appear only once. Every parameter in `query` needs a value; values not used ' +
                    'in `query` are ignored, but must still match their `type`.',
                },
                cache: {
                  type: 'string',
                  enum: ['stale-if-slow', 'stale-while-revalidate', 'must-revalidate', 'no-cache'],
                  default: 'stale-if-slow',
                  description:
                    'In-memory cache strategy (see ' +
                    '[Cache control](/reference/core-data-apis/rest-api#cache-control)):\n\n' +
                    '- `stale-if-slow` (default): if the cached value is up to date, return it; ' +
                    'if expired, run the query, but fall back to the stale value when the query ' +
                    'is slow.\n' +
                    '- `stale-while-revalidate`: if expired, return the stale value immediately ' +
                    'and refresh the cache in the background.\n' +
                    '- `must-revalidate`: if expired, always wait for a fresh value, even if the ' +
                    'query is slow.\n' +
                    '- `no-cache`: skip the in-memory cache and always run the query. A query ' +
                    'that a pre-aggregation serves still reads the pre-aggregation as of its last ' +
                    'build.',
                },
              },
            },
          },
        },
      },
      responses: {
        '200': {
          description:
            'Newline-delimited JSON stream. The first line carries `schema` (and optionally ' +
            '`lastRefreshTime`, `external` and `usedPreAggregations`); subsequent lines carry ' +
            '`data` chunks.',
          content: {
            'application/json': {
              schema: {
                type: 'object',
                properties: {
                  schema: {
                    type: 'array',
                    items: {
                      type: 'object',
                      properties: {
                        name: { type: 'string' },
                        column_type: { type: 'string' },
                      },
                    },
                  },
                  lastRefreshTime: { type: 'string', format: 'date-time' },
                  external: { type: 'boolean' },
                  usedPreAggregations: {
                    type: 'object',
                    additionalProperties: {
                      type: 'object',
                      properties: {
                        preAggregationId: { type: 'string' },
                        lastUpdatedAt: { type: 'integer' },
                        type: { type: 'string' },
                      },
                    },
                  },
                  data: { type: 'array', items: { type: 'array', items: {} } },
                },
              },
              examples: {
                schemaLine: {
                  summary: 'First line (schema)',
                  value: {
                    schema: [{ name: 'value', column_type: 'Int64' }],
                    lastRefreshTime: '2025-01-13T12:00:00.000Z',
                    usedPreAggregations: {
                      'schema.orders_main20240101': {
                        preAggregationId: 'Orders.main',
                        lastUpdatedAt: 1712000000000,
                        type: 'rollup',
                      },
                    },
                  },
                },
                dataLine: { summary: 'Data chunk', value: { data: [['123']] } },
              },
            },
          },
        },
      },
    },
  },
};

const src = yaml.load(fs.readFileSync(SRC, 'utf8'));

for (const [schema, props] of Object.entries(SQL_API_ONLY_PROPERTIES)) {
  for (const prop of props) {
    if (!src.components.schemas[schema]?.properties?.[prop]) {
      console.error(`Aborting: ${schema}.${prop} not found in the source spec`);
      process.exit(1);
    }
    delete src.components.schemas[schema].properties[prop];
  }
}

// 1. Collect extracted + hand-authored paths, retag, override auth and summaries.
const collected = {};
for (const key of PATHS) {
  const val = src.paths[key];
  if (!val) {
    console.error(`Aborting: source path not found in spec: ${key}`);
    process.exit(1);
  }
  collected[key] = val;
}
Object.assign(collected, EXTRA_PATHS);

for (const [key, val] of Object.entries(collected)) {
  for (const m of METHODS) {
    if (!val[m]) continue;
    val[m].tags = [TAG];
    // The data API takes a JWT or a personal Core Data API token in the
    // Authorization header, alone or after a "Bearer" prefix: the gateway keeps
    // the part after the first space. Pin each operation to the apiToken scheme
    // instead of the http-bearer scheme the upstream spec declares.
    val[m].security = [{ apiToken: [] }];
    const override = SUMMARY_OVERRIDES[`${m.toUpperCase()} ${key}`];
    if (override) val[m].summary = override;
  }
}

// Assemble in the desired output order.
const paths = {};
for (const key of PATH_ORDER) {
  if (collected[key]) paths[key] = collected[key];
}

// 2. Referenced parameters, then the transitive $ref schema closure.
function collectRefs(node, acc, kind = 'schemas') {
  if (Array.isArray(node)) { node.forEach((n) => collectRefs(n, acc, kind)); return; }
  if (node && typeof node === 'object') {
    for (const [k, v] of Object.entries(node)) {
      if (k === '$ref' && typeof v === 'string') {
        const m = v.match(new RegExp(`^#/components/${kind}/(.+)$`));
        if (m) acc.add(m[1]);
      } else collectRefs(v, acc, kind);
    }
  }
}
const missing = [];
const parameterNames = new Set();
collectRefs(paths, parameterNames, 'parameters');
const parameters = {};
for (const name of [...parameterNames].sort()) {
  const def = src.components.parameters?.[name];
  if (def) parameters[name] = def;
  else missing.push(`parameters/${name}`);
}
const wanted = new Set();
collectRefs(paths, wanted);
collectRefs(parameters, wanted);
const schemas = {};
const queue = [...wanted];
while (queue.length) {
  const name = queue.shift();
  if (schemas[name]) continue;
  const def = src.components.schemas[name];
  if (!def) { missing.push(`schemas/${name}`); continue; }
  schemas[name] = def;
  const sub = new Set();
  collectRefs(def, sub);
  for (const s of sub) if (!schemas[s]) queue.push(s);
}
// Hard-fail rather than shipping core-data.yaml with dangling $refs.
if (missing.length) {
  console.error(
    'Aborting: referenced components not found in the source spec (broken $refs):\n  ' +
      missing.sort().join('\n  ')
  );
  process.exit(1);
}

// 3. Assemble output doc (sorted schemas for stable diff).
const sortedSchemas = {};
Object.keys(schemas).sort().forEach((k) => { sortedSchemas[k] = schemas[k]; });

const out = {
  openapi: '3.0.0',
  info: {
    title: 'Cube Core Data REST (JSON) API',
    version: '1.0.0',
    description:
      'Deliver data from Cube over HTTP. Run queries with `POST /v1/load` and\n' +
      'retrieve the data model with `GET /v1/meta`. The `{base_path}` segment\n' +
      '(`/cubejs-api` by default) is configurable.',
  },
  servers: [
    {
      url: 'https://{deployment}.{region}.cubecloudapp.dev/cubejs-api',
      description:
        'Cube Cloud deployment REST API. The host includes your deployment slug and ' +
        'region; copy the exact URL from your deployment\'s API settings. The ' +
        '/cubejs-api base path is configurable.',
      variables: {
        deployment: { default: 'your-deployment', description: 'Your Cube Cloud deployment slug' },
        region: {
          default: 'aws-us-east-1',
          description: 'Cloud region of your deployment, e.g. aws-us-east-1, aws-eu-central-1, gcp-us-central1',
        },
      },
    },
    {
      url: 'http://localhost:4000/cubejs-api',
      description: 'Self-hosted Cube (default port and base path).',
    },
  ],
  security: [{ apiToken: [] }],
  tags: [{ name: TAG }],
  paths,
  components: {
    securitySchemes: {
      apiToken: {
        type: 'apiKey',
        in: 'header',
        name: 'Authorization',
        description:
          'A JWT or a personal Core Data API token in the Authorization header, ' +
          'alone (`Authorization: <TOKEN>`) or after a `Bearer` prefix ' +
          '(`Authorization: Bearer <TOKEN>`).',
      },
    },
    ...(Object.keys(parameters).length ? { parameters } : {}),
    schemas: sortedSchemas,
  },
};

fs.writeFileSync(OUT, yaml.dump(out, { lineWidth: 100, noRefs: true }));
console.log('Wrote', OUT);
console.log('paths:', Object.keys(paths).length, '| schemas:', Object.keys(schemas).length);

// 4. Emit nav fragment (pages in allowlist order).
const pages = [];
for (const p of Object.keys(paths)) {
  for (const m of METHODS) {
    if (!paths[p][m]) continue;
    pages.push(`${m.toUpperCase()} ${p}`);
  }
}
const group = { group: 'REST (JSON) API', openapi: '/api-reference/core-data.yaml', pages };
console.log('\n=== NAV PAGES ===');
console.log(JSON.stringify(group, null, 2));
