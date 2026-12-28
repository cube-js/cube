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
// The upstream spec has POST /v1/load and GET /v1/meta. Everything else, and the
// prose for those two, is hand-authored in scripts/core-data-extra.yaml (see its header).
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

const EXTRA = yaml.load(
  fs.readFileSync(path.join(__dirname, 'core-data-extra.yaml'), 'utf8')
);

const isObject = (v) => v !== null && typeof v === 'object' && !Array.isArray(v);

// Deep-merge `overlay` into `target`. Objects merge key by key; `parameters` arrays are
// appended to; `null` removes the target's key; any other value replaces the target's.
// `example` and `examples` replace the target's as they are: `null` is data there.
// `at` is the path to `target`, for the error messages.
function merge(target, overlay, at) {
  for (const [k, v] of Object.entries(overlay)) {
    if (k === '__proto__' || k === 'constructor' || k === 'prototype') {
      throw new Error(`Refusing to merge the key ${k}`);
    }
    if (v === null) {
      if (!(k in target)) throw new Error(`Nothing to remove: the source spec has no ${at}.${k}`);
      delete target[k];
    } else if (k === 'parameters' && Array.isArray(v) && Array.isArray(target[k])) {
      target[k] = [...target[k], ...v];
    } else if (isObject(v) && k !== 'example' && k !== 'examples') {
      // Merge into an empty object when the target has none, so that a stale `null` fails.
      target[k] = merge(isObject(target[k]) ? target[k] : {}, v, `${at}.${k}`);
    } else {
      target[k] = v;
    }
  }
  return target;
}

// Mintlify renders an operation's `description` as plain text, but `x-mint.content` as
// MDX, where `{...}` is a JS expression: escape braces outside inline code spans.
function toMintContent(s) {
  return s
    .split(/(`[^`]*`)/)
    .map((seg, i) => (i % 2 === 1 ? seg : seg.replace(/[{}]/g, (c) => '\\' + c)))
    .join('');
}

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

merge(src.components, EXTRA.components, 'components');

// 1. Collect extracted + hand-authored paths, apply the overlays, retag, set auth,
// servers and descriptions.
const collected = {};
for (const key of PATHS) {
  const val = src.paths[key];
  if (!val) {
    console.error(`Aborting: source path not found in spec: ${key}`);
    process.exit(1);
  }
  collected[key] = val;
}
for (const [key, val] of Object.entries(EXTRA.paths)) {
  if (collected[key]) {
    console.error(`Aborting: ${key} is in both the source spec and core-data-extra.yaml`);
    process.exit(1);
  }
  collected[key] = val;
}
for (const [op, overlay] of Object.entries(EXTRA.overlays)) {
  const [m, p] = op.split(' ');
  const target = collected[p]?.[m.toLowerCase()];
  if (!target) {
    console.error(`Aborting: overlay for ${op} matches no operation`);
    process.exit(1);
  }
  merge(target, overlay, op);
}

for (const val of Object.values(collected)) {
  for (const m of METHODS) {
    const op = val[m];
    if (!op) continue;
    op.tags = [TAG];
    // The data API authenticates with a Cube API token in the Authorization header
    // (a "Bearer" prefix is optional), not the http-bearer scheme the upstream spec
    // declares. Operations that declare their own security keep it.
    if (!op.security) op.security = [{ apiToken: [] }];
    if (typeof op.servers === 'string') {
      const servers = EXTRA.servers[op.servers];
      if (!servers) {
        console.error(`Aborting: unknown server list ${op.servers}`);
        process.exit(1);
      }
      op.servers = servers;
    }
    if (typeof op.description === 'string') {
      if (op.description) op['x-mint'] = { content: toMintContent(op.description) };
      delete op.description;
    }
  }
}

// Assemble in the output order. Every operation must be listed exactly once.
const paths = {};
const listed = new Set(EXTRA.order);
if (listed.size !== EXTRA.order.length) {
  const dupes = EXTRA.order.filter((op, i) => EXTRA.order.indexOf(op) !== i);
  console.error(`Aborting: listed more than once in order: ${[...new Set(dupes)].join(', ')}`);
  process.exit(1);
}
for (const op of EXTRA.order) {
  const [m, p] = op.split(' ');
  if (!collected[p]?.[m.toLowerCase()]) {
    console.error(`Aborting: ${op} in order matches no operation`);
    process.exit(1);
  }
  paths[p] = paths[p] || {};
  paths[p][m.toLowerCase()] = collected[p][m.toLowerCase()];
}
for (const [p, val] of Object.entries(collected)) {
  for (const m of METHODS) {
    if (val[m] && !listed.has(`${m.toUpperCase()} ${p}`)) {
      console.error(`Aborting: ${m.toUpperCase()} ${p} is missing from order`);
      process.exit(1);
    }
  }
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
const responseNames = new Set();
collectRefs(paths, responseNames, 'responses');
const responses = {};
for (const name of [...responseNames].sort()) {
  const def = src.components.responses?.[name];
  if (def) responses[name] = def;
  else missing.push(`responses/${name}`);
}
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
collectRefs(responses, wanted);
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
      'Deliver data from Cube over HTTP: run queries, get their SQL, read the data model,\n' +
      'build pre-aggregations, and check health. The `/cubejs-api` base path in the server\n' +
      'URLs is configurable.',
  },
  servers: EXTRA.servers.default,
  security: [{ apiToken: [] }],
  tags: [{ name: TAG }],
  paths,
  components: {
    securitySchemes: EXTRA.components.securitySchemes,
    ...(Object.keys(responses).length ? { responses } : {}),
    ...(Object.keys(parameters).length ? { parameters } : {}),
    schemas: sortedSchemas,
  },
};

fs.writeFileSync(OUT, yaml.dump(out, { lineWidth: 100, noRefs: true }));
console.log('Wrote', OUT);
console.log('paths:', Object.keys(paths).length, '| schemas:', Object.keys(schemas).length);

// 4. Emit nav fragment (pages in the order of `order`).
const pages = [...EXTRA.order];
const group = { group: 'Core Data Endpoints', openapi: '/api-reference/core-data.yaml', pages };
console.log('\n=== NAV PAGES ===');
console.log(JSON.stringify(group, null, 2));
