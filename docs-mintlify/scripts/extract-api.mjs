/* eslint-disable */
// Extractor: turns the Console Server *public* OpenAPI spec into a standalone
// api.yaml covering the whole v1 REST surface for the Mintlify API docs. Unlike
// the old deployments-only extractor, this includes every /api/v1 endpoint the
// public spec exposes (deployments and everything scoped to them, plus account,
// embed, AI, and workspace areas) and auto-discovers tags, so new public
// endpoints show up without editing this script.
//
// SCIM (/api/scim/v2) is intentionally NOT included: its docs are hand-curated
// in api-reference/scim.yaml. (Both the REST API and SCIM authenticate with a
// Bearer token; see the securityScheme override below.)
//
// One run regenerates ALL derived artifacts from the spec, so they can't drift:
//   1. api-reference/api.yaml         — the standalone OpenAPI spec
//   2. docs.json                      — the Platform API nav groups (in place)
//   3. api-reference/introduction.mdx — the endpoint table (between AUTOGEN markers)
// Pass --check to verify these are up to date WITHOUT writing (exits non-zero on
// drift) — run it in CI so a spec change can never leave the committed docs stale.
//
// The source spec lives in the (private) cubejs-enterprise repo and is NOT in
// this repo, so there is no hardcoded path — point the script at the spec via
// the SRC_SPEC env var (a CLI path arg is also accepted), or set it in
// docs-mintlify/.env:
//
//   SRC_SPEC=/path/to/open-api-spec-public-v3.1.yaml node scripts/extract-api.mjs
//   node scripts/extract-api.mjs /path/to/open-api-spec-public-v3.1.yaml
//
// The spec is generated in cubejs-enterprise/packages/console-server via
// `yarn generate:open-api:spec-public`.
import fs from 'fs';
import path from 'path';
import { pathToFileURL } from 'url';
import yaml from 'js-yaml';

// Page slugs in the intro table must be byte-identical to the routes Mintlify
// generates for the OpenAPI pages, so borrow Mintlify's own slugifier instead of
// approximating it: it drops apostrophes ("dashboard's" -> "dashboards") and
// percent-encodes non-ASCII and "/" — a hand-rolled kebab-case would silently
// emit 404 links. The subpath is not in @mintlify/common's `exports`, so import
// it by file URL, and fail loudly rather than fall back to a guess.
const SLUGIFY_PATH = path.join(
  import.meta.dirname, '..', 'node_modules', '@mintlify', 'common', 'dist', 'slugify.js'
);
let mintSlugify;
try {
  ({ slugify: mintSlugify } = await import(pathToFileURL(SLUGIFY_PATH).href));
} catch (err) {
  console.error(
    `Aborting: could not load Mintlify's slugifier from\n  ${SLUGIFY_PATH}\n` +
      `(${err.message})\n\nRun \`yarn install\` in docs-mintlify. If the Mintlify CLI moved the\n` +
      `file, update SLUGIFY_PATH — page links are only correct when they use Mintlify's own rules.`
  );
  process.exit(1);
}

// Upstream summaries arrive with typographic punctuation, which Mintlify would
// percent-encode into the page slug (`branch’s` -> `branch%E2%80%99s`). Fold it
// to ASCII so titles read the same and slugs stay legible.
function normalizeTypography(s) {
  return s.replace(/[‘’]/g, "'").replace(/[“”]/g, '"').replace(/[–—]/g, '-');
}

// Load docs-mintlify/.env (SRC_SPEC etc.) if present. A real env var or CLI arg
// still wins, since loadEnvFile does not clobber already-set process.env keys.
const envPath = path.join(import.meta.dirname, '..', '.env');
if (fs.existsSync(envPath)) process.loadEnvFile(envPath);

// --check verifies the committed artifacts are up to date WITHOUT writing them,
// exiting non-zero if any drifted — wire it into CI so a spec change can never
// silently leave docs.json / the intro table stale. The spec path is the first
// non-flag arg (or SRC_SPEC).
const CHECK = process.argv.slice(2).includes('--check');
const srcArg = process.argv.slice(2).find((a) => !a.startsWith('--')) || process.env.SRC_SPEC;
if (!srcArg) {
  console.error(
    'No source spec provided. Set the SRC_SPEC env var (or pass a path arg):\n' +
      '  SRC_SPEC=/path/to/open-api-spec-public-v3.1.yaml node scripts/extract-api.mjs\n' +
      '  node scripts/extract-api.mjs /path/to/open-api-spec-public-v3.1.yaml\n\n' +
      'The spec is generated in cubejs-enterprise/packages/console-server via\n' +
      '`yarn generate:open-api:spec-public` and is not committed to this repo.'
  );
  process.exit(1);
}
const SRC = path.resolve(srcArg);
if (!fs.existsSync(SRC)) {
  console.error(`Source spec not found: ${SRC}`);
  process.exit(1);
}
const ROOT = path.join(import.meta.dirname, '..');
const OUT = path.join(ROOT, 'api-reference', 'api.yaml');
const DOCS_JSON = path.join(ROOT, 'docs.json');
const INTRO_MDX = path.join(ROOT, 'api-reference', 'introduction.mdx');
const API_REF = '/api-reference/api.yaml';
// Markers delimiting the auto-generated endpoint table in the intro. They sit
// OUTSIDE the table, blank-line separated: an MDX expression between table rows
// terminates the table, so everything after it renders as a paragraph instead of
// rows. Because of that the whole table is generated — header, Platform API
// rows, and the SCIM tail (kept here since scim.yaml is hand-curated and not
// read by this script).
const INTRO_START =
  '{/* AUTOGEN:platform-endpoints START — generated by scripts/extract-api.mjs; do not edit by hand */}';
const INTRO_END = '{/* AUTOGEN:platform-endpoints END */}';
const INTRO_TABLE_HEAD = '| Entity | Resource | Version |\n| --- | --- | --- |';
const INTRO_SCIM_ROWS = [
  '| [Users (SCIM)](/api-reference/scim-users/list-users) | `/api/scim/v2/Users` | SCIM 2.0 |',
  '| [Groups (SCIM)](/api-reference/scim-groups/list-groups) | `/api/scim/v2/Groups` | SCIM 2.0 |',
].join('\n');

// Written-file tracker: writes on a normal run, records drift under --check.
const staleFiles = [];
function writeOrCheck(file, content) {
  const current = fs.existsSync(file) ? fs.readFileSync(file, 'utf8') : null;
  if (current === content) return;
  if (CHECK) {
    staleFiles.push(path.relative(ROOT, file));
    return;
  }
  fs.writeFileSync(file, content);
  console.log('Wrote', path.relative(ROOT, file));
}

// Mintlify's route slug for a tag group / operation page — its own slugifier, so
// the intro-table links resolve to the generated pages (see SLUGIFY_PATH above).
// The slugifier percent-encodes a comma (`%2C`), but the routes Mintlify serves
// drop it, so strip commas first.
function kebab(s) {
  return mintSlugify(normalizeTypography(String(s).trim()).replace(/,/g, ''));
}
// Longest shared path prefix (by segment) across a tag's paths — the "Resource"
// column value. Falls back to the single path when a tag has just one. A `/*`
// suffix marks a prefix that is not itself one of the tag's paths, so the row
// reads as a sub-resource group rather than implying a callable endpoint.
function commonPathPrefix(pathList) {
  const split = pathList.map((p) => p.split('/'));
  const first = split[0];
  let i = 0;
  for (; i < first.length; i++) {
    if (!split.every((s) => s[i] === first[i])) break;
  }
  const prefix = split.length === 1 ? first.join('/') : first.slice(0, i).join('/') || '/';
  if (split.length > 1 && prefix !== '/' && !pathList.includes(prefix)) {
    return `${prefix}/*`;
  }
  return prefix;
}

// A shared parent can be too broad when a tag spans sibling collections.
const SNOWFLAKE_RESOURCE_ROOT = '/api/v1/deployments/{deploymentId}/snowflake-semantic-view-';
const RESOURCE_PATH_OVERRIDES = {
  'Snowflake Semantic View Sync': {
    display: `${SNOWFLAKE_RESOURCE_ROOT}{pulls,syncs}`,
    prefixes: [`${SNOWFLAKE_RESOURCE_ROOT}pulls`, `${SNOWFLAKE_RESOURCE_ROOT}syncs`],
  },
};

// The intro table links each tag to its first operation. These tags link to the
// operation their guides link to instead, by summary.
const LINK_SUMMARY_OVERRIDES = {
  Automations: 'List automations',
};

// The v1 REST API, on both path families it is served under: /api/v1/… on the
// main console-server pods, and /build/api/v1/… routed to the build pods (which
// own the data-model / dev-mode / upload surface). Same host, same Bearer token.
// SCIM lives in the hand-curated scim.yaml (different auth).
//
// Paths are emitted at their real absolute path (no prefix stripping), so the
// server URL is the tenant host root — see `servers` in the output doc below.
const INCLUDE_PREFIXES = ['/api/v1/', '/build/api/v1/'];
const METHODS = ['get', 'post', 'put', 'patch', 'delete'];

// Operations to hide from the public docs even though the source spec exposes
// them — e.g. stray/internal admin routes that surface a single, incomplete
// endpoint. Listed as "METHOD /path" using the normalized path (the real absolute
// path, minus any trailing slash). Kept here so re-pulling an updated upstream
// spec does NOT resurface them. If a path's only operations are excluded, the
// whole path (and its now-empty nav group) is dropped automatically.
const EXCLUDE_OPERATIONS = new Set([
  // Stray/incomplete admin routes.
  'DELETE /api/v1/groups/{id}',
  'GET /api/v1/user-groups',
  // Chat history sits beside a preview export; keep its deletes out until it ships.
  'DELETE /api/v1/deployments/{deploymentId}/chat-history',
  'DELETE /api/v1/deployments/{deploymentId}/chat-history/threads/{chatId}',
  // Account-level / internal admin APIs kept out of the public docs.
  'GET /api/v1/deployments/{deploymentId}/agent-skills',
  'GET /api/v1/deployments/{deploymentId}/agents',
  'POST /api/v1/meta',
  'GET /api/v1/users',
  'GET /api/v1/users/embed-theme',
  'GET /api/v1/users/me',
  'DELETE /api/v1/user-attributes/{id}',
  'GET /api/v1/resource-policies',
  'PUT /api/v1/resource-policies/group',
  'PUT /api/v1/resource-policies/user',
  'GET /api/v1/app-theme',
  'GET /api/v1/ai-engineer/settings',
  // Report folders listing — not part of the public docs surface.
  'GET /api/v1/deployments/{deploymentId}/report-folders',
  // Access-test is not in the preview API reference yet (CUB-4443). Remove once
  // it is documented.
  'POST /api/v1/deployments/{deploymentId}/databricks-metric-view-integrations/{dataSourceName}/access-test',
  // Evaluations (CUB-3667): every operation's own description says "This
  // capability is currently in preview — reach out to the Cube support team to
  // activate it for your account", not GA. Remove once the feature ships.
  'POST /api/v1/deployments/{deploymentId}/evaluations',
  'GET /api/v1/deployments/{deploymentId}/evaluations/{evaluationId}',
  'GET /api/v1/deployments/{deploymentId}/evaluations/{evaluationId}/results',
  'GET /api/v1/deployments/{deploymentId}/evaluations',
  // Access requests: every operation's own description says "This is currently
  // in preview — reach out to the Cube support team", not GA. Remove once the
  // feature ships.
  'POST /api/v1/access-requests',
  'GET /api/v1/access-requests',
  'GET /api/v1/access-requests/mine',
  'POST /api/v1/access-requests/{id}/approve',
  'POST /api/v1/access-requests/{id}/decline',
  'GET /api/v1/access-requests/{id}',
  // Apps are flag-gated; these serve Apps frames and launches. Remove once Apps ship.
  'GET /api/v1/app-theme/body-font',
  'GET /api/v1/app-theme/logo',
  'POST /api/v1/deployments/{deploymentId}/workbooks/{workbookId}/app-launch',
  'POST /api/v1/embed/dashboard/{publicId}/app-launch',
  // Flag-gated settings token exchange for agent evaluations.
  'POST /api/v1/ai-engineer/settings/console-server-token',
  // Inbox: flag-gated (the tenant's useNotificationInbox). Remove once it ships.
  'POST /api/v1/deployments/{deploymentId}/inbox',
  // Named Databricks Metric View publication targets: their descriptions say
  // "This is currently in preview". Remove once they ship.
  'DELETE /api/v1/deployments/{deploymentId}/databricks-metric-view-integrations/{dataSourceName}',
  'GET /api/v1/deployments/{deploymentId}/databricks-metric-view-integrations/{dataSourceName}/targets',
  // Snowflake Semantic View push preview and access test: their descriptions say
  // "This is currently in preview". Remove once they ship.
  'POST /api/v1/deployments/{deploymentId}/snowflake-semantic-view-previews',
  'GET /api/v1/deployments/{deploymentId}/snowflake-semantic-view-previews/{previewId}',
  'POST /api/v1/deployments/{deploymentId}/snowflake-semantic-view-access-test',
]);

// Cube-staff-only operations (provisioning real cloud infrastructure — Regions,
// PrivateLinks, and anything else gated the same way) are excluded automatically
// rather than via a hand-maintained EXCLUDE_OPERATIONS list: console-server's
// `superAdminOnlyDescription()` (packages/console-server/src/api/middlewares/
// validate-admin-access.ts in cubejs-enterprise) prefixes every such operation's
// OpenAPI `description` with this exact marker text before ANY other processing
// touches it, so matching on it here catches staff-only operations that didn't
// exist yet when this list was last updated — not just the ones someone
// remembered to add. No reader of these docs can call them (tenant admins are
// rejected server-side), so nothing customer-facing is lost.
//
// A short, stable anchor rather than the full marker sentence — less brittle against
// upstream rewrapping/rewording, and the residual scan below (which matches even more
// loosely) is the real safety net if this ever stops matching.
const SUPER_ADMIN_ONLY_MARKER = 'Cube super admin only';

// Preview APIs: cubejs-enterprise's @PreviewApi() decorator marks every operation of
// a preview controller with this OpenAPI extension. The operations stay in the public
// spec (clients are typed from it) but must not be published until they ship. They
// are dropped before anything else is derived, so their paths, tags, nav groups,
// intro rows and schemas no other operation references disappear with them.
const PREVIEW_MARKER = 'x-cube-preview';

// Explicit display names for tags whose auto-cleaned form would be unclear or
// collide. Everything else is cleaned by cleanTag() below.
const TAG_MAP = {
  'Deployment Environment Public': 'Environments',
  'Embed Tenant Admin Public': 'Embed Tenants',
  // Build-pod surface (/build/api/v1). Named for what each area does rather than
  // the controller, and kept distinct from the same-named /api/v1 tags so the
  // intro table's "Resource" column stays a real common path prefix.
  'Deployments Build Public': 'Deployment Creation',
  'Change Requests Build Public': 'Change Request Merging',
  'Uploads Public': 'Data Model Uploads',
  'Git Hub Deployment Public': 'GitHub Connection',
  // Auto-cleaning title-cases the controller name into "Open Api Spec".
  'Open Api Spec Public': 'OpenAPI Spec',
};
// Preferred nav order. Tags not listed here are appended alphabetically, so the
// docs stay complete even when the upstream spec adds new areas.
const TAG_ORDER = [
  'Deployments', 'Deployment Creation', 'Environments', 'Env Variables', 'Regions',
  'Data Model', 'Data Model Uploads', 'GitHub', 'GitHub Connection', 'dbt Sync',
  'Databricks Metric View Publication', 'Databricks Metric View Integration',
  'Snowflake Semantic View Sync',
  'Folders', 'Reports', 'External Documents', 'Workbooks', 'Workbook Promotions', 'Dashboard Exports', 'Notifications', 'Email', 'Automations', 'Automation Capabilities', 'Automation Run Files', 'Automation Settings', 'Change Requests', 'Change Request Merging', 'Scheduled Tasks', 'Workspace', 'Agents', 'Metadata',
  'Users', 'Users Admin', 'Groups', 'User Groups', 'API Keys', 'Roles',
  'User Attributes', 'User Attribute Values', 'Resource Policies', 'Tenant Settings',
  'OAuth Integrations', 'User OAuth Tokens', 'OIDC Token Configs',
  'App Theme', 'AI Engineer', 'Embed', 'Embed Tenants', 'Dashboard Embed Access',
  'Usage Analytics', 'OpenAPI Spec',
];

// Mintlify renders the OpenAPI operation `description` as a plain-text node — it
// does NOT process Markdown or HTML there, so `**bold**` and `` `code` `` show up
// literally on the page (verified by headless-rendering with Mintlify CLI 4.2.x).
// The fix is to move the prose into the `x-mint.content` extension instead, which
// Mintlify DOES render as MDX (so bold/italic/code render), and drop the plain
// `description` so it isn't also shown unformatted. See applyDescription() below.
// (Parameter/schema descriptions render fine via a different component, so they
// are left alone.)

// x-mint.content is MDX, where `{...}` is a JS expression — unescaped prose braces
// (e.g. `Copy of {original name}`) break the page. Escape braces OUTSIDE inline
// code spans (inside backticks they're literal and must stay as-is). `**bold**`
// and `` `code` `` are valid MDX and pass through untouched.
function toMintContent(s) {
  return s
    .split(/(`[^`]*`)/) // keep code spans as their own (odd-index) segments
    .map((seg, i) => (i % 2 === 1 ? seg : seg.replace(/[{}]/g, (c) => '\\' + c)))
    .join('');
}

// Move an operation's Markdown description into x-mint.content (rendered as MDX)
// and remove the plain `description` so it is not also rendered unformatted.
//
// NB: do NOT also set x-mint.metadata.description — Mintlify injects that into the
// generated page's MDX frontmatter, where prose containing `"`, `:` or `{` breaks
// the YAML parse (500 / "multiline key may not be an implicit key"). The page just
// loses its `<meta name="description">`, which is an acceptable trade for not
// crashing the page.
function applyDescription(op) {
  if (typeof op.description !== 'string') return;
  op['x-mint'] = { content: toMintContent(op.description) };
  delete op.description;
}

// Acronym fixups applied to auto-cleaned tags so casing stays consistent in the
// nav. Ordered longest-match-first: multi-token forms (e.g. the source's spaced
// "O Auth") must collapse before single-token rules run. Add a rule here whenever
// a new tag's title-cased form mangles an acronym.
// Case-insensitive for acronyms the upstream humanizer cases inconsistently:
// the tag comes through as "O Auth"/"Oidc" but the operation summary as
// "o auth"/"oidc". Matching either way normalizes both to one canonical form.
const ACRONYMS = [
  [/\bo\s*auth\b/gi, 'OAuth'],
  [/\bgit\s*hub\b/gi, 'GitHub'],
  [/\boidc\b/gi, 'OIDC'],
  [/\bscim\b/gi, 'SCIM'],
  [/\bai\b/gi, 'AI'],
  [/\bapi\b/gi, 'API'],
  // Product spelling: lowercase, even at the start of a tag or summary.
  [/\bdbt\b/gi, 'dbt'],
];

// Strip the " Public" suffix the source appends to every tag and normalize
// acronyms via ACRONYMS; TAG_MAP overrides win.
function cleanTag(raw) {
  if (TAG_MAP[raw]) return TAG_MAP[raw];
  let tag = raw.replace(/\s+Public$/, '');
  for (const [re, repl] of ACRONYMS) tag = tag.replace(re, repl);
  return tag;
}

const src = yaml.load(fs.readFileSync(SRC, 'utf8'));

// Data alerts are in preview ("reach out to the Cube support team to activate
// them"), so the `alert` field, its schemas and the prose about it stay out of
// the reference. Remove once the feature ships.
{
  const stripAlertProse = (text) =>
    text
      .replace(/\s*To make it a data alert, create it, add its recipients, then set `alert`\s+with an update\./, '')
      .replace(/\s*An `alert` needs notifications switched on and at least one recipient,\s+otherwise `400` is returned\./, '')
      .replace(/`notificationFormat`\s+and\s+`alert`\./, 'and `notificationFormat`.');
  for (const ops of Object.values(src.paths)) {
    for (const m of METHODS) {
      if (typeof ops[m]?.description === 'string') ops[m].description = stripAlertProse(ops[m].description);
    }
  }
  for (const name of Object.keys(src.components.schemas)) {
    if (/^DataAlertRule/.test(name)) delete src.components.schemas[name];
  }
  // The spec renamed `NotificationDto` to `Notification`; strip whichever name it carries.
  delete src.components.schemas.NotificationDto?.properties?.alert;
  delete src.components.schemas.Notification?.properties?.alert;
  delete src.components.schemas.UpdateNotificationInput?.properties?.alert;
}

// Fields of flag-gated or preview features stay out of the reference until the
// feature ships, and legacy fields stay out for good. Remove a preview line once its feature ships.
const DROPPED_PROPS = {
  AppConfigResponse: [
    'dashboardAppServingEnabled',
    'customTimeGranularitiesEnabled',
    'chartDownloadSettingsEnabled',
    'createChartFromBuilderEnabled',
  ],
  // certifiedAt and certifiedByName feed an app's certified marker in exports; apps are flag-gated.
  Dashboard: ['useCustomTimeGranularities', 'certifiedAt', 'certifiedByName'],
  DashboardAppManifest: ['template'],
  DashboardAppManifestInput: ['template'],
  UserSettingsInput: ['notificationEmail'],
  // Apps are flag-gated: the dashboard kind only tells a classic dashboard from an app.
  EmbedDashboardBySlugResponse: ['kind'],
  // Named Databricks Metric View publication targets and promotion are preview.
  DatabricksMetricViewIntegrationResponse: ['targetName'],
  DatabricksMetricViewIntegrationWithBuildsResponse: ['targetName'],
  DatabricksMetricViewPublicationPreviewInput: ['target', 'targetNamePrefix'],
  DatabricksMetricViewSyncRunResponse: ['targetName', 'promotedFromRunId', 'runtime', 'sourceSha256', 'accessPolicyMode'],
  // The Databricks Metric View access_policy mode is part of the preview integration.
  DatabricksMetricViewIntegrationConfigurationResponse: ['accessPolicyMode'],
  SaveDatabricksMetricViewIntegrationInput: ['accessPolicyMode'],
  DatabricksMetricViewSyncStartResponse: ['targetName'],
  StartDatabricksMetricViewSyncInput: ['promoteFromRunId'],
  // Legacy fields: generate-session accepts them for backward compatibility and ignores them.
  GenerateSession: ['groupDefinitions', 'userAttributeDefinitions', 'roles', 'isEphemeral'],
  // The offset-paged envelope of OFFSET_PAGED_LISTS, which upstream marks deprecated.
  DeploymentsListResponse: ['data', 'pagination', 'count', 'totalCount'],
  DeploymentEnvironmentsListResponse: ['data', 'pagination'],
  DeploymentEnvironmentTokensListResponse: ['data', 'pagination'],
};
// Query and path parameters of preview features, by path fragment. Remove once they ship.
const DROPPED_PARAMS = [
  // Named Databricks Metric View publication targets.
  { pathIncludes: '/databricks-metric-view-integrations/', name: 'target' },
];
// GET lists, keyed as the source spec keys them, that still serve offset/limit paging next to
// `first`/`after`. Upstream calls offset paging deprecated, and their entries don't say which to
// use, so the docs keep only the cursor parameters (see "Pagination" in introduction.mdx).
const OFFSET_PAGED_LISTS = [
  '/api/v1/deployments/',
  '/api/v1/deployments/{deploymentId}/environments',
  '/api/v1/deployments/{deploymentId}/environments/{environmentId}/tokens',
];
const OFFSET_PARAMS = ['offset', 'limit'];
{
  const sch = src.components.schemas;
  const dropProps = (name, props) => {
    const def = sch[name];
    if (!def?.properties) {
      console.error(`Aborting: DROPPED_PROPS schema ${name} not found (renamed upstream?)`);
      process.exit(1);
    }
    for (const p of props) delete def.properties[p];
    if (Array.isArray(def.required)) def.required = def.required.filter((r) => !props.includes(r));
  };
  for (const [name, props] of Object.entries(DROPPED_PROPS)) dropProps(name, props);
  for (const name of ['NotificationEmailUserSettingsInput', 'EmbedDashboardBySlugResponseKind']) {
    delete sch[name];
  }
  for (const name of Object.keys(sch)) {
    if (/^Databricks.*AccessPolicyMode$|^SaveDatabricks.*AccessPolicyMode$/.test(name)) delete sch[name];
  }
  // The preview access_policy mode is named in the integration's PUT description too.
  const accessPolicySentence = ' Only an admin can change `accessPolicyMode` (403 otherwise).';
  let accessPolicyStripped = 0;
  for (const ops of Object.values(src.paths)) {
    for (const m of METHODS) {
      if (typeof ops[m]?.description === 'string' && ops[m].description.includes(accessPolicySentence)) {
        ops[m].description = ops[m].description.replace(accessPolicySentence, '');
        accessPolicyStripped++;
      }
    }
  }
  if (!accessPolicyStripped) {
    console.error('Aborting: the accessPolicyMode sentence matched no description (reworded upstream?)');
    process.exit(1);
  }
  for (const { pathIncludes, name } of DROPPED_PARAMS) {
    let dropped = 0;
    for (const [key, ops] of Object.entries(src.paths)) {
      if (!key.includes(pathIncludes)) continue;
      for (const m of METHODS) {
        if (!Array.isArray(ops[m]?.parameters)) continue;
        const before = ops[m].parameters.length;
        ops[m].parameters = ops[m].parameters.filter((param) => param.name !== name);
        dropped += before - ops[m].parameters.length;
      }
    }
    if (!dropped) {
      console.error(`Aborting: DROPPED_PARAMS ${name} under ${pathIncludes} matched nothing (renamed upstream?)`);
      process.exit(1);
    }
  }
  for (const p of OFFSET_PAGED_LISTS) {
    const op = src.paths[p]?.get;
    const missing = OFFSET_PARAMS.filter((name) => !op?.parameters?.some((param) => param.name === name));
    if (missing.length) {
      console.error(`Aborting: OFFSET_PAGED_LISTS GET ${p} has no ${missing.join(', ')} (dropped upstream?)`);
      process.exit(1);
    }
    op.parameters = op.parameters.filter((param) => !OFFSET_PARAMS.includes(param.name));
  }
  if (Array.isArray(sch.CreateDeploymentInputStarterProject?.enum)) {
    sch.CreateDeploymentInputStarterProject.enum = sch.CreateDeploymentInputStarterProject.enum.filter((v) => v !== 'demo');
  }
  const starter = sch.CreateDeploymentInput?.properties?.starterProject;
  if (typeof starter?.description === 'string') {
    starter.description = starter.description.replace(
      /; `demo`: sample e-commerce\s+data on DuckDB with a ready data model, workbooks and dashboards,\s+where the tenant\s+offers it;/,
      ';',
    );
  }
  const stripProse = (text) =>
    text
      .replace(/others' get `404`/g, 'others get `404`')
      .replace(/\s*`starterProject: demo` starts it on the sample e-commerce project instead, connected\s+and\s+ready\./, '')
      .replace(/`sheets`, `memory` and `notificationEmail` merge field-by-field/, '`sheets` and `memory` merge field-by-field')
      .replace(/\s*Pass\s+`target`\s+to\s+create\s+or\s+update\s+another\s+named\s+publication\s+target[^.]*\./, '')
      .replace(/for\s+one\s+publication\s+target\s+of\s+this\s+datasource/, 'for this datasource')
      .replace(/One\s+run\s+per\s+target\s+at\s+a\s+time;\s+a\s+second\s+start\s+while\s+one\s+is\s+active\s+returns\s+409\.\s+`target`\s+picks[^.]*\./, 'One run per integration at a time; a second start while one is active returns 409.')
      .replace(/\s*Any\s+target\s+of\s+the\s+datasource\s+answers,\s+so\s+no\s+`target`\s+is\s+needed\./, '')
      .replace(/`publicId`,\s+title\s+and\s+`kind`\s+\(`CLASSIC`\s+or\s+`APP`\)/, '`publicId` and title');
  for (const ops of Object.values(src.paths)) {
    for (const m of METHODS) {
      if (typeof ops[m]?.description === 'string') ops[m].description = stripProse(ops[m].description);
    }
  }
  // Schema property descriptions to reword. The email schemas double as the AI agent's tool
  // docs, so upstream words them as instructions to the agent ("tell the user"); reword them
  // for an API caller.
  const PROP_PROSE = [
    ['AgentEmailRequest', 'groups', /Always\s+tell\s+the\s+user\s+about\s+anyone\s+in\s+`skipped`\./,
      'Members not sent to are listed in `skipped`.'],
    ['AgentEmailResponse', 'queued', /:\s*do\s+not\s+say\s+it\s+was\s+delivered\./, '. Delivery is not yet confirmed.'],
    ['AgentEmailResponse', 'skipped', /\s*Tell\s+the\s+user;\s+never\s+resend\s+to\s+a\s+listed\s+group\./, ''],
    ['AgentEmailSkipped', 'reason', /\s*Retry\s+only\s+failed\s+emails;\s+for\s+a\s+group,\s+tell\s+the\s+user\s+how\s+many\s+members\s+were\s+missed\s+and\s+never\s+resend\s+to\s+the\s+group\./,
      ' To retry, resend only to the listed `email` entries. For a group, `count` is how many members were missed; resending to the group emails every member again.'],
    ['AgentEmailSkipped', 'reason', /`deliveryFailed`:\s+that\s+copy\s+failed\s+and\s+the\s+rest\s+went\s+out\./,
      '`deliveryFailed`: sending to this `email`, or to `count` members of this `group`, failed; the other copies went out.'],
    // `embedTenantName` isn't required: see the generate-session entry in OP_PROSE.
    ...['tenantGroupDefinitions', 'tenantGroups'].map((prop) => [
      'GenerateSession', prop, /Requires\s+`creatorMode:\s+true`\s+and\s+`embedTenantName`\./, 'Requires `creatorMode: true`.',
    ]),
  ];
  for (const [name, prop, re, repl] of PROP_PROSE) {
    const p = sch[name]?.properties?.[prop];
    if (typeof p?.description !== 'string' || !re.test(p.description)) {
      console.error(`Aborting: PROP_PROSE ${name}.${prop} matched nothing (reworded upstream?)`);
      process.exit(1);
    }
    p.description = p.description.replace(re, repl);
  }
  // Operation descriptions to complete with rules stated only on the docs pages.
  const OP_PROSE = [
    // Scheduled is sunset: the refused operations replace their success-path prose
    // instead of prefixing it, so no entry describes both the refusal and the old
    // behaviour.
    ['/api/v1/deployments/{deploymentId}/scheduled-tasks', 'post', /^Saves a prompt[\s\S]*$/,
      'Scheduled tasks can no longer be created, so this operation returns `403`. Create an [automation](/docs/explore-analyze/automations/create) instead.'],
    ['/api/v1/deployments/{deploymentId}/scheduled-tasks/{taskId}', 'put', /^Changes the fields sent[\s\S]*$/,
      'Scheduled tasks can no longer be edited. Send `{"isEnabled": false}` to pause the task; any other body returns `403`. A paused task can\'t be resumed. Only the creator, an admin or a role granting `ScheduledTasksManage` on the deployment may pause it (`403` otherwise).'],
    ['/api/v1/deployments/{deploymentId}/report-deliveries', 'post', /^In preview: ask Cube support to enable it\. Writes a report[\s\S]*$/,
      'Report deliveries can no longer be created, so this operation returns `403`. Use [Automations](/docs/explore-analyze/automations/create) to create a delivery.'],
    ['/api/v1/deployments/{deploymentId}/report-deliveries/{id}', 'put', /^In preview: ask Cube support to enable it\. Omitted fields stay[\s\S]*$/,
      'Report deliveries can no longer be edited or transferred, so this operation returns `403`. Use [Automations](/docs/explore-analyze/automations/create) to configure a replacement.'],
    ['/api/v1/deployments/{deploymentId}/report-deliveries/{id}/pause', 'post', /Its\s+schedule stops firing until it is resumed;\s+a/,
      'Its schedule stops firing, and the delivery can\'t be resumed. A'],
    ['/api/v1/deployments/{deploymentId}/report-deliveries/{id}/resume', 'post', /^In preview: ask Cube support to enable it\. Its schedule fires again[\s\S]*$/,
      'Report deliveries can no longer be resumed, so this operation returns `403`. Use [Automations](/docs/explore-analyze/automations/create) to configure a replacement.'],
    ['/api/v1/deployments/{deploymentId}/notifications', 'post', /Creates a scheduled notification[\s\S]*$/,
      'Scheduled notifications can no longer be created, so this operation returns `403`. Create an [automation](/docs/explore-analyze/automations/create) instead.'],
    ['/api/v1/deployments/{deploymentId}/notifications/{id}', 'put', /Updates a notification’s schedule definition[\s\S]*?(?=Returns `404` if the notification is not part of this deployment\.$)/,
      'Scheduled notifications can no longer be edited. Send `{"isEnabled": false}` to pause the notification; any other body returns `403`. A paused notification can\'t be resumed. '],
    ['/api/v1/deployments/{deploymentId}/notifications/{id}/recipients', 'post', /Subscribes one or more recipients[\s\S]*$/,
      'Recipients can no longer be added to a scheduled notification, so this operation returns `403`.'],
    ['/api/v1/deployments/{deploymentId}/automations/{automationUuid}/pause', 'post', /Stops its schedule, events and webhook from starting runs; Run now still\s+works\./,
      'Stops schedule, event, and webhook runs. **Run now** in Cube still works. The Platform API returns `409` if you request a run while the automation is paused.'],
    ['/api/v1/deployments/{deploymentId}/automations/{automationUuid}/runs', 'get', / Runs of every\s+automation the caller sees\./, ''],
    ['/api/v1/deployments/{deploymentId}/automation-runs/{runUuid}', 'get', /`404` if the caller cannot see\s+its automation\. Only the automation's owner, admins and roles granting `AutomationsManage`\s+on the deployment;/,
      "Only the automation's owner, admins, and roles granting `AutomationsManage` on the deployment can read the run;"],
    ...['/change-requests', '/change-requests/count'].map((suffix) => [
      `/api/v1/deployments/{deploymentId}${suffix}`, 'get',
      /Only requests of\s+automations the caller owns, or every one for admins and roles granting\s+`AutomationsManage` on the deployment; others get `404`\./,
      'Results include only requests for automations the caller owns. Admins and roles granting `AutomationsManage` see every request in the deployment.',
    ]),
    ['/api/v1/deployments/{deploymentId}/automations/{automationUuid}/runs', 'post', / Only the automation's owner, an admin or a\s+role granting `AutomationsManage` on the deployment may do this; others\s+get `403`\./, ''],
    ['/api/v1/deployments/{deploymentId}/automation-capabilities', 'get', /A run acts with its owner's\s+access, so this answers for the caller\./,
      "The result describes capabilities for runs using the caller's access."],
    ['/api/v1/deployments/{deploymentId}/automations/{automationUuid}', 'patch', /automation because runs act with the owner's access\./,
      "automation. Schedule, event, and webhook runs use the owner's access."],
    ['/api/v1/deployments/{deploymentId}/dashboard-exports', 'post', /omit\s+them\s+and\s+the\s+dashboard's\s+published\s+defaults\s+apply/,
      "omit them and the dashboard's published defaults apply, or the draft's for a `workbookId` export"],
    ['/api/v1/email', 'post', /Your\s+email\s+permissions\s+determine\s+who\s+you\s+can\s+send\s+to\./,
      'Admins can email any active workspace member, and the other built-in roles can email only themselves. Custom roles set who you can send to with the [email permissions](/admin/users-and-permissions/custom-roles#global-permissions). The email tool must be enabled for the workspace: while it is off, nobody can send email, admins included.'],
    // Deletion cascades from a thread root to its replies, so a deleted comment never comes back.
    ['/api/v1/embed/dashboard/{publicId}/comments', 'get', /A comment whose author deleted it is returned with an empty `body` and `removedAt` set, so a thread keeps its shape and the\s+surviving replies stay readable\./,
      "Deleted comments aren't returned: deleting a reply removes it from its thread's `replies`, and deleting a thread root removes the whole thread."],
    ['/api/v1/embed/dashboard/{publicId}/comments/{commentId}/resolve', 'post', /\s*A thread whose root was deleted while replies survive is still resolvable, or it would sit in the\s+unresolved list forever\./, ''],
    // Threads are listed by when they started, so the marker a deleted reply re-derives doesn't move them.
    ['/api/v1/embed/dashboard/{publicId}/comments/{commentId}', 'delete', /\s*Deleting\s+a\s+reply\s+re-derives\s+its\s+thread's\s+last-activity\s+marker,\s+so\s+the\s+thread\s+does\s+not\s+keep\s+its\s+position\s+on\s+the\s+strength\s+of\s+a\s+message\s+that\s+is\s+gone\./, ''],
    // Without `embedTenantName`, a session uses the default embed tenant, which takes tenant groups too.
    ['/api/v1/embed/generate-session', 'post', /Requires\s+`creatorMode:\s+true`\s+and\s+`embedTenantName`;/, 'Requires `creatorMode: true`;'],
    // An enabled staging environment still suspends when idle.
    ['/build/api/v1/deployments/{deploymentId}/branches/staging-environment', 'put', /keeps its staging environment always active and accessible at/,
      'lets its staging environment answer queries at any time at'],
    ['/api/v1/deployments/{deploymentId}/folders', 'get', /A\s+folder\s+is\s+visible\s+when\s+the\s+user\s+owns\s+it,\s+has\s+been\s+granted\s+access\s+to\s+it\s+directly,\s+or\s+has\s+access\s+to\s+something\s+inside\s+it\s+\(a\s+sub-folder,\s+workbook,\s+or\s+dashboard\),\s+in\s+which\s+case\s+the\s+ancestor\s+folders\s+are\s+surfaced\s+as\s+navigation\./,
      "A folder is visible when the user has been granted access to it or to a folder above it, created it or a folder above or inside it, or has been granted access to something inside it (a sub-folder, workbook, exploration, or dashboard), in which case the ancestor folders are surfaced as navigation. A workbook, exploration, or dashboard the user owns but hasn't been granted access to doesn't surface the folders above it."],
  ];
  for (const [p, m, re, repl] of OP_PROSE) {
    const op = src.paths[p]?.[m];
    if (typeof op?.description !== 'string' || !re.test(op.description)) {
      console.error(`Aborting: OP_PROSE ${m.toUpperCase()} ${p} matched nothing (reworded upstream?)`);
      process.exit(1);
    }
    op.description = op.description.replace(re, repl);
  }
  // Facts upstream lacks: appended to an operation, property or parameter description.
  // Each aborts when its target is gone or upstream already states one of its sentences;
  // then drop it.
  const OP_APPEND = [
    // The source spec keeps this path's trailing slash.
    ['/api/v1/deployments/', 'get', 'Lists the deployments you can access.'],
    ['/api/v1/deployments/{deploymentId}/environments', 'get',
      'Lists the environments of a deployment: production, the staging environment of each shared branch that has one enabled, and your own development environment. Pass `type` to list one kind.'],
    ['/api/v1/deployments/{deploymentId}/environments/{environmentId}/tokens', 'post',
      "Creates a JWT for querying the environment through its [REST (JSON) API](/reference/core-data-apis/rest-api), e.g., a branch's staging environment from CI. Take the environment's `id` from [Get deployment environments](/api-reference/environments/get-deployment-environments). The token carries the security context only if you can edit the deployment, as [Query an environment from a script](/admin/deployment/environments#query-an-environment-from-a-script) explains."],
    ['/api/v1/deployments/{deploymentId}/environments/{environmentId}/tokens', 'get',
      "Lists the tokens you created for the environment that haven't expired yet."],
    ...[
      'Creates a JWT for the [Metadata API](/reference/core-data-apis/rest-api/reference#metadata-api), for integrations such as data catalogs and lineage tools that read the data model but don\'t query data. The token always carries the `meta` scope, which reads metadata but can\'t query data through the [REST (JSON) API](/reference/core-data-apis/rest-api).',
      'The `security_context` selects the compiled data model under your multi-tenancy configuration, and [data access policies](/docs/data-modeling/data-access-policies) evaluate it to decide which members are visible. The token carries it only if you can edit the deployment.',
      'To also read [private cubes, views, and members](/reference/core-data-apis/rest-api/reference#private-cubes-and-members) and call [model export](/reference/core-data-apis/rest-api/reference#model-export), pass `"scopes": ["meta-private"]`. The scope is granted to admins and, on an account that enforces [roles and permissions](/admin/users-and-permissions/roles-and-permissions), to users with the **View data model** permission on the deployment. For anyone else it is left out rather than refused, so check `scopes` in the response. Any other scope you request is ignored.',
      "With an [API key](/admin/account-billing/api-keys), the token is issued for the key's owner. So a personal key gets `meta-private` only if its owner has **View data model** on the deployment, and data access policies hide from the token whatever they hide from that user. The key must be scoped to this deployment or to all deployments. A dedicated user for the integration keeps what the catalog sees independent of any one person's access.",
    ].map((p) => ['/api/v1/deployments/{deploymentId}/environments/{environmentId}/tokens-for-meta-sync', 'post', p]),
    ['/build/api/v1/deployments/{deploymentId}/branches/staging-environment', 'put',
      'An enabled staging environment still suspends after 10 minutes without requests and resumes on the next one.'],
    ['/api/v1/audit-logs/export', 'get',
      'Use it to keep [audit log](/admin/monitoring/audit-log) events for compliance reviews or to send them to a SIEM tool. An API key [limited to specific endpoints](/admin/account-billing/api-keys#endpoint-scope) must include this one. For a SIEM integration, use a key limited to this endpoint only.'],
    ['/api/v1/deployments/{deploymentId}/dashboard-exports', 'post',
      "Passing none of `dashboardId`, `dashboardPublicId` and `workbookId`, or more than one, returns `400`. A print version larger than the export size limit ends `failed`, with an `error` that asks you to narrow the dashboard's filters."],
    ['/api/v1/deployments/{deploymentId}/dashboard-exports', 'post',
      'Use `renderAs` for scheduled per-recipient reports: one API key produces a file scoped to each person, in either layout.'],
    ['/api/v1/embed/generate-session', 'post',
      'With `internalId`, the Cube user\'s own groups, attributes and permissions apply. Then `groups`, `tenantGroups`, `tenantGroupDefinitions` and `userAttributes` must be empty or omitted, and `securityContext`, `userProfile` and `embedTenantProfile` must be omitted.'],
    ['/api/v1/embed/generate-session', 'post', [
      'Errors:',
      '',
      '- `400`: `deploymentId` is missing; both or neither of `externalId` and `internalId` are passed; `externalId` isn\'t lowercase and trimmed; a field isn\'t allowed with `internalId`; or the branch isn\'t being served.',
      '- `400`: a name in `groups`, `tenantGroups` or `userAttributes` doesn\'t exist, or a value doesn\'t match its attribute\'s type.',
      '- `400`: `tenantGroups` or `tenantGroupDefinitions` is passed without `creatorMode: true`; a name is passed twice in `userAttributes` or `tenantGroupDefinitions`; a group definition\'s name starts with `system:`; or `embedTenantName` doesn\'t match its pattern.',
      '- `400`: a switch in `settings` is neither `true`, `false` nor `null`.',
      '- `401`: the API key is missing or invalid.',
      '- `403`: embedding isn\'t enabled for your account; the API key doesn\'t belong to an admin, is scoped to deployments that don\'t include `deploymentId`, or is limited to endpoints that don\'t include this one; or `creatorMode` is `true` and Creator Mode isn\'t activated for your account.',
      '- `404`: `branchName` isn\'t a branch of the deployment, no Cube user has the `internalId` username, or `publicDashboardId` names no dashboard.',
      '- `429`: the embed tenant reached its limit of 50,000 external users.',
    ].join('\n')],
    ['/api/v1/embed/dashboard/{publicId}/comments', 'get',
      "Page with `first` and `after`, and keep requesting while `pageInfo.hasNextPage` is `true`: on an empty page, both cursors are `null` or absent. Filter with `includeResolved` and `resolvedOnly` rather than filtering a page yourself, since a client-side filter can come back empty while matching threads sit on later pages. A thread carries all of its replies, so keep `first` modest where threads run long."],
  ];
  const PROP_DESCRIBE = [
    ['CreateDeploymentEnvironmentTokenInput', 'security_context', '[Security context](/docs/data-modeling/access-control/context) to sign into the token.'],
    ['CreateDeploymentEnvironmentTokenInput', 'expires_in', 'Token lifetime in seconds, at most `3600`. Defaults to `3600`.'],
    ['SetBranchStagingEnvironmentRequest', 'enabled', "`true` enables the branch's staging environment, `false` disables it."],
    ['SetBranchStagingEnvironmentRequest', 'branchName', 'Name of the branch. Pass `branchName` or `branchId`.'],
    ['SetBranchStagingEnvironmentRequest', 'branchId', 'ID of the branch, as `GET /build/api/v1/deployments/{deploymentId}/branches` returns it. Pass `branchName` or `branchId`.'],
    ['UpdateDeploymentInput', 'releaseChannelVersion', 'A version that `GET /api/v1/deployments/{deploymentId}/versions` lists, as `1.7.20`, `v1.7.20` or `cubejs/cube:v1.7.20`.'],
    ['GenerateSession', 'deploymentId', 'ID of the deployment the session grants access to.'],
    ['GenerateSession', 'externalId', 'Stable ID of the user in your application. The first session for an `externalId` creates an embed user, and later sessions update it. Pass either `externalId` or `internalId`. Must be lowercase, with no leading or trailing spaces.'],
    ['GenerateSession', 'internalId', "Username of an existing Cube user, to embed content with that user's own permissions. Pass either `externalId` or `internalId`."],
    ['GenerateSession', 'email', 'Email of the embed user, saved when the user is created. Used only with `externalId`.'],
    ['GenerateSession', 'userProfile', 'Display name and picture of the embed user. See [User profile](/reference/embed-apis/generate-session#user-profile).'],
    ['GenerateSession', 'embedTenantName', 'Embed tenant the user belongs to. Omit it to use the default embed tenant, named after your account.'],
    ['GenerateSession', 'embedTenantProfile', 'A readable `displayName` for the embed tenant, shown in the admin UI. Omit it to keep the saved one.'],
    ['GenerateSession', 'creatorMode', '`true` creates a [Creator Mode](/embedding/iframe/creator-mode) session, in which the user can build their own workbooks and dashboards. Creator Mode must be activated for your account: reach out to the [Cube support team](/admin/account-billing/support).'],
    ['GenerateSession', 'userAttributes', 'Attribute values for row-level security. See [User attributes](/reference/embed-apis/generate-session#user-attributes).'],
    ['GenerateSession', 'securityContext', "Security context for the user's Cube queries. It's saved on the user: an object replaces the saved one, `{}` clears it, and omitting the field keeps it."],
    ['GenerateSession', 'embedTheme', 'Colors of the AI chat. Cube keeps them for the user until the next Generate Session call for that user. A call without `embedTheme` resets them to the defaults. See [Set AI chat colors for a user](/embedding/iframe/customization#app-customization).'],
    ['GenerateSession', 'publicDashboardId', '`publicId` of a dashboard, the one its [embed URL](/embedding/iframe/dashboards) carries. The session grants the embed user read access to that dashboard only. Omit it to grant read access to every dashboard. Grants add up and are never taken back: once any session for an `externalId` omits it, that embed user can read every dashboard. Used only with `externalId`.'],
    ['GenerateSessionResponse', 'sessionId', 'Single-use session ID, valid for 5 minutes. Pass it to the embed, or exchange it for an embed token.'],
    ['EmbedDashboardComment', 'id', 'ID of the comment. Pass it as `commentId`.'],
    ['EmbedDashboardComment', 'dashboardId', "The dashboard's `publicId`."],
    ['EmbedDashboardComment', 'userId', "ID of the author's embed user, not of a Cube user: the two are numbered independently. Resolve it with the list of mentionable users. `null` once that embed user is deleted, since the comment outlives them."],
    ['EmbedDashboardComment', 'body', 'Comment text, up to 10,000 characters, stored and returned verbatim.'],
    ['EmbedDashboardComment', 'editedAt', 'When the author last edited the comment, or `null` if never.'],
    ['EmbedDashboardComment', 'removedAt', "`null` or absent: deleted comments aren't returned."],
    ['EmbedDashboardComment', 'createdAt', 'When the comment was posted.'],
    ['EmbedDashboardComment', 'isOwn', 'Whether the calling embed user wrote the comment. Use it to decide which controls to render.'],
    ['EmbedDashboardCommentThread', 'root', "The thread's first comment."],
    ['EmbedDashboardCommentThread', 'replies', 'Replies to the root, oldest first.'],
    ['EmbedDashboardCommentThread', 'resolvedAt', 'When the thread was resolved. `null` or absent while it is open, so test with `== null`.'],
    ['EmbedDashboardCommentThread', 'resolvedBy', 'ID of the embed user who resolved the thread. `null` or absent while it is open.'],
    ['EmbedMentionableUser', 'id', "ID of the embed user, matching `userId` on a comment."],
    ['CreateEmbedDashboardCommentBody', 'parentId', 'ID of the thread root to reply to. Omit it to start a thread.'],
    ['SetEmbedDashboardCommentResolvedBody', 'resolved', '`true` resolves the thread, `false` re-opens it.'],
  ];
  const PARAM_DESCRIBE = [
    ...['/api/v1/embed/dashboard/{publicId}/comments', '/api/v1/embed/dashboard/{publicId}/comments/mentionable-users'].flatMap((p) => [
      [p, 'get', 'first', 'Page size. Defaults to `100`. A larger value than `200` returns 200 items.'],
      [p, 'get', 'after', "The previous page's `pageInfo.endCursor`."],
    ]),
    ['/api/v1/embed/dashboard/{publicId}/comments', 'get', 'includeResolved', '`true` returns resolved threads as well as open ones.'],
    ['/api/v1/embed/dashboard/{publicId}/comments', 'get', 'resolvedOnly', '`true` returns only resolved threads. Takes precedence over `includeResolved`.'],
    ['/api/v1/embed/dashboard/{publicId}/comments/mentionable-users', 'get', 'search', 'Case-insensitive match on the username or email.'],
  ];
  // Operations specced as `200` that return `204 No Content`.
  const NO_CONTENT_OPS = [
    ['/api/v1/embed/dashboard/{publicId}/comments/{commentId}', 'delete', 'Comment deleted.'],
  ];
  const norm = (s) => s.replace(/\s+/g, ' ');
  const addText = (node, text, where, sep = ' ') => {
    // A nullable field keeps its description on the non-null `oneOf` branch until it is hoisted.
    const branch = node.oneOf?.find((b) => b.type !== 'null' && typeof b.description === 'string');
    const current = node.description ?? branch?.description;
    const dup = typeof current === 'string' && text.split(/(?<=\.)\s+/).find((s) => norm(current).includes(norm(s)));
    if (dup) {
      console.error(`Aborting: ${where} already says "${dup}" upstream; drop the addition.`);
      process.exit(1);
    }
    // Move the branch's text up only when it is the one extended, so a second upstream text survives.
    if (node.description === undefined && branch) delete branch.description;
    node.description = current ? `${current}${sep}${text}` : text;
  };
  for (const [p, m, text] of OP_APPEND) {
    const op = src.paths[p]?.[m];
    if (!op) {
      console.error(`Aborting: OP_APPEND ${m.toUpperCase()} ${p} not found (renamed upstream?)`);
      process.exit(1);
    }
    addText(op, text, `OP_APPEND ${m.toUpperCase()} ${p}`, '\n\n');
  }
  for (const [name, prop, text] of PROP_DESCRIBE) {
    const node = sch[name]?.properties?.[prop];
    if (!node) {
      console.error(`Aborting: PROP_DESCRIBE ${name}.${prop} not found (renamed upstream?)`);
      process.exit(1);
    }
    addText(node, text, `PROP_DESCRIBE ${name}.${prop}`);
  }
  for (const [p, m, name, text] of PARAM_DESCRIBE) {
    const param = src.paths[p]?.[m]?.parameters?.find((x) => x.name === name);
    if (!param) {
      console.error(`Aborting: PARAM_DESCRIBE ${m.toUpperCase()} ${p} ${name} not found (renamed upstream?)`);
      process.exit(1);
    }
    addText(param, text, `PARAM_DESCRIBE ${m.toUpperCase()} ${p} ${name}`);
  }
  for (const [p, m, description] of NO_CONTENT_OPS) {
    const op = src.paths[p]?.[m];
    if (!op?.responses?.['200'] || op.responses['204']) {
      console.error(`Aborting: NO_CONTENT_OPS ${m.toUpperCase()} ${p} has no 200 or already has a 204 (fixed upstream?)`);
      process.exit(1);
    }
    delete op.responses['200'];
    op.responses['204'] = { description };
  }
  // The same refused Scheduled operations, past their prose. Their request fields and
  // success responses describe the old behaviour (`true` resumes, the created task...),
  // so an operation refusing every call publishes no body and only its `403`, and a
  // pause-only update accepts just `{"isEnabled": false}`.
  const REFUSED_OPS = [
    ['/api/v1/deployments/{deploymentId}/scheduled-tasks', 'post', 'Scheduled tasks can no longer be created.'],
    ['/api/v1/deployments/{deploymentId}/report-deliveries', 'post', 'Report deliveries can no longer be created.'],
    ['/api/v1/deployments/{deploymentId}/report-deliveries/{id}', 'put', 'Report deliveries can no longer be edited or transferred.'],
    ['/api/v1/deployments/{deploymentId}/report-deliveries/{id}/resume', 'post', 'Report deliveries can no longer be resumed.'],
    ['/api/v1/deployments/{deploymentId}/notifications', 'post', 'Scheduled notifications can no longer be created.'],
    ['/api/v1/deployments/{deploymentId}/notifications/{id}/recipients', 'post', 'Recipients can no longer be added to a scheduled notification.'],
  ];
  for (const [p, m, refusal] of REFUSED_OPS) {
    const op = src.paths[p]?.[m];
    if (!op?.responses?.['200']) {
      console.error(`Aborting: REFUSED_OPS ${m.toUpperCase()} ${p} has no 200 response (changed upstream?)`);
      process.exit(1);
    }
    delete op.requestBody;
    op.deprecated = true;
    op.responses = { 403: { description: refusal } };
  }
  for (const [name, noun] of [['UpdateScheduledTaskInput', 'task'], ['UpdateNotificationInput', 'notification']]) {
    if (!sch[name]?.properties?.isEnabled) {
      console.error(`Aborting: ${name}.isEnabled not found (renamed upstream?)`);
      process.exit(1);
    }
    sch[name] = {
      properties: {
        isEnabled: {
          type: 'boolean',
          enum: [false],
          description: `Send \`false\` to pause the ${noun}. Any other body returns \`403\`, and a paused ${noun} can't be resumed.`,
        },
      },
      required: ['isEnabled'],
      type: 'object',
    };
  }
}

// 1. Filter to v1 REST paths, normalize keys (keep the real absolute path; drop a
//    trailing slash — a trailing slash breaks Mintlify dev), and clean tags +
//    operationIds.
const paths = {};
const operationIds = new Map();
const matchedExcludes = new Set();
let autoExcludedCount = 0;
let previewExcludedCount = 0;
for (const [key, val] of Object.entries(src.paths)) {
  if (!INCLUDE_PREFIXES.some((prefix) => key.startsWith(prefix))) continue;
  let newKey = key.length > 1 ? key.replace(/\/$/, '') : key; // drop trailing slash
  let kept = 0;
  for (const m of METHODS) {
    if (!val[m]) continue;
    // Drop explicitly hidden operations before they reach the spec or nav.
    const excludeKey = `${m.toUpperCase()} ${newKey}`;
    if (EXCLUDE_OPERATIONS.has(excludeKey)) {
      matchedExcludes.add(excludeKey);
      delete val[m];
      continue;
    }
    // Drop Cube-staff-only operations automatically — see SUPER_ADMIN_ONLY_MARKER above.
    if (typeof val[m].description === 'string' && val[m].description.includes(SUPER_ADMIN_ONLY_MARKER)) {
      autoExcludedCount++;
      delete val[m];
      continue;
    }
    // Drop preview operations — see PREVIEW_MARKER above.
    if (val[m][PREVIEW_MARKER] === true) {
      previewExcludedCount++;
      delete val[m];
      continue;
    }
    delete val[m][PREVIEW_MARKER];
    kept++;
    if (Array.isArray(val[m].tags)) {
      val[m].tags = val[m].tags.map(cleanTag);
    }
    // Mintlify shows the operation description as plain text, so move the prose
    // into x-mint.content (rendered as MDX) and keep a plain copy for SEO.
    applyDescription(val[m]);
    // Normalize acronyms and typography in the summary too (it drives the page
    // title AND slug), so "O Auth" reads "OAuth" everywhere, not just in the nav
    // tag, and `branch’s` does not percent-encode into the route.
    if (typeof val[m].summary === 'string') {
      val[m].summary = normalizeTypography(val[m].summary);
      for (const [re, repl] of ACRONYMS) val[m].summary = val[m].summary.replace(re, repl);
    }
    // strip "XxxController." prefix from operationId for clean page slugs
    if (typeof val[m].operationId === 'string') {
      val[m].operationId = val[m].operationId.replace(/^[^.]*\./, '');
      const prior = operationIds.get(val[m].operationId);
      if (prior) {
        console.error(
          `Aborting: operationId collision after normalization: ${val[m].operationId} ` +
            `(${prior} and ${m.toUpperCase()} ${newKey}).`
        );
        process.exit(1);
      }
      operationIds.set(val[m].operationId, `${m.toUpperCase()} ${newKey}`);
    }
  }
  if (!kept) continue; // every operation on this path was excluded
  if (paths[newKey]) {
    console.error(`Aborting: path collision after normalization: ${newKey} (from ${key}).`);
    process.exit(1);
  }
  paths[newKey] = val;
}

if (!Object.keys(paths).length) {
  console.error(`Aborting: no paths matched ${INCLUDE_PREFIXES.join(' / ')}. Check the source spec.`);
  process.exit(1);
}

// An EXCLUDE_OPERATIONS entry that matches nothing was likely renamed or moved
// upstream — silently letting it through would re-publish whatever it was meant
// to hide (some entries there exist specifically to keep staff-only operations
// out of the public docs), and `--check` can't catch this: both the committed
// and freshly generated output would contain the leak.
const unmatchedExcludes = [...EXCLUDE_OPERATIONS].filter((op) => !matchedExcludes.has(op));
if (unmatchedExcludes.length) {
  console.error(
    'Aborting: EXCLUDE_OPERATIONS entries matched nothing (renamed upstream?):\n  ' +
      unmatchedExcludes.join('\n  ')
  );
  process.exit(1);
}

// The SUPER_ADMIN_ONLY_MARKER auto-detection above is an exact-substring match against
// text authored in a different repo — it fails OPEN, not closed, if that text drifts
// (rewording, a dropped 🔒, a punctuation change). Two guards restore a fail-closed
// default without depending on the marker staying exact:
//
// Floor: the marker matched nothing at all. Today's spec always has staff-only
// operations, so zero is almost certainly "the marker stopped matching," not "there
// are none" — and if that ever becomes a real, deliberate zero, dropping this guard
// is a one-line edit made by a human looking at exactly this message.
if (!autoExcludedCount) {
  console.error(
    'Aborting: SUPER_ADMIN_ONLY_MARKER matched no operation. Did the marker text change upstream ' +
      '(packages/console-server/src/api/middlewares/validate-admin-access.ts in cubejs-enterprise)?'
  );
  process.exit(1);
}
// Residual scan: catch staff-only prose that slipped past the exact marker match —
// worded more loosely than the marker itself (just "super admin"/"super-admin", not
// the full sentence) so it still fires even when SUPER_ADMIN_ONLY_MARKER no longer
// matches. Covers a *partial* drift too: if only a newly-added operation is reworded
// while existing ones keep today's wording, autoExcludedCount stays non-zero and the
// floor guard above can't catch it — this scan is what does.
// NB: "super admin"/"super-admin" specifically, not the bare 🔒 — the same lock emoji
// also opens the unrelated (and legitimately public) ADMIN_ONLY_DOC_MARKER ("🔒 Admin only.").
const leakedStaffOnly = [];
for (const [p, ops] of Object.entries(paths)) {
  for (const m of METHODS) {
    const text = ops[m]?.['x-mint']?.content ?? ops[m]?.description ?? '';
    if (/super[-\s]?admins?\b/i.test(text)) leakedStaffOnly.push(`${m.toUpperCase()} ${p}`);
  }
}
if (leakedStaffOnly.length) {
  console.error(
    'Aborting: staff-only prose survived exclusion (SUPER_ADMIN_ONLY_MARKER stopped matching?):\n  ' +
      leakedStaffOnly.join('\n  ')
  );
  process.exit(1);
}

// Fail closed on the data-alert stripping above: abort if preview alert prose or
// an `alert` property survives (upstream reworded it, or another schema gained it).
{
  const leakedAlert = [];
  for (const [p, ops] of Object.entries(paths)) {
    for (const m of METHODS) {
      if (!ops[m]) continue;
      const text = `${ops[m]['x-mint']?.content ?? ''} ${ops[m].description ?? ''}`;
      if (/\bdata alerts?\b|`alert`/i.test(text)) leakedAlert.push(`${m.toUpperCase()} ${p}`);
    }
  }
  if (leakedAlert.length) {
    console.error(
      'Aborting: preview data-alert content survived stripping (upstream reworded it?):\n  ' +
        leakedAlert.join('\n  ')
    );
    process.exit(1);
  }
}

// 2. Transitive $ref schema closure.
function collectRefs(node, acc) {
  if (Array.isArray(node)) { node.forEach((n) => collectRefs(n, acc)); return; }
  if (node && typeof node === 'object') {
    for (const [k, v] of Object.entries(node)) {
      if (k === '$ref' && typeof v === 'string') {
        const m = v.match(/^#\/components\/schemas\/(.+)$/);
        if (m) acc.add(m[1]);
      } else collectRefs(v, acc);
    }
  }
}
const wanted = new Set();
collectRefs(paths, wanted);
const schemas = {};
const missing = [];
const queue = [...wanted];
while (queue.length) {
  const name = queue.shift();
  if (schemas[name]) continue;
  const def = src.components.schemas[name];
  if (!def) { missing.push(name); continue; }
  schemas[name] = def;
  const sub = new Set();
  collectRefs(def, sub);
  for (const s of sub) if (!schemas[s]) queue.push(s);
}
// Fail closed on the data-alert stripping: no published schema may carry an
// `alert` property at any depth (allOf/oneOf/inline objects included).
function hasAlertProperty(node) {
  if (Array.isArray(node)) return node.some(hasAlertProperty);
  if (!node || typeof node !== 'object') return false;
  if (node.properties && Object.prototype.hasOwnProperty.call(node.properties, 'alert')) return true;
  return Object.values(node).some(hasAlertProperty);
}
{
  const leaked = Object.keys(schemas).filter((name) => hasAlertProperty(schemas[name]));
  if (leaked.length) {
    console.error(
      'Aborting: preview data-alert property survived stripping (upstream added it elsewhere?):\n  ' +
        leaked.join('\n  ')
    );
    process.exit(1);
  }
}
// Hard-fail rather than shipping api.yaml with dangling $refs (broken docs).
if (missing.length) {
  console.error(
    'Aborting: referenced schemas not found in the source spec (broken $refs):\n  ' +
      missing.sort().join('\n  ') +
      '\nThe upstream spec likely renamed or removed these. Fix the mapping and re-run.'
  );
  process.exit(1);
}

// 2b. Hoist `description`/`deprecated` off a nullable field's non-null `oneOf`
// branch, where class-validator-jsonschema puts them. Renderers read both off the
// property schema, not a branch, so they otherwise never render. Scoped to exactly
// a two-branch, one-bare-null shape, so a genuine polymorphic oneOf — several real
// alternatives, each with its own description — is left alone.
function hoistNullableMeta(node) {
  if (Array.isArray(node)) { node.forEach(hoistNullableMeta); return; }
  if (!node || typeof node !== 'object') return;
  const branches = node.oneOf;
  if (Array.isArray(branches) && branches.length === 2) {
    const isBareNull = (b) => b && Object.keys(b).length === 1 && b.type === 'null';
    const branch = isBareNull(branches[0]) ? branches[1] : isBareNull(branches[1]) ? branches[0] : null;
    if (branch && typeof branch === 'object') {
      if (branch.description !== undefined && node.description === undefined) {
        node.description = branch.description;
        delete branch.description;
      }
      if (branch.deprecated !== undefined && node.deprecated === undefined) {
        node.deprecated = branch.deprecated;
        delete branch.deprecated;
      }
    }
  }
  for (const v of Object.values(node)) hoistNullableMeta(v);
}
// Per-user OIDC subjects (`subjectType`, the `{user_*}` sub placeholders) are
// gated behind the `useUserOidcTokens` tenant flag, not generally available.
// Strip them from the generated schemas. Remove once the feature ships.
{
  for (const [name, def] of Object.entries(schemas)) {
    if (/SubjectType$/.test(name) && Array.isArray(def.enum) && def.enum.includes('user')) {
      delete schemas[name];
      continue;
    }
    delete def.properties?.subjectType;
    if (Array.isArray(def.required)) def.required = def.required.filter((r) => r !== 'subjectType');
    for (const alt of def.properties?.subFormat?.oneOf ?? []) {
      if (typeof alt.pattern === 'string') {
        alt.pattern = alt.pattern.replace('|user_email|username|user_id', '').replace('.@+', '');
      }
    }
  }
}

// Fail closed: abort if the flagged OIDC fields survive (upstream pattern changed)
// or a `$ref` to a deleted `*SubjectType` schema is left dangling.
if (/subjectType|SubjectType|user_email|\{user_|\.@\+/.test(JSON.stringify({ paths, schemas }))) {
  console.error('Aborting: per-user OIDC fields survived stripping (did the upstream spec change?)');
  process.exit(1);
}

// Fail closed: abort if a flag-gated field stripped above survives (upstream
// renamed or reworded it).
{
  const json = JSON.stringify({ paths, schemas });
  const leaked = [
    /starterProject: demo|`demo`:/,
    /dashboardAppServingEnabled|customTimeGranularitiesEnabled|chartDownloadSettingsEnabled|createChartFromBuilderEnabled|useCustomTimeGranularities/,
    /notificationEmail|NotificationEmailUserSettingsInput/,
    /named publication target|publication target of this datasource|One run per target|`target` picks|no `target` is needed|`CLASSIC` or `APP`/,
    /promoteFromRunId|promotedFromRunId|EmbedDashboardBySlugResponseKind/,
  ].filter((re) => re.test(json));
  if (schemas.CreateDeploymentInputStarterProject?.enum?.includes('demo')) leaked.push('CreateDeploymentInputStarterProject: demo');
  for (const { pathIncludes, name } of DROPPED_PARAMS) {
    for (const [p, ops] of Object.entries(paths)) {
      if (!p.includes(pathIncludes)) continue;
      for (const m of METHODS) {
        if (ops[m]?.parameters?.some((param) => param.name === name)) leaked.push(`${m.toUpperCase()} ${p}: ${name}`);
      }
    }
  }
  for (const [name, props] of Object.entries(DROPPED_PROPS)) {
    for (const p of props) if (schemas[name]?.properties?.[p]) leaked.push(`${name}.${p}`);
  }
  if (leaked.length) {
    console.error('Aborting: flag-gated fields survived stripping (did the upstream spec change?):\n  ' + leaked.join('\n  '));
    process.exit(1);
  }
}

hoistNullableMeta(paths);
hoistNullableMeta(schemas);

// 3. Determine tag set + order (preferred order first, then any extras A–Z).
const presentTags = new Set();
for (const val of Object.values(paths)) {
  for (const m of METHODS) {
    if (val[m] && Array.isArray(val[m].tags) && val[m].tags[0]) presentTags.add(val[m].tags[0]);
  }
}
const extras = [...presentTags].filter((t) => !TAG_ORDER.includes(t)).sort();
if (extras.length) {
  console.log('Note: tags not in TAG_ORDER (appended A–Z):', extras.join(', '));
}
const orderedTags = [...TAG_ORDER.filter((t) => presentTags.has(t)), ...extras];

// 4. Assemble output doc (sorted schemas for stable diff).
const sortedSchemas = {};
Object.keys(schemas).sort().forEach((k) => { sortedSchemas[k] = schemas[k]; });

const out = {
  openapi: '3.1.0',
  info: {
    title: 'Cube Platform API',
    version: '1.0.0',
    description:
      'Programmatically manage Cube: deployments and everything scoped to them\n' +
      '(environments, folders, reports, workbooks, notifications, workspace, and agents),\n' +
      'plus account-level users, groups, policies, embedding, and AI settings. Data-model\n' +
      'authoring, dev mode, branches, and uploads live under /build/api/v1 — same host and\n' +
      'token, routed to the build pods.',
  },
  servers: [
    {
      url: 'https://{tenant}.cubecloud.dev',
      description: 'Your tenant host. Replace the whole host if you use a custom domain.',
      variables: { tenant: { default: 'your-tenant', description: 'Your Cube tenant subdomain' } },
    },
  ],
  security: [{ bearerAuth: [] }],
  tags: orderedTags.map((t) => ({ name: t })),
  paths,
  components: {
    // The public REST API authenticates with a token sent as
    // `Authorization: Bearer <token>` (an API key or an OAuth access token). The
    // source spec's scheme does not reflect the primary runtime auth, so override.
    securitySchemes: {
      bearerAuth: {
        type: 'http',
        scheme: 'bearer',
        description: 'Token authentication. Send `Authorization: Bearer <YOUR_TOKEN>`.',
      },
    },
    schemas: sortedSchemas,
  },
};

// Prose throughout `out` is authored in cubejs-enterprise, whose contributors can't see
// this site's routes, so a hyperlink to the pre-#11851 `cube.dev/docs/<path>` scheme can
// resurface anywhere in the document on any regeneration; scanning must happen here,
// pre-serialization, since a `yaml.dump` line-wrap can split a markdown link across lines.
const LEGACY_LINK_REWRITES = [
  ['https://cube.dev/docs/product/apis-integrations/rest-api', '/reference/core-data-apis/rest-api'],
];
const leakedLegacyLinks = [];
function rewriteString(s, loc) {
  let out = s;
  for (const [from, to] of LEGACY_LINK_REWRITES) out = out.split(from).join(to);
  if (/https?:\/\/cube\.dev\/docs\//.test(out)) leakedLegacyLinks.push(loc);
  return out;
}
function rewriteLegacyLinks(node, loc) {
  if (Array.isArray(node)) {
    node.forEach((n, i) => {
      const at = `${loc}[${i}]`;
      if (typeof n === 'string') node[i] = rewriteString(n, at);
      else rewriteLegacyLinks(n, at);
    });
    return;
  }
  if (!node || typeof node !== 'object') return;
  for (const [k, v] of Object.entries(node)) {
    const at = `${loc}.${k}`;
    if (typeof v === 'string') node[k] = rewriteString(v, at);
    else rewriteLegacyLinks(v, at);
  }
}
rewriteLegacyLinks(out, 'out');
if (leakedLegacyLinks.length) {
  console.error(
    'Aborting: legacy cube.dev/docs/ hyperlink(s) survived rewriting — add a LEGACY_LINK_REWRITES entry:\n  ' +
      leakedLegacyLinks.join('\n  ')
  );
  process.exit(1);
}

// 5. Group operations by tag (pages in source order within a tag) and capture,
//    per tag, its paths + the first operation's summary — used to build both the
//    docs.json nav and the intro-table rows.
const byTag = {};
const pathsForTag = {};
const summariesForTag = {};
for (const [p, val] of Object.entries(paths)) {
  for (const m of METHODS) {
    if (!val[m]) continue;
    const tag = (val[m].tags && val[m].tags[0]) || 'Other';
    (byTag[tag] = byTag[tag] || []).push(`${m.toUpperCase()} ${p}`);
    if (!(pathsForTag[tag] || []).includes(p)) (pathsForTag[tag] = pathsForTag[tag] || []).push(p);
    (summariesForTag[tag] = summariesForTag[tag] || []).push(val[m].summary || '');
  }
}

for (const [tag, { prefixes }] of Object.entries(RESOURCE_PATH_OVERRIDES)) {
  const tagPaths = pathsForTag[tag];
  const covered = (prefix, path) => path === prefix || path.startsWith(`${prefix}/`);
  if (
    !tagPaths?.length ||
    !tagPaths.every((path) => prefixes.some((prefix) => covered(prefix, path))) ||
    !prefixes.every((prefix) => tagPaths.some((path) => covered(prefix, path)))
  ) {
    console.error(`Aborting: RESOURCE_PATH_OVERRIDES entry for ${tag} does not match its paths.`);
    process.exit(1);
  }
}

for (const [tag, summary] of Object.entries(LINK_SUMMARY_OVERRIDES)) {
  if (!summariesForTag[tag]?.includes(summary)) {
    console.error(`Aborting: LINK_SUMMARY_OVERRIDES entry for ${tag} names no operation ("${summary}").`);
    process.exit(1);
  }
}

writeOrCheck(OUT, yaml.dump(out, { lineWidth: 100, noRefs: true }));
console.log('paths:', Object.keys(paths).length, '| schemas:', Object.keys(schemas).length, '| tags:', orderedTags.length);
if (autoExcludedCount) {
  console.log(`(${autoExcludedCount} Cube-staff-only operation(s) auto-excluded via SUPER_ADMIN_ONLY_MARKER)`);
}
if (previewExcludedCount) {
  console.log(`(${previewExcludedCount} preview operation(s) excluded via ${PREVIEW_MARKER})`);
}

// The tag's intro-table page: its LINK_SUMMARY_OVERRIDES entry, else its first
// operation whose slug Mintlify doesn't percent-encode (e.g. "/"): the link
// resolves either way, but `%2F` should not land in the docs source.
function linkSummaryForTag(tag) {
  if (LINK_SUMMARY_OVERRIDES[tag]) return LINK_SUMMARY_OVERRIDES[tag];
  const summaries = summariesForTag[tag] || [''];
  return summaries.find((s) => !kebab(s).includes('%')) ?? summaries[0];
}

const groups = orderedTags
  .filter((t) => byTag[t])
  .map((t) => ({ group: t, openapi: API_REF, pages: byTag[t] }));

// 6. Rewrite the api.yaml-backed nav groups in docs.json in place, preserving all
//    other nav (including the SCIM groups, which come from scim.yaml) and their order.
const docs = JSON.parse(fs.readFileSync(DOCS_JSON, 'utf8'));
let platformGroup = null;
(function find(node) {
  if (platformGroup || !node || typeof node !== 'object') return;
  if (Array.isArray(node)) return node.forEach(find);
  if (Array.isArray(node.pages) && node.pages.some((g) => g && g.openapi === API_REF)) {
    platformGroup = node;
    return;
  }
  Object.values(node).forEach(find);
})(docs);
if (!platformGroup) {
  console.error(`Aborting: no nav group backed by ${API_REF} found in docs.json.`);
  process.exit(1);
}
const nonApi = platformGroup.pages.filter((g) => !(g && g.openapi === API_REF));
platformGroup.pages = [...groups, ...nonApi];
writeOrCheck(DOCS_JSON, JSON.stringify(docs, null, 2) + '\n');

// 7. Regenerate the introduction's endpoint table between the AUTOGEN markers.
//    The entity link mirrors Mintlify's page slug (/api-reference/{kebab tag}/
//    {kebab summary}); the resource is the tag's common path prefix. The table
//    is emitted whole (header + rows + SCIM tail) because the markers have to
//    stay outside it — see INTRO_START above.
const intro = fs.readFileSync(INTRO_MDX, 'utf8');
const s = intro.indexOf(INTRO_START);
const e = intro.indexOf(INTRO_END);
if (s < 0 || e < 0 || e < s) {
  console.error(
    `Aborting: AUTOGEN markers not found in ${path.relative(ROOT, INTRO_MDX)}.\n` +
      `Add these two lines around (not inside) the endpoint table:\n` +
      `  ${INTRO_START}\n  ${INTRO_END}`
  );
  process.exit(1);
}
const rows = groups
  .map(
    (g) =>
      `| [${g.group}](/api-reference/${kebab(g.group)}/${kebab(linkSummaryForTag(g.group))}) ` +
      `| \`${RESOURCE_PATH_OVERRIDES[g.group]?.display ?? commonPathPrefix(pathsForTag[g.group])}\` | v1 |`
  )
  .join('\n');
const table = [INTRO_TABLE_HEAD, rows, INTRO_SCIM_ROWS].join('\n');
const newIntro =
  intro.slice(0, s + INTRO_START.length) + '\n\n' + table + '\n\n' + intro.slice(e);
writeOrCheck(INTRO_MDX, newIntro);

// 8. Under --check, fail loudly if anything drifted from the committed files.
if (CHECK) {
  if (staleFiles.length) {
    console.error(
      '\nOut of date with the source spec:\n  ' +
        staleFiles.join('\n  ') +
        '\n\nRun `node scripts/extract-api.mjs` (with SRC_SPEC set) and commit the result.'
    );
    process.exit(1);
  }
  console.log('\nAPI reference is up to date. ✓');
}
