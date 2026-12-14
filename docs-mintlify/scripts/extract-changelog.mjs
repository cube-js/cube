/* eslint-disable */
// Extractor: turns the hand-written "Keep a Changelog"-style CHANGELOG.md of the
// platform client package (in the private cube cloud monorepo) into the Mintlify
// changelog page api-reference/changelog.mdx (a vertical <Update> timeline with
// an RSS feed). Run it in the same step where you re-extract the OpenAPI spec
// (extract-api.mjs) so the API reference and its changelog ship together.
//
// The source CHANGELOG.md is NOT in this repo, so there is no hardcoded path —
// point the script at it via the SRC_CHANGELOG env var (a CLI path arg also works):
//
//   SRC_CHANGELOG=/path/to/platform-client/CHANGELOG.md node scripts/extract-changelog.mjs
//   node scripts/extract-changelog.mjs /path/to/platform-client/CHANGELOG.md
//
// The leak check also reads the console server's public OpenAPI spec, the one
// extract-api.mjs reads. It finds it next to the platform client package
// (../console-server/open-api-spec-public-v3.1.yaml); set SRC_SPEC to override.
//
// Expected source format (Keep a Changelog, https://keepachangelog.com):
//
//   # Changelog
//
//   ## [1.2.0] - 2026-06-06
//   ### Added
//   - New workbook publish endpoint.
//   ### Fixed
//   - Corrected report refresh response.
//
//   ## [1.1.0] - 2026-05-20
//   ...
//
// Each `## [version] - date` release becomes one <Update> block; its `### Added`
// / `### Fixed` / ... subsection names become the entry's tags.
import fs from 'fs';
import path from 'path';

// Load docs-mintlify/.env (SRC_CHANGELOG etc.) if present. A real env var or CLI
// arg still wins, since loadEnvFile does not clobber already-set process.env keys.
const envPath = path.join(import.meta.dirname, '..', '.env');
if (fs.existsSync(envPath)) process.loadEnvFile(envPath);

const srcArg = process.argv[2] || process.env.SRC_CHANGELOG;
if (!srcArg) {
  console.error(
    'No source changelog provided. Set the SRC_CHANGELOG env var (or pass a path arg):\n' +
      '  SRC_CHANGELOG=/path/to/platform-client/CHANGELOG.md node scripts/extract-changelog.mjs\n' +
      '  node scripts/extract-changelog.mjs /path/to/platform-client/CHANGELOG.md\n\n' +
      'The CHANGELOG.md lives in the platform client package in the cube cloud\n' +
      'monorepo and is not committed to this repo.'
  );
  process.exit(1);
}
const SRC = path.resolve(srcArg);
if (!fs.existsSync(SRC)) {
  console.error(`Source changelog not found: ${SRC}`);
  process.exit(1);
}
const OUT = path.join(import.meta.dirname, '..', 'api-reference', 'changelog.mdx');

const raw = fs.readFileSync(SRC, 'utf8');
const lines = raw.split(/\r?\n/);

// Parse `## [version] - date` (or `## version - date`) release headings and the
// lines that follow up to the next release heading.
const RELEASE_RE = /^##\s+\[?([^\]\s]+)\]?\s*[-–—]\s*(\d{4}-\d{2}-\d{2})\s*$/;
const releases = [];
let current = null;
for (const line of lines) {
  const m = line.match(RELEASE_RE);
  if (m) {
    current = { version: m[1], date: m[2], body: [] };
    releases.push(current);
  } else if (current) {
    current.body.push(line);
  }
}

if (!releases.length) {
  console.error(
    'Aborting: no releases parsed from the source changelog.\n' +
      'Expected headings like `## [1.2.0] - 2026-06-06`. Check the source format.'
  );
  process.exit(1);
}

// Collect `### Section` names within a release body to use as tags.
function tagsFor(body) {
  const tags = [];
  for (const line of body) {
    const m = line.match(/^###\s+(.+?)\s*$/);
    if (m && !tags.includes(m[1])) tags.push(m[1]);
  }
  return tags;
}

// Trim leading/trailing blank lines and indent body two spaces so it nests
// cleanly inside the <Update> JSX block.
function indentBody(body) {
  const trimmed = [...body];
  while (trimmed.length && trimmed[0].trim() === '') trimmed.shift();
  while (trimmed.length && trimmed[trimmed.length - 1].trim() === '') trimmed.pop();
  return trimmed.map((l) => (l.trim() === '' ? '' : `  ${l}`)).join('\n');
}

// The source ships in the npm package too, so it links docs pages absolutely;
// on the docs site those links are root-relative.
for (const r of releases) {
  r.body = r.body.map((l) => l.replaceAll('](https://docs.cube.dev/', '](/'));
}

// Names a Platform API reader can't use: server controller names, the console's
// GraphQL API, feature flags. Fail closed so a leak in the source never ships.
const INTERNAL_RE = [
  [/\b\w+Controller\b/, 'a server controller name'],
  [/GraphQL|\bmutations?\b/i, 'the GraphQL API'],
  [/`use(D3|[A-Z])\w*`\s+(tenant[- ](level[- ])?)?flags?\b|\bfeature[- ]flags?\b/i, 'a feature flag'],
  [/@OpenAPI\b/, 'a server decorator'],
];
// operationIds are generator keys, not something a reader calls: entries name an
// operation by its method and path. Every camelCase word is checked, in backticks
// or not; one-word ids such as `status` are skipped, since they collide with field names.
// The ids come from the unfiltered source spec, not api.yaml: the changelog is where
// operations the reference leaves out (excluded, staff-only, preview) get named.
// SRC_SPEC is the spec extract-api.mjs reads; by default, the console server's spec
// next to the platform client package the changelog belongs to.
const SPEC = path.resolve(
  process.env.SRC_SPEC ||
    path.join(path.dirname(SRC), '..', 'console-server', 'open-api-spec-public-v3.1.yaml')
);
if (!fs.existsSync(SPEC)) {
  console.error(
    `Aborting: source spec not found: ${SPEC}\n` +
      'The leak check needs it. Set SRC_SPEC to the spec extract-api.mjs reads.'
  );
  process.exit(1);
}
const OPERATION_IDS = new Set(
  [...fs.readFileSync(SPEC, 'utf8').matchAll(/^\s*operationId:\s*["']?(?:\w+\.)?(\w+)["']?\s*$/gm)]
    .map((m) => m[1])
    .filter((id) => /[A-Z]/.test(id))
);
if (!OPERATION_IDS.size) {
  console.error(`Aborting: found no operationIds in ${SPEC}, so the leak check would pass anything.`);
  process.exit(1);
}
const leaks = [];
for (const r of releases) {
  for (const l of r.body) {
    for (const [re, what] of INTERNAL_RE) {
      const m = l.match(re);
      if (m) leaks.push(`  v${r.version}: ${what}: ${m[0]}`);
    }
    for (const [id] of l.matchAll(/\b[a-z]\w*[A-Z]\w*/g)) {
      if (OPERATION_IDS.has(id)) leaks.push(`  v${r.version}: an operationId: ${id}`);
    }
  }
}
if (leaks.length) {
  console.error(
    'Aborting: the source changelog names internals a Platform API reader cannot use.\n' +
      'Rewrite these entries in the source CHANGELOG.md:\n' +
      leaks.join('\n')
  );
  process.exit(1);
}

const blocks = releases.map((r) => {
  const tags = tagsFor(r.body);
  const tagsAttr = tags.length ? ` tags={${JSON.stringify(tags)}}` : '';
  return (
    `<Update label="${r.date}" description="v${r.version}"${tagsAttr}>\n` +
    `${indentBody(r.body)}\n` +
    `</Update>`
  );
});

const out =
  `---\n` +
  `title: Changelog\n` +
  `description: Release notes for the Cube Platform API and its TypeScript client.\n` +
  `rss: true\n` +
  `---\n\n` +
  `{/* GENERATED FILE — do not edit by hand. */}\n` +
  `{/* Run scripts/extract-changelog.mjs against the platform client CHANGELOG.md. */}\n\n` +
  `Each release of [\`@cube-dev/platform-client\`](/api-reference/introduction#client-libraries) lists the Platform API changes it ships.\n\n` +
  blocks.join('\n\n') +
  `\n`;

fs.writeFileSync(OUT, out);
console.log('Wrote', OUT);
console.log('releases:', releases.length, '| latest:', releases[0].version, releases[0].date);
