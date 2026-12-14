/* eslint-disable */
// The route slugs Mintlify gives OpenAPI pages, shared by extract-api.mjs and
// extract-changelog.mjs so their links to api-reference pages can't drift apart.
//
// Links must be byte-identical to the routes Mintlify generates, so borrow its own
// slugifier instead of approximating it: it drops apostrophes ("dashboard's" ->
// "dashboards") and percent-encodes non-ASCII and "/" — a hand-rolled kebab-case
// would silently emit 404 links. The subpath is not in @mintlify/common's `exports`,
// so import it by file URL, and fail loudly rather than fall back to a guess.
import path from 'path';
import { pathToFileURL } from 'url';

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
export function normalizeTypography(s) {
  return s.replace(/[‘’]/g, "'").replace(/[“”]/g, '"').replace(/[–—]/g, '-');
}

// Mintlify's route slug for a tag group or operation page. The slugifier
// percent-encodes a comma (`%2C`), but the routes Mintlify serves drop it, so
// strip commas first.
export function kebab(s) {
  return mintSlugify(normalizeTypography(String(s).trim()).replace(/,/g, ''));
}
