/* eslint-disable */
// Use Mintlify's own slugifier: it drops apostrophes and percent-encodes non-ASCII, which a
// hand-rolled kebab-case gets wrong, emitting 404 links. The subpath isn't in
// @mintlify/common's `exports`, so import it by file URL and fail loudly.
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
function kebab(s) {
  return mintSlugify(normalizeTypography(String(s).trim()).replace(/,/g, ''));
}

// An operation page's route. Mintlify drops `/` and `.` from the summary before
// slugifying it: "Latest build/compile status" -> `latest-buildcompile-status`.
export function operationHref(tag, summary) {
  return `/api-reference/${kebab(tag)}/${kebab(String(summary).replace(/[/.]/g, ''))}`;
}
