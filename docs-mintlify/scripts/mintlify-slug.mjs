/* eslint-disable */
import librarySlugify from '@sindresorhus/slugify';

// Mirrors `slugify` from @mintlify/common, which the Mintlify CLI bundles and no longer exposes.
// It drops apostrophes and percent-encodes non-ASCII, which a hand-rolled kebab-case gets wrong,
// emitting 404 links. Keep @sindresorhus/slugify on 2.x, the major version Mintlify uses.
function mintSlugify(title) {
  const encoded = encodeURIComponent(title.toLowerCase().trim().replace(/\s+/g, '-'));
  if (/%[0-9A-F]{2}/.test(encoded)) {
    return librarySlugify(encoded, {
      decamelize: false,
      preserveCharacters: ['%', '_'],
      lowercase: false,
    });
  }
  return librarySlugify(encoded, { decamelize: false, preserveCharacters: ['_'] });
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
