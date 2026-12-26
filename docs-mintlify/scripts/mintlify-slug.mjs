/* eslint-disable */

// Upstream summaries arrive with typographic punctuation, which Mintlify would
// keep in the page route (`branch’s`), so links to it need percent-encoding. Fold
// it to ASCII so titles read the same and routes stay legible.
export function normalizeTypography(s) {
  return s.replace(/[‘’]/g, "'").replace(/[“”]/g, '"').replace(/[–—]/g, '-');
}

// Mirrors `prepareStringToBeValidFilename` from @mintlify/common, which names the
// pages Mintlify generates from an OpenAPI spec. The Mintlify CLI bundles it and
// doesn't export it. Don't use Mintlify's `slugify` here: it makes heading anchors,
// and its result differs from the page route for some punctuation, such as `'s`.
function routeSegment(s) {
  return s
    .replaceAll(' ', '-')
    .replace(/\{.*?\}/g, '-')
    .replace(/^-/, '')
    .replace(/-$/, '')
    .replace(/[{}(),.'\n\/]/g, '')
    .replaceAll('--', '-')
    .toLowerCase();
}

// Percent-encodes what is left, such as a `?`, which would otherwise end the path.
function encodedSegment(s) {
  return encodeURIComponent(routeSegment(normalizeTypography(String(s).trim())));
}

// The link to an operation's page.
export function operationHref(tag, summary) {
  return `/api-reference/${encodedSegment(tag)}/${encodedSegment(summary)}`;
}
