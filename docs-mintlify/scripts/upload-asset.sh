#!/usr/bin/env bash
# Upload a media file to Uploadcare, Cube's media CDN, and print its URL.
#
# Usage:
#   ./scripts/upload-asset.sh <local-file> [<name>]
#
# Examples:
#   ./scripts/upload-asset.sh ./snowflake.svg
#   ./scripts/upload-asset.sh ~/Desktop/Screenshot.png query-history-dark.png
#
# <name> is the filename at the end of the URL, in kebab-case. It defaults to the
# local file's name. The CDN ignores it: it is there for people reading the page.
#
# Images get a URL that serves each browser the lightest format it accepts
# (AVIF, WebP) at a compressed quality. Video and GIFs get a plain URL.
#
# Every upload gets a new URL. To change an image, upload the new file and
# update the reference in the same PR.

set -euo pipefail

# The Cube project's public key. It is public by design: it can upload, not read or delete.
PUBLIC_KEY="bcd49eb0fe57ebd8785e"
CDN_BASE="https://lgo0ecceic.ucarecd.net"

usage() {
  sed -n '2,18p' "$0" | sed 's/^# \{0,1\}//'
  exit 1
}

if [[ $# -lt 1 || $# -gt 2 ]]; then
  usage
fi

SRC="$1"
NAME="$(basename "${2:-$1}")"

if [[ ! -f "$SRC" ]]; then
  echo "error: source file not found: $SRC" >&2
  exit 1
fi

if [[ ! "$NAME" =~ ^[A-Za-z0-9._-]+$ ]]; then
  echo "error: name must use only letters, digits, '.', '_' and '-': $NAME" >&2
  echo "  Pass a kebab-case name as the second argument." >&2
  exit 1
fi

RESPONSE="$(curl -sS https://upload.uploadcare.com/base/ \
  --form-string "UPLOADCARE_PUB_KEY=${PUBLIC_KEY}" \
  --form-string "UPLOADCARE_STORE=1" \
  -F "file=@${SRC};filename=${NAME}")"

UUID="$(printf '%s' "$RESPONSE" | sed -n 's/.*"file": *"\([0-9a-f-]\{36\}\)".*/\1/p')"
if [[ -z "$UUID" ]]; then
  echo "error: upload failed: $RESPONSE" >&2
  exit 1
fi

case "$(printf '%s' "$NAME" | tr '[:upper:]' '[:lower:]')" in
  *.png|*.jpg|*.jpeg|*.webp|*.svg) OPERATIONS="-/format/auto/-/quality/smart/" ;;
  *)                               OPERATIONS="" ;;
esac

URL="${CDN_BASE}/${UUID}/${OPERATIONS}${NAME}"

STATUS="$(curl -s -o /dev/null -w '%{http_code}' "$URL")"
if [[ "$STATUS" != "200" ]]; then
  echo "error: uploaded, but the CDN answered ${STATUS} for ${URL}" >&2
  exit 1
fi

echo "✓ uploaded"
echo "  ${URL}"

# Copy URL to clipboard on macOS.
if command -v pbcopy >/dev/null 2>&1; then
  printf '%s' "$URL" | pbcopy
  echo "  (copied to clipboard)"
fi
