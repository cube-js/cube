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
# PNG, JPEG and WebP images get a URL that serves each browser the lightest
# format it accepts (AVIF, WebP) at a compressed quality. SVG, GIF and video get
# a plain URL: the operations would add preserveAspectRatio="none" to an SVG.
#
# Every upload gets a new URL. To change an image, upload the new file and
# update the reference in the same PR.
#
# Uploads are signed, so UPLOADCARE_SECRET_KEY must hold the Uploadcare
# project's secret key. The script also needs curl and openssl.

set -euo pipefail

# The Cube project's public key. It names the project; uploads also need a signature.
PUBLIC_KEY="bcd49eb0fe57ebd8785e"
CDN_BASE="https://lgo0ecceic.ucarecd.net"

usage() {
  # Print the header comment, up to the first line that isn't a comment.
  awk 'NR == 1 { next } !/^#/ { exit } { sub(/^# ?/, ""); print }' "$0"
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

# The uploaded file's extension decides the URL's image operations, so the name keeps it.
EXT="$(basename "$SRC" | sed -n 's/.*\.\([A-Za-z0-9]\{1,\}\)$/\1/p' | tr '[:upper:]' '[:lower:]')"
if [[ -n "$EXT" && "$NAME" != *.* ]]; then
  NAME="${NAME}.${EXT}"
fi
NAME_EXT="$(printf '%s' "${NAME##*.}" | tr '[:upper:]' '[:lower:]')"
if [[ -n "$EXT" && "$NAME_EXT" != "$EXT" ]]; then
  echo "error: name must keep the file's extension (.${EXT}): $NAME" >&2
  exit 1
fi

if [[ -z "${UPLOADCARE_SECRET_KEY:-}" ]]; then
  echo "error: UPLOADCARE_SECRET_KEY is not set. Uploads are signed with the" >&2
  echo "  Uploadcare project's secret key: ask the docs team for it." >&2
  exit 1
fi

# A signature is the HMAC-SHA256 of the expiry time, keyed with the secret key.
EXPIRE="$(( $(date +%s) + 600 ))"
SIGNATURE="$(printf '%s' "$EXPIRE" | openssl dgst -sha256 -hmac "$UPLOADCARE_SECRET_KEY" | sed 's/^.*= //')"

# Quote the path for curl's -F syntax, where ';' and ',' would otherwise split it.
SRC_QUOTED="${SRC//\\/\\\\}"
SRC_QUOTED="${SRC_QUOTED//\"/\\\"}"

RESPONSE="$(curl -sS https://upload.uploadcare.com/base/ \
  --form-string "UPLOADCARE_PUB_KEY=${PUBLIC_KEY}" \
  --form-string "UPLOADCARE_STORE=1" \
  --form-string "signature=${SIGNATURE}" \
  --form-string "expire=${EXPIRE}" \
  -F "file=@\"${SRC_QUOTED}\";filename=${NAME}")"

UUID="$(printf '%s' "$RESPONSE" | sed -n 's/.*"file": *"\([0-9a-f-]\{36\}\)".*/\1/p')"
if [[ -z "$UUID" ]]; then
  echo "error: upload failed: $RESPONSE" >&2
  exit 1
fi

case "$EXT" in
  png|jpg|jpeg|webp) OPERATIONS="-/format/auto/-/quality/smart/" ;;
  *)                 OPERATIONS="" ;;
esac

URL="${CDN_BASE}/${UUID}/${OPERATIONS}${NAME}"

STATUS="$(curl -sS -o /dev/null -w '%{http_code}' "$URL" || true)"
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
