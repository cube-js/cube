#!/bin/bash
# Waits until Yarn can resolve and download every published package at the lerna.json version.
# The registry CDN can lag behind `lerna publish` for minutes, and installs of the new release
# then fail with YN0082 "No candidates found", or YN0035 when only the tarball is missing.
set -eo pipefail

TIMEOUT_SECONDS=${NPM_WAIT_TIMEOUT_SECONDS:-1800}
INTERVAL_SECONDS=${NPM_WAIT_INTERVAL_SECONDS:-15}

VERSION=$(jq -r .version lerna.json)
REGISTRY=$(yarn config get npmRegistryServer)
# The workspaces `lerna publish` publishes
PENDING=($(jq -r 'select(.private != true) | .name' packages/*/package.json rust/*/package.json))
echo "Waiting for ${#PENDING[@]} packages at ${VERSION} on ${REGISTRY}"

DEADLINE=$((SECONDS + TIMEOUT_SECONDS))

# The version can be listed before its tarball can be downloaded
has_tarball() {
  curl --silent --fail --head --location --max-time 20 --output /dev/null \
    "${REGISTRY}/$1/-/${1##*/}-${VERSION}.tgz"
}

while true; do
  SPECS=()
  for name in "${PENDING[@]}"; do
    SPECS+=("${name}@${VERSION}")
  done

  # `yarn npm info` falls back to the latest version when the requested one is unknown,
  # so availability is checked by the version it returns, not by the exit code
  LISTED=$(
    { yarn npm info "${SPECS[@]}" --fields name,version --json || true; } \
      | jq -r --arg version "$VERSION" 'select(.version == $version) | .name'
  )

  MISSING=()
  for name in "${PENDING[@]}"; do
    if ! grep -qxF -- "$name" <<< "$LISTED"; then
      MISSING+=("$name")
    elif ! has_tarball "$name"; then
      MISSING+=("$name (no tarball)")
    fi
  done

  if [ ${#MISSING[@]} -eq 0 ]; then
    echo "All packages are available"
    exit 0
  fi

  if [ $SECONDS -ge $DEADLINE ]; then
    echo "Timed out, still missing at ${VERSION}:"
    printf '  %s\n' "${MISSING[@]}"
    exit 1
  fi

  echo "${#MISSING[@]} packages are not available yet:"
  printf '  %s\n' "${MISSING[@]}"
  PENDING=("${MISSING[@]% (no tarball)}")
  sleep "$INTERVAL_SECONDS"
done
