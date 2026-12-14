#!/bin/bash
# Tells the publish workflow what kind of release a tag is. A tag doesn't say which branch
# it was cut from, so compare versions instead: an LTS patch (v1.6.78 after v1.8.34) must
# not move the floating Docker tags.
#
# Reads GITHUB_REF and REPO_URL, writes is_stable, is_latest and branch to GITHUB_OUTPUT.
set -eo pipefail

VERSION=${GITHUB_REF#refs/tags/}
STABLE_RE='^v[0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3}$'
RETRY_SECONDS=${DETECT_RELEASE_RETRY_SECONDS:-10}

for attempt in 1 2 3 4 5; do
  if REFS=$(git ls-remote --tags --refs "$REPO_URL" 'v*'); then
    break
  fi
  if [ "$attempt" = 5 ]; then
    echo "::error::Can't list tags of $REPO_URL"
    exit 1
  fi
  sleep $((attempt * RETRY_SECONDS))
done

RELEASES=$(echo "$REFS" | sed 's|.*refs/tags/||' | { grep -E "$STABLE_RE" || true; } | sort -V)
HIGHEST=$(echo "$RELEASES" | tail -n 1)

if [ -z "$HIGHEST" ]; then
  echo "::error::No release tags found in $REPO_URL"
  exit 1
fi

IS_STABLE=false
IS_LATEST=false

if [[ $VERSION =~ $STABLE_RE ]]; then
  IS_STABLE=true
  if [ "$VERSION" = "$HIGHEST" ]; then
    IS_LATEST=true
  fi
fi

# Releases of an older minor version are cut from its LTS branch.
BASE=${VERSION%%-*}
MINOR=${BASE%.*}
HIGHEST_MINOR=${HIGHEST%.*}
BRANCH=master
if [ "$MINOR" != "$HIGHEST_MINOR" ] \
  && [ "$(printf '%s\n%s\n' "$MINOR" "$HIGHEST_MINOR" | sort -V | head -n 1)" = "$MINOR" ]; then
  BRANCH="lts/${MINOR}"
fi

echo "Tag: $VERSION, highest release: $HIGHEST, stable: $IS_STABLE, latest: $IS_LATEST, branch: $BRANCH"

{
  echo "is_stable=${IS_STABLE}"
  echo "is_latest=${IS_LATEST}"
  echo "branch=${BRANCH}"
} >> "$GITHUB_OUTPUT"
