#!/usr/bin/env bash
# Prints the arguments with which Cargo builds the crates of this repository at another optimization level.
# Dependencies are not named, so they are compiled the same way at every level.
#
#   cubestore-opt-level.sh <level>
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../.."

LEVEL="$1"
# From git, because the file has CRLF on Windows. In a container job, the checkout belongs to another user.
LOCK="$(git -c safe.directory='*' show HEAD:rust/cubestore/Cargo.lock)"
# Only dependencies have a source
CRATES="$(awk 'BEGIN { RS = "" } /^\[\[package\]\]/ && !/\nsource = / { gsub(/"/, "", $4); print $4 }' <<< "$LOCK")"
test -n "$CRATES"
for CRATE in $CRATES; do
  printf -- '--config profile.release.package.%s.opt-level=%s ' "$CRATE" "$LEVEL"
done
