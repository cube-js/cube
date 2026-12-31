#!/usr/bin/env bash
# Prints the name of the artifact with the native module: <prefix>-<hash>.node
#
#   native-artifact.sh <prefix> <workflow file>
#
# The hash covers everything the module is built from. The definition of the calling job is included for
# the image, toolchain and build command.
# The scripts of native-deps are included because they change its key: master has to compile and keep the
# dependencies again, or PRs find none.
set -euo pipefail

PREFIX="$1"
WORKFLOW="$2"

cd "$(dirname "${BASH_SOURCE[0]}")/../.."

# Not the whole workflow: an edit to another job would rebuild the module
JOB="$(awk -v name="$GITHUB_JOB:" '/^  [A-Za-z0-9_-]+:$/ { found = ($1 == name) } found' "$WORKFLOW")"
test -n "$JOB"
NATIVE=HEAD:packages/cubejs-backend-native
# In a container job, the checkout belongs to another user
TREES="$(git -c safe.directory='*' rev-parse HEAD:rust/cube HEAD:rust/cubesql \
  "$NATIVE/src" "$NATIVE/python" "$NATIVE/.cargo" "$NATIVE/Cargo.toml" "$NATIVE/Cargo.lock" \
  "$NATIVE/rust-toolchain.toml" "$NATIVE/package.json" \
  HEAD:.github/actions/native-deps.sh HEAD:.github/actions/native-deps HEAD:.github/actions/deps-archive.sh)"
echo "$TREES" >&2
echo "$PREFIX-$(sha256sum <<< "$TREES$JOB" | cut -c1-16).node"
