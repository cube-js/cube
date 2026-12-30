#!/usr/bin/env bash
# Keeps the compiled dependencies of Cube Store between CI runs. The callers find, download and upload the artifact.
#
#   key <target> <job>   Print the name of the artifact. <job> is the definition of the calling job.
#   restore              Unpack the downloaded archive. If it's broken, leave nothing of it.
#   pack [<target>]      Create the archive after a build, for a build with --target if one is given.
#
# DEPS_PROFILE is the Cargo profile of the build: release (default), or dev, which cargo test uses.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../.."

PROFILE="${DEPS_PROFILE:-release}"
ARCHIVE_DIR=rust/cubestore/downloaded/deps

git() {
  # In a container job, the checkout belongs to another user
  command git -c safe.directory='*' "$@"
}

case "$1" in
  key)
    TARGET="$2"
    JOB="$3"
    # The versions of the crates in this repository are left out: every release changes them, and no dependency
    LOCK="$(git show HEAD:rust/cubestore/Cargo.lock | awk 'BEGIN { RS = ""; ORS = "\n\n" } /\nsource = /')"
    MANIFESTS="$(git grep -hv '^version = ' HEAD -- 'rust/cubestore/*Cargo.toml' rust/cube/cubeshared/Cargo.toml)"
    CONFIG="$(git rev-parse HEAD:rust/cubestore/rust-toolchain.toml HEAD:rust/cubestore/.cargo \
      HEAD:.github/actions/cubestore-deps.sh HEAD:.github/actions/deps-archive.sh)"
    test -n "$LOCK"
    test -n "$MANIFESTS"
    test -n "$JOB"
    HASH="$(git hash-object --stdin <<< "$LOCK$MANIFESTS$CONFIG$JOB")"
    echo "cubestore-deps-$TARGET-$PROFILE-${HASH:0:16}"
    ;;
  restore)
    ./.github/actions/deps-archive.sh restore "$ARCHIVE_DIR" rust/cubestore/target
    ;;
  pack)
    # Without the crates of this repository, which are compiled in every build
    (cd rust/cubestore && cargo clean --profile "$PROFILE" ${2:+--target "$2"} --workspace -p cubeshared)
    ./.github/actions/deps-archive.sh pack "$ARCHIVE_DIR" rust/cubestore/target
    ;;
  *)
    echo "Unknown command: $1" >&2
    exit 1
    ;;
esac
