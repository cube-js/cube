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
CARGO_DIR="${CARGO_HOME:-$HOME/.cargo}"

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
    CONFIG="$(git rev-parse HEAD:rust/cubestore/rust-toolchain.toml HEAD:rust/cubestore/.cargo HEAD:.github/actions/cubestore-deps.sh)"
    test -n "$LOCK"
    test -n "$MANIFESTS"
    test -n "$JOB"
    HASH="$(git hash-object --stdin <<< "$LOCK$MANIFESTS$CONFIG$JOB")"
    echo "cubestore-deps-$TARGET-$PROFILE-${HASH:0:16}"
    ;;
  restore)
    # -P: the archive has absolute paths. Timestamps are kept, because build scripts compare them.
    if ! zstd -dc "$ARCHIVE_DIR/deps.tar.zst" | tar -xPf -; then
      # Cargo would trust a file that was cut off
      rm -rf "$CARGO_DIR/registry" "$CARGO_DIR/git" rust/cubestore/target "$ARCHIVE_DIR"
      exit 1
    fi
    rm -r "$ARCHIVE_DIR"
    ;;
  pack)
    # Without the crates of this repository, which are compiled in every build
    (cd rust/cubestore && cargo clean --profile "$PROFILE" ${2:+--target "$2"} --workspace -p cubeshared)
    mkdir -p "$ARCHIVE_DIR"
    # tar on Windows takes the C: of a native path for a host name
    CARGO_DIR="$(cd "$CARGO_DIR" && pwd)"
    # tar on Windows can't create a symlink before the file it points to, so the archive gets a copy of the file
    DEREFERENCE=
    if [[ "${RUNNER_OS:-}" == Windows ]]; then DEREFERENCE=--dereference; fi
    # -f: a download that failed can leave a part of the old archive
    # pax: the default format of GNU tar cuts timestamps to seconds
    tar --format=pax ${DEREFERENCE:+"$DEREFERENCE"} -cPf - "$CARGO_DIR/registry" "$CARGO_DIR/git" "$PWD/rust/cubestore/target" |
      zstd -T0 -3 -f -o "$ARCHIVE_DIR/deps.tar.zst"
    ls -lh "$ARCHIVE_DIR"
    ;;
  *)
    echo "Unknown command: $1" >&2
    exit 1
    ;;
esac
