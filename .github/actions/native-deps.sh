#!/usr/bin/env bash
# Keeps the compiled dependencies of the native module between CI runs. .github/actions/native-deps calls this.
#
#   key <name> <workflow file>   Print the name of the artifact. <name> tells apart the builds of a job.
#   restore                      Unpack the downloaded archive. If it's broken, leave nothing of it.
#   pack [<target>]              Create the archive after a debug build, with --target if one is given.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../.."

NATIVE=packages/cubejs-backend-native
CARGO_DIR="${CARGO_HOME:-$HOME/.cargo}"
# tar on Windows takes the C: of a native path for a host name
ARCHIVE_DIR="$(cd "$RUNNER_TEMP" && pwd)/native-deps"

case "$1" in
  key)
    NAME="$2"
    # Not the whole workflow: an edit to another job would compile them again
    JOB="$(awk -v name="$GITHUB_JOB:" '/^  [A-Za-z0-9_-]+:$/ { found = ($1 == name) } found' "$3")"
    # The versions of the crates in this repository are left out: every release changes them, and no dependency
    LOCK="$(git show "HEAD:$NATIVE/Cargo.lock" | awk 'BEGIN { RS = ""; ORS = "\n\n" } /\nsource = /')"
    MANIFESTS="$(git grep -hv '^version = ' HEAD -- "$NATIVE/Cargo.toml" 'rust/cube/*Cargo.toml' 'rust/cubesql/*Cargo.toml')"
    CONFIG="$(git rev-parse "HEAD:$NATIVE/rust-toolchain.toml" "HEAD:$NATIVE/.cargo" "HEAD:$NATIVE/package.json" \
      HEAD:.github/actions/native-deps.sh HEAD:.github/actions/native-deps)"
    test -n "$JOB"
    test -n "$LOCK"
    test -n "$MANIFESTS"
    HASH="$(git hash-object --stdin <<< "$JOB$LOCK$MANIFESTS$CONFIG")"
    echo "native-deps-$NAME-${HASH:0:16}"
    ;;
  restore)
    # -P: the archive has absolute paths. Timestamps are kept, because build scripts compare them.
    if ! zstd -dc "$ARCHIVE_DIR/deps.tar.zst" | tar -xPf -; then
      # Cargo would trust a file that was cut off
      rm -rf "$CARGO_DIR/registry" "$CARGO_DIR/git" "$NATIVE/target" "$ARCHIVE_DIR"
      exit 1
    fi
    rm -r "$ARCHIVE_DIR"
    ;;
  pack)
    # Without the crates of this repository, which are compiled in every build
    CRATES="$(awk 'BEGIN { RS = "" } /^\[\[package\]\]/ && !/\nsource = / { gsub(/"/, "", $4); print "-p", $4 }' "$NATIVE/Cargo.lock")"
    test -n "$CRATES"
    # shellcheck disable=SC2086 # one argument per word
    (cd "$NATIVE" && cargo clean --locked --profile dev ${2:+--target "$2"} $CRATES)
    mkdir -p "$ARCHIVE_DIR"
    CARGO_DIR="$(cd "$CARGO_DIR" && pwd)"
    # tar on Windows can't create a symlink before the file it points to, so the archive gets a copy of the file
    DEREFERENCE=
    if [[ "${RUNNER_OS:-}" == Windows ]]; then DEREFERENCE=--dereference; fi
    # -f: a download that failed can leave a part of the old archive
    # pax: the default format of GNU tar cuts timestamps to seconds
    tar --format=pax ${DEREFERENCE:+"$DEREFERENCE"} -cPf - "$CARGO_DIR/registry" "$CARGO_DIR/git" "$PWD/$NATIVE/target" |
      zstd -T0 -3 -f -o "$ARCHIVE_DIR/deps.tar.zst"
    ls -lh "$ARCHIVE_DIR"
    ;;
  *)
    echo "Unknown command: $1" >&2
    exit 1
    ;;
esac
