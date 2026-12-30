#!/usr/bin/env bash
# Keeps the compiled dependencies of Cube Store between CI runs. The callers find, download and upload the artifact.
#
#   key <target> <job>   Print the name of the artifact. <job> is the definition of the calling job.
#   restore [<target>]   Unpack the downloaded archive. If it's broken, leave nothing of it.
#                        Sets the output `exact` to true if it was packed with the same versions of all crates.
#   pack [<target>]      Create the archive after a build.
#
# <target> of restore and pack is the one of a build with --target.
#
# The versions are not in the name, so that a changed Cargo.lock starts from the newest archive and Cargo compiles
# only what changed. The caller packs a new archive then.
#
# DEPS_PROFILE is the Cargo profile of the build: release (default), or dev, which cargo test uses.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../.."

PROFILE="${DEPS_PROFILE:-release}"
ARCHIVE_DIR=rust/cubestore/downloaded/deps
# Packed with the target directory
VERSIONS=rust/cubestore/target/deps-versions

git() {
  # In a container job, the checkout belongs to another user
  command git -c safe.directory='*' "$@"
}

versions() {
  # The versions of the crates in this repository are left out: every release changes them, and no dependency
  LOCK="$(git show HEAD:rust/cubestore/Cargo.lock | awk 'BEGIN { RS = ""; ORS = "\n\n" } /\nsource = /')"
  MANIFESTS="$(git grep -hv '^version = ' HEAD -- 'rust/cubestore/*Cargo.toml' rust/cube/cubeshared/Cargo.toml)"
  test -n "$LOCK"
  test -n "$MANIFESTS"
  printf '%s\n\n%s\n' "$LOCK" "$MANIFESTS"
}

# Names of the crates in the current Cargo.lock that the archive doesn't have in the same version
changed_crates() {
  awk 'BEGIN { RS = "" } !/^\[\[package\]\]/ { next } NR == FNR { old[$0]; next } !($0 in old) { gsub(/"/, "", $4); print $4 }' \
    "$VERSIONS" "$1" | sort -u
}

case "$1" in
  key)
    TARGET="$2"
    JOB="$3"
    CONFIG="$(git rev-parse HEAD:rust/cubestore/rust-toolchain.toml HEAD:rust/cubestore/.cargo \
      HEAD:.github/actions/cubestore-deps.sh HEAD:.github/actions/deps-archive.sh)"
    test -n "$JOB"
    HASH="$(git hash-object --stdin <<< "$CONFIG$JOB")"
    echo "cubestore-deps-$TARGET-$PROFILE-${HASH:0:16}"
    ;;
  restore)
    ./.github/actions/deps-archive.sh restore "$ARCHIVE_DIR" rust/cubestore/target
    CURRENT="$(mktemp)"
    versions > "$CURRENT"
    if cmp -s "$VERSIONS" "$CURRENT"; then
      echo "exact=true" >> "${GITHUB_OUTPUT:-/dev/stdout}"
      exit 0
    fi
    CRATES="$(changed_crates "$CURRENT")"
    echo "Crates that changed since the archive was packed: ${CRATES//$'\n'/ }"
    # Cargo would leave the old versions in place, and every new archive would be larger than the last one
    if [[ -n "$CRATES" ]]; then
      # shellcheck disable=SC2086 # one argument per word
      (cd rust/cubestore && cargo clean --locked --profile "$PROFILE" ${2:+--target "$2"} $(printf -- '-p %s ' $CRATES)) ||
        echo "The old versions stay in the archive"
    fi
    ;;
  pack)
    # Without the crates of this repository, which are compiled in every build
    (cd rust/cubestore && cargo clean --profile "$PROFILE" ${2:+--target "$2"} --workspace -p cubeshared)
    # Checkouts of git dependencies that Cargo.lock doesn't name anymore
    for CHECKOUT in "${CARGO_HOME:-$HOME/.cargo}"/git/checkouts/*/*/; do
      if [[ -d "$CHECKOUT" ]] && ! grep -q "#$(basename "$CHECKOUT")" rust/cubestore/Cargo.lock; then rm -rf "$CHECKOUT"; fi
    done
    versions > "$VERSIONS"
    ./.github/actions/deps-archive.sh pack "$ARCHIVE_DIR" rust/cubestore/target
    ;;
  *)
    echo "Unknown command: $1" >&2
    exit 1
    ;;
esac
