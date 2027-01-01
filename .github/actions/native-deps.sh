#!/usr/bin/env bash
# Keeps the compiled dependencies of the native module between CI runs. .github/actions/native-deps calls this.
#
#   key <name> <workflow file>   Print the name of the artifact. <name> tells apart the builds of a job. Of the calling
#                                job, only the lines that settings_of finds count.
#   restore                      Unpack the downloaded archive. If it's broken, leave nothing of it.
#   clean                        Delete what a restore that was stopped halfway has left.
#   pack <profile> [<target>]    Create the archive after a build with this Cargo profile, with --target if one is given.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../.."

NATIVE=packages/cubejs-backend-native
# tar on Windows takes the C: of a native path for a host name
ARCHIVE_DIR="$(cd "$RUNNER_TEMP" && pwd)/native-deps"

git() {
  # In a container job, the checkout belongs to another user
  command git -c safe.directory='*' "$@"
}

# The lines of a job that can change how dependencies are compiled. A missed setting is worse than an extra one: the
# archive would count as up to date and never be packed again, so every run would compile what the setting changes.
# So variables count unless they are named here, also those that a step writes to GITHUB_ENV. Only the crates of this
# repository and its tests read the named ones.
settings_of() {
  sed -E 's/(^| +)#.*//; s/^ *(- )?//; s/ +$//' <<< "$1" |
    grep -E '^(runs-on|os-version|image|toolchain|rustflags|[A-Z][A-Z0-9_]*): |export [A-Z]|echo "[A-Z][A-Z0-9_]*=|native:build' |
    grep -vE '^(CUBEJS|CUBESQL|CUBESTORE|CYPRESS)_[A-Z0-9_]*: ' |
    LC_ALL=C sort -u
}

case "$1" in
  key)
    NAME="$2"
    # Not the whole workflow: an edit to another job would compile them again
    JOB="$(awk -v name="$GITHUB_JOB:" '/^  [A-Za-z0-9_-]+:$/ { found = ($1 == name) } found' "$3")"
    test -n "$JOB"
    SETTINGS="$(settings_of "$JOB")"
    # Every job has this line, so without it the settings weren't found
    grep -q '^runs-on: ' <<< "$SETTINGS"
    # The versions of the crates in this repository are left out: every release changes them, and no dependency
    LOCK="$(git show "HEAD:$NATIVE/Cargo.lock" | awk 'BEGIN { RS = ""; ORS = "\n\n" } /\nsource = /')"
    MANIFESTS="$(git grep -hv '^version = ' HEAD -- "$NATIVE/Cargo.toml" 'rust/cube/*Cargo.toml' 'rust/cubesql/*Cargo.toml')"
    CONFIG="$(git rev-parse "HEAD:$NATIVE/rust-toolchain.toml" "HEAD:$NATIVE/.cargo" \
      HEAD:.github/actions/native-deps.sh HEAD:.github/actions/native-deps HEAD:.github/actions/deps-archive.sh)"
    # Only the build commands: a release changes the versions in this file
    BUILD="$(git show "HEAD:$NATIVE/package.json" | grep '"native:build')"
    test -n "$LOCK"
    test -n "$MANIFESTS"
    test -n "$BUILD"
    HASH="$(git hash-object --stdin <<< "$SETTINGS$LOCK$MANIFESTS$CONFIG$BUILD")"
    echo "native-deps-$NAME-${HASH:0:16}"
    ;;
  restore)
    ./.github/actions/deps-archive.sh restore "$ARCHIVE_DIR" "$NATIVE/target"
    ;;
  clean)
    # Cargo would trust a file that was cut off
    rm -rf "${CARGO_HOME:-$HOME/.cargo}/registry" "${CARGO_HOME:-$HOME/.cargo}/git" "$NATIVE/target" "$ARCHIVE_DIR"
    ;;
  pack)
    # Without the crates of this repository, which are compiled in every build
    CRATES="$(awk 'BEGIN { RS = "" } /^\[\[package\]\]/ && !/\nsource = / { gsub(/"/, "", $4); print "-p", $4 }' "$NATIVE/Cargo.lock")"
    test -n "$CRATES"
    # shellcheck disable=SC2086 # one argument per word
    (cd "$NATIVE" && cargo clean --locked --profile "$2" ${3:+--target "$3"} $CRATES)
    ./.github/actions/deps-archive.sh pack "$ARCHIVE_DIR" "$NATIVE/target"
    ;;
  *)
    echo "Unknown command: $1" >&2
    exit 1
    ;;
esac
