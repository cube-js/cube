#!/usr/bin/env bash
# Keeps the compiled dependencies of Cube Store between CI runs. The callers find, download and upload the artifact.
#
#   key <target> <job>   Print the name of the artifact. <job> is the definition of the calling job.
#   restore [<target>]   Unpack the downloaded archive. If it's broken, leave nothing of it.
#                        Sets the output `exact` to true if it was packed with the same versions of all crates.
#   pack [<target>]      Create the archive after a build.
#   versions             Print the versions of all crates, by which restore finds what changed.
#
# <target> of restore and pack is the one of a build with --target.
#
# The versions are not in the name, so that a changed Cargo.lock starts from the newest archive and Cargo compiles
# only what changed. The caller packs a new archive then.
#
# DEPS_PROFILE is the Cargo profile of the build: release (default), or dev, which cargo test uses.
# The build of the image has another layout and no git. It sets CUBESTORE_DIR, DEPS_ARCHIVE_DIR, and DEPS_VERSIONS,
# a file with the output of `versions`.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../.."

PROFILE="${DEPS_PROFILE:-release}"
CUBESTORE_DIR="${CUBESTORE_DIR:-rust/cubestore}"
ARCHIVE_DIR="${DEPS_ARCHIVE_DIR:-$CUBESTORE_DIR/downloaded/deps}"
# Packed with the target directory
VERSIONS="$CUBESTORE_DIR/target/deps-versions"

git() {
  # In a container job, the checkout belongs to another user
  command git -c safe.directory='*' "$@"
}

versions() {
  if [[ -n "${DEPS_VERSIONS:-}" ]]; then
    cat "$DEPS_VERSIONS"
    return
  fi
  # The versions of the crates in this repository are left out: every release changes them, and no dependency
  LOCK="$(git show HEAD:rust/cubestore/Cargo.lock | awk 'BEGIN { RS = ""; ORS = "\n\n" } /\nsource = /')"
  MANIFESTS="$(git grep -hv '^version = ' HEAD -- 'rust/cubestore/*Cargo.toml' rust/cube/cubeshared/Cargo.toml)"
  test -n "$LOCK"
  test -n "$MANIFESTS"
  printf '%s\n\n%s\n' "$LOCK" "$MANIFESTS"
}

manifests_of() {
  awk 'BEGIN { RS = ""; ORS = "\n\n" } !/^\[\[package\]\]/' "$1"
}

# Names of the crates whose output in the archive is old: those with another version, and all that depend on them,
# because their file names have a hash of their dependencies. Fails if a crate was removed: Cargo can't clean it.
outdated_crates() {
  awk '
    BEGIN { RS = "" }
    !/^\[\[package\]\]/ { next }
    { name = $4; gsub(/"/, "", name) }
    NR == FNR { old[$0] = name; next }
    {
      current[name]
      if ($0 in old) { delete old[$0] } else { outdated[name] }
      if (match($0, /\ndependencies = \[/)) {
        count = split(substr($0, RSTART + RLENGTH), lines, "\n")
        for (i = 1; i <= count; i++) {
          # "name", "name version" or "name version (source)"
          if (split(lines[i], parts, /[" ]+/) > 1 && parts[2] != "") { users[parts[2]] = users[parts[2]] " " name }
        }
      }
    }
    END {
      for (block in old) {
        if (!(old[block] in current)) { exit 1 }
        outdated[old[block]]
      }
      last = 0
      for (name in outdated) { queue[++last] = name }
      for (i = 1; i <= last; i++) {
        print queue[i]
        count = split(users[queue[i]], names, " ")
        for (j = 1; j <= count; j++) {
          if (!(names[j] in outdated)) { outdated[names[j]]; queue[++last] = names[j] }
        }
      }
    }' "$VERSIONS" "$1"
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
    ./.github/actions/deps-archive.sh restore "$ARCHIVE_DIR" "$CUBESTORE_DIR/target"
    CURRENT="$(mktemp)"
    versions > "$CURRENT"
    if cmp -s "$VERSIONS" "$CURRENT"; then
      echo "exact=true" >> "${GITHUB_OUTPUT:-/dev/stdout}"
      exit 0
    fi
    # Cargo would leave the old output in place, and every new archive would be larger than the last one
    if cmp -s <(manifests_of "$VERSIONS") <(manifests_of "$CURRENT") && CRATES="$(outdated_crates "$CURRENT")"; then
      echo "Crates to compile again: ${CRATES//$'\n'/ }"
      # shellcheck disable=SC2046,SC2086 # one argument per word
      if (cd "$CUBESTORE_DIR" && cargo clean --locked --profile "$PROFILE" ${2:+--target "$2"} $(printf -- '-p %s ' $CRATES)); then
        exit 0
      fi
    fi
    echo "Can't tell which output is old, so everything is compiled again"
    rm -rf "$CUBESTORE_DIR/target"
    ;;
  pack)
    # Without the crates of this repository, which are compiled in every build
    (cd "$CUBESTORE_DIR" && cargo clean --profile "$PROFILE" ${2:+--target "$2"} --workspace -p cubeshared)
    # Sources that Cargo.lock doesn't name anymore. Cargo downloads what is missing.
    CARGO_DIR="${CARGO_HOME:-$HOME/.cargo}"
    for CHECKOUT in "$CARGO_DIR"/git/checkouts/*/*/; do
      if [[ -d "$CHECKOUT" ]] && ! grep -q "#$(basename "$CHECKOUT")" "$CUBESTORE_DIR/Cargo.lock"; then rm -rf "$CHECKOUT"; fi
    done
    NAMED=" $(awk 'BEGIN { RS = ""; ORS = " " } /^\[\[package\]\]/ { gsub(/"/, ""); print $4 "-" $7 }' "$CUBESTORE_DIR/Cargo.lock")"
    for CRATE in "$CARGO_DIR"/registry/src/*/* "$CARGO_DIR"/registry/cache/*/*.crate; do
      NAME="${CRATE##*/}"
      if [[ -e "$CRATE" && "$NAMED" != *" ${NAME%.crate} "* ]]; then rm -rf "$CRATE"; fi
    done
    versions > "$VERSIONS"
    ./.github/actions/deps-archive.sh pack "$ARCHIVE_DIR" "$CUBESTORE_DIR/target"
    ;;
  versions)
    versions
    ;;
  *)
    echo "Unknown command: $1" >&2
    exit 1
    ;;
esac
