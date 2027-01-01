#!/usr/bin/env bash
# Keeps the compiled dependencies of Cube Store between CI runs. The callers find, download and upload the artifact.
#
#   key <target> <job> [<other>]
#                        Print the name of the artifact. <job> is the definition of the calling job or its workflow, of
#                        which only the lines that settings_of finds count. <other> counts as it is.
#   restore [<target>]   Unpack the downloaded archive. If it's broken, leave nothing of it.
#                        Sets the output `exact` to true if it was packed with the same versions of all crates.
#   pack [<target>]      Create the archive after a build.
#   versions             Print the versions of all crates, by which restore finds what changed.
#
# <target> of restore and pack is the one of a build with --target.
#
# The versions are not in the name, so that a changed Cargo.lock or Cargo.toml starts from the newest archive and Cargo
# compiles only what changed. The caller packs a new archive then.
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
FEATURES="$CUBESTORE_DIR/target/deps-features"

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

# The lines of a job that can change how dependencies are compiled: the machine and the image, the toolchain, environment
# variables and build commands. Not all lines: an edit to a test step would compile every dependency again.
# A setting that is missing here is a problem even if Cargo notices its change: the archive would count as up to date, so
# every run would compile everything again. That's why variables are left out by name.
settings_of() {
  sed -E 's/(^| +)#.*//; s/^ *(- )?//; s/ +$//' <<< "$1" |
    grep -E '^(runs-on|os|image|toolchain|rustflags|[A-Z][A-Z0-9_]*): |export [A-Z]|cargo build |cargo test .*--no-run' |
    grep -vE '^(SHARD|OPT_LEVEL|TMPDIR|CARGO_NET_RETRY|RUSTUP_MAX_RETRIES): |cargo test --bench ' |
    LC_ALL=C sort -u
}

# The settings of the profile of the build, which apply to all crates. Other profiles don't change its output.
profiles_of() {
  # cargo test uses test, which inherits from dev
  NAMES="$PROFILE"
  if [[ "$PROFILE" == dev ]]; then NAMES="dev|test"; fi
  awk -v header="^[[]profile[.]($NAMES)[].]" '/^\[/ { found = $0 ~ header } found && NF && !/^#/' "$1"
}

# One line per crate and set of features it is compiled with. Cargo.lock doesn't have them, so a Cargo.toml can change
# them without a trace there. Only for the platform of the build: Cargo would download the crates of all others.
features() {
  # The same crates as the build: release builds are of cubestore alone, where features of dev-dependencies don't count
  BUILD=(--package cubestore --edges "normal,build")
  if [[ "$PROFILE" == dev ]]; then BUILD=(--workspace); fi
  (cd "$CUBESTORE_DIR" && cargo tree --locked "${BUILD[@]}" ${1:+--target "$1"} --prefix none --format '{p}|{f}') |
    awk '/[|]/ { name = $1; sub(/^[^|]*[|]/, ""); sub(/ [(][*][)]$/, ""); print name, $0 }' | LC_ALL=C sort -u
}

# Names of the crates whose output in the archive is old: those with another version or other features ($2), and all
# that depend on them, because their file names have a hash of their dependencies. Fails if a crate was removed: Cargo
# can't clean it.
outdated_crates() {
  awk -v other_features="$2" '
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
      count = split(other_features, names, " ")
      for (i = 1; i <= count; i++) { if (names[i] in current) { outdated[names[i]] } }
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
    SETTINGS="$(settings_of "$3")"
    OTHER="${4:-}"
    CONFIG="$(git rev-parse HEAD:rust/cubestore/rust-toolchain.toml HEAD:rust/cubestore/.cargo \
      HEAD:.github/actions/cubestore-deps.sh HEAD:.github/actions/deps-archive.sh)"
    # Every job has this line, so without it the settings weren't found
    grep -q '^runs-on: ' <<< "$SETTINGS"
    HASH="$(git hash-object --stdin <<< "$CONFIG$SETTINGS$OTHER")"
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
    CURRENT_FEATURES="$(mktemp)"
    if [[ -f "$FEATURES" ]] && cmp -s <(profiles_of "$VERSIONS") <(profiles_of "$CURRENT") &&
      features "${2:-}" > "$CURRENT_FEATURES" &&
      CHANGED="$(LC_ALL=C comm -3 "$FEATURES" "$CURRENT_FEATURES" | awk '{ print $1 }' | sort -u | tr '\n' ' ')" &&
      CRATES="$(outdated_crates "$CURRENT" "$CHANGED")"; then
      echo "Crates with other features: $CHANGED"
      echo "Crates to compile again: ${CRATES//$'\n'/ }"
      # Without a crate to name, Cargo would delete everything
      if [[ -z "$CRATES" ]]; then exit 0; fi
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
    features "${2:-}" > "$FEATURES"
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
