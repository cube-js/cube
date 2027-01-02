#!/usr/bin/env bash
# Archives the crates and a target directory of Cargo. cubestore-deps.sh and native-deps.sh call this.
#
#   restore <archive directory> <target directory>   Unpack the archive. If it's broken, leave nothing of it.
#   pack <archive directory> <target directory>      Create the archive. Deletes what Cargo doesn't need from its directory.
#
# Both directories are absolute or relative to the root of the repository.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../.."

COMMAND="$1"
ARCHIVE_DIR="$2"
TARGET_DIR="$3"
CARGO_DIR="${CARGO_HOME:-$HOME/.cargo}"

# Submodules and test data are about 40% of the archive of Cube Store, and Cargo reads none of this again: a checkout
# with the right commit is used as it is. If it needs another commit, it downloads what is missing.
prune_git() {
  for DB in "$CARGO_DIR"/git/db/*/; do
    # Only submodules have a database and no checkout of their own
    if [[ -d "$DB" && ! -d "$CARGO_DIR/git/checkouts/$(basename "$DB")" ]]; then rm -rf "$DB"; fi
  done
  if [[ -d "$CARGO_DIR/git/checkouts" ]]; then
    # <name>/<commit>/.git is the one that Cargo checks, so only those further down
    find "$CARGO_DIR/git/checkouts" -mindepth 4 -name .git -prune -exec rm -rf {} +
    rm -rf "$CARGO_DIR"/git/checkouts/arrow-*/*/{testing,parquet-testing,datafusion-testing}
  fi
}

case "$COMMAND" in
  restore)
    # -P: the archive has absolute paths. Timestamps are kept, because build scripts compare them.
    if ! zstd -dc "$ARCHIVE_DIR/deps.tar.zst" | tar -xPf -; then
      # Cargo would trust a file that was cut off
      rm -rf "$CARGO_DIR/registry" "$CARGO_DIR/git" "$TARGET_DIR" "$ARCHIVE_DIR"
      exit 1
    fi
    rm -r "$ARCHIVE_DIR"
    ;;
  pack)
    mkdir -p "$ARCHIVE_DIR"
    # tar on Windows takes the C: of a native path for a host name
    CARGO_DIR="$(cd "$CARGO_DIR" && pwd)"
    prune_git
    TARGET_DIR="$(cd "$TARGET_DIR" && pwd)"
    # tar on Windows can't create a symlink before the file it points to, so the archive gets a copy of the file
    DEREFERENCE=
    if [[ "${RUNNER_OS:-}" == Windows ]]; then DEREFERENCE=--dereference; fi
    # -f: a download that failed can leave a part of the old archive
    # pax: the default format of GNU tar cuts timestamps to seconds
    tar --format=pax ${DEREFERENCE:+"$DEREFERENCE"} -cPf - "$CARGO_DIR/registry" "$CARGO_DIR/git" "$TARGET_DIR" |
      zstd -T0 -3 -f -o "$ARCHIVE_DIR/deps.tar.zst"
    ls -lh "$ARCHIVE_DIR"
    ;;
  *)
    echo "Unknown command: $COMMAND" >&2
    exit 1
    ;;
esac
