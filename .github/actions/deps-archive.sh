#!/usr/bin/env bash
# Archives the crates and a target directory of Cargo. cubestore-deps.sh and native-deps.sh call this.
#
#   restore <archive directory> <target directory>   Unpack the archive. If it's broken, leave nothing of it.
#   pack <archive directory> <target directory>      Create the archive.
#
# Both directories are absolute or relative to the root of the repository.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../.."

COMMAND="$1"
ARCHIVE_DIR="$2"
TARGET_DIR="$3"
CARGO_DIR="${CARGO_HOME:-$HOME/.cargo}"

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
