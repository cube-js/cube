#!/usr/bin/env bash
# Runs inside the build of the Cube Store image. See action.yml, which passes this directory as the context `ci-deps`.
#
#   restore            Unpack the dependencies of an earlier run, if there are any. Never fails: Cargo compiles what is missing.
#   pack <directory>   Archive the compiled dependencies there.
set -euo pipefail

export CUBESTORE_DIR=/build/cubestore
export DEPS_ARCHIVE_DIR=/tmp/deps
export DEPS_VERSIONS=/ci-deps/versions
SCRIPT=/ci-deps/.github/actions/cubestore-deps.sh

install_zstd() {
  command -v zstd > /dev/null || { apt-get update && apt-get install -y --no-install-recommends zstd; }
}

case "$1" in
  restore)
    if [[ ! -f /ci-deps/deps.tar.zst ]]; then exit 0; fi
    # A copy, because the context is read-only and the script deletes the archive. zstd doesn't read symlinks.
    mkdir -p "$DEPS_ARCHIVE_DIR"
    if ! cp /ci-deps/deps.tar.zst "$DEPS_ARCHIVE_DIR/" || ! install_zstd || ! bash "$SCRIPT" restore; then
      echo "Can't restore the dependencies, so everything is compiled"
      rm -rf "$DEPS_ARCHIVE_DIR" "$CUBESTORE_DIR/target"
    fi
    ;;
  pack)
    install_zstd
    bash "$SCRIPT" pack
    mkdir -p "$2"
    mv "$DEPS_ARCHIVE_DIR/deps.tar.zst" "$2/"
    cp "$DEPS_VERSIONS" "$2/versions"
    ;;
  *)
    echo "Unknown command: $1" >&2
    exit 1
    ;;
esac
