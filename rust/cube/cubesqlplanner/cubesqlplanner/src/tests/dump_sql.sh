#!/usr/bin/env bash
# Runs the cubesqlplanner tests and writes the SQL of every query they plan
# into <out-dir>, one file per query. Needs Docker: queries run on Postgres,
# as some tests plan their later queries only after a result. Extra arguments
# go to `cargo test`, e.g. `--features integration-cubestore` or a test filter.
set -euo pipefail

if [ $# -lt 1 ]; then
  echo "usage: $0 <out-dir> [cargo test args...]" >&2
  exit 2
fi
out="$1"
shift

# Stale files from an earlier run would read as queries this run planned.
if [ -e "$out" ] && [ -n "$(ls -A "$out")" ]; then
  echo "$out is not empty" >&2
  exit 1
fi
mkdir -p "$out"
out="$(cd "$out" && pwd)"

cd "$(dirname "$0")/../.."

status=0
TESSERACT_SQL_DUMP="$out" cargo test --lib --features integration-postgres "$@" || status=$?

{
  echo "commit: $(git rev-parse HEAD)"
  echo "uncommitted changes: $([ -n "$(git status --porcelain -- .)" ] && echo yes || echo no)"
  echo "cargo test args: $*"
  echo "cargo test exit code: $status"
} > "$out/MANIFEST"

exit $status
