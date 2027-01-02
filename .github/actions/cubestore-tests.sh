#!/usr/bin/env bash
# Runs parts of the Cube Store tests at the same time, and fails if one of them fails. The tests of a part run one after
# another, which leaves most of the 4 cores of a runner idle.
#
#   cubestore-tests.sh integration <shard> <shards>   Two slices of the integration tests, see CUBESTORE_TEST_SLICE
#   cubestore-tests.sh unit|unit-iceberg|unit-sql     A third of the unit tests
#
# Each part has its own TMPDIR, because tests write files with fixed names there. Its path has to stay short: Unix sockets
# in it can't have more than about 100 characters.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../rust/cubestore"

PIDS=()

# start <name> <command>...
start() {
  local NAME="$1" DIR
  shift
  DIR="$(mktemp -d)"
  TMPDIR="$DIR" "$@" 2>&1 | sed -u "s/^/[$NAME] /" &
  PIDS+=($!)
}

unit_tests() {
  cargo test --lib --bins -- --test-threads=1 "$@"
}

finish() {
  local STATUS=0 PID
  for PID in "${PIDS[@]}"; do
    wait "$PID" || STATUS=$?
  done
  exit "$STATUS"
}

case "$1" in
  integration)
    SHARD="$2"
    SLICES=$((2 * $3))
    # First, because Cargo can't compile for both at the same time
    cargo test --test '*' --no-run
    for SLICE in $((2 * SHARD - 1)) $((2 * SHARD)); do
      # Without --no-fail-fast, a failed test hides the results of the other targets
      CUBESTORE_TEST_SLICE="$SLICE/$SLICES" start "slice $SLICE" cargo test --no-fail-fast --test '*' -- --test-threads=1
    done
    finish
    ;;
  unit | unit-iceberg | unit-sql)
    cargo test --lib --bins --no-run
    # Cargo takes them as parts of the names of tests. The shards and their parts use the same names, one to run its tests and
    # the others to skip them, so that a new test always runs in one of them.
    case "$1" in
      unit)
        start network unit_tests http:: streaming:: --skip iceberg:: --skip sql:: --skip metastore::
        start others unit_tests --skip http:: --skip streaming:: --skip iceberg:: --skip sql:: --skip metastore::
        ;;
      unit-iceberg)
        # By the names of the slowest tests, so that both halves take about as long as the others
        start services-1 unit_tests iceberg::service_tests::slow_ iceberg::service_tests::queries_
        start services-2 unit_tests iceberg::service_tests:: --skip iceberg::service_tests::slow_ --skip iceberg::service_tests::queries_
        start others unit_tests iceberg:: --skip iceberg::service_tests::
        ;;
      unit-sql)
        start sql unit_tests sql:: --skip iceberg::
        start metastore unit_tests metastore:: --skip iceberg:: --skip sql::
        ;;
    esac
    finish
    ;;
  *)
    echo "Unknown tests: $1" >&2
    exit 1
    ;;
esac
