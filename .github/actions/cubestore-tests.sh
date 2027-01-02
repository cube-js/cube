#!/usr/bin/env bash
# Runs parts of the Cube Store tests at the same time, and fails if one of them fails. The tests of a part run one after
# another, which leaves most of the 4 cores of a runner idle.
#
#   cubestore-tests.sh integration <shard> <shards>   Two slices of the integration tests, see CUBESTORE_TEST_SLICE
#   cubestore-tests.sh unit-iceberg                   The unit tests of Iceberg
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
  unit-iceberg)
    cargo test --lib --bins --no-run
    # The names are complementary, so that a new test always runs in one of them
    start services cargo test --lib --bins -- --test-threads=1 iceberg::service_tests::
    start others cargo test --lib --bins -- --test-threads=1 iceberg:: --skip iceberg::service_tests::
    finish
    ;;
  *)
    echo "Unknown tests: $1" >&2
    exit 1
    ;;
esac
