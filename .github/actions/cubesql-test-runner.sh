#!/usr/bin/env bash
# Runs the unit tests of cubesql in one process per core. Cargo calls this as the runner of each test binary.
#
# With coverage, the threads of a process write to the same counters and slow each other down: four threads
# take three times the CPU time of four processes.
set -euo pipefail

BINARY="$1"
shift

# The other binaries are quick, and e2e has its own harness that can't list tests
if [[ "$(basename "$BINARY")" != cubesql-* ]]; then
  exec "$BINARY" "$@"
fi

TESTS="$("$BINARY" "$@" --list --format terse | sed -n 's/: test$//p')"
test -n "$TESTS"

run_batch() {
  local status=0 output
  output="$("$BINARY" --exact --test-threads=1 "$@" 2>&1)" || status=$?
  # Whole batches, or the output of failed tests would be mixed
  flock "$LOCK" printf '%s\n' "$output"
  return "$status"
}
export -f run_batch
export BINARY
LOCK="$(mktemp)"
export LOCK
trap 'rm -f "$LOCK"' EXIT

# Small batches, because some tests take much longer than others. xargs fails if one of them does.
xargs -P "$(nproc)" -n 5 bash -c 'run_batch "$@"' _ <<< "$TESTS"
