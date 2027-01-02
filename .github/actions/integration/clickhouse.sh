#!/bin/bash
set -eo pipefail

source "$(dirname "${BASH_SOURCE[0]}")/versions.sh"

# Debug log for test containers
export DEBUG=testcontainers

test_clickhouse() {
  export TEST_CLICKHOUSE_VERSION="$1"

  docker pull "clickhouse/clickhouse-server:${TEST_CLICKHOUSE_VERSION}"
  yarn lerna run --concurrency 1 --stream --no-prefix integration:clickhouse
}

# Cube officially maintained upstream LTS releases (as of 2026-06): 25.8, 26.3. + 1 EOL release
# 24.8 can be removed, but let's test that it still works
# Two at once: unlike the tests of MySQL, these keep the CPU busy
run_versions 2 test_clickhouse 26.3 25.8 25.3 24.8
