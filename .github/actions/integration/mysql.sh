#!/bin/bash
set -eo pipefail

source "$(dirname "${BASH_SOURCE[0]}")/versions.sh"

# Debug log for test containers
export DEBUG=testcontainers

test_mysql() {
  export TEST_MYSQL_VERSION="$1"

  if [[ "$TEST_MYSQL_VERSION" == 8.* ]]; then
    export CUBEJS_DB_MYSQL_USE_GENERATED_TIME_SERIES=true
  else
    # Recursive CTE based generated time series require MySQL 8.0+.
    # 5.6 and 5.7 fall back to the portable VALUES series.
    export CUBEJS_DB_MYSQL_USE_GENERATED_TIME_SERIES=false
  fi

  docker pull "mysql:${TEST_MYSQL_VERSION}"
  yarn lerna run --concurrency 1 --stream --no-prefix integration:mysql
}

# Most of the time, these tests wait for MySQL to start or for timeouts, so all versions can run at once
run_versions 3 test_mysql 5.6 5.7 8.0.24
