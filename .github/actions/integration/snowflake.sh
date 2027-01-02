#!/bin/bash
set -eo pipefail

# `smoke` needs a Cube Store binary, so CI runs it in the integration-cubestore job
SUITE="${1:-integration}"
case "$SUITE" in
  integration|smoke) ;;
  *) echo "Unknown suite: $SUITE (expected integration or smoke)" >&2; exit 1 ;;
esac

# Debug log for test containers
export DEBUG=testcontainers

echo "::group::Snowflake [cloud]"
export CUBEJS_DB_NAME=DEMO_DB
export CUBEJS_DB_SNOWFLAKE_ACCOUNT=lxb31104
export CUBEJS_DB_SNOWFLAKE_REGION=us-west-2
export CUBEJS_DB_SNOWFLAKE_WAREHOUSE=COMPUTE_WH
export CUBEJS_DB_USER=$DRIVERS_TESTS_SNOWFLAKE_CUBEJS_DB_USER
export CUBEJS_DB_SNOWFLAKE_AUTHENTICATOR=SNOWFLAKE_JWT
export CUBEJS_DB_SNOWFLAKE_PRIVATE_KEY=$DRIVERS_TESTS_SNOWFLAKE_CUBEJS_DB_PRIVATE_KEY
export CUBEJS_DB_SNOWFLAKE_PRIVATE_KEY_PASS=$DRIVERS_TESTS_SNOWFLAKE_CUBEJS_DB_PRIVATE_KEY_PASS

yarn lerna run --concurrency 1 --stream --no-prefix "$SUITE:snowflake"

echo "::endgroup::"
