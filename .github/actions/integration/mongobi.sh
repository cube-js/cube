#!/bin/bash
set -eo pipefail

# Debug log for test containers
export DEBUG=testcontainers

export TEST_MONGO_TAG=6.0
export TEST_MONGOBI_VERSION=2.14.32

echo "::group::MongoBI"
yarn lerna run --concurrency 1 --stream --no-prefix integration:mongobi
echo "::endgroup::"
