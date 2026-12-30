#!/bin/bash
set -eo pipefail

# CI runs the shards in parallel. Without an argument, all of them run here.
# They take about the same time. A new suite goes to the shortest one.
SHARD="${1:-all}"
case "$SHARD" in
  1|2|3|4|all) ;;
  *) echo "Unknown shard: $SHARD (expected 1 to 4, or all)" >&2; exit 1 ;;
esac

# Debug log for test containers
export DEBUG=testcontainers

if [[ "$SHARD" == 1 || "$SHARD" == all ]]; then

echo "::group::Oracle"
yarn lerna run --concurrency 1 --stream --no-prefix smoke:oracle
echo "::endgroup::"

echo "::group::DuckDB"
# Should we create a separate job integration-duckdb? I believe not, because it works fast.
yarn lerna run --concurrency 1 --stream --no-prefix integration:duckdb
yarn lerna run --concurrency 1 --stream --no-prefix smoke:duckdb
# Also DuckDB-backed, so it shares this group rather than paying for its own.
yarn lerna run --concurrency 1 --stream --no-prefix smoke:multi-fact
yarn lerna run --concurrency 1 --stream --no-prefix smoke:view-join
echo "::endgroup::"

echo "::group::View Groups"
yarn lerna run --concurrency 1 --stream --no-prefix smoke:view-groups
echo "::endgroup::"

echo "::group::Postgres"
yarn lerna run --concurrency 1 --stream --no-prefix smoke:postgres
echo "::endgroup::"

echo "::group::Cube Store pre-aggregations schema"
yarn lerna run --concurrency 1 --stream --no-prefix smoke:cubestore-schema
echo "::endgroup::"

echo "::group::QuestDB"
yarn lerna run --concurrency 1 --stream --no-prefix smoke:questdb
echo "::endgroup::"

echo "::group::Crate"
yarn lerna run --concurrency 1 --stream --no-prefix smoke:crate
echo "::endgroup::"

fi

if [[ "$SHARD" == 2 || "$SHARD" == all ]]; then

echo "::group::Lambda"
yarn lerna run --concurrency 1 --stream --no-prefix smoke:lambda
echo "::endgroup::"

echo "::group::Materialize"
yarn lerna run --concurrency 1 --stream --no-prefix smoke:materialize
echo "::endgroup::"

echo "::group::Multidb"
yarn lerna run --concurrency 1 --stream --no-prefix smoke:multidb
echo "::endgroup::"

fi

if [[ "$SHARD" == 3 || "$SHARD" == all ]]; then

echo "::group::Trino"
yarn lerna run --concurrency 1 --stream --no-prefix smoke:trino
echo "::endgroup::"

echo "::group::Trino Iceberg"
yarn lerna run --concurrency 1 --stream --no-prefix smoke:trino-iceberg
echo "::endgroup::"

fi

if [[ "$SHARD" == 4 || "$SHARD" == all ]]; then

echo "::group::MS SQL"
yarn lerna run --concurrency 1 --stream --no-prefix smoke:mssql
echo "::endgroup::"

echo "::group::MongoBI"
yarn lerna run --concurrency 1 --stream --no-prefix smoke:mongobi
echo "::endgroup::"

# Vertica tests are disabled because around 20.08.2025 someone
# totally removed all vertica-ce docker repository from dockerhub.
# @see https://github.com/vertica/vertica-containers/issues/64
#echo "::group::Vertica"
#yarn lerna run --concurrency 1 --stream --no-prefix smoke:vertica
#echo "::endgroup::"

echo "::group::RBAC"
yarn lerna run --concurrency 1 --stream --no-prefix smoke:rbac
echo "::endgroup::"

echo "::group::RBAC GraphQL"
yarn lerna run --concurrency 1 --stream --no-prefix smoke:rbac-graphql
echo "::endgroup::"

echo "::group::Links"
yarn lerna run --concurrency 1 --stream --no-prefix smoke:links
echo "::endgroup::"

fi
