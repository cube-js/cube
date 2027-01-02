FROM node:24.22.3-trixie-slim AS node_env

ENV CI=0
ENV CUBESTORE_SKIP_POST_INSTALL=true
ENV NODE_ENV=development
# Pinned so the BuildKit cache mounts below share one path.
ENV YARN_GLOBAL_FOLDER=/usr/local/share/.cache/yarn4
# Only some workspaces are copied in, so the install has to prune yarn.lock; Yarn 4 would refuse
# whenever CI is set (even CI=0).
ENV YARN_ENABLE_IMMUTABLE_INSTALLS=false

WORKDIR /cubejs

FROM node_env AS manifests

COPY package.json .
COPY .yarnrc.yml .
COPY .yarn/releases .yarn/releases
COPY lerna.json .
COPY yarn.lock .
COPY tsconfig.base.json .
COPY rollup.config.mjs .
COPY packages/cubejs-linter packages/cubejs-linter

# Backend
COPY rust/cubesql/package.json rust/cubesql/package.json
COPY rust/cubestore/package.json rust/cubestore/package.json
COPY rust/cubestore/bin rust/cubestore/bin
COPY packages/cubejs-backend-shared/package.json packages/cubejs-backend-shared/package.json
COPY packages/cubejs-base-driver/package.json packages/cubejs-base-driver/package.json
COPY packages/cubejs-backend-native/package.json packages/cubejs-backend-native/package.json
COPY packages/cubejs-testing-shared/package.json packages/cubejs-testing-shared/package.json
COPY packages/cubejs-backend-cloud/package.json packages/cubejs-backend-cloud/package.json
COPY packages/cubejs-api-gateway/package.json packages/cubejs-api-gateway/package.json
COPY packages/cubejs-athena-driver/package.json packages/cubejs-athena-driver/package.json
COPY packages/cubejs-bigquery-driver/package.json packages/cubejs-bigquery-driver/package.json
COPY packages/cubejs-clickhouse-driver/package.json packages/cubejs-clickhouse-driver/package.json
COPY packages/cubejs-crate-driver/package.json packages/cubejs-crate-driver/package.json
COPY packages/cubejs-dremio-driver/package.json packages/cubejs-dremio-driver/package.json
COPY packages/cubejs-druid-driver/package.json packages/cubejs-druid-driver/package.json
COPY packages/cubejs-duckdb-driver/package.json packages/cubejs-duckdb-driver/package.json
COPY packages/cubejs-firebolt-driver/package.json packages/cubejs-firebolt-driver/package.json
COPY packages/cubejs-hive-driver/package.json packages/cubejs-hive-driver/package.json
COPY packages/cubejs-mongobi-driver/package.json packages/cubejs-mongobi-driver/package.json
COPY packages/cubejs-mssql-driver/package.json packages/cubejs-mssql-driver/package.json
COPY packages/cubejs-mysql-driver/package.json packages/cubejs-mysql-driver/package.json
COPY packages/cubejs-cubestore-driver/package.json packages/cubejs-cubestore-driver/package.json
COPY packages/cubejs-oracle-driver/package.json packages/cubejs-oracle-driver/package.json
COPY packages/cubejs-redshift-driver/package.json packages/cubejs-redshift-driver/package.json
COPY packages/cubejs-postgres-driver/package.json packages/cubejs-postgres-driver/package.json
COPY packages/cubejs-questdb-driver/package.json packages/cubejs-questdb-driver/package.json
COPY packages/cubejs-materialize-driver/package.json packages/cubejs-materialize-driver/package.json
COPY packages/cubejs-prestodb-driver/package.json packages/cubejs-prestodb-driver/package.json
COPY packages/cubejs-trino-driver/package.json packages/cubejs-trino-driver/package.json
COPY packages/cubejs-pinot-driver/package.json packages/cubejs-pinot-driver/package.json
COPY packages/cubejs-query-orchestrator/package.json packages/cubejs-query-orchestrator/package.json
COPY packages/cubejs-schema-compiler/package.json packages/cubejs-schema-compiler/package.json
COPY packages/cubejs-server/package.json packages/cubejs-server/package.json
COPY packages/cubejs-server-core/package.json packages/cubejs-server-core/package.json
COPY packages/cubejs-snowflake-driver/package.json packages/cubejs-snowflake-driver/package.json
COPY packages/cubejs-sqlite-driver/package.json packages/cubejs-sqlite-driver/package.json
COPY packages/cubejs-ksql-driver/package.json packages/cubejs-ksql-driver/package.json
COPY packages/cubejs-dbt-schema-extension/package.json packages/cubejs-dbt-schema-extension/package.json
COPY packages/cubejs-jdbc-driver/package.json packages/cubejs-jdbc-driver/package.json
COPY packages/cubejs-vertica-driver/package.json packages/cubejs-vertica-driver/package.json
# Skip
# COPY packages/cubejs-testing/package.json packages/cubejs-testing/package.json
# COPY packages/cubejs-docker/package.json packages/cubejs-docker/package.json
# Frontend
COPY packages/cubejs-templates/package.json packages/cubejs-templates/package.json
COPY packages/cubejs-client-core/package.json packages/cubejs-client-core/package.json
COPY packages/cubejs-client-react/package.json packages/cubejs-client-react/package.json
COPY packages/cubejs-client-vue3/package.json packages/cubejs-client-vue3/package.json
COPY packages/cubejs-client-ngx/package.json packages/cubejs-client-ngx/package.json
COPY packages/cubejs-client-ws-transport/package.json packages/cubejs-client-ws-transport/package.json
COPY packages/cubejs-playground/package.json packages/cubejs-playground/package.json

# Stub post-install: the real one requires the driver's dist/, which doesn't exist before build.
COPY packages/cubejs-databricks-jdbc-driver/package.json packages/cubejs-databricks-jdbc-driver/package.json
RUN mkdir packages/cubejs-databricks-jdbc-driver/bin
RUN echo '#!/usr/bin/env node' > packages/cubejs-databricks-jdbc-driver/bin/post-install

# Downloads the packages into the cache while apt installs what compiles some of them. Yarn has no command
# that only does this, but with pnp it doesn't write a node_modules.
FROM manifests AS fetch
RUN --mount=type=cache,target=/usr/local/share/.cache/yarn4,sharing=locked \
    YARN_NODE_LINKER=pnp yarn install --mode=skip-build

# A project of its own, with its own yarn.lock, so it builds next to everything else.
FROM node_env AS vizard
COPY .yarnrc.yml .
COPY .yarn/releases .yarn/releases
COPY packages/cubejs-playground/vizard/ packages/cubejs-playground/vizard/
RUN cd packages/cubejs-playground/vizard && yarn && yarn build
# A single file, like the one of the build stage below
RUN tar --exclude=node_modules -cf /vizard.tar packages/cubejs-playground/vizard

FROM node_env AS base

ARG IMAGE_VERSION=dev

ENV CUBEJS_DOCKER_IMAGE_VERSION=$IMAGE_VERSION
ENV CUBEJS_DOCKER_IMAGE_TAG=dev

RUN DEBIAN_FRONTEND=noninteractive \
    && apt-get update \
    && apt-get install -y --no-install-recommends libssl3t64 curl \
       cmake python3.13 libpython3.13-dev gcc g++ make cmake openjdk-21-jdk-headless \
    && update-alternatives --install /usr/bin/python3 python3 /usr/bin/python3.13 1 \
    && update-alternatives --install /usr/bin/python python /usr/bin/python3.13 1 \
    && rm -rf /var/lib/apt/lists/*

# Use the image's Node headers to avoid concurrent node-gyp downloads and copies.
ENV npm_config_nodedir=/usr/local

COPY --from=manifests /cubejs .

FROM base AS deps
# Only compiles the packages, so it skips the install scripts. The production install below runs them for the image.
# Binding a file from fetch only orders this after it, so that the packages are in the cache.
RUN --mount=type=cache,target=/usr/local/share/.cache/yarn4,sharing=locked \
    --mount=type=bind,from=fetch,source=/cubejs/yarn.lock,target=/tmp/fetched \
    yarn install --mode=skip-build

FROM base AS prod_base_dependencies
# Binding a file from deps only orders this after the full install, which warms the cache; Yarn still downloads if the mount was evicted.
RUN --mount=type=cache,target=/usr/local/share/.cache/yarn4,sharing=locked \
    --mount=type=bind,from=deps,source=/cubejs/yarn.lock,target=/tmp/deps-installed \
    yarn workspaces focus --all --production

FROM prod_base_dependencies AS prod_dependencies
# No reinstall: node_modules links the workspace, so the real post-install just replaces the stub.
COPY packages/cubejs-databricks-jdbc-driver/bin packages/cubejs-databricks-jdbc-driver/bin

FROM deps AS build

# Backend
COPY rust/cubestore/ rust/cubestore/
COPY rust/cubesql/ rust/cubesql/
COPY packages/cubejs-backend-shared/ packages/cubejs-backend-shared/
COPY packages/cubejs-base-driver/ packages/cubejs-base-driver/
COPY packages/cubejs-backend-native/ packages/cubejs-backend-native/
COPY packages/cubejs-testing-shared/ packages/cubejs-testing-shared/
COPY packages/cubejs-backend-cloud/ packages/cubejs-backend-cloud/
COPY packages/cubejs-api-gateway/ packages/cubejs-api-gateway/
COPY packages/cubejs-athena-driver/ packages/cubejs-athena-driver/
COPY packages/cubejs-bigquery-driver/ packages/cubejs-bigquery-driver/
COPY packages/cubejs-clickhouse-driver/ packages/cubejs-clickhouse-driver/
COPY packages/cubejs-crate-driver/ packages/cubejs-crate-driver/
COPY packages/cubejs-dremio-driver/ packages/cubejs-dremio-driver/
COPY packages/cubejs-druid-driver/ packages/cubejs-druid-driver/
COPY packages/cubejs-duckdb-driver/ packages/cubejs-duckdb-driver/
COPY packages/cubejs-firebolt-driver/ packages/cubejs-firebolt-driver/
COPY packages/cubejs-hive-driver/ packages/cubejs-hive-driver/
COPY packages/cubejs-mongobi-driver/ packages/cubejs-mongobi-driver/
COPY packages/cubejs-mssql-driver/ packages/cubejs-mssql-driver/
COPY packages/cubejs-mysql-driver/ packages/cubejs-mysql-driver/
COPY packages/cubejs-cubestore-driver/ packages/cubejs-cubestore-driver/
COPY packages/cubejs-oracle-driver/ packages/cubejs-oracle-driver/
COPY packages/cubejs-redshift-driver/ packages/cubejs-redshift-driver/
COPY packages/cubejs-postgres-driver/ packages/cubejs-postgres-driver/
COPY packages/cubejs-questdb-driver/ packages/cubejs-questdb-driver/
COPY packages/cubejs-materialize-driver/ packages/cubejs-materialize-driver/
COPY packages/cubejs-prestodb-driver/ packages/cubejs-prestodb-driver/
COPY packages/cubejs-trino-driver/ packages/cubejs-trino-driver/
COPY packages/cubejs-pinot-driver/ packages/cubejs-pinot-driver/
COPY packages/cubejs-query-orchestrator/ packages/cubejs-query-orchestrator/
COPY packages/cubejs-schema-compiler/ packages/cubejs-schema-compiler/
COPY packages/cubejs-server/ packages/cubejs-server/
COPY packages/cubejs-server-core/ packages/cubejs-server-core/
COPY packages/cubejs-snowflake-driver/ packages/cubejs-snowflake-driver/
COPY packages/cubejs-sqlite-driver/ packages/cubejs-sqlite-driver/
COPY packages/cubejs-ksql-driver/ packages/cubejs-ksql-driver/
COPY packages/cubejs-dbt-schema-extension/ packages/cubejs-dbt-schema-extension/
COPY packages/cubejs-jdbc-driver/ packages/cubejs-jdbc-driver/
COPY packages/cubejs-databricks-jdbc-driver/ packages/cubejs-databricks-jdbc-driver/
COPY packages/cubejs-vertica-driver/ packages/cubejs-vertica-driver/
# Skip
# COPY packages/cubejs-testing/ packages/cubejs-testing/
# COPY packages/cubejs-docker/ packages/cubejs-docker/
# Frontend
COPY packages/cubejs-templates/ packages/cubejs-templates/
COPY packages/cubejs-client-core/ packages/cubejs-client-core/
COPY packages/cubejs-client-react/ packages/cubejs-client-react/
COPY packages/cubejs-client-vue3/ packages/cubejs-client-vue3/
COPY packages/cubejs-client-ngx/ packages/cubejs-client-ngx/
COPY packages/cubejs-client-ws-transport/ packages/cubejs-client-ws-transport/
COPY packages/cubejs-playground/ packages/cubejs-playground/

RUN yarn build
# One tsc for all packages: a tsc per package parses the shared types again each time. tsconfig.json also lists packages
# that aren't copied. The playground and ngx aren't in it, so they build at the same time. The playground runs its build
# script without vizard, which has its own stage, and without the first tsc, which only checks what build:lib compiles.
RUN --mount=type=bind,source=tsconfig.json,target=tsconfig.json \
    --mount=type=bind,from=vizard,source=/vizard.tar,target=/vizard.tar \
    tar -xf /vizard.tar && cp -R packages/cubejs-playground/vizard/build packages/cubejs-playground/public/vizard || exit 1; \
    PROJECTS="$(node -p "require('./tsconfig.json').references.map((r) => r.path).filter(require('fs').existsSync).join(' ')")"; \
    yarn tsc $PROJECTS & TSC=$!; \
    yarn lerna run build --scope @cubejs-client/ngx & NGX=$!; \
    yarn workspace @cubejs-client/playground run build:playground \
    && yarn workspace @cubejs-client/playground run build:lib && wait $NGX && wait $TSC
# A single file for the final stage: BuildKit hashes everything that a stage mounts or copies from another one,
# and hashing the node_modules takes longer than this.
# The production install brings its own .yarn, yarn.lock and native/.
RUN tar --exclude=node_modules --exclude=./.yarn --exclude=./yarn.lock \
    --exclude=./packages/cubejs-backend-native/native -cf /build.tar .

FROM base AS final

ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update \
    && apt-get install -y ca-certificates python3.13 libpython3.13-dev \
    && update-alternatives --install /usr/bin/python3 python3 /usr/bin/python3.13 1 \
    && update-alternatives --install /usr/bin/python python /usr/bin/python3.13 1 \
    && apt-get clean

# Copied first, while the packages still compile. The dependencies don't need them.
COPY --from=prod_dependencies /cubejs .
RUN --mount=type=bind,from=build,source=/build.tar,target=/build.tar tar -xf /build.tar

# By default Node dont search in parent directory from /cube/conf, @todo Reaserch a little bit more
ENV NODE_PATH=/cube/conf/node_modules:/cube/node_modules
ENV PYTHONUNBUFFERED=1
ENV LANG=C.UTF-8
ENV LC_ALL=C.UTF-8
RUN ln -s  /cubejs/packages/cubejs-docker /cube
RUN ln -s  /cubejs/rust/cubestore/bin/cubestore-dev /usr/local/bin/cubestore-dev
RUN ln -s  /cubejs/packages/cubejs-server/bin/server /usr/local/bin/cubejs-server

WORKDIR /cube/conf

EXPOSE 4000

CMD ["cubejs-server"]
