# CI replaces this empty stage with the dependencies that an earlier run compiled, see
# .github/actions/cubestore-image-deps. Any other build compiles all of them.
FROM scratch AS ci-deps

# Compiles only the dependencies
FROM cubejs/rust-builder:trixie-llvm-22 AS deps

WORKDIR /build/cubestore

COPY cube/cubeshared /build/cube/cubeshared

COPY cubestore/rust-toolchain.toml .
COPY cubestore/Cargo.toml .
COPY cubestore/Cargo.lock .
COPY cubestore/cuberockstore cuberockstore
COPY cubestore/cubehll cubehll
COPY cubestore/cubezetasketch cubezetasketch
COPY cubestore/cubedatasketches cubedatasketches
COPY cubestore/cuberpc cuberpc
# Only the manifest: the image has no tests, and a change of one would compile all dependencies again.
# Cargo loads it with the workspace, and wants the file of a bench without a path to exist.
COPY cubestore/cubestore-sql-tests/Cargo.toml cubestore-sql-tests/Cargo.toml
COPY cubestore/cubestore/benches cubestore/benches
COPY cubestore/cubestore/Cargo.toml cubestore/Cargo.toml
RUN mkdir -p cubestore/src/bin cubestore-sql-tests/benches && \
    touch cubestore-sql-tests/benches/in_process.rs && \
    echo "fn main() {print!(\"Dummy main\");} // dummy file" > cubestore/src/bin/cubestored.rs

ARG WITH_AVX2=1
ARG TARGETARCH
# Cargo reads it from the environment. 3 is the default of the release profile.
ARG CARGO_PROFILE_RELEASE_OPT_LEVEL=3
# jemalloc bakes the page size in at build time. The arm64 builders use 4 KiB
# pages, but arm64 hosts can use up to 64 KiB (Raspberry Pi, Ubuntu
# arm64-largemem, Asahi), so build for the largest one there.
# TODO: drop once we are on jemalloc 5.3.1+, where this is the default.
RUN --mount=type=bind,from=ci-deps,target=/ci-deps \
    [ ! -f /ci-deps/image.sh ] || bash /ci-deps/image.sh restore; \
    [ "$WITH_AVX2" -eq "1" ] && export RUSTFLAGS="-C target-feature=+avx2"; \
    [ "$TARGETARCH" = "arm64" ] && export JEMALLOC_SYS_WITH_LG_PAGE="16"; \
    cargo build --release -p cubestore

# Only CI builds these two stages, to keep the dependencies for later runs
FROM deps AS pack-deps
RUN --mount=type=bind,from=ci-deps,target=/ci-deps bash /ci-deps/image.sh pack /packed

FROM scratch AS packed-deps
COPY --from=pack-deps /packed /

FROM deps AS builder

# Cube Store get version from his own package
COPY cubestore/package.json package.json
COPY cubestore/cubestore cubestore
# Arguments of Cargo that only change how the crates of this repository are compiled. CI sets it for images that it
# doesn't publish.
ARG CRATES_CONFIG=
# TODO: drop the JEMALLOC_SYS_WITH_LG_PAGE export once we are on jemalloc
# 5.3.1+, where this is the default.
RUN [ "$WITH_AVX2" -eq "1" ] && export RUSTFLAGS="-C target-feature=+avx2"; \
    [ "$TARGETARCH" = "arm64" ] && export JEMALLOC_SYS_WITH_LG_PAGE="16"; \
    cargo build --release -p cubestore $CRATES_CONFIG

FROM debian:trixie-slim

# /cube is group 0 writable for platforms that run the image under an arbitrary
# UID with GID 0, such as OpenShift.
# libgssapi-krb5-2 is loaded when an Iceberg source uses Kerberos.
RUN set -ex; \
    apt-get update; \
    apt-get install -y libssl3t64 ca-certificates libgssapi-krb5-2; \
    rm -rf /var/lib/apt/lists/*; \
    groupadd --gid 10001 cubestore; \
    useradd --uid 10001 --gid cubestore --no-create-home --shell /usr/sbin/nologin cubestore; \
    mkdir -p /cube/.cubestore/data /cube/data; \
    chown -R cubestore:0 /cube; \
    chmod -R g=u /cube

WORKDIR /cube

COPY --from=builder /build/cubestore/target/release/cubestored .
COPY cubestore/docker-entrypoint.sh /usr/local/bin/docker-entrypoint.sh

EXPOSE 3306

ENV RUST_BACKTRACE=true

ENTRYPOINT ["/usr/local/bin/docker-entrypoint.sh"]
CMD ["./cubestored"]
