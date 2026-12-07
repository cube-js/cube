# Published as cubejs/mongobi:<MONGOBI_VERSION>, rebuild with:
# docker buildx build --platform linux/amd64,linux/arm64 \
#   --build-arg MONGOBI_VERSION=2.14.32 -t cubejs/mongobi:2.14.32 --push .
FROM ubuntu:24.04

ARG MONGOBI_VERSION=2.14.32
ARG TARGETARCH

WORKDIR /home/mongobi

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl libssl3t64 libgssapi-krb5-2 \
    && case "$TARGETARCH" in \
         amd64) MONGOBI_ARCH=x86_64 ;; \
         arm64) MONGOBI_ARCH=arm64 ;; \
         *) echo "Unsupported arch: $TARGETARCH" && exit 1 ;; \
       esac \
    && MONGOBI=mongodb-bi-linux-${MONGOBI_ARCH}-ubuntu2404-v${MONGOBI_VERSION} \
    && curl -fsSL https://info-mongodb-com.s3.amazonaws.com/mongodb-bi/v2/${MONGOBI}.tgz | tar -xz \
    && install -m755 ${MONGOBI}/bin/mongo* /usr/local/bin/ \
    && rm -rf ${MONGOBI} \
    && apt-get purge -y curl \
    && apt-get autoremove -y \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir /logs

COPY config.yaml config.yaml

EXPOSE 3307
CMD ["mongosqld", "--config=config.yaml"]
