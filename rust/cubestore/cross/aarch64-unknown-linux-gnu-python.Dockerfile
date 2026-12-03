# syntax=docker/dockerfile:1

# Cross compiling python needs a build interpreter of the exact same version :D
FROM ubuntu:20.04 AS build-python

ARG PYTHON_VERSION
ARG PYTHON_VERSION_SUFFIX

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update \
    && apt-get install -y build-essential wget ca-certificates zlib1g-dev \
    && rm -rf /var/lib/apt/lists/*;

RUN wget https://www.python.org/ftp/python/${PYTHON_VERSION}/Python-${PYTHON_VERSION}${PYTHON_VERSION_SUFFIX}.tgz -O - | tar -xz \
    && cd Python-${PYTHON_VERSION}${PYTHON_VERSION_SUFFIX} \
    && ./configure --prefix=/opt/build-python --disable-test-modules --without-ensurepip \
    && make -j $(nproc) \
    && make install \
    && cd .. && rm -rf Python-${PYTHON_VERSION}${PYTHON_VERSION_SUFFIX};

FROM base

ARG PYTHON_VERSION
ARG PYTHON_VERSION_SUFFIX
ARG PYTHON_RELEASE

# pyo3-build-config's build script runs on the host, where it honours PYO3_PYTHON over the
# PYO3_CROSS_* config below, so python$PYTHON_RELEASE has to stay on PATH in the final image
COPY --from=build-python /opt/build-python /opt/build-python
RUN ln -s /opt/build-python/bin/python${PYTHON_RELEASE} /usr/local/bin/python${PYTHON_RELEASE};

# --enable-optimizations is disabled, because it's not supported with CROSS
# 3.9/3.10 ignore --with-build-python and instead search PATH for python$VERSION, so the build
# interpreter has to be reachable both ways
# CPython supports OpenSSL 4 only since 3.15, patches/ backports what _ssl needs to older releases.
# The aarch64 interpreter cannot be run here to import ssl, so the build checks that _ssl was produced
COPY patches/python-${PYTHON_RELEASE}-openssl-4.patch /tmp/python-openssl-4.patch
RUN wget https://www.python.org/ftp/python/${PYTHON_VERSION}/Python-${PYTHON_VERSION}${PYTHON_VERSION_SUFFIX}.tgz -O - | tar -xz \
    && cd Python-${PYTHON_VERSION}${PYTHON_VERSION_SUFFIX} \
    && git apply /tmp/python-openssl-4.patch \
    && touch config.site-aarch64 \
    && echo "ac_cv_buggy_getaddrinfo=no" >> config.site-aarch64 \
    && echo "ac_cv_file__dev_ptmx=no" >> config.site-aarch64 \
    && echo "ac_cv_file__dev_ptc=no" >> config.site-aarch64 \
    && CONFIG_SITE=config.site-aarch64 ./configure  \
      --enable-shared \
      --disable-ipv6 \
      --prefix=/usr/aarch64-linux-gnu \
      --with-openssl=/usr/aarch64-linux-gnu \
      --without-ensurepip \
      --build=aarch64-unknown-linux-gnu \
      --host=x86_64-linux-gnu \
      --with-build-python=/opt/build-python/bin/python${PYTHON_RELEASE} \
    && make -j $(nproc) \
    && make install \
    && ls /usr/aarch64-linux-gnu/lib/python${PYTHON_RELEASE}/lib-dynload/_ssl.*.so /usr/aarch64-linux-gnu/lib/python${PYTHON_RELEASE}/lib-dynload/_hashlib.*.so \
    && cd .. && rm -rf Python-${PYTHON_VERSION}${PYTHON_VERSION_SUFFIX} /tmp/python-openssl-4.patch;

ENV PYO3_CROSS_PYTHON_VERSION=${PYTHON_RELEASE} \
    PYO3_CROSS_INCLUDE_DIR=/usr/aarch64-linux-gnu/include \
    PYO3_CROSS_LIB_DIR=/usr/aarch64-linux-gnu/lib
ENV LANG=C.UTF-8
ENV LC_ALL=C.UTF-8
