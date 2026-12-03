FROM base

ARG PYTHON_VERSION
ARG PYTHON_VERSION_SUFFIX
ARG PYTHON_RELEASE

# CPython supports OpenSSL 4 only since 3.15, patches/ backports what _ssl needs to older releases.
# The import at the end is the real check: before 3.12 a broken _ssl does not fail the build.
# The rpath keeps python3.11 on the libpython built here: bookworm ships its own libpython3.11 in
# the multiarch dir, which the loader would otherwise pick first.
COPY patches/python-${PYTHON_RELEASE}-openssl-4.patch /tmp/python-openssl-4.patch
RUN cd tmp && wget https://www.python.org/ftp/python/${PYTHON_VERSION}/Python-${PYTHON_VERSION}${PYTHON_VERSION_SUFFIX}.tgz -O - | tar -xz \
    && cd Python-${PYTHON_VERSION}${PYTHON_VERSION_SUFFIX} \
    && git apply /tmp/python-openssl-4.patch \
    && LDFLAGS="-Wl,-rpath,/usr/lib" ./configure  \
      --enable-shared \
      --with-openssl=/openssl \
      --enable-optimizations \
      --disable-ipv6 \
      --prefix=/usr \
    && make -j $(nproc) \
    && make install \
    && ln -f -s /usr/bin/python${PYTHON_RELEASE} /usr/bin/python3 \
    && python${PYTHON_RELEASE} -c 'import ssl, _hashlib; print(ssl.OPENSSL_VERSION)' \
    && cd .. && rm -rf Python-${PYTHON_VERSION} python-openssl-4.patch;

ENV PYO3_PYTHON=python${PYTHON_RELEASE}
ENV LANG=C.UTF-8
ENV LC_ALL=C.UTF-8
