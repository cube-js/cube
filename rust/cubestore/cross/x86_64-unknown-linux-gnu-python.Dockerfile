FROM base

ARG PYTHON_VERSION
ARG PYTHON_VERSION_SUFFIX
ARG PYTHON_RELEASE

# No --with-openssl: CPython up to 3.14 does not build _ssl against OpenSSL 4, and on 3.12+ that
# fails the whole build. The interpreter is only here for pyo3, which does not need it.
RUN cd tmp && wget https://www.python.org/ftp/python/${PYTHON_VERSION}/Python-${PYTHON_VERSION}${PYTHON_VERSION_SUFFIX}.tgz -O - | tar -xz \
    && cd Python-${PYTHON_VERSION}${PYTHON_VERSION_SUFFIX} \
    && ./configure  \
      --enable-shared \
      --enable-optimizations \
      --disable-ipv6 \
      --prefix=/usr \
    && make -j $(nproc) \
    && make install \
    && ln -f -s /usr/bin/python${PYTHON_RELEASE} /usr/bin/python3 \
    && cd .. && rm -rf Python-${PYTHON_VERSION};

ENV PYO3_PYTHON=python${PYTHON_RELEASE}
ENV LANG=C.UTF-8
ENV LC_ALL=C.UTF-8
