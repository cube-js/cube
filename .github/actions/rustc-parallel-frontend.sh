#!/bin/sh
# RUSTC_WORKSPACE_WRAPPER for the tests of Cube Store. Without optimization, most of the time to compile cubestore goes
# to the part of rustc that uses one thread by default. -Zthreads needs a nightly toolchain.
exec "$@" -Zthreads=4
